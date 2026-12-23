# Tenant scoping of a source and its syncs: who may own one, what runs without a tenant,
# the upgrade backfill, reassignment and the per-tenant tag names. Every rule that reads or
# moves a tenant is here, so the sync's lookups, its delete paths and the backfill command
# ask one place.
from django.core.exceptions import ValidationError
from django.core.management.base import CommandError
from django.db import connections
from django.db import transaction
from django.utils import timezone
from django.utils.translation import gettext as _
from netbox.context import current_request

from ..choices import FORWARD_SUPPORTED_MODELS
from ..exceptions import ForwardTenantMissingError
from .change_log_proof import change_log_ownership
from .direct_changes import object_types_for_model_strings

# The one registry lock: source creation, reassignment and adoption take it first, always
# before any row lock. Transaction scoped.
TENANT_REGISTRY_LOCK_KEY = 0x466E5467
TENANT_MISSING = "tenant_missing"


def registry_lock(using="default"):
    """Hold the tenant registry lock until the current transaction ends."""
    with connections[using].cursor() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(%s)", [TENANT_REGISTRY_LOCK_KEY])


# --- what may run ----------------------------------------------------------------


def require_source_tenant(source):
    """The source's tenant, or a refusal before anything is written."""
    from tenancy.models import Tenant

    tenant_id = getattr(source, "tenant_id", None)
    tenant = Tenant.objects.filter(pk=tenant_id).first() if tenant_id else None
    if tenant is None:
        raise ForwardTenantMissingError(
            f"{TENANT_MISSING}: the Forward source has no tenant, so nothing is run "
            "or written. An administrator sets the source's tenant."
        )
    return tenant


def require_job_user(job):
    """Refuse a job whose user was deleted or deactivated after it was queued."""
    user = getattr(job, "user", None)
    if user is None or not user.is_active:
        raise ForwardTenantMissingError(
            "The user who scheduled this Forward job no longer exists or is "
            "deactivated, so nothing is run. Schedule it again as an active user."
        )


# --- counting and tag names ----------------------------------------------------


def _sources():
    from ..models import ForwardSource

    return ForwardSource.objects.all()


def owning_tenant_ids(*, excluding_source_id=None):
    queryset = _sources()
    if excluding_source_id is not None:
        queryset = queryset.exclude(pk=excluding_source_id)
    return set(queryset.values_list("tenant_id", flat=True))


def owning_tenant_count():
    """How many tenants own at least one source."""
    return len(owning_tenant_ids())


def backfill_complete(source):
    return bool((source.tenant_backfill or {}).get("completed_at"))


def tag_prefix(tenant_id):
    return f"t{tenant_id}-"


def scope_tag_name(source, name):
    """The NetBox tag name for a scope or include tag of this source.

    Unprefixed until the tenant backfill has run (or a second tenant owns a source); then
    ``t<tenant id>-<name>``. An already prefixed name is returned unchanged.
    """
    name = str(name or "").strip()
    tenant_id = getattr(source, "tenant_id", None)
    if not name or not tenant_id:
        return name
    if not (source.tenant_backfill or owning_tenant_count() > 1):
        return name
    prefix = tag_prefix(tenant_id)
    return name if name.startswith(prefix) else f"{prefix}{name}"


# --- lookups by name -------------------------------------------------------------


def find_by_name(model, name, tenant=""):
    """The source or sync with this name, or None.

    Names are unique only per tenant, so a name two tenants use is refused.
    """
    rows = model.objects.filter(name=name)
    if tenant:
        rows = rows.filter(tenant__name=tenant)
    rows = list(rows.order_by("pk")[:2])
    if len(rows) > 1:
        raise CommandError(
            "More than one row has this name; say which tenant with --tenant, "
            "or use the id."
        )
    return rows[0] if rows else None


# --- the writes of a source and a sync -------------------------------------


def source_has_synced(source):
    from ..models import ForwardIngestion

    if source.pk is None:
        return False
    return (
        bool(source.last_synced)
        or ForwardIngestion.objects.filter(sync__source_id=source.pk).exists()
    )


def _stored_tenant_id(source):
    if source.pk is None:
        return None
    return _sources().filter(pk=source.pk).values_list("tenant_id", flat=True).first()


def _second_tenant_refusal(source, stored_tenant_id):
    """Why this source may not take its tenant yet, or None.

    Only the step from one owning tenant to two waits for the backfill; after it,
    every source is already named and stamped per tenant.
    """
    others = owning_tenant_ids(excluding_source_id=source.pk)
    current = others | ({stored_tenant_id} if stored_tenant_id else set())
    if len(current) > 1 or len(others | {source.tenant_id}) < 2:
        return None
    pending = [other for other in _sources() if not backfill_complete(other)]
    if not pending:
        return None
    return _(
        "A second tenant cannot own a Forward source until the tenant backfill is "
        "recorded complete for every source; an administrator runs that backfill."
    )


def check_source_tenant(source):
    """The model checks on a source's tenant, for the user of the current request."""
    from tenancy.models import Tenant

    if not source.tenant_id:
        return  # the field itself reports that it is required
    stored = _stored_tenant_id(source)
    changed = stored != source.tenant_id
    if not changed:
        return
    request = current_request.get()
    user = getattr(request, "user", None)
    if user is not None and not user.is_superuser:
        if not Tenant.objects.restrict(user, "view").filter(pk=source.tenant_id):
            raise ValidationError({"tenant": _("You may only choose your own tenant.")})
        if stored is not None and source_has_synced(source):
            raise ValidationError(
                {
                    "tenant": _(
                        "The tenant is read-only after the first sync; an "
                        "administrator changes it."
                    )
                }
            )
    refusal = _second_tenant_refusal(source, stored)
    if refusal:
        raise ValidationError({"tenant": refusal})


class source_write:
    """Wrap ``ForwardSource.save()``: the rules for a new or moved tenant."""

    def __init__(self, source, *, update_fields=None):
        self.source = source
        self.writes_tenant = update_fields is None or bool(
            {"tenant", "tenant_id"} & set(update_fields)
        )
        self.atomic = None
        self.old = None

    def __enter__(self):
        source = self.source
        if not self.writes_tenant:
            return self
        stored = _stored_tenant_id(source)
        if source.pk is not None and stored == source.tenant_id:
            return self
        self.atomic = transaction.atomic()
        self.atomic.__enter__()
        try:
            registry_lock()
            # Read again under the lock.
            stored = _stored_tenant_id(source)
            if source.tenant_id and stored != source.tenant_id:
                refusal = _second_tenant_refusal(source, stored)
                if refusal:
                    raise ValidationError({"tenant": refusal})
                if stored is not None:
                    _sources().select_for_update().filter(pk=source.pk).first()
                    _refuse_shared_rows(source)
                    self.old = stored
        except BaseException as error:
            self.atomic.__exit__(type(error), error, error.__traceback__)
            raise
        return self

    def __exit__(self, exc_type, exc, traceback):
        if self.atomic is None:
            return False
        if exc_type is None and self.old is not None:
            try:
                _move_source(self.source, self.old)
            except BaseException as error:
                self.atomic.__exit__(type(error), error, error.__traceback__)
                raise
        self.atomic.__exit__(exc_type, exc, traceback)
        return False


def sync_tenant_id(sync):
    """``ForwardSync.tenant`` is its source's, read from the database."""
    return (
        _sources().filter(pk=sync.source_id).values_list("tenant_id", flat=True).first()
    )


# --- proof, adoption records and reassignment ----------------------------------


def tenant_models():
    """The models the sync writes that carry a NetBox ``tenant``."""
    found = []
    for object_type in object_types_for_model_strings(FORWARD_SUPPORTED_MODELS):
        model = object_type.model_class()
        if any(field.name == "tenant" for field in model._meta.concrete_fields):
            found.append(model)
    return found


def model_for_string(model_string):
    """The installed model ``app_label.model`` names; raises when it names none."""
    [object_type] = object_types_for_model_strings([model_string])
    return object_type.model_class()


def _source_request_ids(source):
    from ..models import ForwardIngestion

    return {
        str(value)
        for value in ForwardIngestion.objects.filter(sync__source_id=source.pk)
        .exclude(change_request_id=None)
        .values_list("change_request_id", flat=True)
    }


def _created_pks(model, request_ids):
    from core.models import ObjectChange
    from core.models import ObjectType

    if not request_ids:
        return set()
    return set(
        ObjectChange.objects.filter(
            changed_object_type=ObjectType.objects.get_for_model(model),
            action="create",
            request_id__in=list(request_ids),
        ).values_list("changed_object_id", flat=True)
    )


def proven_pks(source, model):
    """Rows the change log shows this source created and nobody else changed."""
    request_ids = _source_request_ids(source)
    candidates = _created_pks(model, request_ids)
    created, outside = change_log_ownership(
        model._meta.label_lower, candidates, request_ids
    )
    present = set(
        model.objects.filter(pk__in=list(created - outside)).values_list(
            "pk", flat=True
        )
    )
    return present


def vmware_made_pks(syncs, model):
    """Rows carrying the VMware owner tag of one of these syncs.

    The VMware step puts its sync's tag only on an object it creates, and removes
    only objects carrying it, so the tag still says who made a row after NetBox has
    pruned the change log.
    """
    from .sync_vmware import vmware_owner_tag_slug

    slugs = [vmware_owner_tag_slug(sync.pk) for sync in syncs]
    if not slugs or not any(field.name == "tags" for field in model._meta.get_fields()):
        return set()
    return set(model.objects.filter(tags__slug__in=slugs).values_list("pk", flat=True))


def recorded_pks(source, model):
    """Rows this source adopted, or an administrator assigned to it."""
    from django.contrib.contenttypes.models import ContentType

    from ..models import ForwardAdoptedRow

    return set(
        ForwardAdoptedRow.objects.filter(
            sync__source_id=source.pk,
            content_type=ContentType.objects.get_for_model(model),
        ).values_list("object_id", flat=True)
    )


def _touched(source, model):
    """Rows this source created, adopted or bound: what it may share with another."""
    from ..models import ForwardDeviceIdentity

    touched = _created_pks(model, _source_request_ids(source))
    touched |= recorded_pks(source, model)
    touched |= vmware_made_pks(source.syncs.all(), model)
    if model._meta.label_lower == "dcim.device":
        touched |= set(
            ForwardDeviceIdentity.objects.filter(sync__source_id=source.pk).values_list(
                "device_id", flat=True
            )
        )
    return touched


def _scope_tag_ids(source, *, old_tenant_id=None):
    from extras.models import Tag

    from ..models import ForwardDeviceTagClaim
    from ..models import ForwardManagedDeviceTag

    claimed = set(
        ForwardDeviceTagClaim.objects.filter(
            sync__source_id=source.pk, claim_type="scope"
        ).values_list("tag_id", flat=True)
    )
    configured = {
        str(value).strip()
        for value in (source.parameters or {}).get("device_tag_include_tags") or []
        if str(value).strip()
    }
    managed = ForwardManagedDeviceTag.objects.filter(claim_type="scope")
    names = configured | {
        f"{tag_prefix(tenant_id)}{name}"
        for name in configured
        for tenant_id in owning_tenant_ids() | {source.tenant_id, old_tenant_id}
        if tenant_id
    }
    named = set(
        Tag.objects.filter(
            pk__in=managed.values("tag_id"), name__in=list(names)
        ).values_list("pk", flat=True)
    )
    return claimed | named


def _refuse_shared_rows(source):
    """Two sources that share a row may not end up in different tenants."""
    others = list(_sources().exclude(pk=source.pk).exclude(tenant_id=source.tenant_id))
    if not others:
        return
    mine = {model: _touched(source, model) for model in tenant_models()}
    my_tags = _scope_tag_ids(source)
    for other in others:
        shared = bool(my_tags & _scope_tag_ids(other)) or any(
            mine[model] & _touched(other, model) for model in mine if mine[model]
        )
        if shared:
            raise ValidationError(
                {
                    "tenant": _(
                        "This source shares rows with a source that would be in a "
                        "different tenant, so it cannot be moved."
                    )
                }
            )


def rename_scope_tags(source, *, old_tenant_id=None):
    """Give this source's scope tags the current tenant's prefix.

    A tag's claims and its ``ForwardManagedDeviceTag`` row point at the tag row, so
    they follow the rename. ``queryset.update`` writes no change-log entry.
    """
    from django.utils.text import slugify
    from extras.models import Tag

    prefix = tag_prefix(source.tenant_id)
    tag_ids = _scope_tag_ids(source, old_tenant_id=old_tenant_id)
    for tag in Tag.objects.filter(pk__in=list(tag_ids)):
        name = tag.name
        if old_tenant_id and name.startswith(tag_prefix(old_tenant_id)):
            name = name[len(tag_prefix(old_tenant_id)) :]
        if name.startswith(prefix):
            continue
        name = f"{prefix}{name}"
        slug = slugify(f"{prefix}{tag.slug.removeprefix(tag_prefix(old_tenant_id))}")
        if Tag.objects.filter(name=name).exists() or (
            Tag.objects.filter(slug=slug).exists()
        ):
            raise ValidationError(
                {"tenant": _("A tag with the new prefixed name already exists.")}
            )
        Tag.objects.filter(pk=tag.pk).update(name=name, slug=slug)


def _stamp(model, pks, tenant_id, *, only_from):
    """Set the tenant by ``queryset.update``: a change-log entry from anyone but the
    sync would destroy the proof that the sync created the row."""
    from django.db.models import Q

    condition = Q(tenant__isnull=True)
    if only_from:
        condition |= Q(tenant_id=only_from)
    return (
        model.objects.filter(pk__in=list(pks))
        .filter(condition)
        .update(tenant_id=tenant_id)
    )


def _move_source(source, old_tenant_id):
    """Restamp everything a moved source owns, in the caller's transaction."""
    from ..models import ForwardSync

    ForwardSync.objects.filter(source_id=source.pk).update(tenant_id=source.tenant_id)
    for model in tenant_models():
        pks = proven_pks(source, model) | recorded_pks(source, model)
        pks |= vmware_made_pks(source.syncs.all(), model)
        if pks:
            _stamp(model, pks, source.tenant_id, only_from=old_tenant_id)
    rename_scope_tags(source, old_tenant_id=old_tenant_id)


# --- the upgrade backfill ----------------------------------------------------------


def leftover_rows(source):
    """``{model label: [pk, ...]}`` of tenant-less rows nothing proves or records.

    Only models that one of this source's syncs has enabled: the rows the sync
    could otherwise take as its own.
    """
    from django.contrib.contenttypes.models import ContentType

    from ..models import ForwardAdoptedRow

    enabled = set()
    for sync in source.syncs.all():
        enabled |= set(sync.get_model_strings())
    leftovers = {}
    for model in tenant_models():
        label = model._meta.label_lower
        if label not in enabled:
            continue
        accounted = set(
            ForwardAdoptedRow.objects.filter(
                content_type=ContentType.objects.get_for_model(model)
            ).values_list("object_id", flat=True)
        )
        for other in _sources():
            accounted |= proven_pks(other, model)
            accounted |= vmware_made_pks(other.syncs.all(), model)
        pks = [
            pk
            for pk in model.objects.filter(tenant__isnull=True)
            .order_by("pk")
            .values_list("pk", flat=True)
            if pk not in accounted
        ]
        if pks:
            leftovers[label] = pks
    return leftovers


def _record_backfill(source, **values):
    source.tenant_backfill = {**(source.tenant_backfill or {}), **values}
    _sources().model.objects.filter(pk=source.pk).update(
        tenant_backfill=source.tenant_backfill
    )


def backfill_source(source):
    """Stamp what the source provably created and prefix its scope tags.

    Returns the leftover report. It does not record the backfill complete.
    """
    require_source_tenant(source)
    with transaction.atomic():
        registry_lock()
        for model in tenant_models():
            pks = proven_pks(source, model)
            pks |= vmware_made_pks(source.syncs.all(), model)
            if pks:
                _stamp(model, pks, source.tenant_id, only_from=None)
        # From here the source's tags are named per tenant, so the next sync
        # does not create the unprefixed ones again.
        _record_backfill(source, run_at=timezone.now().isoformat())
        rename_scope_tags(source)
        return leftover_rows(source)


def assign_leftovers(source):
    """An administrator gives the leftover rows to this source's tenant.

    Each is recorded like an adopted row: it follows a reassignment and is never
    proof that the sync created it.
    """
    from django.contrib.contenttypes.models import ContentType

    from ..models import ForwardAdoptedRow

    sync = source.syncs.order_by("pk").first()
    if sync is None:
        return 0
    assigned = 0
    with transaction.atomic():
        registry_lock()
        for label, pks in leftover_rows(source).items():
            model = model_for_string(label)
            content_type = ContentType.objects.get_for_model(model)
            _stamp(model, pks, source.tenant_id, only_from=None)
            ForwardAdoptedRow.objects.bulk_create(
                [
                    ForwardAdoptedRow(
                        sync=sync,
                        content_type=content_type,
                        object_id=pk,
                        kind=ForwardAdoptedRow.Kind.ASSIGNED,
                    )
                    for pk in pks
                ],
                ignore_conflicts=True,
            )
            assigned += len(pks)
    return assigned


def complete_backfill(source, *, accepted_by=None):
    """Run the backfill and record it complete.

    Refused while the leftover report has rows, unless an administrator accepts it.
    """
    with transaction.atomic():
        leftovers = backfill_source(source)
        count = sum(len(pks) for pks in leftovers.values())
        if count and accepted_by is None:
            raise ValidationError(
                _(
                    "%(count)s rows are not proven to be this source's. Assign them, "
                    "or accept the report as an administrator."
                )
                % {"count": count}
            )
        if accepted_by is not None and not accepted_by.is_superuser:
            raise ValidationError(_("Only an administrator may accept the report."))
        _record_backfill(
            source,
            completed_at=timezone.now().isoformat(),
            leftover_count=count,
            accepted_by=accepted_by.username if count else "",
        )
    return source.tenant_backfill
