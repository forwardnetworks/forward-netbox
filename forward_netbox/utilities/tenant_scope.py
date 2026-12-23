# What a sync may see, take and delete: only its source's tenant. The lookups and the
# delete paths ask here, so the rules are in one place. Adapters reach this module through
# `ports.tenancy`.
#
# One tenant owning every source behaves as before tenancy, apart from the stamp: a row
# with no tenant is adopted when it is matched. With a second owning tenant a row with no
# tenant is left alone, another tenant's row is invisible, and a delete needs proof.
import contextlib
from contextvars import ContextVar

from django.core.exceptions import FieldDoesNotExist
from django.db import DEFAULT_DB_ALIAS
from django.db import transaction
from django.db.models import Case
from django.db.models import Q
from django.db.models import Value
from django.db.models import When
from django.utils.translation import gettext as _
from netbox.context import current_request

from ..exceptions import ForwardDependencySkipError
from .change_log_proof import change_log_ownership
from .tenancy import model_for_string
from .tenancy import owning_tenant_ids
from .tenancy import registry_lock
from .tenancy import vmware_made_pks

HELD_REASON = "held-by-another-owner"
HELD_TEXT = "held by another owner"

# The models whose rows carry the tenant of the sync that makes them.
STAMPED_MODELS = frozenset(
    {
        "dcim.cable",
        "dcim.device",
        "dcim.site",
        "ipam.asn",
        "ipam.ipaddress",
        "ipam.prefix",
        "ipam.vlan",
        "ipam.vrf",
        "virtualization.cluster",
        "virtualization.virtualmachine",
    }
)
# Fields NetBox keeps unique across tenants: a row found by one cannot be owned twice.
GLOBALLY_UNIQUE_FIELDS = {
    "dcim.site": {"name", "slug"},
    "dcim.device": {"asset_tag"},
    "ipam.vrf": {"rd"},
    "ipam.asn": {"asn"},
}
# Rows with no path to a tenant, or named only across the estate: the sync neither writes
# nor deletes them while a second tenant owns a source.
UNSCOPED_WHEN_SHARED = (
    "netbox_cisco_aci.",
    "virtualization.",
    "netbox_routing.prefixlist",
    "netbox_routing.communitylist",
    "netbox_routing.community",
    "netbox_routing.customprefix",
    "netbox_routing.routemap",
    "netbox_routing.staticroute",
)
# Deletes refused outright while a second tenant owns a source.
DELETE_REFUSED_WHEN_SHARED = frozenset(
    {
        "dcim.devicerole",
        "dcim.devicetype",
        "dcim.manufacturer",
        "dcim.moduletype",
        "dcim.platform",
        "dcim.virtualchassis",
        "ipam.fhrpgroup",
        "ipam.fhrpgroupassignment",
        "netbox_dlm.hardwarenotice",
    }
)

_active: ContextVar = ContextVar("forward_tenant_scope", default=None)


class TenantScope:
    def __init__(self, sync, tenant_id, *, preview=False):
        self.sync = sync
        self.tenant_id = tenant_id
        self.preview = preview
        self.adopting = True
        self._shared = None
        self.vmware_pks = {}

    def shared(self, *, fresh=False):
        """Whether a tenant other than this sync's owns a source."""
        if fresh or self._shared is None:
            self._shared = bool(owning_tenant_ids() - {self.tenant_id})
        return self._shared


def scope_for(sync, *, preview=False):
    """The scope of a sync, or None when the object is not a saved tenant's sync.

    Every run is refused before it starts when the source has no tenant
    (``require_source_tenant``), so None here means a caller that is not a run.
    """
    source = getattr(sync, "source", None)
    tenant_id = getattr(source, "tenant_id", None)
    if not isinstance(tenant_id, int):
        return None
    return TenantScope(sync, tenant_id, preview=preview)


def scope_of(runner):
    """The scope of a runner's sync, kept on the runner."""
    stored = getattr(runner, "__dict__", {})
    if "_tenant_scope" not in stored:
        preview = not hasattr(runner, "ingestion")
        scope = scope_for(getattr(runner, "sync", None), preview=preview)
        try:
            runner._tenant_scope = scope
        except AttributeError:
            return scope
    return runner._tenant_scope or _active.get()


def current():
    return _active.get()


@contextlib.contextmanager
def active(sync):
    """Make the sync's scope the one that stamps and redacts, for the block."""
    token = _active.set(scope_for(sync))
    try:
        yield
    finally:
        _active.reset(token)


@contextlib.contextmanager
def without_adoption(scope):
    """A delete looks rows up; it never takes one."""
    if scope is None:
        yield
        return
    previous, scope.adopting = scope.adopting, False
    try:
        yield
    finally:
        scope.adopting = previous


def _label(model_or_obj):
    return model_or_obj._meta.label_lower


def carries_tenant(model):
    return _label(model) in STAMPED_MODELS


def unscoped_when_shared(model_string):
    return str(model_string).startswith(UNSCOPED_WHEN_SHARED)


def stamp(scope, obj):
    """Give a row the sync is about to create its tenant."""
    if scope is None or scope.preview or not carries_tenant(obj):
        return
    if obj.tenant_id is None:
        obj.tenant_id = scope.tenant_id


def foreign_rows_exist(tenant_id):
    for label in STAMPED_MODELS:
        model = model_for_string(label)
        if (
            model.objects.filter(tenant__isnull=False)
            .exclude(tenant_id=tenant_id)
            .exists()
        ):
            return True
    return False


def fast_engines_allowed(sync):
    """The set-based engines look rows up without a tenant.

    They run only while there is nothing they could reach by mistake: one owning
    tenant and no row of any other.
    """
    scope = scope_for(sync)
    if scope is None:
        return True
    return not scope.shared(fresh=True) and not foreign_rows_exist(scope.tenant_id)


# --- visibility ----------------------------------------------------------------


PARENT_FIELDS = (
    "change",
    "criterion",
    "comment",
    "run",
    "sync",
    "ingestion",
    "source",
    "device",
)


def user_visible(queryset, action="view"):
    """``queryset`` limited to what the current request's user may ``action``.

    Unchanged outside a request (a job or a command).
    """
    user = getattr(current_request.get(), "user", None)
    if user is None:
        return queryset
    if hasattr(queryset, "restrict"):
        return queryset.restrict(user, action)
    # A model without object permissions of its own is read through its parent.
    for name in PARENT_FIELDS:
        try:
            field = queryset.model._meta.get_field(name)
        except FieldDoesNotExist:
            continue
        parents = field.related_model._default_manager.all()
        return queryset.filter(
            **{f"{name}__in": user_visible(parents, action).values("pk")}
        )
    # No parent to read it through: show nothing.
    return queryset.none()


def visible(scope, queryset):
    """The rows of a queryset that this scope's lookups may see."""
    if scope is None:
        return queryset
    model = queryset.model
    label = _label(model)
    own = scope.tenant_id
    if carries_tenant(model):
        condition = Q(tenant_id=own)
        if not scope.shared():
            condition |= Q(tenant__isnull=True)
        return queryset.filter(condition)
    if label == "dcim.virtualchassis":
        return queryset.exclude(
            pk__in=model.objects.filter(members__tenant__isnull=False)
            .exclude(members__tenant_id=own)
            .values("pk")
        )
    if label == "dcim.macaddress":
        return _visible_macs(scope, queryset)
    if label == "ipam.fhrpgroup":
        from dcim.models import Interface
        from django.contrib.contenttypes.models import ContentType
        from ipam.models import FHRPGroupAssignment

        foreign = Interface.objects.filter(device__tenant__isnull=False).exclude(
            device__tenant_id=own
        )
        return queryset.exclude(
            pk__in=FHRPGroupAssignment.objects.filter(
                interface_type=ContentType.objects.get_for_model(Interface),
                interface_id__in=foreign.values("pk"),
            ).values("group_id")
        )
    return queryset


def _visible_macs(scope, queryset):
    """A MAC belongs to whoever owns the interface it is on."""
    from dcim.models import Interface
    from django.contrib.contenttypes.models import ContentType
    from virtualization.models import VMInterface

    own = scope.tenant_id
    shared = scope.shared()
    mine = Q(pk__in=[])
    for model, parent in (
        (Interface, "device"),
        (VMInterface, "virtual_machine"),
    ):
        interfaces = model.objects.filter(**{f"{parent}__tenant_id": own})
        if not shared:
            interfaces = model.objects.filter(
                Q(**{f"{parent}__tenant_id": own})
                | Q(**{f"{parent}__tenant__isnull": True})
            )
        mine |= Q(
            assigned_object_type=ContentType.objects.get_for_model(model),
            assigned_object_id__in=interfaces.values("pk"),
        )
    if not shared:
        mine |= Q(assigned_object_id__isnull=True)
    return queryset.filter(mine)


def held(model, *, obj=None):
    """A refusal that names nothing of the owner or the row."""
    model_string = _label(model)
    return ForwardDependencySkipError(
        f"Skipping `{model_string}`: {HELD_TEXT}.",
        model_string=model_string,
        dependency=model_string,
        reason=HELD_REASON,
        netbox_pk=getattr(obj, "pk", None),
    )


def matching(scope, queryset, lookup, *, limit=2):
    """The first rows of a lookup that the scope may use, in one query.

    Raises ``held`` when nothing is usable but creating the row would be wrong: a
    tenant-less row while a second tenant owns a source, or another tenant's row under
    a key NetBox keeps unique across tenants.
    """
    model = queryset.model
    if scope is None or not carries_tenant(model):
        return list(visible(scope, queryset).order_by("pk")[:limit])
    own = scope.tenant_id
    rank = Case(
        When(tenant_id=own, then=Value(0)),
        When(tenant__isnull=True, then=Value(1)),
        default=Value(2),
    )
    rows = list(queryset.order_by(rank, "pk")[:limit])
    mine = [row for row in rows if row.tenant_id == own]
    loose = [row for row in rows if row.tenant_id is None]
    if loose and scope.shared():
        if not mine:
            raise held(model)
        loose = []
    found = sorted(mine + loose, key=lambda row: row.pk)
    if not found and rows:
        unique = GLOBALLY_UNIQUE_FIELDS.get(_label(model), set())
        if {str(key).split("__")[0] for key in lookup} & unique:
            raise held(model)
    return found


def admit(scope, obj):
    """Whether a row a lookup found may be used, adopting one with no tenant."""
    if scope is None or not carries_tenant(obj):
        return True
    if obj.tenant_id == scope.tenant_id:
        return True
    if obj.tenant_id is not None or scope.shared():
        return False
    if scope.adopting and not scope.preview:
        adopt_tenantless_row(scope.sync, obj)
    return True


# --- adoption ------------------------------------------------------------------


def adopt_tenantless_row(sync, obj):
    """Take a tenant-less row, only while this sync's tenant is the one owner.

    Its own short transaction: the registry lock, then the row lock, the stamp and the
    record. ``queryset.update`` writes no change-log entry. A row the change log shows
    this sync made needs no record. Returns whether this call stamped it.
    """
    from django.contrib.contenttypes.models import ContentType

    from ..models import ForwardAdoptedRow

    model = type(obj)
    tenant_id = getattr(getattr(sync, "source", None), "tenant_id", None)
    if not tenant_id or obj.pk is None or sync.pk is None:
        return False
    with transaction.atomic(using=DEFAULT_DB_ALIAS):
        registry_lock()
        if owning_tenant_ids() != {tenant_id}:
            return False
        rows = model.objects.using(DEFAULT_DB_ALIAS).filter(pk=obj.pk)
        # ``of``: a default ordering may join a nullable relation, which cannot lock.
        row = rows.select_for_update(of=("self",)).filter(tenant__isnull=True).first()
        if row is None:
            return False
        rows.update(tenant_id=tenant_id)
        if not proven(sync, obj):
            ForwardAdoptedRow.objects.using(DEFAULT_DB_ALIAS).get_or_create(
                sync=sync,
                content_type=ContentType.objects.get_for_model(model),
                object_id=obj.pk,
            )
    obj.tenant_id = tenant_id
    return True


# --- proof and deletes ----------------------------------------------------------


def proven(sync, obj):
    """Whether the change log shows this sync made the row and nobody else changed it."""
    from ..models import ForwardIngestion

    request_ids = {
        str(value)
        for value in ForwardIngestion.objects.filter(sync_id=sync.pk)
        .exclude(change_request_id=None)
        .values_list("change_request_id", flat=True)
    }
    if not request_ids:
        return False
    created, outside = change_log_ownership(_label(obj), {obj.pk}, request_ids)
    return obj.pk in created and obj.pk not in outside


def adopted(obj):
    from django.contrib.contenttypes.models import ContentType

    from ..models import ForwardAdoptedRow

    return ForwardAdoptedRow.objects.filter(
        content_type=ContentType.objects.get_for_model(type(obj)), object_id=obj.pk
    ).exists()


def owners(obj):
    """The tenants a row belongs to, directly or through its parent.

    ``None`` stands for "no tenant"; an empty set for a row with no path to one.
    """
    label = _label(obj)
    found = set()
    if label in STAMPED_MODELS or any(
        field.name == "tenant" for field in obj._meta.concrete_fields
    ):
        found.add(obj.tenant_id)
    if label in ("ipam.ipaddress", "dcim.macaddress"):
        target = obj.assigned_object
        if target is not None:
            found |= owners(target)
    elif label == "dcim.cable":
        for termination in obj.terminations.all():
            found |= owners(termination)
    elif label == "dcim.cabletermination":
        found |= {obj.cable.tenant_id}
        if obj._device_id:
            found.add(obj._device.tenant_id)
    elif label == "dcim.virtualchassis":
        found |= set(obj.members.values_list("tenant_id", flat=True))
    else:
        for name in ("device", "_device", "virtual_machine"):
            parent_id = getattr(obj, f"{name}_id", None)
            if parent_id:
                found.add(getattr(obj, name).tenant_id)
                break
    return found


def _row_refusal(scope, obj, *, shared, require_proof):
    """Why this one row may not be removed or blanked, or an empty string."""
    tenants = owners(obj)
    if tenants - {None, scope.tenant_id}:
        return HELD_TEXT
    if shared and tenants != {scope.tenant_id}:
        return HELD_TEXT
    if require_proof:
        if adopted(obj):
            return _("this sync adopted the row and did not create it")
        if shared and not proven(scope.sync, obj):
            return _("nothing proves this sync created the row")
    return ""


def _cascade(obj):
    """``(row, removed)`` for everything else the delete would remove or blank."""
    from django.db.models.deletion import Collector

    collector = Collector(using=obj._state.db or DEFAULT_DB_ALIAS)
    collector.collect([obj])
    for instances in collector.data.values():
        for instance in instances:
            if not (type(instance) is type(obj) and instance.pk == obj.pk):
                yield instance, True
    for queryset in collector.fast_deletes:
        for instance in queryset:
            yield instance, True
    for batches in collector.field_updates.values():
        for batch in batches:
            for instance in batch:
                yield instance, False


def _walk(obj, seen):
    """``_cascade`` for a row whose collection is refused."""
    from django.db.models.deletion import CASCADE
    from django.db.models.deletion import DO_NOTHING
    from django.db.models.deletion import get_candidate_relations_to_delete
    from django.db.models.deletion import PROTECT
    from django.db.models.deletion import RESTRICT

    using = obj._state.db or DEFAULT_DB_ALIAS
    found = []
    for relation in get_candidate_relations_to_delete(type(obj)._meta):
        on_delete = relation.field.remote_field.on_delete
        if on_delete in (DO_NOTHING, PROTECT):
            continue
        rows = relation.related_model._base_manager.using(using).filter(
            **{relation.field.name: obj}
        )
        found += [(row, on_delete in (CASCADE, RESTRICT)) for row in rows]
    for field in obj._meta.private_fields:
        if hasattr(field, "bulk_related_objects"):
            found += [(row, True) for row in field.bulk_related_objects([obj], using)]
    for row, removed in found:
        key = (_label(row), row.pk)
        if key in seen:
            continue
        seen.add(key)
        yield row, removed
        if removed:
            yield from _walk(row, seen)


def _vmware_made(run, sync, model):
    """``vmware_made_pks`` for this sync, read once per run and model."""
    if model not in run.vmware_pks:
        run.vmware_pks[model] = vmware_made_pks([sync], model)
    return run.vmware_pks[model]


def delete_refusal(sync, obj, *, require_proof=True, run=None):
    """Why the sync may not delete ``obj``, or an empty string.

    ``require_proof`` is False only for the operator's prunes of rows that predate the
    sync, which have their own stated rule.
    """
    scope = scope_for(sync)
    if scope is None:
        return ""
    if run is None:
        active_scope = current()
        same = active_scope is not None and active_scope.sync.pk == sync.pk
        run = active_scope if same else scope
    shared = scope.shared(fresh=True)
    label = _label(obj)
    if shared and (label in DELETE_REFUSED_WHEN_SHARED or unscoped_when_shared(label)):
        return _("not deleted while more than one tenant owns a source")
    reason = _row_refusal(scope, obj, shared=shared, require_proof=require_proof)
    if reason:
        return reason
    from django.db.models.deletion import ProtectedError
    from django.db.models.deletion import RestrictedError

    try:
        related = list(_cascade(obj))
    except (ProtectedError, RestrictedError):
        # A caller may release what protects the row and delete it anyway, so the
        # cascade is still read, relation by relation.
        related = list(_walk(obj, set()))
    for row, removed in related:
        tenants = owners(row)
        if tenants - {None, scope.tenant_id}:
            return HELD_TEXT
        if not removed or not carries_tenant(row):
            continue
        # While one tenant owns every source, a row the VMware step marked as its
        # own is the sync's, as it was before tenancy.
        if row.tenant_id is None and (
            shared
            or not (proven(sync, row) or row.pk in _vmware_made(run, sync, type(row)))
        ):
            if require_proof:
                return _("the delete would remove a row this sync did not create")
        if require_proof and adopted(row):
            return _("the delete would remove a row this sync adopted")
    return ""


def guard_delete(sync, obj, *, require_proof=True, run=None):
    """Raise the skip when the sync may not delete ``obj``."""
    reason = delete_refusal(sync, obj, require_proof=require_proof, run=run)
    if not reason:
        return
    model_string = _label(obj)
    raise ForwardDependencySkipError(
        f"Skipping delete for `{model_string}`: {reason}.",
        model_string=model_string,
        dependency=model_string,
        reason=HELD_REASON,
        netbox_pk=obj.pk,
    )


# Rows that exist only as part of another row, and the field naming it. The delete
# of that row takes them with it, so a merge judges them with it and not alone.
OWNED_CHILDREN = {
    "extras.journalentry": "assigned_object",
    "ipam.fhrpgroupassignment": "interface",
    "tenancy.contactassignment": "object",
}


def _deleted_parents(obj, deleting):
    """The rows in ``deleting`` whose delete removes ``obj`` with them."""
    from django.db.models.deletion import CASCADE

    found = []
    for field in obj._meta.concrete_fields:
        if not field.is_relation or field.remote_field.on_delete is not CASCADE:
            continue
        key = (field.related_model._meta.label_lower, getattr(obj, field.attname))
        if key in deleting:
            found.append(getattr(obj, field.name))
    for field in obj._meta.private_fields:
        # A generic foreign key cascades only where the target declares the
        # reverse relation; OWNED_CHILDREN names those this package relies on.
        target_type = getattr(field, "ct_field", None)
        if target_type is None:
            continue
        content_type = getattr(obj, target_type)
        if content_type is None:
            continue
        target = content_type.model_class()
        pk = getattr(obj, field.fk_field)
        if target is None or (target._meta.label_lower, pk) not in deleting:
            continue
        if OWNED_CHILDREN.get(_label(obj)) == field.name or any(
            getattr(reverse, "related_model", None) is type(obj)
            for reverse in target._meta.private_fields
        ):
            found.append(getattr(obj, field.name))
    return [parent for parent in found if parent is not None]


def merge_delete_guard(sync_id):
    """A check of each replayed delete against main, or None when nothing can cross.

    The branch was judged when it was staged; another tenant may have attached a
    row in main since. ``guard(model, pk, deleting)`` returns the refusal, or
    None; ``deleting`` holds the ``(model label, pk)`` of every delete in the merge.
    """
    from ..models import ForwardSync

    sync = ForwardSync.objects.select_related("source").filter(pk=sync_id).first()
    scope = scope_for(sync)
    if scope is None:
        return None
    if not scope.shared(fresh=True) and not foreign_rows_exist(scope.tenant_id):
        return None

    def refusal(obj):
        try:
            guard_delete(sync, obj, require_proof=False, run=scope)
        except ForwardDependencySkipError as exc:
            return exc
        return None

    judged = {}

    def stays(obj, deleting, seen):
        """Whether ``obj`` is still there after the merge's deletes."""
        key = (_label(obj), obj.pk)
        if key not in judged:
            parents = [
                parent
                for parent in _deleted_parents(obj, deleting)
                if (_label(parent), parent.pk) not in seen
            ]
            if parents:
                judged[key] = all(
                    stays(parent, deleting, seen | {key}) for parent in parents
                )
            else:
                judged[key] = refusal(obj) is not None
        return judged[key]

    def guard(model, pk, deleting=frozenset()):
        obj = model.objects.using(DEFAULT_DB_ALIAS).filter(pk=pk).first()
        if obj is None:
            return None
        if _deleted_parents(obj, deleting):
            # Goes with a parent, or is held with all of them.
            return held(model, obj=obj) if stays(obj, deleting, frozenset()) else None
        return refusal(obj)

    return guard


def _device_tenants(device_ids):
    from dcim.models import Device

    return set(
        Device.objects.filter(pk__in=device_ids or ()).values_list(
            "tenant_id", flat=True
        )
    )


def devices_held(sync, device_ids):
    """Whether a row hanging off these devices is out of the sync's reach."""
    scope = scope_for(sync)
    if scope is None:
        return False
    tenants = _device_tenants(device_ids)
    if tenants - {None, scope.tenant_id}:
        return True
    return scope.shared(fresh=True) and tenants != {scope.tenant_id}


def release_held(device, row, device_ids):
    """Whether releasing ``row`` so ``device`` can be deleted would cross tenants."""
    tenants = owners(row) | _device_tenants(device_ids)
    if tenants - {None, device.tenant_id}:
        return True
    return shared_estate() and (
        device.tenant_id is None or tenants != {device.tenant_id}
    )


def may_show(blockers):
    """Whether a refusal may quote these rows to the running sync's user."""
    scope = current()
    if scope is None:
        return True
    shared = scope.shared()
    for row in blockers or ():
        tenants = owners(row)
        if tenants - {None, scope.tenant_id}:
            return False
        if shared and tenants != {scope.tenant_id}:
            return False
    return True


def held_from_current(obj):
    """Whether the running sync's tenant may not touch ``obj`` at all."""
    scope = current()
    if scope is None:
        return False
    tenants = owners(obj)
    if tenants - {None, scope.tenant_id}:
        return True
    return scope.shared(fresh=True) and tenants != {scope.tenant_id}


def shared_estate():
    """Whether more than one tenant owns a source, for a path with no sync."""
    return len(owning_tenant_ids()) > 1


def any_adopted(model_string):
    """Whether any sync has adopted a row of this model."""
    from django.contrib.contenttypes.models import ContentType

    from ..models import ForwardAdoptedRow

    return ForwardAdoptedRow.objects.filter(
        content_type=ContentType.objects.get_for_model(model_for_string(model_string))
    ).exists()


def ingestion_tenant_id(**ingestion_filter):
    from ..models import ForwardIngestion

    return (
        ForwardIngestion.objects.filter(**ingestion_filter)
        .values_list("sync__source__tenant_id", flat=True)
        .first()
    )


def drop_foreign_mac_deletes(cursor, delta_table, tenant_id):
    """Take another tenant's MAC addresses out of a raw delete's delta table."""
    from django.contrib.contenttypes.models import ContentType

    if tenant_id is None:
        return
    content_type_id = ContentType.objects.get_by_natural_key("dcim", "interface").pk
    vm_content_type_id = ContentType.objects.get_by_natural_key(
        "virtualization", "vminterface"
    ).pk
    mac = f"d.{'object_id' if 'merge' in delta_table else 'target_id'}"
    # While a second tenant owns a source only a MAC on one of this tenant's own
    # interfaces may go; with one owner, only another tenant's is kept.
    owned = "IS NOT DISTINCT FROM %s" if shared_estate() else "IS NULL OR {0} = %s"
    matches = []
    parameters = []
    for type_id, interface, parent, key in (
        (content_type_id, "dcim_interface", "dcim_device", "device_id"),
        (
            vm_content_type_id,
            "virtualization_vminterface",
            "virtualization_virtualmachine",
            "virtual_machine_id",
        ),
    ):
        condition = f"p.tenant_id {owned.format('p.tenant_id')}"
        matches.append(
            f"""EXISTS (SELECT 1 FROM dcim_macaddress m
                JOIN {interface} i ON i.id = m.assigned_object_id
                JOIN {parent} p ON p.id = i.{key}
                WHERE m.id = {mac} AND m.assigned_object_type_id = %s
                  AND ({condition}))"""
        )  # noqa: S608 - literals of this package
        parameters += [type_id, tenant_id]
    keep = " OR ".join(matches)
    if not shared_estate():
        # A MAC on no interface is the sync's to remove while it is alone.
        keep += f""" OR EXISTS (SELECT 1 FROM dcim_macaddress m
            WHERE m.id = {mac} AND m.assigned_object_id IS NULL)"""
    cursor.execute(
        f"DELETE FROM {delta_table} d WHERE d.operation = 'D' AND NOT ({keep})",  # noqa: S608
        parameters,
    )
