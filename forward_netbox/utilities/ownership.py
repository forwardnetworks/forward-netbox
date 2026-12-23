import time
from collections import Counter
from collections import defaultdict
from contextlib import contextmanager

from django.contrib.contenttypes.models import ContentType
from django.db import connection
from django.db import IntegrityError
from django.db import transaction
from django.db.models import F
from django.db.models import Q
from django.db.models.deletion import ProtectedError
from django.utils import timezone
from rq.timeouts import JobTimeoutException
from utilities.exceptions import AbortRequest

from . import tenant_scope
from ..choices import FORWARD_VMWARE_TAG_SLUG as VMWARE_TAG_SLUG
from .tag_contracts import candidate_managed_tag_slugs
from .tag_contracts import validate_scope_tag_names
from .tenancy import owning_tenant_ids
from .tenancy import scope_tag_name


OWNERSHIP_ADVISORY_LOCK_ID = 0x4657444F574E
DEVICE_IDENTITY_CANDIDATES_KEY = "device_identity_candidates"

# Every claim type materialized under the STATUS_TAGS domain.
#
# This was spelled inline as a literal pair, which is why adding a third status
# tag is a change to this module at all: a claim type absent from the list is
# never materialized, so its claims accumulate correctly and its tag is simply
# never applied to anything - a failure with no error and no symptom except the
# tag being empty. One name, used everywhere the set is needed.
#
# Plain strings rather than the `ClaimType` members: this is module scope, and
# importing models here would make `utilities.ownership` unimportable before the
# app registry is ready. The values are pinned to the enum by a test.
STATUS_CLAIM_TYPES = ("backfilled", "out_of_scope", "uncovered")

# The status tags that assert a device is NOT covered, as opposed to
# `backfilled`, which asserts a device IS in scope but was not freshly
# collected. Only the negative ones are cross-sync claims: see
# `_desired_tag_device_ids` for why they subtract every positive scope claim,
# and `finalize_device_tag_domain` for why they need a second materialization
# pass once both domains are ready.
_NEGATIVE_STATUS_CLAIM_TYPES = ("out_of_scope", "uncovered")


class OwnershipConflictError(RuntimeError):
    """Raised after durable claims expose incompatible desired relationships."""


# Eight call sites raise this bare, and `safe_operation_failure` strips the
# message before it reaches the job record - so a customer's failed scope
# reconciliation read `Forward scope reconciliation failed
# (OwnershipConflictError).` and nothing else, with eight possible causes.
#
# The messages cannot be persisted: they embed source device keys, which are
# device names. Matching against an allowlist keeps the cause identifiable while
# persisting only slugs this module defines - the same approach the merge and
# sync recorders use for non-field validation rules.
# Defined in diagnostics, which is where every failure path formats through.
# Re-exported here so existing importers keep working.
from .diagnostics import ownership_conflict_reason  # noqa: E402,F401


def _object_pk(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return value


# How long an operator-initiated delete waits for the ownership lock before it
# stops and says who holds it. A delete that waited behind another session's
# idle-in-transaction connection sat for over seventeen minutes with nothing on
# screen; the wait was real, but silent and unbounded.
OWNERSHIP_LOCK_OPERATOR_WAIT_SECONDS = 120
OWNERSHIP_LOCK_POLL_SECONDS = 0.5


class OwnershipLockTimeout(AbortRequest):
    """The ownership lock stayed held; the message names the holding session.

    An `AbortRequest`, so NetBox's delete views show the message on the page
    rather than a server error.
    """


def _try_acquire_ownership_lock(cursor):
    cursor.execute(
        "SELECT pg_try_advisory_xact_lock(%s)",
        [OWNERSHIP_ADVISORY_LOCK_ID],
    )
    return bool(cursor.fetchone()[0])


def _format_duration(seconds):
    seconds = max(int(seconds or 0), 0)
    if seconds >= 3600:
        return f"{seconds // 3600}h {seconds % 3600 // 60}m"
    if seconds >= 60:
        return f"{seconds // 60}m {seconds % 60}s"
    return f"{seconds}s"


def ownership_lock_holder_summary(cursor=None):
    """Who holds the ownership lock, as a sentence with no query text.

    Database session id, state and how long its transaction has been open -
    enough for an operator to see an idle-in-transaction session that will
    never release it. Never raises: this runs while building an error message.
    """
    try:
        owns_cursor = cursor is None
        cursor = cursor or connection.cursor()
        try:
            cursor.execute(
                "SELECT a.pid, a.state, "
                "EXTRACT(EPOCH FROM (now() - a.xact_start)), "
                "EXTRACT(EPOCH FROM (now() - a.state_change)) "
                "FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid "
                "WHERE l.locktype = 'advisory' AND l.granted "
                "AND l.classid = %s AND l.objid = %s AND l.objsubid = 1 "
                "AND a.pid <> pg_backend_pid() ORDER BY a.xact_start LIMIT 1",
                [
                    OWNERSHIP_ADVISORY_LOCK_ID >> 32,
                    OWNERSHIP_ADVISORY_LOCK_ID & 0xFFFFFFFF,
                ],
            )
            row = cursor.fetchone()
        finally:
            if owns_cursor:
                cursor.close()
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001 - a diagnostic must never mask the failure
        return "the holder could not be identified"
    if not row:
        return "the holder could not be identified"
    pid, state, xact_age, state_age = row
    return (
        f"held by database session {pid} ({state or 'unknown state'}, "
        f"transaction open {_format_duration(xact_age)}, "
        f"in that state {_format_duration(state_age)})"
    )


@contextmanager
def ownership_write_lock(*, max_wait_seconds=None):
    """Serialize global claim materialization across sources and workers.

    ``max_wait_seconds=None`` waits as long as it takes, which is right for the
    sync itself. An operator-initiated action passes a limit: past it the lock
    is reported as held, with the holding session, instead of hanging.
    """
    with transaction.atomic():
        with connection.cursor() as cursor:
            if max_wait_seconds is None:
                cursor.execute(
                    "SELECT pg_advisory_xact_lock(%s)",
                    [OWNERSHIP_ADVISORY_LOCK_ID],
                )
            else:
                deadline = time.monotonic() + max_wait_seconds
                while not _try_acquire_ownership_lock(cursor):
                    if time.monotonic() >= deadline:
                        raise OwnershipLockTimeout(
                            "Another operation is holding the ownership lock "
                            f"({ownership_lock_holder_summary(cursor)}). "
                            f"Waited {_format_duration(max_wait_seconds)}; "
                            "nothing was changed. Retry once that session "
                            "finishes."
                        )
                    time.sleep(OWNERSHIP_LOCK_POLL_SECONDS)
        yield


def latest_baseline_generation(sync):
    ingestion = sync.latest_baseline_ingestion()
    if ingestion is None:
        return None
    return {
        "generation": ingestion.pk,
        "snapshot_id": str(ingestion.snapshot_id or "").strip(),
    }


def record_device_identity_candidates(ingestion, candidates):
    """Persist staged source-key to Device-PK evidence on the ingestion."""
    normalized = {
        (str(source_key or "").strip(), _object_pk(device_id))
        for source_key, device_id in candidates
        if str(source_key or "").strip() and device_id not in (None, "")
    }
    if not normalized:
        return 0
    with transaction.atomic():
        locked = ingestion.__class__.objects.select_for_update().get(pk=ingestion.pk)
        snapshot_info = dict(locked.snapshot_info or {})
        existing = {
            (
                str(item.get("source_device_key") or "").strip(),
                _object_pk(item.get("device_id")),
            )
            for item in snapshot_info.get(DEVICE_IDENTITY_CANDIDATES_KEY, [])
            if isinstance(item, dict)
        }
        existing.update(normalized)
        snapshot_info[DEVICE_IDENTITY_CANDIDATES_KEY] = [
            {"source_device_key": source_key, "device_id": device_id}
            for source_key, device_id in sorted(existing, key=lambda item: item[0])
        ]
        locked.snapshot_info = snapshot_info
        locked.save(update_fields=["snapshot_info"])
    ingestion.snapshot_info = snapshot_info
    return len(normalized)


def finalize_device_identities_locked(ingestion):
    """Materialize staged identities while the ownership transaction is locked."""
    from dcim.models import Device

    from ..models import ForwardDeviceIdentity

    candidates = (ingestion.snapshot_info or {}).get(DEVICE_IDENTITY_CANDIDATES_KEY, [])
    by_key = defaultdict(set)
    for item in candidates:
        if not isinstance(item, dict):
            continue
        source_key = str(item.get("source_device_key") or "").strip()
        device_id = _object_pk(item.get("device_id"))
        if source_key and device_id not in (None, ""):
            by_key[source_key].add(device_id)
    ambiguous = sorted(
        key for key, device_ids in by_key.items() if len(device_ids) != 1
    )
    if ambiguous:
        raise OwnershipConflictError(
            "Forward device identity is ambiguous for source key(s): "
            + ", ".join(ambiguous[:10])
        )

    desired = {key: next(iter(device_ids)) for key, device_ids in by_key.items()}
    devices = Device.objects.in_bulk(desired.values())
    missing = sorted(
        key for key, device_id in desired.items() if device_id not in devices
    )
    mismatched = sorted(
        key
        for key, device_id in desired.items()
        if device_id in devices and str(devices[device_id].name or "") != key
    )
    if missing or mismatched:
        raise OwnershipConflictError(
            "Forward device identity evidence does not match merged NetBox rows: "
            + ", ".join((missing + mismatched)[:10])
        )

    for source_key, device_id in desired.items():
        current = ForwardDeviceIdentity.objects.filter(
            sync=ingestion.sync,
            source_device_key=source_key,
        ).first()
        if current is not None and current.device_id != device_id:
            if Device.objects.filter(pk=current.device_id).exists():
                raise OwnershipConflictError(
                    f"Forward source key `{source_key}` maps to multiple live NetBox devices."
                )
            current.delete()
        device_identity = (
            ForwardDeviceIdentity.objects.filter(
                sync=ingestion.sync,
                device_id=device_id,
            )
            .exclude(source_device_key=source_key)
            .first()
        )
        if device_identity is not None:
            raise OwnershipConflictError(
                f"NetBox device {device_id} is already mapped to Forward source key "
                f"`{device_identity.source_device_key}`."
            )
        ForwardDeviceIdentity.objects.update_or_create(
            sync=ingestion.sync,
            source_device_key=source_key,
            defaults={
                "device_id": device_id,
                "ingestion_id": ingestion.pk,
                "snapshot_id": str(ingestion.snapshot_id or "").strip(),
            },
        )
    return len(desired)


def resolve_device_identities(
    sync,
    source_device_keys,
    *,
    generation,
    snapshot_id,
    live_source_keys=None,
):
    """Resolve exact device PKs and persist globally unique pre-identity rows.

    Returns ``(identities, missing, ambiguous, ambiguous_device_ids)``. The
    fourth value maps each ambiguous name to the device PKs that tie for it,
    which callers need in order to hold those devices rather than act on a
    guess - see `reconcile_source_device_tag_claims`.

    ``live_source_keys``, when provided, is the FULL set of device names the
    current Forward result reports - not merely the names in this mutation.
    It exists to break a permanent hold: a device whose Forward name changed
    keeps its old identity row (departed source keys are never pruned), so
    under the new name every candidate reads as bound to a different key and
    the device is held on every run, forever, with no operator remedy. With
    the live set in hand, a binding whose key Forward no longer reports at all
    is evidence of a RENAME rather than of another live device, and the stale
    binding is retired so the new name can bind. ``None`` means the caller
    cannot vouch for the full set, and every binding stays blocking - holding
    is the safe reading when the evidence is incomplete.
    """
    from dcim.models import Device

    from ..models import ForwardDeviceIdentity

    keys = {str(value or "").strip() for value in source_device_keys}
    keys.discard("")
    in_tenant = tenant_scope.visible(tenant_scope.scope_for(sync), Device.objects.all())
    identities = {
        item.source_device_key: item.device_id
        for item in ForwardDeviceIdentity.objects.filter(
            sync=sync,
            source_device_key__in=keys,
            device_id__in=in_tenant.values("pk"),
        )
    }
    unresolved = keys - set(identities)
    candidates = defaultdict(list)
    for device_id, name in in_tenant.filter(name__in=unresolved).values_list(
        "pk", "name"
    ):
        candidates[str(name)].append(device_id)
    # A candidate this sync already maps to a DIFFERENT source key is that other
    # Forward device, whatever it is named. Excluding it is not a tie-break: the
    # `(sync, device)` uniqueness constraint means binding this name to it could
    # never have succeeded anyway - the attempt raised. Two devices sharing a
    # name where one is already spoken for is the common shape, because NetBox
    # scopes device-name uniqueness to the site, so a device that moves site or
    # is re-created alongside its predecessor leaves exactly this pair.
    #
    # A binding blocks only while its key is plausibly LIVE. Judged against the
    # mutation's own keys alone - which is all this did before - a rename is
    # indistinguishable from another live device, which is how a renamed device
    # came to be held permanently.
    tied_ids = {device_id for values in candidates.values() for device_id in values}
    claimed_elsewhere = set()
    stale_binding_by_device = {}
    for device_id, bound_key in ForwardDeviceIdentity.objects.filter(
        sync=sync, device_id__in=tied_ids
    ).values_list("device_id", "source_device_key"):
        if bound_key in keys:
            continue
        if live_source_keys is not None and bound_key not in live_source_keys:
            # Forward no longer reports this key anywhere in the current
            # result: the binding outlived its name. Eligible for retirement
            # if its device becomes the single adoptable candidate below.
            stale_binding_by_device[device_id] = bound_key
            continue
        claimed_elsewhere.add(device_id)
    free = {
        key: [device_id for device_id in values if device_id not in claimed_elsewhere]
        for key, values in candidates.items()
    }
    # `missing` means NetBox has no device of this name AT ALL. A name that has
    # rows but no bindable one is NOT missing, and the distinction decides
    # whether claims survive: missing names are simply skipped, while a name
    # with rows is held, so its devices keep the tags they have.
    #
    # The case that forces the distinction is a device whose Forward name
    # changed. Its old identity row still points at the NetBox device (departed
    # source keys are never pruned), so under the new key every candidate is
    # excluded here. Calling that "missing" would drop the name from
    # `desired_ids`, and the release below would then strip the device's Forward
    # tags silently, every run. Holding leaves them exactly as they are.
    # "Ambiguous" now covers both ways a name can have rows yet no single
    # bindable one: several free candidates, or none because they are all bound
    # elsewhere. Callers treat them identically - hold, do not guess.
    ambiguous = sorted(key for key, values in free.items() if len(values) != 1)
    ambiguous_device_ids = {key: set(candidates[key]) for key in ambiguous}
    missing = sorted(key for key in unresolved if key not in candidates)
    adoptable = {key: values[0] for key, values in free.items() if len(values) == 1}
    if adoptable:
        with ownership_write_lock():
            for source_key, device_id in adoptable.items():
                # A rename retires its predecessor row here, and ONLY here: the
                # `(sync, device)` uniqueness constraint would otherwise refuse
                # the new binding outright. This is the single narrow place a
                # departed source key is pruned - when its device is about to be
                # re-bound under the name Forward now reports, on the evidence
                # of the full live result. Departed keys whose devices are not
                # being re-bound stay exactly as they were.
                stale_key = stale_binding_by_device.get(device_id)
                if stale_key is not None:
                    ForwardDeviceIdentity.objects.filter(
                        sync=sync,
                        source_device_key=stale_key,
                        device_id=device_id,
                    ).delete()
                ForwardDeviceIdentity.objects.update_or_create(
                    sync=sync,
                    source_device_key=source_key,
                    defaults={
                        "device_id": device_id,
                        "ingestion_id": int(generation),
                        "snapshot_id": str(snapshot_id or "").strip(),
                    },
                )
        identities.update(adoptable)
    return identities, missing, ambiguous, ambiguous_device_ids


def device_name_ambiguity_report(sync):
    """Name the NetBox devices behind a held ambiguous name (read-only).

    `reconcile_source_device_tag_claims` reports only a COUNT, because it writes
    into a persisted job record and device names are customer data. This runs on
    an operator's own console against their own NetBox, which is the one place
    the names may be shown - a count with no way to locate what it refers to is
    not actionable.
    """
    from collections import Counter

    from dcim.models import Device

    from ..models import ForwardDeviceIdentity

    duplicated = [
        name
        for name, count in Counter(
            name
            for name in Device.objects.values_list("name", flat=True)
            if (name or "").strip()
        ).items()
        if count > 1
    ]
    rows = Device.objects.filter(name__in=duplicated).select_related("site")
    bound = dict(
        ForwardDeviceIdentity.objects.filter(
            sync=sync,
            device_id__in=[device.pk for device in rows],
        ).values_list("device_id", "source_device_key")
    )
    by_name = {}
    for device in rows:
        by_name.setdefault(str(device.name), []).append(
            {
                "device_id": device.pk,
                "site": getattr(device.site, "name", ""),
                "status": device.status,
                # A device already bound to a different Forward source key is
                # excluded from resolution, so a pair where exactly one is bound
                # is not ambiguous at all - it resolves to the free row.
                "bound_to_source_key": bound.get(device.pk, ""),
            }
        )
    ambiguous = {
        name: entries
        for name, entries in by_name.items()
        if len([e for e in entries if not e["bound_to_source_key"]]) > 1
    }
    return {
        "sync": sync.name,
        "duplicated_names": len(by_name),
        "ambiguous_names": sorted(ambiguous),
        "resolved_by_existing_binding": sorted(set(by_name) - set(ambiguous)),
        "devices": ambiguous,
    }


def _generation_values(sync, generation=None, snapshot_id=None):
    if generation is None:
        latest = latest_baseline_generation(sync)
        if latest is None:
            raise RuntimeError(
                "Ownership reconciliation requires a baseline ingestion."
            )
        generation = latest["generation"]
        snapshot_id = snapshot_id or latest["snapshot_id"]
    return int(generation), str(snapshot_id or "").strip()


def _domain_for_claim_type(claim_type):
    from ..models import ForwardOwnershipReconciliation

    if claim_type == "scope":
        return ForwardOwnershipReconciliation.Domain.SCOPE_TAGS
    return ForwardOwnershipReconciliation.Domain.STATUS_TAGS


def _mark_reconciled(sync, domain, generation, snapshot_id):
    from ..models import ForwardOwnershipReconciliation

    ForwardOwnershipReconciliation.objects.update_or_create(
        sync=sync,
        domain=domain,
        defaults={
            "ingestion_id": generation,
            "snapshot_id": snapshot_id,
            "status": ForwardOwnershipReconciliation.Status.COMPLETED,
            "error_type": "",
            "started_at": timezone.now(),
            "completed_at": timezone.now(),
        },
    )


def _mark_reconciliation_pending(sync, domain, generation, snapshot_id):
    from ..models import ForwardOwnershipReconciliation

    ForwardOwnershipReconciliation.objects.update_or_create(
        sync=sync,
        domain=domain,
        defaults={
            "ingestion_id": generation,
            "snapshot_id": snapshot_id,
            "status": ForwardOwnershipReconciliation.Status.PENDING,
            "error_type": "",
            "started_at": timezone.now(),
            "completed_at": None,
        },
    )


def required_ownership_domains(sync):
    """Return domains this sync must reconcile after its latest ingestion."""
    from ..models import ForwardDeviceTagClaim
    from ..models import ForwardOwnershipReconciliation
    from ..models import ForwardVirtualParentClaim

    required = []
    source_parameters = getattr(sync.source, "parameters", None) or {}
    if (
        source_parameters.get("apply_device_scope_tags")
        or ForwardDeviceTagClaim.objects.filter(sync=sync, claim_type="scope").exists()
        or ForwardOwnershipReconciliation.objects.filter(
            sync=sync,
            domain=ForwardOwnershipReconciliation.Domain.SCOPE_TAGS,
        ).exists()
    ):
        required.append(ForwardOwnershipReconciliation.Domain.SCOPE_TAGS)
    # Backfilled/out-of-scope ownership is part of every completed ingestion,
    # so stale status labels never depend on a retired opt-in control.
    required.append(ForwardOwnershipReconciliation.Domain.STATUS_TAGS)
    if (
        (sync.parameters or {}).get("auto_link_vsys_parents") is not False
        or ForwardVirtualParentClaim.objects.filter(sync=sync).exists()
        or ForwardOwnershipReconciliation.objects.filter(
            sync=sync,
            domain=ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS,
        ).exists()
    ):
        required.append(ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS)
    return required


def ownership_generation_complete(sync, generation):
    """Return whether every required ownership domain completed this generation."""
    from ..models import ForwardOwnershipReconciliation

    required = set(required_ownership_domains(sync))
    if not required:
        return True
    completed = set(
        ForwardOwnershipReconciliation.objects.filter(
            sync=sync,
            domain__in=required,
            ingestion_id=int(generation),
            status=ForwardOwnershipReconciliation.Status.COMPLETED,
        ).values_list("domain", flat=True)
    )
    return completed == required


def mark_ownership_pending(sync, generation, snapshot_id, *, domains=None):
    """Persist required post-merge work before any queue operation."""
    generation = int(generation)
    domains = list(domains or required_ownership_domains(sync))
    with ownership_write_lock():
        _mark_ownership_pending_locked(sync, generation, snapshot_id, domains)
    return domains


def _mark_ownership_pending_locked(sync, generation, snapshot_id, domains):
    """Write pending rows while the caller holds ``ownership_write_lock``."""
    from ..models import ForwardOwnershipReconciliation

    for domain in domains:
        current = ForwardOwnershipReconciliation.objects.filter(
            sync=sync,
            domain=domain,
        ).first()
        if current is not None and current.generation > generation:
            continue
        if (
            current is not None
            and current.generation == generation
            and current.status == ForwardOwnershipReconciliation.Status.COMPLETED
        ):
            continue
        ForwardOwnershipReconciliation.objects.update_or_create(
            sync=sync,
            domain=domain,
            defaults={
                "ingestion_id": generation,
                "snapshot_id": str(snapshot_id or "").strip(),
                "status": ForwardOwnershipReconciliation.Status.PENDING,
                "error_type": "",
                "started_at": timezone.now(),
                "completed_at": None,
            },
        )


def mark_ownership_failed(sync, generation, domains, exc):
    """Retain aggregate failure evidence without persisting customer data."""
    from ..models import ForwardOwnershipReconciliation

    generation = int(generation or 0)
    if not generation:
        return
    with ownership_write_lock():
        ForwardOwnershipReconciliation.objects.filter(
            sync=sync,
            domain__in=list(domains),
            ingestion_id=generation,
        ).update(
            status=ForwardOwnershipReconciliation.Status.FAILED,
            error_type=exc.__class__.__name__[:100],
            completed_at=timezone.now(),
        )


def _configured_include_tags(source):
    parameters = dict(source.parameters or {})
    include_tags = parameters.get("device_tag_include_tags") or []
    return {
        scope_tag_name(source, value) for value in include_tags if str(value).strip()
    }


def _relevant_sync_ids(domain, *, tag_id=None, excluded_sync_ids=(), tenant_id=None):
    from extras.models import Tag

    from ..models import ForwardDeviceTagClaim
    from ..models import ForwardIngestion
    from ..models import ForwardOwnershipReconciliation
    from ..models import ForwardSync
    from ..models import ForwardVirtualParentClaim

    excluded_sync_ids = set(excluded_sync_ids)
    baseline_sync_ids = set(
        ForwardIngestion.objects.filter(baseline_ready=True)
        .exclude(snapshot_id="")
        .values_list("sync_id", flat=True)
    )
    scoped_tag = Tag.objects.filter(pk=tag_id).first() if tag_id is not None else None
    configured = set()
    for sync in ForwardSync.objects.select_related("source").only(
        "pk", "parameters", "source__parameters"
    ):
        if sync.pk in excluded_sync_ids:
            continue
        if domain == ForwardOwnershipReconciliation.Domain.SCOPE_TAGS:
            source_parameters = sync.source.parameters or {}
            if source_parameters.get("apply_device_scope_tags"):
                configured_names = _configured_include_tags(sync.source)
                configured_slugs = set()
                for name in configured_names:
                    configured_slugs |= candidate_managed_tag_slugs(name)
                if tag_id is None or (
                    scoped_tag is not None
                    and (
                        scoped_tag.name in configured_names
                        or scoped_tag.slug in configured_slugs
                    )
                ):
                    configured.add(sync.pk)
        elif domain == ForwardOwnershipReconciliation.Domain.STATUS_TAGS:
            configured.add(sync.pk)
        elif (sync.parameters or {}).get("auto_link_vsys_parents") is not False:
            configured.add(sync.pk)

    # A configured sync does not participate in global ownership until it has
    # produced a durable baseline. Claims and reconciliation history below keep
    # previously participating syncs relevant while their state is converging.
    configured &= baseline_sync_ids

    if domain == ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS:
        claim_sync_ids = set(
            ForwardVirtualParentClaim.objects.values_list("sync_id", flat=True)
        )
    else:
        if domain == ForwardOwnershipReconciliation.Domain.SCOPE_TAGS:
            claims = ForwardDeviceTagClaim.objects.filter(claim_type="scope")
        else:
            claims = ForwardDeviceTagClaim.objects.exclude(claim_type="scope")
        if tag_id is not None:
            claims = claims.filter(tag_id=tag_id)
        claim_sync_ids = set(claims.values_list("sync_id", flat=True))
    reconciled_sync_ids = set(
        ForwardOwnershipReconciliation.objects.filter(domain=domain).values_list(
            "sync_id", flat=True
        )
    )
    relevant = (configured | claim_sync_ids | reconciled_sync_ids) - excluded_sync_ids
    if tenant_id is not None:
        relevant &= set(
            ForwardSync.objects.filter(source__tenant_id=tenant_id).values_list(
                "pk", flat=True
            )
        )
    return relevant


def _domain_is_current(
    domain,
    *,
    tag_id=None,
    excluded_sync_ids=(),
    candidate_sync_id=None,
    candidate_generation=None,
    tenant_id=None,
):
    from ..models import ForwardOwnershipReconciliation
    from ..models import ForwardSync

    relevant_ids = _relevant_sync_ids(
        domain,
        tag_id=tag_id,
        excluded_sync_ids=excluded_sync_ids,
        tenant_id=tenant_id,
    )
    if not relevant_ids:
        return False
    reconciled = {
        sync_id: (generation, status)
        for sync_id, generation, status in (
            ForwardOwnershipReconciliation.objects.filter(
                sync_id__in=relevant_ids,
                domain=domain,
            ).values_list("sync_id", "ingestion_id", "status")
        )
    }
    for sync in ForwardSync.objects.filter(pk__in=relevant_ids):
        latest = latest_baseline_generation(sync)
        if sync.pk == candidate_sync_id:
            if latest is None or latest["generation"] != candidate_generation:
                return False
            continue
        if latest is None or reconciled.get(sync.pk) != (
            latest["generation"],
            ForwardOwnershipReconciliation.Status.COMPLETED,
        ):
            return False
    return True


def _own_tenant(sync):
    """The tenant a sync's completeness is judged in, or None for all syncs.

    Another tenant's syncs say nothing about whether this one is complete.
    """
    return sync.source.tenant_id if tenant_scope.shared_estate() else None


def _domain_is_ready(domain, *, tenant_id=None):
    """Treat an unused domain as current for cross-domain materialization."""
    relevant_ids = _relevant_sync_ids(domain, tenant_id=tenant_id)
    return not relevant_ids or _domain_is_current(domain, tenant_id=tenant_id)


def _ensure_managed_tag(
    tag,
    claim_type,
    *,
    plugin_assignment_ids=(),
):
    from ..models import ForwardManagedDeviceTag
    from ..models import ForwardPreservedDeviceTagAssignment

    managed = ForwardManagedDeviceTag.objects.filter(
        tag=tag,
        claim_type=claim_type,
    ).first()
    if managed is not None:
        return managed
    conflicting = ForwardManagedDeviceTag.objects.filter(tag=tag).first()
    if conflicting is not None:
        raise OwnershipConflictError(
            f"Tag slug `{tag.slug}` is already controlled as "
            f"`{conflicting.claim_type}` and cannot also be `{claim_type}`."
        )
    # A reserved status slug that already exists is ADOPTED, not refused.
    #
    # This used to raise unless `allow_reserved_adoption` was set, and the only
    # caller sets it from `tag_created` - true only when the plugin had just
    # created the tag, which is precisely when there is nothing to adopt. So
    # whenever adoption was actually needed the override could not fire, and the
    # refusal was unconditional.
    #
    # The cost was total and permanent. `forward-backfilled` exists in any
    # deployment that has ever had a collection failure, and if its
    # `ForwardManagedDeviceTag` row is absent - an operator created the tag by
    # hand, it predates the managed-tag registry, or the row was cleaned up
    # while the tag survived - then STATUS_TAGS reconciliation raised on every
    # run, for ever. The ownership domain never completed, so convergence stayed
    # blocked and every drift figure read "Not measured". Nothing the operator
    # could do cleared it short of deleting the tag.
    #
    # Refusing was never protecting anything either: the two statements below
    # already record every pre-existing assignment in
    # `ForwardPreservedDeviceTagAssignment`, which is exactly the machinery for
    # taking over a tag without destroying what an operator put on it, and it is
    # restored when ownership is released.
    preserved_ids = _tag_assignment_device_ids(tag) - set(plugin_assignment_ids)
    managed = ForwardManagedDeviceTag.objects.create(
        tag=tag,
        claim_type=claim_type,
    )
    ForwardPreservedDeviceTagAssignment.objects.bulk_create(
        [
            ForwardPreservedDeviceTagAssignment(device_id=device_id, tag=tag)
            for device_id in preserved_ids
        ],
        ignore_conflicts=True,
        batch_size=2000,
    )
    return managed


def _tag_assignment_device_ids(tag):
    from dcim.models import Device
    from extras.models import TaggedItem

    device_content_type = ContentType.objects.get_for_model(Device)
    return set(
        TaggedItem.objects.filter(
            content_type=device_content_type,
            tag_id=tag.pk,
        ).values_list("object_id", flat=True)
    )


def _desired_tag_device_ids(
    tag_id,
    claim_type,
    *,
    excluded_sync_ids=(),
):
    from ..models import ForwardDeviceTagClaim

    claims = ForwardDeviceTagClaim.objects.filter(
        tag_id=tag_id,
        claim_type=claim_type,
    ).exclude(sync_id__in=excluded_sync_ids)
    desired_ids = set(claims.values_list("device_id", flat=True))
    # Both negative status tags assert an ABSENCE, and an absence is only ever
    # true of one sync's result. A device this sync does not cover may be
    # squarely in another sync's scope, and tagging it there would publish a
    # contradiction: `forward-out-of-scope` and `forward-uncovered` would sit on
    # a device that some other source is actively managing. Subtracting every
    # positive scope claim is what keeps a per-sync observation from reading as
    # a deployment-wide verdict.
    #
    # `uncovered` is here for the same reason `out_of_scope` is, and it is
    # listed explicitly rather than derived, because getting this wrong is
    # silent: the tag simply appears on devices that are fine.
    if claim_type in _NEGATIVE_STATUS_CLAIM_TYPES:
        positively_scoped_ids = set(
            ForwardDeviceTagClaim.objects.filter(claim_type="scope")
            .exclude(sync_id__in=excluded_sync_ids)
            .values_list("device_id", flat=True)
        )
        desired_ids -= positively_scoped_ids
    return desired_ids


def _removable_by_tenant(
    device_ids, domain, *, excluded_sync_ids=(), force_current=False, **evidence
):
    """The devices whose stale ownership their own tenant's syncs may remove.

    Used while a second tenant owns a source: one tenant's evidence says nothing
    about another's devices, and a device with no tenant is left alone. A forced
    release covers only the tenants of the syncs being released.
    """
    from dcim.models import Device

    from ..models import ForwardSync

    forced = set()
    if force_current:
        forced = set(
            ForwardSync.objects.filter(pk__in=excluded_sync_ids).values_list(
                "source__tenant_id", flat=True
            )
        )
    by_tenant = defaultdict(set)
    for pk, tenant_id in Device.objects.filter(pk__in=device_ids).values_list(
        "pk", "tenant_id"
    ):
        if tenant_id is not None:
            by_tenant[tenant_id].add(pk)
    removable = set()
    for tenant_id, pks in by_tenant.items():
        if tenant_id in forced or _domain_is_current(
            domain,
            excluded_sync_ids=excluded_sync_ids,
            tenant_id=tenant_id,
            **evidence,
        ):
            removable |= pks
    return removable


def _materialize_managed_tag(
    managed_tag,
    *,
    excluded_sync_ids=(),
    force_current=False,
    candidate_sync_id=None,
    candidate_generation=None,
):
    from dcim.models import Device

    from ..models import ForwardPreservedDeviceTagAssignment

    desired_ids = _desired_tag_device_ids(
        managed_tag.tag_id,
        managed_tag.claim_type,
        excluded_sync_ids=excluded_sync_ids,
    )
    assigned_ids = _tag_assignment_device_ids(managed_tag.tag)
    preserved_assignments = ForwardPreservedDeviceTagAssignment.objects.filter(
        tag_id=managed_tag.tag_id
    )
    preserved_ids = set(preserved_assignments.values_list("device_id", flat=True))
    removed_preserved_ids = preserved_ids - assigned_ids
    if removed_preserved_ids:
        preserved_assignments.filter(device_id__in=removed_preserved_ids).delete()
    desired_ids.update(preserved_ids & assigned_ids)

    added = 0
    for device in Device.objects.filter(pk__in=desired_ids - assigned_ids):
        device.tags.add(managed_tag.tag)
        added += 1

    removed = 0
    domain = _domain_for_claim_type(managed_tag.claim_type)
    current = force_current or _domain_is_current(
        domain,
        tag_id=managed_tag.tag_id,
        excluded_sync_ids=excluded_sync_ids,
        candidate_sync_id=candidate_sync_id,
        candidate_generation=candidate_generation,
    )
    stale = assigned_ids - desired_ids
    if tenant_scope.shared_estate():
        stale = _removable_by_tenant(
            stale,
            domain,
            tag_id=managed_tag.tag_id,
            excluded_sync_ids=excluded_sync_ids,
            force_current=force_current,
            candidate_sync_id=candidate_sync_id,
            candidate_generation=candidate_generation,
        )
    elif not current:
        stale = set()
    for device in Device.objects.filter(pk__in=stale):
        device.tags.remove(managed_tag.tag)
        removed += 1
    return {
        "assignments_added": added,
        "assignments_removed": removed,
        "current": current,
    }


def _locked_scope_tag(name, slug):
    """Resolve the NetBox tag an operator named, locking it for update.

    The operator configures a scope tag by NAME; the slug is derived from it.
    So when a name match and a slug match are different rows, the name is the
    stronger evidence of what was meant, and the slug collision is only a
    genuine ambiguity if the slug-matched row is one this plugin manages.

    Refusing whenever both existed is what made a benign collision fatal: a
    tag named `A.Person` created through the NetBox UI with slug `a-person`,
    plus any unrelated tag holding the derived `aperson`, left the whole
    ownership domain Incomplete - which blocks convergence and reports every
    drift figure as "Not measured".
    """
    from extras.models import Tag

    from ..models import ForwardManagedDeviceTag

    candidate_slugs = candidate_managed_tag_slugs(name) | {slug}
    matches = list(
        Tag.objects.select_for_update()
        .filter(Q(name=name) | Q(slug__in=sorted(candidate_slugs)))
        .order_by("pk")
    )
    name_match = next((tag for tag in matches if tag.name == name), None)
    if name_match is None:
        return next((tag for tag in matches if tag.slug in candidate_slugs), None)
    if name_match.slug in candidate_slugs:
        # The named tag already carries one of this name's slugs, so there is
        # nothing to be ambiguous about even if other rows also match.
        return name_match
    colliding = next(
        (
            tag
            for tag in matches
            if tag.slug in candidate_slugs and tag.pk != name_match.pk
        ),
        None,
    )
    # Only a row this plugin already manages can make the choice genuinely
    # ambiguous: switching away from it would strand its claims.
    if (
        colliding is not None
        and ForwardManagedDeviceTag.objects.filter(tag=colliding).exists()
    ):
        raise OwnershipConflictError(
            "Scope tag name and normalized slug identify different NetBox "
            f"tags (pk {name_match.pk} by name, pk {colliding.pk} by slug), "
            "and the slug match is already plugin-managed. Tag names are "
            "customer data, so the ids are reported instead."
        )
    return name_match


def _resolve_or_create_scope_tag(name, slug):
    from extras.models import Tag

    tag = _locked_scope_tag(name, slug)
    if tag is not None:
        return tag
    try:
        # The savepoint keeps a concurrent unique-name or unique-slug insert
        # from breaking the ownership transaction before we resolve its row.
        with transaction.atomic():
            return Tag.objects.create(name=name, slug=slug, color="9e9e9e")
    except IntegrityError:
        tag = _locked_scope_tag(name, slug)
        if tag is None:
            raise
        return tag


def ensure_device_tag_claim(
    sync,
    device,
    tag,
    claim_type,
    *,
    generation=None,
    snapshot_id=None,
    add_assignment=None,
):
    """Assert latest-ingestion ownership on main and materialize its tag."""
    from ..models import ForwardDeviceTagClaim

    generation, snapshot_id = _generation_values(sync, generation, snapshot_id)
    with ownership_write_lock():
        managed_tag = _ensure_managed_tag(tag, claim_type)
        claim, created = ForwardDeviceTagClaim.objects.update_or_create(
            sync=sync,
            device=device,
            tag=tag,
            claim_type=claim_type,
            defaults={"ingestion_id": generation, "snapshot_id": snapshot_id},
        )
        assignment_added = False
        if not device.tags.filter(pk=tag.pk).exists():
            if add_assignment is None:
                device.tags.add(tag)
            else:
                add_assignment(device, tag)
            assignment_added = True
        return {
            "claim": claim,
            "claim_created": created,
            "assignment_added": assignment_added,
            "managed_tag": managed_tag,
        }


def reconcile_source_device_tag_claims(
    sync,
    device_names,
    *,
    slug,
    name,
    color,
    description,
    claim_type,
    generation=None,
    snapshot_id=None,
    mark_domain=True,
    materialize=True,
    live_source_keys=None,
):
    """Replace this sync's claims for one managed tag from exact snapshot data.

    ``live_source_keys`` is the full set of device names the current Forward
    result reports, when the caller has it; see `resolve_device_identities` for
    what it unlocks and why ``None`` stays safe.
    """
    from extras.models import Tag

    from ..models import ForwardDeviceTagClaim

    generation, snapshot_id = _generation_values(sync, generation, snapshot_id)
    identities, missing, ambiguous, ambiguous_device_ids = resolve_device_identities(
        sync,
        device_names,
        generation=generation,
        snapshot_id=snapshot_id,
        live_source_keys=live_source_keys,
    )
    # A name Forward reports that NetBox does not have is SKIPPED, not fatal.
    #
    # This refused the whole mutation when any name failed to resolve, and a
    # customer sat behind it: eleven devices carried the include tags in Forward
    # but did not exist in their NetBox, out of roughly 3400, and both the
    # scope-tag and status-tag domains refused on every run. Ownership never
    # completed, so convergence stayed blocked and every drift figure read "Not
    # measured", with no remedy short of creating the absent devices or editing
    # Forward's tags.
    #
    # The two failures are not equally dangerous, which is why only one is fatal:
    #
    # `missing` - no device of that name exists. There is nothing to tag and
    # nothing to release, so skipping the key changes no NetBox row. Safe.
    #
    # `ambiguous` - several devices share the name. Neither guessing nor
    # dropping the key is acceptable: `desired_ids` drives BOTH the add and the
    # remove below, so resolving it could tag the wrong device, and dropping it
    # could release a claim from a device that currently holds one.
    #
    # This used to be a refusal, and the same customer then sat behind THAT for
    # a release: one ambiguous name out of roughly 3400 failed both the
    # scope-tag and status-tag domains on every run, so ownership never
    # completed, convergence stayed blocked, and every drift figure still read
    # "Not measured". Refusing the whole domain to protect one name is the same
    # all-or-nothing mistake the absent-device case above was fixed for.
    #
    # So an ambiguous name is HELD instead: never added, never released, and -
    # this is the part that matters - its existing claims are refreshed to the
    # current generation below. A held claim left at an older generation counts
    # toward `stale_claims`, which feeds `integrity_issue_count`, which gates
    # `complete`; holding without refreshing would swap one permanent block for
    # another. The device keeps exactly the tag state it already had, and the
    # count is reported so a growing tie is visible.
    #
    # `reconcile_virtual_parent_claims` already resolves identities this way -
    # it skips unresolved names per key and counts them - and that is the one
    # ownership domain that kept completing for the customer while these failed.
    held_ids = set()
    for name in ambiguous:
        held_ids |= ambiguous_device_ids.get(name, set())
    desired_ids = set(identities.values())
    with ownership_write_lock():
        tag = Tag.objects.filter(slug=slug).first()
        if tag is None and desired_ids:
            tag = Tag.objects.create(
                slug=slug,
                name=name,
                color=color,
                description=description,
            )
        if tag is None:
            finalized = {
                "assignments_added": 0,
                "assignments_removed": 0,
                "current": False,
            }
            if mark_domain:
                finalized = finalize_device_tag_domain(
                    sync,
                    _domain_for_claim_type(claim_type),
                    generation,
                    snapshot_id,
                )
            return {
                "claims_added": 0,
                "claims_released": 0,
                "assignments_added": finalized["assignments_added"],
                "assignments_removed": finalized["assignments_removed"],
                "total": len(desired_ids),
                "current": finalized["current"],
                # Both exits report the same keys. This one is reached when
                # nothing resolved at all, which is exactly when the caller most
                # needs to know how many names were skipped.
                "skipped_absent_devices": len(missing),
                "ambiguous_device_names": len(ambiguous),
                # No tag means no claims, so nothing can be held.
                "held_ambiguous_devices": 0,
                "_ambiguous_names": set(ambiguous),
            }

        current_ids = set(
            ForwardDeviceTagClaim.objects.filter(
                sync=sync,
                tag=tag,
                claim_type=claim_type,
            ).values_list("device_id", flat=True)
        )
        # Held devices keep whatever claim they already have. They are retained
        # and refreshed, never created: a device that ties for an ambiguous name
        # and holds no claim stays unclaimed, because tagging it would be the
        # guess this hold exists to avoid.
        held = current_ids & held_ids
        retained_ids = desired_ids | held
        _ensure_managed_tag(
            tag,
            claim_type,
            plugin_assignment_ids=retained_ids,
        )
        released, _ = ForwardDeviceTagClaim.objects.filter(
            sync=sync,
            tag=tag,
            claim_type=claim_type,
            device_id__in=current_ids - retained_ids,
        ).delete()
        ForwardDeviceTagClaim.objects.filter(
            sync=sync,
            tag=tag,
            claim_type=claim_type,
            device_id__in=current_ids & retained_ids,
        ).update(ingestion_id=generation, snapshot_id=snapshot_id)
        new_ids = desired_ids - current_ids
        ForwardDeviceTagClaim.objects.bulk_create(
            [
                ForwardDeviceTagClaim(
                    sync=sync,
                    device_id=device_id,
                    tag=tag,
                    claim_type=claim_type,
                    ingestion_id=generation,
                    snapshot_id=snapshot_id,
                )
                for device_id in new_ids
            ],
            batch_size=2000,
        )
        if materialize:
            materialized = finalize_device_tag_domain(
                sync,
                _domain_for_claim_type(claim_type),
                generation,
                snapshot_id,
            )
        else:
            materialized = {
                "assignments_added": 0,
                "assignments_removed": 0,
                "current": False,
            }
        return {
            "claims_added": len(new_ids),
            "claims_released": released,
            **materialized,
            "total": len(desired_ids),
            # Skipping absent devices must not be invisible. A count is
            # schema-safe where the names are not, and a number that keeps
            # climbing is the signal that Forward is tagging devices this NetBox
            # has never had.
            "skipped_absent_devices": len(missing),
            # Likewise for held names: this is the count an operator needs to
            # decide whether to de-duplicate the NetBox devices behind them, and
            # it is the number that used to be destroyed by the refusal.
            "ambiguous_device_names": len(ambiguous),
            "held_ambiguous_devices": len(held),
            # Underscore-prefixed because it carries device names, which are
            # customer data. Callers that fan out over several tags union these
            # to count DISTINCT ambiguous names - summing per-tag counts would
            # multiply one duplicated device by however many tags it carries.
            # It must never reach a persisted diagnostic; only its length may.
            "_ambiguous_names": set(ambiguous),
        }


def finalize_device_tag_domain(
    sync,
    domain,
    generation,
    snapshot_id,
    *,
    tag_ids=None,
):
    """Materialize a complete tag domain, then persist its final state."""
    from ..models import ForwardManagedDeviceTag
    from ..models import ForwardOwnershipReconciliation

    claim_types = (
        ["scope"]
        if domain == ForwardOwnershipReconciliation.Domain.SCOPE_TAGS
        else list(STATUS_CLAIM_TYPES)
    )
    managed_tags = ForwardManagedDeviceTag.objects.filter(claim_type__in=claim_types)
    if tag_ids is not None:
        managed_tags = managed_tags.filter(tag_id__in=set(tag_ids))
    added = 0
    removed = 0
    by_claim_type = defaultdict(
        lambda: {"assignments_added": 0, "assignments_removed": 0}
    )
    own = _own_tenant(sync)
    current = True
    found = False
    for managed_tag in managed_tags.select_related("tag"):
        found = True
        result = _materialize_managed_tag(
            managed_tag,
            candidate_sync_id=sync.pk,
            candidate_generation=generation,
        )
        added += result["assignments_added"]
        removed += result["assignments_removed"]
        by_claim_type[managed_tag.claim_type]["assignments_added"] += result[
            "assignments_added"
        ]
        by_claim_type[managed_tag.claim_type]["assignments_removed"] += result[
            "assignments_removed"
        ]
        current = current and result["current"]
    if not found:
        current = _domain_is_current(
            domain,
            candidate_sync_id=sync.pk,
            candidate_generation=generation,
            tenant_id=own,
        )
    # The row records that this sync's claims are current. Destructive
    # materialization remains gated on every relevant sync reaching its latest
    # baseline, so concurrent reconciliations cannot deadlock each other in a
    # permanently pending state.
    _mark_reconciled(sync, domain, generation, snapshot_id)
    if not current and _domain_is_current(domain, tenant_id=own):
        current = True
        for managed_tag in managed_tags.select_related("tag"):
            result = _materialize_managed_tag(managed_tag)
            added += result["assignments_added"]
            removed += result["assignments_removed"]
            by_claim_type[managed_tag.claim_type]["assignments_added"] += result[
                "assignments_added"
            ]
            by_claim_type[managed_tag.claim_type]["assignments_removed"] += result[
                "assignments_removed"
            ]
    if (
        domain
        in (
            ForwardOwnershipReconciliation.Domain.SCOPE_TAGS,
            ForwardOwnershipReconciliation.Domain.STATUS_TAGS,
        )
        and _domain_is_ready(
            ForwardOwnershipReconciliation.Domain.SCOPE_TAGS, tenant_id=own
        )
        and _domain_is_ready(
            ForwardOwnershipReconciliation.Domain.STATUS_TAGS, tenant_id=own
        )
    ):
        for managed_tag in ForwardManagedDeviceTag.objects.filter(
            claim_type__in=_NEGATIVE_STATUS_CLAIM_TYPES
        ).select_related("tag"):
            result = _materialize_managed_tag(managed_tag, force_current=True)
            added += result["assignments_added"]
            removed += result["assignments_removed"]
            by_claim_type[managed_tag.claim_type]["assignments_added"] += result[
                "assignments_added"
            ]
            by_claim_type[managed_tag.claim_type]["assignments_removed"] += result[
                "assignments_removed"
            ]
    return {
        "assignments_added": added,
        "assignments_removed": removed,
        "current": current,
        "by_claim_type": dict(by_claim_type),
    }


def reconcile_sync_scope_tag_claims(
    sync,
    matched_tags_by_device,
    *,
    generation,
    snapshot_id,
    live_source_keys=None,
):
    """Replace every configured managed-scope tag claim for one sync generation."""
    from ..models import ForwardDeviceTagClaim
    from ..models import ForwardManagedDeviceTag
    from ..models import ForwardOwnershipReconciliation

    generation, snapshot_id = _generation_values(sync, generation, snapshot_id)
    desired_by_name = defaultdict(set)
    for device_name, tag_names in (matched_tags_by_device or {}).items():
        for tag_name in tag_names:
            desired_by_name[scope_tag_name(sync.source, tag_name)].add(str(device_name))

    with ownership_write_lock():
        configured_names = _configured_include_tags(sync.source)
        normalized_slugs = validate_scope_tag_names(
            configured_names | set(desired_by_name)
        )
        managed_tag_ids = set(
            ForwardManagedDeviceTag.objects.filter(claim_type="scope").values_list(
                "tag_id", flat=True
            )
        )
        old_tag_ids = set(
            ForwardDeviceTagClaim.objects.filter(
                sync=sync,
                claim_type="scope",
            ).values_list("tag_id", flat=True)
        )
        tags = {}
        for name in configured_names | set(desired_by_name):
            tag_slug = normalized_slugs[name]
            tag = _resolve_or_create_scope_tag(name, tag_slug)
            tags[name] = tag
            managed_tag_ids.add(tag.pk)

        desired_tag_ids = {tag.pk for tag in tags.values()}
        stale_tag_ids = old_tag_ids - desired_tag_ids
        released = 0
        if stale_tag_ids:
            released, _ = ForwardDeviceTagClaim.objects.filter(
                sync=sync,
                claim_type="scope",
                tag_id__in=stale_tag_ids,
            ).delete()

        desired_by_tag_id = defaultdict(set)
        tag_by_id = {}
        for name, tag in tags.items():
            desired_by_tag_id[tag.pk].update(desired_by_name.get(name, set()))
            tag_by_id[tag.pk] = tag

        added = 0
        held_devices = 0
        ambiguous_names = set()
        for tag_id, tag in tag_by_id.items():
            result = reconcile_source_device_tag_claims(
                sync,
                desired_by_tag_id[tag_id],
                slug=tag.slug,
                name=tag.name,
                color=tag.color,
                description=tag.description,
                claim_type="scope",
                generation=generation,
                snapshot_id=snapshot_id,
                mark_domain=False,
                materialize=False,
                live_source_keys=live_source_keys,
            )
            added += result["claims_added"]
            released += result["claims_released"]
            held_devices += result["held_ambiguous_devices"]
            ambiguous_names |= result["_ambiguous_names"]

        materialized = finalize_device_tag_domain(
            sync,
            ForwardOwnershipReconciliation.Domain.SCOPE_TAGS,
            generation,
            snapshot_id,
            tag_ids=managed_tag_ids | stale_tag_ids,
        )
        return {
            "claims_added": added,
            "claims_released": released,
            **materialized,
            # Counts only. The names themselves stay in this function.
            "ambiguous_device_names": len(ambiguous_names),
            "held_ambiguous_devices": held_devices,
        }


def _cleanup_managed_virtual_contexts(virtual_context_ids=None):
    from ..models import ForwardManagedVirtualContext
    from ..models import ForwardVirtualParentClaim

    ownerships = ForwardManagedVirtualContext.objects.select_related("virtual_context")
    if virtual_context_ids is not None:
        ownerships = ownerships.filter(virtual_context_id__in=virtual_context_ids)
    deleted = 0
    preserved_in_use = 0
    for ownership in ownerships:
        virtual_context = ownership.virtual_context
        if ForwardVirtualParentClaim.objects.filter(
            virtual_context_id=virtual_context.pk
        ).exists():
            continue
        if tenant_scope.shared_estate():
            preserved_in_use += 1
            continue
        if virtual_context.interfaces.exists():
            ownership.delete()
            preserved_in_use += 1
            continue
        try:
            with transaction.atomic():
                ownership.delete()
                virtual_context.delete()
            deleted += 1
        except ProtectedError:
            preserved_in_use += 1
    return {"vdc_deleted": deleted, "vdc_preserved_in_use": preserved_in_use}


def _release_prunable_device_ownership_locked(sync, device_ids):
    """Release reviewed-prune provenance inside the caller's ownership lock."""
    from django.db.models import Q

    from ..models import ForwardDeviceIdentity
    from ..models import ForwardPreservedDeviceTagAssignment
    from ..models import ForwardDeviceTagClaim
    from ..models import ForwardVirtualParentClaim

    candidate_ids = set(device_ids)
    if not candidate_ids:
        return {"released_device_ids": set(), "blocked_device_ids": set()}
    if not connection.in_atomic_block:
        raise RuntimeError("Prunable ownership release requires an atomic block.")

    blocked_ids = set(
        ForwardDeviceTagClaim.objects.filter(device_id__in=candidate_ids)
        .exclude(sync=sync)
        .values_list("device_id", flat=True)
    )
    blocked_ids.update(
        ForwardDeviceIdentity.objects.filter(device_id__in=candidate_ids)
        .exclude(sync=sync)
        .values_list("device_id", flat=True)
    )
    blocked_ids.update(
        ForwardPreservedDeviceTagAssignment.objects.filter(
            device_id__in=candidate_ids
        ).values_list("device_id", flat=True)
    )
    parent_claims = list(
        ForwardVirtualParentClaim.objects.filter(
            Q(device_id__in=candidate_ids) | Q(parent_device_id__in=candidate_ids)
        ).values(
            "pk",
            "sync_id",
            "device_id",
            "parent_device_id",
            "virtual_context_id",
        )
    )
    for claim in parent_claims:
        involved = candidate_ids.intersection(
            {claim["device_id"], claim["parent_device_id"]}
        )
        if claim["sync_id"] != sync.pk:
            blocked_ids.update(involved)
    changed = True
    while changed:
        changed = False
        released_ids = candidate_ids - blocked_ids
        for claim in parent_claims:
            if claim["sync_id"] != sync.pk:
                continue
            if (
                claim["parent_device_id"] in released_ids
                and claim["device_id"] not in released_ids
            ):
                blocked_ids.add(claim["parent_device_id"])
                changed = True

    released_ids = candidate_ids - blocked_ids
    ForwardDeviceTagClaim.objects.filter(
        sync=sync,
        device_id__in=released_ids,
    ).delete()
    ForwardDeviceIdentity.objects.filter(
        sync=sync,
        device_id__in=released_ids,
    ).delete()
    # A child can be pruned while its physical parent remains. A parent can
    # only be pruned when every linked child is in the same reviewed set.
    releasable_parent_claim_ids = {
        claim["pk"]
        for claim in parent_claims
        if claim["sync_id"] == sync.pk and claim["device_id"] in released_ids
    }
    cleanup_vdc_ids = {
        claim["virtual_context_id"]
        for claim in parent_claims
        if claim["pk"] in releasable_parent_claim_ids and claim["virtual_context_id"]
    }
    if releasable_parent_claim_ids:
        ForwardVirtualParentClaim.objects.filter(
            pk__in=releasable_parent_claim_ids
        ).delete()
    _cleanup_managed_virtual_contexts(cleanup_vdc_ids)
    return {
        "released_device_ids": released_ids,
        "blocked_device_ids": blocked_ids,
    }


def release_authoritative_device_delete_ownership(sync, device_ids):
    """Release identity only when no current ownership assertion protects a device."""
    from django.db.models import Q

    from ..models import ForwardDeviceIdentity
    from ..models import ForwardDeviceTagClaim
    from ..models import ForwardPreservedDeviceTagAssignment
    from ..models import ForwardVirtualParentClaim

    candidate_ids = set(device_ids)
    if not candidate_ids:
        return {"released_device_ids": set(), "blocked_device_ids": set()}

    with ownership_write_lock():
        blocked_ids = set(
            ForwardDeviceTagClaim.objects.filter(
                device_id__in=candidate_ids
            ).values_list("device_id", flat=True)
        )
        blocked_ids.update(
            ForwardDeviceIdentity.objects.filter(device_id__in=candidate_ids)
            .exclude(sync=sync)
            .values_list("device_id", flat=True)
        )
        blocked_ids.update(
            ForwardPreservedDeviceTagAssignment.objects.filter(
                device_id__in=candidate_ids
            ).values_list("device_id", flat=True)
        )
        for device_id, parent_device_id in ForwardVirtualParentClaim.objects.filter(
            Q(device_id__in=candidate_ids) | Q(parent_device_id__in=candidate_ids)
        ).values_list("device_id", "parent_device_id"):
            blocked_ids.update(
                candidate_ids.intersection({device_id, parent_device_id})
            )

        released_ids = candidate_ids - blocked_ids
        ForwardDeviceIdentity.objects.filter(
            sync=sync,
            device_id__in=released_ids,
        ).delete()
        return {
            "released_device_ids": released_ids,
            "blocked_device_ids": blocked_ids,
        }


def _materialize_virtual_parents(
    *,
    excluded_sync_ids=(),
    force_current=False,
    candidate_sync_id=None,
    candidate_generation=None,
):
    from dcim.models import Device

    from ..models import ForwardOwnershipReconciliation
    from ..models import ForwardVirtualParentClaim

    claims_by_child = defaultdict(set)
    claims = ForwardVirtualParentClaim.objects.exclude(sync_id__in=excluded_sync_ids)
    for child_id, parent_id in claims.values_list("device_id", "parent_device_id"):
        claims_by_child[child_id].add(parent_id)

    current = force_current or _domain_is_current(
        ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS,
        excluded_sync_ids=excluded_sync_ids,
        candidate_sync_id=candidate_sync_id,
        candidate_generation=candidate_generation,
    )
    device_ids = set(claims_by_child)
    if current:
        for device in Device.objects.exclude(tags__slug=VMWARE_TAG_SLUG).only(
            "pk", "custom_field_data"
        ):
            if _object_pk(
                (device.custom_field_data or {}).get("forward_parent_device")
            ) not in (
                None,
                "",
            ):
                device_ids.add(device.pk)

    clearable = device_ids if current else set()
    if tenant_scope.shared_estate():
        clearable = _removable_by_tenant(
            device_ids,
            ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS,
            excluded_sync_ids=excluded_sync_ids,
            force_current=force_current,
            candidate_sync_id=candidate_sync_id,
            candidate_generation=candidate_generation,
        )
    linked = 0
    cleared = 0
    already = 0
    conflicts = 0
    for device in Device.objects.filter(pk__in=device_ids):
        parents = claims_by_child[device.pk]
        current_parent = _object_pk(
            (device.custom_field_data or {}).get("forward_parent_device")
        )
        if len(parents) > 1:
            conflicts += 1
            continue
        if parents:
            wanted = next(iter(parents))
            if current_parent == wanted:
                already += 1
                continue
            device.custom_field_data["forward_parent_device"] = wanted
            device.save()
            linked += 1
        elif device.pk in clearable and current_parent not in (None, ""):
            device.custom_field_data["forward_parent_device"] = None
            device.save()
            cleared += 1
    return {
        "linked": linked,
        "cleared": cleared,
        "already": already,
        "conflicts": conflicts,
        "current": current,
    }


def reconcile_virtual_parent_claims(
    sync,
    desired,
    *,
    generation=None,
    snapshot_id=None,
):
    """Replace one sync's exact parent claims, then materialize their union."""
    from dcim.models import Device
    from dcim.models import VirtualDeviceContext

    from ..models import ForwardManagedVirtualContext
    from ..models import ForwardOwnershipReconciliation
    from ..models import ForwardVirtualParentClaim

    generation, snapshot_id = _generation_values(sync, generation, snapshot_id)
    with ownership_write_lock():
        existing = {
            claim.device_id: claim
            for claim in ForwardVirtualParentClaim.objects.filter(sync=sync)
        }
        devices = {
            device.pk: device
            for device in Device.objects.filter(
                pk__in=set(desired) | set(desired.values())
            )
        }
        cleanup_vdc_ids = set()
        claims_created = 0
        claims_updated = 0
        vdc_created = 0
        vdc_existing = 0
        for child_id, parent_id in desired.items():
            child = devices[child_id]
            virtual_context, created = VirtualDeviceContext.objects.get_or_create(
                device_id=parent_id,
                name=child.name,
                defaults={"status": "active"},
            )
            if created:
                ForwardManagedVirtualContext.objects.create(
                    virtual_context=virtual_context
                )
                vdc_created += 1
            else:
                vdc_existing += 1
            claim = existing.get(child_id)
            if claim is None:
                ForwardVirtualParentClaim.objects.create(
                    sync=sync,
                    device_id=child_id,
                    parent_device_id=parent_id,
                    virtual_context=virtual_context,
                    ingestion_id=generation,
                    snapshot_id=snapshot_id,
                )
                claims_created += 1
                continue
            if (
                claim.virtual_context_id
                and claim.virtual_context_id != virtual_context.pk
            ):
                cleanup_vdc_ids.add(claim.virtual_context_id)
            changed = (
                claim.parent_device_id != parent_id
                or claim.virtual_context_id != virtual_context.pk
                or claim.generation != generation
                or claim.snapshot_id != snapshot_id
            )
            if changed:
                claim.parent_device_id = parent_id
                claim.virtual_context = virtual_context
                claim.ingestion_id = generation
                claim.snapshot_id = snapshot_id
                claim.save(
                    update_fields=[
                        "parent_device",
                        "virtual_context",
                        "ingestion",
                        "snapshot_id",
                    ]
                )
                claims_updated += 1

        stale = list(
            ForwardVirtualParentClaim.objects.filter(sync=sync).exclude(
                device_id__in=desired
            )
        )
        cleanup_vdc_ids.update(
            claim.virtual_context_id for claim in stale if claim.virtual_context_id
        )
        stale_ids = [claim.pk for claim in stale]
        if stale_ids:
            ForwardVirtualParentClaim.objects.filter(pk__in=stale_ids).delete()

        materialized = _materialize_virtual_parents(
            candidate_sync_id=sync.pk,
            candidate_generation=generation,
        )
        cleanup = _cleanup_managed_virtual_contexts(cleanup_vdc_ids)
        if materialized["conflicts"]:
            ForwardOwnershipReconciliation.objects.update_or_create(
                sync=sync,
                domain=ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS,
                defaults={
                    "ingestion_id": generation,
                    "snapshot_id": snapshot_id,
                    "status": ForwardOwnershipReconciliation.Status.FAILED,
                    "error_type": OwnershipConflictError.__name__,
                    "started_at": timezone.now(),
                    "completed_at": timezone.now(),
                },
            )
        else:
            _mark_reconciled(
                sync,
                ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS,
                generation,
                snapshot_id,
            )
            if not materialized["current"] and _domain_is_current(
                ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS,
                tenant_id=_own_tenant(sync),
            ):
                materialized = _materialize_virtual_parents()
                cleanup = _cleanup_managed_virtual_contexts()
        return {
            "claims_created": claims_created,
            "claims_updated": claims_updated,
            "claims_released": len(stale_ids),
            "vdc_created": vdc_created,
            "vdc_existing": vdc_existing,
            **materialized,
            **cleanup,
        }


def sync_delete_tag_impact(sync):
    """What deleting ``sync`` would take off devices, without changing anything.

    Mirrors the tag pass of `release_sync_ownership` exactly: for each managed
    tag, the devices that carry it now but would be desired by no other sync
    (and were not set by an operator beforehand). Deleting the only sync that
    claims a tag therefore takes it off every device, which an operator found
    out only afterwards. Returns ``{"tags": [{"tag", "devices"}], "devices"}``
    where ``devices`` is the number of distinct devices losing any tag.
    """
    from ..models import ForwardManagedDeviceTag
    from ..models import ForwardPreservedDeviceTagAssignment

    if not getattr(sync, "pk", None):
        return {"tags": [], "devices": 0}
    tags = []
    losing_any = set()
    for managed_tag in ForwardManagedDeviceTag.objects.select_related("tag"):
        desired = _desired_tag_device_ids(
            managed_tag.tag_id,
            managed_tag.claim_type,
            excluded_sync_ids={sync.pk},
        )
        assigned = _tag_assignment_device_ids(managed_tag.tag)
        preserved = set(
            ForwardPreservedDeviceTagAssignment.objects.filter(
                tag_id=managed_tag.tag_id
            ).values_list("device_id", flat=True)
        )
        desired.update(preserved & assigned)
        losing = assigned - desired
        if losing:
            losing_any.update(losing)
            tags.append({"tag": managed_tag.tag.name, "devices": len(losing)})
    tags.sort(key=lambda item: (-item["devices"], item["tag"]))
    return {"tags": tags, "devices": len(losing_any)}


def release_sync_ownership(sync, *, keep_device_tags=False):
    """Release every ownership assertion before deleting a sync.

    ``keep_device_tags`` leaves the managed tags assigned to the devices that
    carry them: the sync's claims are still released, so nothing is owned by it,
    but the tags stay on the devices until another sync's finalization
    reconciles them.
    """
    from ..models import ForwardDeviceIdentity
    from ..models import ForwardDeviceTagClaim
    from ..models import ForwardManagedDeviceTag
    from ..models import ForwardOwnershipReconciliation
    from ..models import ForwardVirtualParentClaim

    if not sync.pk:
        return
    with ownership_write_lock(max_wait_seconds=OWNERSHIP_LOCK_OPERATOR_WAIT_SECONDS):
        vdc_ids = set(
            ForwardVirtualParentClaim.objects.filter(sync=sync)
            .exclude(virtual_context_id=None)
            .values_list("virtual_context_id", flat=True)
        )
        ForwardDeviceTagClaim.objects.filter(sync=sync).delete()
        ForwardDeviceIdentity.objects.filter(sync=sync).delete()
        ForwardVirtualParentClaim.objects.filter(sync=sync).delete()
        ForwardOwnershipReconciliation.objects.filter(sync=sync).delete()
        if not keep_device_tags:
            for managed_tag in ForwardManagedDeviceTag.objects.select_related("tag"):
                _materialize_managed_tag(
                    managed_tag,
                    excluded_sync_ids={sync.pk},
                    force_current=True,
                )
        _materialize_virtual_parents(
            excluded_sync_ids={sync.pk},
            force_current=True,
        )
        _cleanup_managed_virtual_contexts(vdc_ids)


def release_source_ownership(source):
    """Release all sync claims before a source cascade is collected."""
    for sync in list(source.syncs.all()):
        release_sync_ownership(sync)


def ownership_finalization_summary(sync, *, generation=None):
    """Report whether every ownership domain required by this sync is current."""
    from dcim.models import Device

    from ..models import ForwardDeviceTagClaim
    from ..models import ForwardDeviceIdentity
    from ..models import ForwardManagedDeviceTag
    from ..models import ForwardManagedVirtualContext
    from ..models import ForwardOwnershipReconciliation
    from ..models import ForwardPreservedDeviceTagAssignment
    from ..models import ForwardVirtualParentClaim

    latest = latest_baseline_generation(sync)
    generation = int(generation or (latest or {}).get("generation") or 0)
    required = required_ownership_domains(sync)
    reconciled = {
        domain: (row_generation, status, error_type)
        for domain, row_generation, status, error_type in (
            ForwardOwnershipReconciliation.objects.filter(
                sync=sync,
                domain__in=required,
            ).values_list("domain", "ingestion_id", "status", "error_type")
        )
    }
    pending = [
        domain
        for domain in required
        if reconciled.get(domain, (None, None, ""))[:2]
        != (generation, ForwardOwnershipReconciliation.Status.COMPLETED)
    ]
    failed = [
        domain
        for domain in required
        if reconciled.get(domain, (None, None, ""))[:2]
        == (generation, ForwardOwnershipReconciliation.Status.FAILED)
    ]
    stale_claims = (
        ForwardDeviceTagClaim.objects.filter(sync=sync)
        .exclude(ingestion_id=generation)
        .count()
        + ForwardVirtualParentClaim.objects.filter(sync=sync)
        .exclude(ingestion_id=generation)
        .count()
    )
    # `ingestion__isnull=False` first, deliberately. This counts a stamp that
    # points at ANOTHER sync's ingestion; an absent stamp is not that. Django
    # compiles the negated join as a LEFT OUTER JOIN guarded by
    # `ingestion.sync_id IS NOT NULL`, so a null stamp satisfies the negation
    # and would be counted as a cross-sync violation. Since a nulled stamp is
    # never re-stamped for a device that left Forward's scope, that count would
    # be permanently non-zero - failing `forward_ownership_audit
    # --fail-on-inconsistent`, warning the ownership health check, and stopping
    # stuck-recovery short-circuiting on a converged sync, forever.
    provenance_sync_mismatches = sum(
        model.objects.filter(sync=sync)
        .filter(ingestion__isnull=False)
        .exclude(ingestion__sync_id=F("sync_id"))
        .count()
        for model in (
            ForwardDeviceIdentity,
            ForwardDeviceTagClaim,
            ForwardVirtualParentClaim,
            ForwardOwnershipReconciliation,
        )
    )
    own = _own_tenant(sync)
    globally_stale_domains = [
        domain for domain in required if not _domain_is_current(domain, tenant_id=own)
    ]
    missing_assignments = 0
    extra_assignments = 0
    for managed_tag in ForwardManagedDeviceTag.objects.select_related("tag"):
        desired_ids = _desired_tag_device_ids(
            managed_tag.tag_id,
            managed_tag.claim_type,
        )
        preserved_ids = set(
            ForwardPreservedDeviceTagAssignment.objects.filter(
                tag_id=managed_tag.tag_id
            ).values_list("device_id", flat=True)
        )
        desired_ids.update(preserved_ids)
        assigned_ids = _tag_assignment_device_ids(managed_tag.tag)
        missing_assignments += len(desired_ids - assigned_ids)
        if _domain_is_current(
            _domain_for_claim_type(managed_tag.claim_type),
            tag_id=managed_tag.tag_id,
            tenant_id=own,
        ):
            extra_assignments += len(assigned_ids - desired_ids)

    claims_by_child = defaultdict(set)
    missing_virtual_contexts = 0
    virtual_context_parent_mismatches = 0
    for (
        child_id,
        parent_id,
        virtual_context_id,
        virtual_context_parent_id,
    ) in ForwardVirtualParentClaim.objects.values_list(
        "device_id",
        "parent_device_id",
        "virtual_context_id",
        "virtual_context__device_id",
    ):
        claims_by_child[child_id].add(parent_id)
        if virtual_context_id is None:
            missing_virtual_contexts += 1
        elif virtual_context_parent_id != parent_id:
            virtual_context_parent_mismatches += 1
    conflicting_children = sum(
        1 for parents in claims_by_child.values() if len(parents) > 1
    )
    parent_mismatches = 0
    devices = {
        device.pk: device
        for device in Device.objects.filter(pk__in=claims_by_child).only(
            "pk", "custom_field_data"
        )
    }
    for child_id, parents in claims_by_child.items():
        if len(parents) != 1:
            continue
        if _object_pk(
            (devices[child_id].custom_field_data or {}).get("forward_parent_device")
        ) != next(iter(parents)):
            parent_mismatches += 1
    unclaimed_parent_assignments = sum(
        1
        for device in Device.objects.only("pk", "custom_field_data")
        if device.pk not in claims_by_child
        and _object_pk((device.custom_field_data or {}).get("forward_parent_device"))
        not in (None, "")
    )
    orphan_managed_vdcs = ForwardManagedVirtualContext.objects.exclude(
        virtual_context_id__in=ForwardVirtualParentClaim.objects.exclude(
            virtual_context_id=None
        ).values("virtual_context_id")
    ).count()
    integrity_issue_count = (
        stale_claims
        + missing_assignments
        + extra_assignments
        + conflicting_children
        + parent_mismatches
        + missing_virtual_contexts
        + virtual_context_parent_mismatches
        + unclaimed_parent_assignments
        + orphan_managed_vdcs
        + len(globally_stale_domains)
        + provenance_sync_mismatches
    )
    return {
        "generation": generation or None,
        "required_domains": list(required),
        "pending_domains": pending,
        "globally_stale_domains": globally_stale_domains,
        "failed_domains": failed,
        "failure_types": sorted(
            {reconciled[domain][2] for domain in failed if reconciled[domain][2]}
        ),
        "stale_claims": stale_claims,
        "missing_assignments": missing_assignments,
        "extra_assignments": extra_assignments,
        "conflicting_parent_claims": conflicting_children,
        "parent_mismatches": parent_mismatches,
        "missing_virtual_contexts": missing_virtual_contexts,
        "virtual_context_parent_mismatches": virtual_context_parent_mismatches,
        "unclaimed_parent_assignments": unclaimed_parent_assignments,
        "orphan_managed_virtual_contexts": orphan_managed_vdcs,
        "provenance_sync_mismatches": provenance_sync_mismatches,
        "integrity_issue_count": integrity_issue_count,
        "complete": bool(generation) and not pending and integrity_issue_count == 0,
    }


def ownership_integrity_summary():
    """Return aggregate, non-sensitive provenance and generation evidence."""
    from dcim.models import Device

    from ..models import ForwardDeviceTagClaim
    from ..models import ForwardDeviceIdentity
    from ..models import ForwardManagedDeviceTag
    from ..models import ForwardManagedVirtualContext
    from ..models import ForwardOwnershipReconciliation
    from ..models import ForwardPreservedDeviceTagAssignment
    from ..models import ForwardSync
    from ..models import ForwardVirtualParentClaim

    # `ingestion__isnull=False` first, deliberately. This counts a stamp that
    # points at ANOTHER sync's ingestion; an absent stamp is not that. Django
    # compiles the negated join as a LEFT OUTER JOIN guarded by
    # `ingestion.sync_id IS NOT NULL`, so a null stamp satisfies the negation
    # and would be counted as a cross-sync violation. Since a nulled stamp is
    # never re-stamped for a device that left Forward's scope, that count would
    # be permanently non-zero - failing `forward_ownership_audit
    # --fail-on-inconsistent`, warning the ownership health check, and stopping
    # stuck-recovery short-circuiting on a converged sync, forever.
    provenance_sync_mismatches = sum(
        model.objects.filter(ingestion__isnull=False)
        .exclude(ingestion__sync_id=F("sync_id"))
        .count()
        for model in (
            ForwardDeviceIdentity,
            ForwardDeviceTagClaim,
            ForwardVirtualParentClaim,
            ForwardOwnershipReconciliation,
        )
    )

    missing_tag_assignments = 0
    unclaimed_managed_assignments = 0
    current_managed_tags = 0
    for managed_tag in ForwardManagedDeviceTag.objects.select_related("tag"):
        domain = _domain_for_claim_type(managed_tag.claim_type)
        desired_ids = _desired_tag_device_ids(
            managed_tag.tag_id,
            managed_tag.claim_type,
        )
        desired_ids.update(
            ForwardPreservedDeviceTagAssignment.objects.filter(
                tag_id=managed_tag.tag_id
            ).values_list("device_id", flat=True)
        )
        assigned_ids = _tag_assignment_device_ids(managed_tag.tag)
        missing_tag_assignments += len(desired_ids - assigned_ids)
        if _domain_is_current(domain, tag_id=managed_tag.tag_id):
            current_managed_tags += 1
            unclaimed_managed_assignments += len(assigned_ids - desired_ids)

    pending_reconciliations = 0
    missing_required_reconciliations = 0
    for sync in ForwardSync.objects.select_related("source"):
        latest = latest_baseline_generation(sync)
        for domain in required_ownership_domains(sync):
            reconciliation = ForwardOwnershipReconciliation.objects.filter(
                sync=sync,
                domain=domain,
            ).first()
            if reconciliation is None:
                missing_required_reconciliations += 1
            elif (
                latest is None
                or reconciliation.generation != latest["generation"]
                or reconciliation.status
                != ForwardOwnershipReconciliation.Status.COMPLETED
            ):
                pending_reconciliations += 1

    # While a second tenant owns a source, each tenant's syncs are judged alone.
    tenants = owning_tenant_ids() if tenant_scope.shared_estate() else {None}

    def pending(domain, **tag):
        return any(
            _relevant_sync_ids(domain, tenant_id=tenant_id, **tag)
            and not _domain_is_current(domain, tenant_id=tenant_id, **tag)
            for tenant_id in tenants
        )

    pending_managed_tag_domains = 0
    for managed_tag in ForwardManagedDeviceTag.objects.all():
        if pending(
            _domain_for_claim_type(managed_tag.claim_type), tag_id=managed_tag.tag_id
        ):
            pending_managed_tag_domains += 1

    pending_virtual_parent_domain = int(
        pending(ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS)
    )

    parent_conflicts = 0
    parent_mismatches = 0
    parent_claims_missing_virtual_context = 0
    virtual_context_parent_mismatches = 0
    claims_by_child = defaultdict(set)
    for (
        child_id,
        parent_id,
        virtual_context_id,
        virtual_context_parent_id,
    ) in ForwardVirtualParentClaim.objects.values_list(
        "device_id",
        "parent_device_id",
        "virtual_context_id",
        "virtual_context__device_id",
    ):
        claims_by_child[child_id].add(parent_id)
        if virtual_context_id is None:
            parent_claims_missing_virtual_context += 1
        elif virtual_context_parent_id != parent_id:
            virtual_context_parent_mismatches += 1
    devices = {
        device.pk: device
        for device in Device.objects.filter(pk__in=claims_by_child).only(
            "pk", "custom_field_data"
        )
    }
    for child_id, parents in claims_by_child.items():
        if len(parents) > 1:
            parent_conflicts += 1
            continue
        if _object_pk(
            (devices[child_id].custom_field_data or {}).get("forward_parent_device")
        ) != next(iter(parents)):
            parent_mismatches += 1
    unclaimed_parent_assignments = sum(
        1
        for device in Device.objects.only("pk", "custom_field_data")
        if device.pk not in claims_by_child
        and _object_pk((device.custom_field_data or {}).get("forward_parent_device"))
        not in (None, "")
    )

    orphan_managed_vdcs = ForwardManagedVirtualContext.objects.exclude(
        virtual_context_id__in=ForwardVirtualParentClaim.objects.exclude(
            virtual_context_id=None
        ).values("virtual_context_id")
    ).count()
    from netbox_branching.choices import BranchStatusChoices
    from netbox_branching.models import Branch

    open_branches = Branch.objects.exclude(
        status__in=[
            BranchStatusChoices.MERGED,
            BranchStatusChoices.ARCHIVED,
        ]
    ).count()
    pending_migration_branches = Branch.objects.filter(
        status=BranchStatusChoices.PENDING_MIGRATIONS
    ).count()
    reconciliation_status_counts = dict(
        Counter(ForwardOwnershipReconciliation.objects.values_list("status", flat=True))
    )
    reconciliation_failure_type_counts = dict(
        Counter(
            value
            for value in ForwardOwnershipReconciliation.objects.filter(
                status=ForwardOwnershipReconciliation.Status.FAILED
            ).values_list("error_type", flat=True)
            if value
        )
    )
    return {
        "managed_device_tags": ForwardManagedDeviceTag.objects.count(),
        "current_managed_device_tags": current_managed_tags,
        "device_tag_claims": ForwardDeviceTagClaim.objects.count(),
        "missing_tag_assignments": missing_tag_assignments,
        "unclaimed_managed_assignments": unclaimed_managed_assignments,
        "ownership_reconciliations": ForwardOwnershipReconciliation.objects.count(),
        "pending_reconciliations": pending_reconciliations,
        "missing_required_reconciliations": missing_required_reconciliations,
        "reconciliation_status_counts": reconciliation_status_counts,
        "reconciliation_failure_type_counts": reconciliation_failure_type_counts,
        "pending_managed_tag_domains": pending_managed_tag_domains,
        "pending_virtual_parent_domain": pending_virtual_parent_domain,
        "virtual_parent_claims": ForwardVirtualParentClaim.objects.count(),
        "parent_conflicts": parent_conflicts,
        "parent_mismatches": parent_mismatches,
        "parent_claims_missing_virtual_context": parent_claims_missing_virtual_context,
        "virtual_context_parent_mismatches": virtual_context_parent_mismatches,
        "unclaimed_parent_assignments": unclaimed_parent_assignments,
        "managed_virtual_contexts": ForwardManagedVirtualContext.objects.count(),
        "orphan_managed_virtual_contexts": orphan_managed_vdcs,
        "provenance_sync_mismatches": provenance_sync_mismatches,
        "open_branches": open_branches,
        "pending_migration_branches": pending_migration_branches,
    }
