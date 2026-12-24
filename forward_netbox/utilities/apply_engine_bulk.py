import logging
from collections import defaultdict
from contextlib import contextmanager
from typing import Any

from netbox_branching.contextvars import active_branch
from netbox_branching.models import ChangeDiff
from rq.timeouts import JobTimeoutException

from ..ports.tenancy import tenant_scope
from ..ports.writer_services import annotate_integrity_error
from ..ports.writer_services import exclude_context_copies
from ..ports.writer_services import role_for_new_address

# Fields the bulk engines must set on CREATE but preserve on UPDATE, matching the
# adapter's intent. Platform-map manufacturer values are authoritative in this
# engine, so there are no create-only Platform fields.
#
# A site's name and slug are create-only: a site the sync matches by slug may
# belong to another system (an inventory import, a person), and renaming it would
# fight that system on every run. See `SyncRunnerAdapters._ensure_site`.
CREATE_ONLY_UPDATE_FIELDS_BY_MODEL: dict[str, frozenset] = {
    "dcim.site": frozenset({"name", "slug"}),
}

# Chunk size for synthesizing branch ObjectChanges after a bulk write: bounds the
# serialized batch + the ObjectChange list so memory does not grow with the
# model's total row count (a single shard can be ~500k rows).
EMIT_OBJECT_CHANGE_CHUNK = 1000

_APPLY_LOOKUP_CHUNK_SIZE = 500


def _chunks(items, size=_APPLY_LOOKUP_CHUNK_SIZE):
    for index in range(0, len(items), size):
        yield items[index : index + size]


# How many DEVICES one interface lookup covers. Chunking by device rather than
# by pair is what keeps the query shape indexable; the number only bounds the
# result size.
_DEVICE_LOOKUP_CHUNK_SIZE = 200


def _take(runner, obj, *, preview=False):
    """Stamp a row about to be created; adopt a matched one with no tenant."""
    rules = tenant_scope.get()
    scope = rules.scope_of(runner)
    if obj.pk is None:
        rules.stamp(scope, obj)
    elif not preview:
        rules.admit(scope, obj)


def _without_vmware_hosts(queryset):
    """Rows keyed by device name never resolve to a VMware sync's ESXi host; `sync_primitives`
    states the rule."""
    from .sync_primitives import devices_by_name_excluding_vmware_hosts

    return devices_by_name_excluding_vmware_hosts(queryset)


def _interfaces_by_device_and_name(pairs, *, devices_by_name):
    """Interfaces for `(device name, interface name)` pairs, without an OR-tree.

    The previous form built one `Q(device__name=..., name__in=[...])` branch per
    device and OR'd up to 500 of them together, joining `dcim_device` by NAME.
    Postgres cannot use an index for that shape, so every chunk scanned the
    interface table whole - 360,771 rows on a customer estate, once per chunk,
    for 247 seconds of SQL inside a single model's comparison.

    Every caller has already resolved the devices by name, so the join was
    unnecessary as well as expensive. Chunking by DEVICE keeps each query to one
    indexed `device_id IN (...)` with a name filter, and the exact pair match
    happens in Python where it costs nothing.

    The name filter is a superset - a name wanted on one device in the chunk is
    fetched for every device in it - which is why the pair check below is not
    optional.
    """
    from dcim.models import Interface

    names_by_device: dict[str, set] = {}
    for device_name, interface_name in pairs:
        if device_name in devices_by_name:
            names_by_device.setdefault(device_name, set()).add(interface_name)
    if not names_by_device:
        return {}

    found = {}
    ordered = sorted(names_by_device)
    for index in range(0, len(ordered), _DEVICE_LOOKUP_CHUNK_SIZE):
        chunk = ordered[index : index + _DEVICE_LOOKUP_CHUNK_SIZE]
        device_names_by_id = {devices_by_name[name].pk: name for name in chunk}
        wanted_names = set()
        for name in chunk:
            wanted_names |= names_by_device[name]
        # `.order_by()` clears NetBox's default Interface ordering, which sorts
        # by device name and then by the naturalized `_name` under a collation.
        # The result goes into a dict, so the order is discarded either way -
        # but the database still pays for the sort on every chunk.
        for interface in (
            Interface.objects.select_related("device")
            .filter(
                device_id__in=list(device_names_by_id),
                name__in=sorted(wanted_names),
            )
            .order_by()
        ):
            device_name = device_names_by_id.get(interface.device_id)
            if device_name is None:
                continue
            if interface.name in names_by_device[device_name]:
                found[(device_name, interface.name)] = interface
    return found


logger = logging.getLogger(__name__)


@contextmanager
def _one_search_cache_update(rows):
    """Index the rows saved inside this block with one search-cache update.

    NetBox queues a search-cache update per commit scope. ``_isolate_bulk_objects``
    saves every row in its own savepoint, which is a scope of its own, so a shard
    that fell back queued one "Search cache update" job per row. Inside this
    block the per-save indexing is held back, and the rows that actually saved
    are indexed together in one transaction when it ends: one job for the shard.

    ``rows`` is filled by the caller with the saved objects' signal arguments,
    after each row's savepoint has committed, so a row that failed and rolled
    back is never indexed. If NetBox does not expose the search backend this way
    the block does nothing and each save indexes itself, as before.
    """
    try:
        from netbox.search.backends import search_backend
    except ImportError:
        yield None
        return
    real = getattr(search_backend, "caching_handler", None)
    if real is None:
        yield None
        return

    held = []

    def hold(sender, instance, created=False, using=None, **kwargs):
        held.append((sender, instance, created, using))

    had_own_attribute = "caching_handler" in vars(search_backend)
    search_backend.caching_handler = hold
    try:
        yield held
    finally:
        if had_own_attribute:
            search_backend.caching_handler = real
        else:
            del search_backend.caching_handler
        saved = list(rows)
        if saved:
            try:
                alias = saved[0][3]
                from django.db import DEFAULT_DB_ALIAS
                from django.db import transaction

                with transaction.atomic(using=alias or DEFAULT_DB_ALIAS):
                    for sender, instance, created, using in saved:
                        real(sender, instance, created=created, using=using)
            except JobTimeoutException:
                raise
            except Exception:  # noqa: BLE001 - indexing must not fail the apply
                logger.exception("Search cache: indexing a rescued shard failed")


def _isolate_bulk_objects(
    model, objects, operation, runner, model_string, *, fields=None
):
    """Re-apply objects one at a time after a bulk write hit a constraint error.

    A failed ``bulk_create``/``bulk_update`` rolls back the whole batch, so one
    bad row would otherwise fail the entire shard. This saves each object in its
    own savepoint — good rows apply, the offending row(s) are recorded as
    ingestion issues — restoring the per-row resilience the adapter path has.

    The rows that saved are indexed for search together, once, rather than once
    each.
    """
    from django.db import DEFAULT_DB_ALIAS
    from django.db import transaction

    branch = active_branch.get()
    using = branch.connection_name if branch is not None else DEFAULT_DB_ALIAS

    saved_rows = []
    with _one_search_cache_update(saved_rows) as held:
        for obj in objects:
            if held is not None:
                del held[:]
            try:
                with transaction.atomic(using=using):
                    if operation == "create":
                        obj.save(force_insert=True)
                    else:
                        obj.save(update_fields=list(fields) if fields else None)
            except JobTimeoutException:
                raise
            except Exception as exc:  # noqa: BLE001 - isolate one row, keep the shard
                runner._record_issue(
                    model_string,
                    f"Bulk {operation} row failed; isolated so the shard continues: {exc}",
                    {
                        "name": getattr(obj, "name", None),
                        "pk": getattr(obj, "pk", None),
                    },
                    exception=exc,
                )
            else:
                if held is not None:
                    saved_rows.extend(held)


def _branch_is_active():
    """True when staging into a netbox_branching branch (vs direct-to-main)."""
    return active_branch.get() is not None


def _active_write_alias():
    from django.db import DEFAULT_DB_ALIAS

    branch = active_branch.get()
    return branch.connection_name if branch is not None else DEFAULT_DB_ALIAS


def _serializer_prefetch_fields(model):
    from extras.utils import is_taggable

    fields = [
        field.name
        for field in model._meta.many_to_many
        if field.remote_field.through._meta.auto_created
    ]
    if is_taggable(model) and "tags" not in fields:
        fields.append("tags")
    return fields


def _rebuild_prefix_hierarchies(vrf_ids, objects, *, using):
    """Rebuild affected NetBox prefix trees after a bulk write."""
    from django.db import transaction
    from ipam.models import Prefix
    from ipam.utils import rebuild_prefixes

    with transaction.atomic(using=using):
        for vrf_id in sorted(
            set(vrf_ids), key=lambda value: (value is not None, value or 0)
        ):
            rebuild_prefixes(vrf_id)
        objects_by_pk = {
            obj.pk: obj for obj in objects if getattr(obj, "pk", None) is not None
        }
        refreshed = {}
        for pk_batch in _chunks(list(objects_by_pk), size=1000):
            refreshed.update(
                {
                    pk: (depth, children)
                    for pk, depth, children in Prefix.objects.using(using)
                    .filter(pk__in=pk_batch)
                    .values_list("pk", "_depth", "_children")
                }
            )
        for pk, obj in objects_by_pk.items():
            if pk in refreshed:
                obj._depth, obj._children = refreshed[pk]


def _current_change_diff_data(model, object_ids):
    from django.db.models import prefetch_related_objects
    from netbox_branching.utilities import deactivate_branch

    with deactivate_branch():
        objects = list(model.objects.filter(pk__in=object_ids))
        prefetch_fields = _serializer_prefetch_fields(model)
        if prefetch_fields and objects:
            prefetch_related_objects(objects, *prefetch_fields)
        return {
            obj.pk: obj.serialize_object(exclude=["created", "last_updated"])
            for obj in objects
        }


def _sync_branch_change_diffs(branch, object_changes, action):
    """Batch the ChangeDiff state normally produced by post_save signals.

    Grouped by each change's own ``changed_object_type``, never by the first
    change in the batch. This function used to type the WHOLE batch from
    ``object_changes[0]`` and match existing diffs by bare ``object_id`` - so a
    caller that emitted two models in one list (the ipaddress path emits the
    IPs it wrote and the Devices whose primary-ip claims those IPs released)
    filed the second model's changes against the first model's diffs whenever
    the pks collided, and created diffs whose ``object_type`` said IPAddress
    while their ``original`` held a serialized Device.

    A later shard updating an IPAddress whose pk matched then found that
    corrupted diff, and Branching's ``_update_conflicts`` - which iterates
    ``original``'s keys and indexes ``modified`` directly - raised ``KeyError``
    on the first field one model has and the other does not. Reproduced both
    ways: with the IP's own diff first the key is ``vrf``; with the corrupted
    Device-content diff first the batch also creates a SECOND diff under the
    same (type, object_id), and the key is a Device-only field - which is not
    sync-contract vocabulary, and is why the deployment that hit this saw a
    KeyError that the contract-keyed naming could not name. It cost that
    deployment three syncs of about half an hour each, deterministically,
    because the same data produced the same pk collision in the same shard
    every run.

    Grouping here rather than at the call sites means a future caller mixing
    models is correct by construction instead of corrupting quietly.
    """
    from core.choices import ObjectChangeActionChoices
    from django.utils import timezone

    if not object_changes:
        return
    by_type = {}
    for change in object_changes:
        by_type.setdefault(change.changed_object_type, []).append(change)
    if len(by_type) > 1:
        for object_type, typed_changes in by_type.items():
            _sync_branch_change_diffs(branch, typed_changes, action)
        return
    object_type = object_changes[0].changed_object_type
    object_ids = [change.changed_object_id for change in object_changes]
    existing = {
        diff.object_id: diff
        for diff in ChangeDiff.objects.using(branch.connection_name)
        .select_related("object_type")
        .filter(
            branch=branch,
            object_type_id=object_type.pk,
            object_id__in=object_ids,
        )
    }
    needs_current = [
        object_id
        for object_id in object_ids
        if object_id not in existing
        and action != ObjectChangeActionChoices.ACTION_CREATE
    ]
    current_by_pk = _current_change_diff_data(object_type.model_class(), needs_current)
    create_diffs = []
    update_diffs = []
    now = timezone.now()
    for change in object_changes:
        diff = existing.get(change.changed_object_id)
        if diff is None:
            diff = ChangeDiff(
                branch=branch,
                object_type=object_type,
                object_id=change.changed_object_id,
                object_repr=(change.object_repr or "")[:200],
                action=action,
                original=change.prechange_data_clean or None,
                modified=change.postchange_data_clean or None,
                current=current_by_pk.get(change.changed_object_id),
                last_updated=now,
            )
            diff._update_conflicts()
            create_diffs.append(diff)
            continue
        diff.object_repr = (change.object_repr or "")[:200]
        if diff.action != ObjectChangeActionChoices.ACTION_CREATE:
            diff.action = action
        diff.modified = change.postchange_data_clean or None
        diff.last_updated = now
        diff._update_conflicts()
        update_diffs.append(diff)
    if create_diffs:
        ChangeDiff.objects.using(branch.connection_name).bulk_create(
            create_diffs,
            batch_size=EMIT_OBJECT_CHANGE_CHUNK,
        )
    if update_diffs:
        ChangeDiff.objects.using(branch.connection_name).bulk_update(
            update_diffs,
            fields=[
                "object_repr",
                "action",
                "modified",
                "conflicts",
                "last_updated",
            ],
            batch_size=EMIT_OBJECT_CHANGE_CHUNK,
        )


def emit_branch_object_changes(created, updated, deleted=()):
    """Synthesize the core.ObjectChange rows a bulk write would otherwise skip.

    bulk_create / bulk_update fire no post_save, so NetBox records no
    ObjectChange — and the plugin merge replays a branch purely from its
    ObjectChange rows (``branch.get_unmerged_changes()``), so without this every
    bulk-staged row is silently dropped at merge. Phase 4: after the bulk write,
    synthesize each row's ObjectChange and ``bulk_create`` them. While
    ``active_branch`` is set the rows live in the branch schema, but
    core.ObjectChange is not branchable so the router would write it to main —
    target the branch connection explicitly (the framework does the same,
    branches.py:676/743) so get_unmerged_changes() sees these rows. The rows keep
    the same pks they had in the branch (it shares main's id sequence).

    ``postchange_data`` must be exactly ``serialize_object`` output (the inverse
    the merge's ``deserialize`` consumes). Django's serializer otherwise issues
    one query per many-to-many field per object, so prefetch every serialized
    relationship once per chunk before calling the model's authoritative
    ``to_objectchange`` override. CREATE uses the freshly-saved instance (pk
    back-filled by bulk_create); UPDATE requires the caller to have
    ``snapshot()``-ed before mutating so ``prechange_data`` is correct. DELETE
    is emitted before the bulk delete while the authoritative object still
    exists. No-op (returns False) when not staging into a branch or without a
    request context.
    """
    branch = active_branch.get()
    if branch is None:
        return False
    from netbox.context import current_request

    request = current_request.get()
    if request is None or getattr(request, "user", None) is None:
        # Core skips ObjectChange entirely without a request/user; do not emit a
        # userless change. Caller must fall back to the adapter for tracking.
        return False
    from core.choices import ObjectChangeActionChoices
    from core.models import ObjectChange
    from django.db.models import prefetch_related_objects

    user = request.user
    user_name = getattr(user, "username", "") or ""
    request_id = getattr(request, "id", None)

    def _flush(objs, action):
        # Build + write ObjectChanges in chunks so the OC list never grows with
        # the model's total row count (a single shard can be ~500k rows).
        for start in range(0, len(objs), EMIT_OBJECT_CHANGE_CHUNK):
            chunk = objs[start : start + EMIT_OBJECT_CHANGE_CHUNK]
            prefetch_fields = _serializer_prefetch_fields(type(chunk[0]))
            if prefetch_fields:
                prefetch_related_objects(chunk, *prefetch_fields)
            ocs = []
            for obj in chunk:
                if action == ObjectChangeActionChoices.ACTION_DELETE and not getattr(
                    obj, "_prechange_snapshot", None
                ):
                    obj.snapshot()
                # to_objectchange builds postchange_data via serialize_object —
                # the exact inverse the merge's deserialize consumes.
                oc = obj.to_objectchange(action)
                oc.user = user
                oc.user_name = user_name
                oc.request_id = request_id
                ocs.append(oc)
            ObjectChange.objects.using(branch.connection_name).bulk_create(
                ocs, batch_size=EMIT_OBJECT_CHANGE_CHUNK
            )
            # bulk_create bypasses Branching's post_save receiver. Mirror its
            # CREATE and UPDATE semantics in batches on this same connection so
            # branch rows, ObjectChanges, and review/conflict metadata are atomic.
            _sync_branch_change_diffs(branch, ocs, action)

    created = list(created)
    updated = list(updated)
    deleted = list(deleted)
    if created:
        _flush(created, ObjectChangeActionChoices.ACTION_CREATE)
    if updated:
        _flush(updated, ObjectChangeActionChoices.ACTION_UPDATE)
    if deleted:
        _flush(deleted, ObjectChangeActionChoices.ACTION_DELETE)
    return True


class _BulkDeleteNeedsIsolation(Exception):
    pass


def bulk_orm_delete_prefixes(runner, rows: list[dict[str, Any]]):
    """Delete a Prefix shard transactionally while preserving branch evidence."""
    branch = active_branch.get()
    if branch is None:
        return False

    from django.db import IntegrityError
    from django.db import transaction
    from django.db.models.deletion import ProtectedError
    from django.db.models.deletion import RestrictedError
    from ipam.models import Prefix
    from ipam.models import VRF
    from netbox.context import current_request
    from utilities.exceptions import AbortRequest

    from ..ports.unit_of_work import collector_delete_without_model_signals
    from ..ports.writer_services import (
        increment_ingestion_delete_totals as _increment_ingestion_delete_totals,
    )

    rows = list(rows)
    if not rows:
        return True
    runner.logger.log_info(
        f"Deleting {len(rows)} rows for ipam.prefix.",
        obj=runner.sync,
    )

    requested_vrf_names = {
        row.get("vrf") for row in rows if row.get("vrf") not in ("", None)
    }
    vrfs_by_name = {}
    for batch in _chunks(sorted(requested_vrf_names)):
        vrfs_by_name.update(
            {vrf.name: vrf for vrf in VRF.objects.filter(name__in=batch)}
        )

    identities_by_vrf = defaultdict(set)
    requested_identities = []
    for row in rows:
        prefix = row.get("prefix")
        vrf_name = row.get("vrf")
        if not prefix or (vrf_name and vrf_name not in vrfs_by_name):
            requested_identities.append(None)
            continue
        vrf_id = vrfs_by_name[vrf_name].pk if vrf_name else None
        identity = (str(prefix), vrf_id)
        requested_identities.append(identity)
        identities_by_vrf[vrf_id].add(str(prefix))

    found_by_identity = {}
    for vrf_id, prefixes in identities_by_vrf.items():
        for batch in _chunks(sorted(prefixes)):
            queryset = Prefix.objects.filter(prefix__in=batch)
            queryset = (
                queryset.filter(vrf_id=vrf_id)
                if vrf_id is not None
                else queryset.filter(vrf__isnull=True)
            )
            for prefix in queryset:
                found_by_identity[(str(prefix.prefix), prefix.vrf_id)] = prefix

    delete_objects = []
    seen_pks = set()
    for identity in requested_identities:
        obj = found_by_identity.get(identity)
        if obj is None or obj.pk in seen_pks:
            continue
        seen_pks.add(obj.pk)
        delete_objects.append(obj)

    skipped_count = len(rows) - len(delete_objects)
    if delete_objects:
        using = branch.connection_name
        affected_vrf_ids = {obj.vrf_id for obj in delete_objects}
        try:
            with transaction.atomic(using=using):
                emit_branch_object_changes((), (), delete_objects)
                request_token = current_request.set(None)
                try:
                    try:
                        collector_delete_without_model_signals(
                            Prefix.objects.using(using).filter(
                                pk__in=[obj.pk for obj in delete_objects]
                            ),
                            signal_free_models={Prefix},
                        )
                    except (
                        AbortRequest,
                        IntegrityError,
                        ProtectedError,
                        RestrictedError,
                    ) as exc:
                        raise _BulkDeleteNeedsIsolation from exc
                finally:
                    current_request.reset(request_token)
                _rebuild_prefix_hierarchies(affected_vrf_ids, (), using=using)
        except _BulkDeleteNeedsIsolation as exc:
            runner.logger.log_warning(
                "Bulk delete for ipam.prefix encountered a protected or constrained "
                f"row ({exc.__cause__}); retrying row-by-row to isolate it.",
                obj=runner.sync,
            )
            return False

        runner.logger.increment_statistics(
            "ipam.prefix", outcome="applied", amount=len(delete_objects)
        )
        _increment_ingestion_delete_totals(runner, len(delete_objects))
        for _ in delete_objects:
            runner.events_clearer.increment()
    if skipped_count:
        runner.logger.increment_statistics(
            "ipam.prefix", outcome="skipped", amount=skipped_count
        )
    runner.logger.log_info(
        "Finished deleting rows for ipam.prefix.",
        obj=runner.sync,
    )
    runner.events_clearer.clear()
    return True


def _drop_out_of_range_vlan_rows(runner, rows, *, preview):
    """VLAN rows NetBox can store; each other row is counted as skipped.

    Dropped before the sites are made, so a row that is skipped creates nothing.
    `full_clean` would refuse such a row and fail the whole apply. Under
    ``preview`` nothing is recorded; the row is simply not compared.
    """
    from .sync_primitives import record_vlan_row_out_of_range
    from .sync_primitives import vlan_id_in_range

    kept = []
    for row in rows:
        if vlan_id_in_range(row.get("vid")) is not None:
            kept.append(row)
            continue
        if preview:
            continue
        record_vlan_row_out_of_range(runner, row)
        runner.logger.increment_statistics("ipam.vlan", outcome="skipped")
    return kept


def bulk_orm_apply_simple_models(
    runner,
    model_string: str,
    rows: list[dict[str, Any]],
    *,
    preview: bool = False,
):
    """Apply rows, or - with ``preview`` - classify them and write nothing.

    ``preview`` exists so the drift report can state how many objects actually
    differ instead of counting every fetched row as a change. It reuses this
    function rather than reimplementing the comparison, because a second
    normaliser drifts from this one and the symptom is a drift figure that is
    wrong in whichever direction is least noticeable.

    Read-only is not simply "return before the write". This function writes
    twice during dependency resolution, before it has classified anything: it
    creates missing manufacturers for device types and platforms, and missing
    VRFs for prefixes. Both are suppressed under ``preview``, which is safe AND
    accurate - a row whose dependency is absent from NetBox cannot itself exist
    in NetBox, so counting it as a create is the right answer rather than an
    approximation.

    Returns a ``{"creates", "updates", "unchanged"}`` mapping under ``preview``,
    or ``None`` for a model whose bespoke path does not support it yet, so the
    caller can fall back to the upper-bound estimate rather than report a
    confident zero for something never compared.
    """
    from django.db import transaction
    from django.db.models import Q

    # Each bespoke path was audited for writes it performs on models other than
    # its own before being given a preview mode, because a preview that
    # inherited them would change an operator's NetBox while claiming to
    # measure it. Only macaddress came back clean. The others are listed with
    # what they do, so nobody wires one up on the assumption that returning
    # before the final bulk_create is sufficient - it is not:
    #
    #   virtualchassis  creates VirtualChassis rows, THEN assigns devices to
    #                   them. Deliberately left unmeasured; see below.
    #
    # `ipaddress` is handled: its direct writes are all in one block at the end,
    # and the VRF upsert it performs mid-classification goes through
    # `runner._ensure_vrf`, which the preview runner overrides with a lookup.
    #
    # `interface` is handled: its cabled-LAG conversions delete a cable and
    # re-enter the function, so a preview skips them and counts those rows as
    # the updates they plainly are.
    #
    # `device` is handled: its Tag, Device and TaggedItem writes all happen
    # inside one transaction that classification does not read back from, and
    # its `_ensure_platform` (which upserts a Platform, and a Manufacturer
    # under it) is overridden by the preview runner with a lookup.
    #
    # Note the audit that produced this list greps for direct ORM writes and so
    # does NOT see writes behind a runner call. That is safe only because the
    # preview runner shims the whole runner surface - an unshimmed method raises
    # instead of writing - and it is why adding a path means reading its runner
    # calls too, not just grepping it.
    #
    # Until each is handled they report no comparison, which keeps their
    # upper-bound estimate rather than a confident zero.
    if model_string == "dcim.macaddress":
        return bulk_orm_apply_macaddress(runner, rows, preview=preview)
    if model_string == "ipam.ipaddress":
        return bulk_orm_apply_ipaddress(runner, rows, preview=preview)
    # virtualchassis is left unmeasured on purpose, not for want of effort.
    #
    # A shortcut does exist - a device whose target VirtualChassis is absent is
    # unambiguously a change, the same reasoning that made `interface` and the
    # absent-dependency cases work. What rules it out is that an unsaved VC
    # breaks the device phase in three separate places, each silently:
    #
    #   `position_key = (vc.pk, position)`  - every to-be-created VC collapses
    #       to (None, position), so unrelated VCs collide as one occupied slot
    #   `device.virtual_chassis_id == vc.pk` - a device with NO chassis compares
    #       equal to None and is counted UNCHANGED
    #   `device.full_clean()`               - validates against an unsaved FK
    #
    # The middle one under-counts drift while looking correct, which is the
    # exact failure this whole feature exists to prevent, and it would need all
    # three handled to avoid it. Against that: virtualchassis is low volume, and
    # measuring it unlocks nothing - `in_sync` stays unanswered regardless,
    # because the adapter-only models have no comparison either.
    #
    # So it declines to answer. That is a worse report and a better number than
    # the alternative.
    if model_string == "dcim.virtualchassis":
        # The bulk path cannot preview this model (its second phase reads the
        # first's pk), and it no longer needs to: `drift_comparison` routes
        # the comparison through `apply_dcim_virtualchassis`, the adapter that
        # IS the production path whenever a branch is active. `None` here is
        # reached only by a caller bypassing the dispatcher.
        return None if preview else bulk_orm_apply_virtualchassis(runner, rows)
    if model_string == "dcim.interface":
        return bulk_orm_apply_interface(runner, rows, preview=preview)
    if model_string == "dcim.device":
        return bulk_orm_apply_device(runner, rows, preview=preview)

    from dcim.models import DeviceType
    from dcim.models import DeviceRole
    from dcim.models import Manufacturer
    from dcim.models import Platform
    from dcim.models import Site
    from ipam.models import VLAN
    from ipam.models import Prefix
    from ipam.models import VRF

    from .sync_primitives import _model_field_value_matches

    create_only_fields = CREATE_ONLY_UPDATE_FIELDS_BY_MODEL.get(
        model_string, frozenset()
    )

    specs = {
        "dcim.site": {
            "model": Site,
            "required": ("name", "slug"),
            "fields": ("name", "slug"),
            "lookup_fields": ("slug", "name"),
            "lookup_sets": (("slug",), ("name",)),
        },
        "dcim.manufacturer": {
            "model": Manufacturer,
            "required": ("name", "slug"),
            "fields": ("name", "slug"),
            "lookup_fields": ("slug", "name"),
            "lookup_sets": (("slug",), ("name",)),
        },
        "dcim.devicerole": {
            "model": DeviceRole,
            "required": ("name", "slug"),
            "fields": ("name", "slug", "color"),
            "lookup_fields": ("slug", "name"),
            "lookup_sets": (("slug",), ("name",)),
        },
        "dcim.platform": {
            "model": Platform,
            "required": ("name", "slug"),
            "fields": ("name", "slug", "manufacturer"),
            "lookup_fields": ("slug", "name"),
            "lookup_sets": (("slug",), ("name",)),
        },
        "dcim.devicetype": {
            "model": DeviceType,
            "required": ("manufacturer", "model", "slug"),
            "fields": ("manufacturer", "model", "slug"),
            "lookup_fields": ("slug", "model"),
            "lookup_sets": (
                ("manufacturer", "slug"),
                ("manufacturer", "model"),
            ),
        },
        "ipam.vlan": {
            "model": VLAN,
            "required": ("vid", "name", "status"),
            "fields": ("site", "vid", "name", "status"),
            "lookup_fields": ("site", "vid"),
            "lookup_sets": (("site", "vid"),),
        },
        "ipam.vrf": {
            "model": VRF,
            "required": ("name",),
            "fields": ("name", "rd", "description", "enforce_unique"),
            "lookup_fields": ("rd", "name"),
            "lookup_sets": (("rd",), ("name",)),
        },
        "ipam.prefix": {
            "model": Prefix,
            "required": ("prefix", "status"),
            "fields": ("prefix", "vrf", "status"),
            "lookup_fields": ("prefix",),
            "lookup_sets": (("prefix", "vrf"),),
            # vrf is part of the prefix identity but legitimately null (global
            # table). It must encode as a sentinel in the lookup key, not bail to
            # None (which would never match an existing null-VRF prefix and create
            # a duplicate).
            "nullable_lookup_fields": ("vrf",),
        },
    }
    spec = specs.get(model_string)
    if not spec:
        # No spec means no comparison either; `None` keeps the caller on the
        # upper-bound estimate rather than letting `False` read as zero drift.
        return None if preview else False

    model = spec["model"]
    fields = tuple(spec["fields"])
    required = tuple(spec["required"])
    lookup_fields = tuple(spec["lookup_fields"])
    lookup_sets = tuple(tuple(lookup_set) for lookup_set in spec["lookup_sets"])
    nullable_lookup_fields = tuple(spec.get("nullable_lookup_fields", ()))

    site_by_slug = {}
    site_by_name = {}
    manufacturer_by_slug = {}
    manufacturer_by_name = {}
    if model_string == "ipam.vlan":
        rows = _drop_out_of_range_vlan_rows(runner, rows, preview=preview)
        site_rows = [
            {"name": row.get("site"), "slug": row.get("site_slug") or row.get("site")}
            for row in rows
            if row.get("site")
        ]
        bulk_orm_apply_simple_models(runner, "dcim.site", site_rows)
        site_values = {
            value
            for row in site_rows
            for value in (row.get("slug"), row.get("name"))
            if value not in ("", None)
        }
        sites = []
        for batch in _chunks(list(site_values)):
            sites.extend(Site.objects.filter(Q(slug__in=batch) | Q(name__in=batch)))
        site_by_slug = {site.slug: site for site in sites if site.slug}
        site_by_name = {site.name: site for site in sites if site.name}
    if model_string in {"dcim.devicetype", "dcim.platform"}:
        manufacturer_rows = [
            {
                "name": row.get("manufacturer"),
                "slug": row.get("manufacturer_slug") or row.get("manufacturer"),
            }
            for row in rows
            if row.get("manufacturer")
        ]
        # A preview must not create the dependency it is only looking at. Rows
        # needing an absent manufacturer resolve it to None below and fall out
        # as creates, which is what they are: NetBox cannot already hold a
        # device type or platform under a manufacturer it does not have.
        if not preview:
            bulk_orm_apply_simple_models(runner, "dcim.manufacturer", manufacturer_rows)
        manufacturer_values = {
            value
            for row in manufacturer_rows
            for value in (row.get("slug"), row.get("name"))
            if value not in ("", None)
        }
        manufacturers = []
        for batch in _chunks(list(manufacturer_values)):
            manufacturers.extend(
                Manufacturer.objects.filter(Q(slug__in=batch) | Q(name__in=batch))
            )
        manufacturer_by_slug = {
            manufacturer.slug: manufacturer
            for manufacturer in manufacturers
            if manufacturer.slug
        }
        manufacturer_by_name = {
            manufacturer.name: manufacturer
            for manufacturer in manufacturers
            if manufacturer.name
        }
    if model_string == "ipam.prefix":
        requested_vrf_names = {
            row.get("vrf") for row in rows if row.get("vrf") not in ("", None)
        }
        existing_vrf_names = set()
        for batch in _chunks(list(requested_vrf_names)):
            existing_vrf_names.update(
                VRF.objects.filter(name__in=batch).values_list("name", flat=True)
            )
        # Create only VRFs that do not exist yet. Upserting here would rewrite an
        # existing VRF's rd/description/enforce_unique with these empty defaults,
        # clobbering values set by the ipam.vrf map.
        missing_vrf_rows = [
            {"name": name, "rd": None, "description": "", "enforce_unique": False}
            for name in sorted(requested_vrf_names - existing_vrf_names)
        ]
        # Same as the manufacturer case: a preview leaves the VRF table exactly
        # as it found it, and a prefix whose VRF is absent counts as a create.
        if missing_vrf_rows and not preview:
            bulk_orm_apply_simple_models(runner, "ipam.vrf", missing_vrf_rows)
        vrf_by_name = {}
        for batch in _chunks(list(requested_vrf_names)):
            for vrf in VRF.objects.filter(name__in=batch):
                if vrf.name:
                    vrf_by_name[vrf.name] = vrf

    lookup_values = {field_name: [] for field_name in lookup_fields}
    normalized_rows: list[dict[str, Any]] = []
    for row in rows:
        if any(not row.get(field_name) for field_name in required):
            runner._record_issue(
                model_string,
                "Bulk ORM row missing required identity fields.",
                row,
                context={"required": required},
            )
            runner.logger.increment_statistics(model_string, outcome="failed")
            continue
        normalized = {field_name: row.get(field_name) for field_name in fields}
        if model_string == "dcim.devicerole" and not normalized.get("color"):
            normalized["color"] = "9e9e9e"
        if model_string == "dcim.platform":
            manufacturer = None
            if row.get("manufacturer"):
                manufacturer = manufacturer_by_slug.get(
                    row.get("manufacturer_slug")
                ) or manufacturer_by_name.get(row.get("manufacturer"))
            # The grouped Platform query emits a blank manufacturer for a
            # cross-vendor platform. None is authoritative and clears a stale
            # owner; a unique manufacturer resolves to the canonical FK.
            normalized["manufacturer"] = manufacturer
        if model_string == "dcim.devicetype":
            manufacturer = None
            if row.get("manufacturer"):
                manufacturer = manufacturer_by_slug.get(
                    row.get("manufacturer_slug")
                ) or manufacturer_by_name.get(row.get("manufacturer"))
            normalized["manufacturer"] = manufacturer
            if not normalized.get("slug"):
                normalized["slug"] = normalized.get("model")
        if model_string == "ipam.vlan":
            site = None
            if row.get("site"):
                site = site_by_slug.get(row.get("site_slug")) or site_by_name.get(
                    row.get("site")
                )
            normalized["site"] = site
            normalized["vid"] = int(normalized["vid"])
        if model_string == "ipam.vrf":
            normalized["rd"] = normalized.get("rd") or None
            normalized["description"] = normalized.get("description") or ""
            normalized["enforce_unique"] = bool(normalized.get("enforce_unique"))
        if model_string == "ipam.prefix":
            normalized["vrf"] = (
                vrf_by_name.get(row.get("vrf")) if row.get("vrf") else None
            )
        normalized_rows.append(normalized)
        for field_name in lookup_fields:
            value = normalized.get(field_name)
            if value not in ("", None):
                lookup_values[field_name].append(value)

    if not normalized_rows:
        # Every row was rejected for missing identity. Nothing to write, and for
        # a preview nothing to change either - the rejections are reported
        # separately rather than counted as drift.
        if preview:
            return {"creates": 0, "updates": 0, "unchanged": 0}
        return True

    if model_string in {"dcim.devicerole", "dcim.platform"}:
        # These low-volume models retain the adapter-equivalent save path, which
        # has no preview mode yet, so a preview reports no comparison for them
        # rather than borrowing this function's answer.
        if preview:
            return None
        return bulk_orm_apply_tree_models(
            runner=runner,
            model_string=model_string,
            model=model,
            fields=fields,
            lookup_sets=lookup_sets,
            normalized_rows=normalized_rows,
            nullable_lookup_fields=nullable_lookup_fields,
        )

    existing_by_lookup = {lookup_set: {} for lookup_set in lookup_sets}
    # The lookup keys read the related object (`vlan.site`), not its id, so a
    # bare fetch pays one query per existing row - per lookup field - to load
    # it again. On one deployment's drift page that was 102,334 queries and
    # 240 seconds for 7,902 converged `ipam.vlan` rows reporting In sync: Yes.
    related_lookup_fields = [
        field_name
        for field_name in lookup_fields
        if getattr(model._meta.get_field(field_name), "many_to_one", False)
    ]
    if any(lookup_values.values()):
        for field_name, values in lookup_values.items():
            for batch in _chunks(list(values)):
                queryset = model.objects.filter(**{f"{field_name}__in": batch})
                if related_lookup_fields:
                    queryset = queryset.select_related(*related_lookup_fields)
                for obj in queryset:
                    for lookup_set in lookup_sets:
                        key = lookup_key_from_object(
                            obj,
                            lookup_set,
                            model_string=model_string,
                            nullable_fields=nullable_lookup_fields,
                        )
                        if key is not None:
                            existing_by_lookup[lookup_set][key] = obj

    create_objects = []
    update_objects = []
    prefix_vrf_ids = set()
    branch_active = _branch_is_active()
    for values in normalized_rows:
        existing = None
        for lookup_set in lookup_sets:
            key = lookup_key_from_values(
                values,
                lookup_set,
                model_string=model_string,
                nullable_fields=nullable_lookup_fields,
            )
            if key is None:
                continue
            existing = existing_by_lookup[lookup_set].get(key)
            if existing is not None:
                break
        if existing is None:
            obj = model(**values)
            _take(runner, obj)
            # The existing-object lookup above already proved this identity is
            # absent, so validate_unique/validate_constraints (a DB query per row)
            # is redundant; a genuine constraint violation still surfaces via the
            # bulk_create IntegrityError -> per-row isolate path. Field validation
            # is kept.
            #
            # A preview skips it. It counts what would change, not whether the
            # write would validate, and under preview a required dependency was
            # deliberately not created - so a device type whose manufacturer is
            # absent fails `full_clean` on a null FK while still being, plainly,
            # a row NetBox does not have. Validation belongs to the apply.
            if not preview:
                obj.full_clean(validate_unique=False, validate_constraints=False)
            create_objects.append(obj)
            if model_string == "ipam.prefix":
                prefix_vrf_ids.add(getattr(values.get("vrf"), "pk", None))
            for lookup_set in lookup_sets:
                key = lookup_key_from_values(
                    values,
                    lookup_set,
                    model_string=model_string,
                    nullable_fields=nullable_lookup_fields,
                )
                if key is not None:
                    existing_by_lookup[lookup_set][key] = obj
            runner.logger.increment_statistics(model_string, outcome="applied")
            runner.events_clearer.increment()
            continue
        _take(runner, existing, preview=preview)
        changed_values = []
        for field_name in fields:
            if field_name in create_only_fields:
                continue
            incoming = values.get(field_name)
            # Use the adapter's value matcher: it compares relations by id and
            # special-cases typed fields (e.g. ipam.prefix IPNetwork vs string),
            # so a re-applied row does not churn just because the stored type
            # differs from the incoming string.
            if not _model_field_value_matches(model, existing, field_name, incoming):
                changed_values.append((field_name, incoming))
        if changed_values and getattr(existing, "pk", None) is not None:
            if model_string == "ipam.prefix":
                prefix_vrf_ids.add(existing.vrf_id)
                prefix_vrf_ids.add(getattr(values.get("vrf"), "pk", None))
            if branch_active:
                # Snapshot only a row that will actually change. On repeat syncs,
                # unchanged rows avoid serializer and relationship queries.
                existing.snapshot()
            for field_name, incoming in changed_values:
                setattr(existing, field_name, incoming)
            # Existing objects already satisfy DB constraints; skip
            # validate_unique/validate_constraints (both issue DB queries).
            existing.clean_fields()
            existing.clean()
            update_objects.append(existing)
            runner.logger.increment_statistics(model_string, outcome="applied")
            runner.events_clearer.increment()
            continue
        runner.logger.increment_statistics(model_string, outcome="unchanged")

    if preview:
        # Everything above this line reads and classifies; everything below it
        # writes. The counts come from the same normalisation, the same lookup
        # and the same field comparison the apply uses, which is the whole point
        # of routing the preview through here.
        return {"creates": len(create_objects), "updates": len(update_objects)}

    from django.db import IntegrityError

    isolated_write = False
    using = _active_write_alias()
    with transaction.atomic(using=using):
        try:
            with transaction.atomic(using=using):
                if create_objects:
                    model.objects.bulk_create(create_objects, batch_size=1000)
                if update_objects:
                    model.objects.bulk_update(
                        update_objects,
                        fields=list(fields),
                        batch_size=1000,
                    )
        except IntegrityError as exc:
            # Name the row before re-raising. Inside a branch this is the only
            # account the operator ever gets, because the isolate path below
            # cannot run and the rebuilt failure line drops the DETAIL.
            annotate_integrity_error(
                exc,
                model,
                create_objects=create_objects,
                update_objects=update_objects,
                using=using,
            )
            if branch_active:
                # Branch rows, ObjectChanges, and ChangeDiffs are one transaction.
                # Do not partially isolate through signal-driven writes on a
                # second connection.
                raise
            isolated_write = True
            # A DB constraint violation rolled the whole batch back. Isolate per row
            # so a single bad row does not fail the entire shard; the offending
            # row(s) become ingestion issues for operator review.
            runner.logger.log_warning(
                f"Bulk write for {model_string} hit a constraint error ({exc}); "
                "retrying the batch row-by-row to isolate the offending row(s).",
                obj=runner.sync,
            )
            # Per-object isolate saves fire post_save, so when staging into a branch
            # they record their own ObjectChanges (CREATE, and UPDATE via the
            # snapshot taken above) — no synthesized emission needed on this path.
            _isolate_bulk_objects(model, create_objects, "create", runner, model_string)
            _isolate_bulk_objects(
                model,
                update_objects,
                "update",
                runner,
                model_string,
                fields=fields,
            )
        if model_string == "ipam.prefix" and (create_objects or update_objects):
            # NetBox's per-row Prefix signal is quadratic for large initial loads.
            # The supported bulk rebuild computes the same cached hierarchy once per
            # affected VRF, then refreshed instances serialize the correct branch state.
            _rebuild_prefix_hierarchies(
                prefix_vrf_ids,
                [*create_objects, *update_objects],
                using=using,
            )
        # Bulk write succeeded and recorded no post_save, so synthesize the branch
        # ObjectChanges the merge replays from (no-op direct-to-main). Isolated saves
        # already emitted their own changes. Evidence is mandatory: any emission
        # error aborts the branch transaction instead of stranding rows.
        if branch_active and not isolated_write:
            emit_branch_object_changes(create_objects, update_objects)
    runner.events_clearer.clear()
    return True


def _canonical_mac(value):
    """NetBox-canonical (upper, colon-expanded) form of a MAC for stable matching.

    Forward emits ``toString(macAddress)`` — often lowercase (``6c:4e:..``) or
    cisco-dot (``6c4e.f637.6380``) — while NetBox normalizes the stored value to
    the upper colon-expanded form (``6C:4E:F6:37:63:80``). Matching on the raw
    Forward string misses the existing row, and since MACAddress has no uniqueness
    constraint, every sync re-creates the same MAC (silent duplication + branch
    churn). Normalize both the existing-index key and the per-row lookup key.
    """
    from netaddr import EUI
    from netaddr import mac_unix_expanded

    try:
        eui = EUI(str(value))
        eui.dialect = mac_unix_expanded
        return str(eui).upper()
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001 - fall back to a stable normalized string
        return str(value).strip().upper()


def _is_parseable_mac(value) -> bool:
    """Whether ``value`` survives the EUI-48 parse the ORM lookup will perform.

    ``MACAddress.mac_address__in`` prepares each element through NetBox's MAC
    field, so a single malformed string raises ``AddrFormatError`` while the
    *query* is being built — before any row is examined. That failed the whole
    batch instead of the one bad row, so a single unparseable MAC from Forward
    took every other MAC in the shard down with it.
    """
    from netaddr import EUI

    try:
        EUI(str(value), version=48)
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001 - unparseable is the answer, not an error
        return False
    return True


def bulk_orm_apply_macaddress(runner, rows: list[dict[str, Any]], *, preview=False):
    from dcim.models import Device
    from dcim.models import Interface
    from dcim.models import MACAddress
    from django.core.exceptions import ValidationError
    from django.db import transaction

    from ..ports.exceptions import ForwardDependencySkipError
    from ..ports.exceptions import ForwardSearchError
    from ..ports.exceptions import ForwardSyncDataError

    interface_content_type = runner._content_type_for(Interface)
    device_names = {
        row.get("device") for row in rows if row.get("device") not in ("", None)
    }
    interface_pairs = {
        (row.get("device"), row.get("interface"))
        for row in rows
        if row.get("device") not in ("", None)
        and row.get("interface") not in ("", None)
    }
    mac_values = {
        row.get("mac") or row.get("mac_address")
        for row in rows
        if (row.get("mac") or row.get("mac_address")) not in ("", None)
    }

    devices_by_name = {}
    for batch in _chunks(list(device_names)):
        for device in _without_vmware_hosts(Device.objects.filter(name__in=batch)):
            devices_by_name[device.name] = device
    interfaces_by_key = _interfaces_by_device_and_name(
        interface_pairs, devices_by_name=devices_by_name
    )
    macs_by_address = {}
    # Two persisted rows can share a canonical MAC. Last-write-wins would pick
    # one arbitrarily and silently write the customer's assignment to whichever
    # row happened to come back last, so record the collision and reject those
    # rows explicitly below.
    ambiguous_mac_keys = set()
    # Only parseable values may enter the lookup; an unparseable one is left for
    # the per-row loop below to reject individually.
    for batch in _chunks([value for value in mac_values if _is_parseable_mac(value)]):
        for mac in MACAddress.objects.filter(mac_address__in=batch):
            key = _canonical_mac(mac.mac_address)
            if key in macs_by_address and macs_by_address[key].pk != mac.pk:
                ambiguous_mac_keys.add(key)
            else:
                macs_by_address[key] = mac

    create_objects = {}
    update_objects = {}
    branch_active = _branch_is_active()
    for row in rows:
        device_name = row.get("device")
        interface_name = row.get("interface")
        mac_address = row.get("mac") or row.get("mac_address")
        if not device_name or not interface_name or not mac_address:
            exc = ForwardSyncDataError(
                "MAC address row is missing required device, interface, or mac identity.",
                model_string="dcim.macaddress",
                context={
                    "required": ("device", "interface", "mac"),
                    "device": device_name,
                    "interface": interface_name,
                },
                data=row,
            )
            runner._mark_dependency_failed("dcim.macaddress", row)
            runner.logger.increment_statistics("dcim.macaddress", outcome="failed")
            runner._record_issue(
                "dcim.macaddress",
                str(exc),
                row,
                exception=exc,
                context=exc.context,
                defaults=exc.defaults,
            )
            continue

        if not _is_parseable_mac(mac_address):
            exc = ForwardSyncDataError(
                f"MAC address `{mac_address}` is not a valid EUI-48 address.",
                model_string="dcim.macaddress",
                context={
                    "device": device_name,
                    "interface": interface_name,
                    "mac": mac_address,
                },
                data=row,
            )
            runner._mark_dependency_failed("dcim.macaddress", row)
            runner.logger.increment_statistics("dcim.macaddress", outcome="failed")
            runner._record_issue(
                "dcim.macaddress",
                str(exc),
                row,
                exception=exc,
                context=exc.context,
                defaults=exc.defaults,
            )
            continue

        device = devices_by_name.get(device_name)
        if device is None:
            key = (device_name,)
            if runner._dependency_failed("dcim.device", key):
                exc = ForwardDependencySkipError(
                    "Skipping MAC assignment because dependency "
                    f"`dcim.device` failed for {key}.",
                    model_string="dcim.macaddress",
                    context={"device": device_name, "interface": interface_name},
                    data=row,
                )
                runner.logger.increment_statistics(
                    "dcim.macaddress",
                    outcome="skipped",
                )
                runner._record_issue(
                    "dcim.macaddress",
                    str(exc),
                    row,
                    exception=exc,
                    context=exc.context,
                    defaults=exc.defaults,
                )
                continue
            exc = ForwardSearchError(
                f"Unable to find device `{device_name}` for MAC assignment.",
                model_string="dcim.macaddress",
                context={"device": device_name, "interface": interface_name},
                data=row,
            )
            runner._mark_dependency_failed("dcim.macaddress", row)
            runner.logger.increment_statistics("dcim.macaddress", outcome="failed")
            runner._record_issue(
                "dcim.macaddress",
                str(exc),
                row,
                exception=exc,
                context=exc.context,
                defaults=exc.defaults,
            )
            continue

        interface = interfaces_by_key.get(
            (device.name, interface_name)
        ) or runner._lookup_interface(device, interface_name)
        if interface is None:
            key = (device.name, interface_name)
            if runner._dependency_failed("dcim.interface", key):
                exc = ForwardDependencySkipError(
                    "Skipping MAC assignment because dependency "
                    f"`dcim.interface` failed for {key}.",
                    model_string="dcim.macaddress",
                    context={"device": device.name, "interface": interface_name},
                    data=row,
                )
                runner.logger.increment_statistics(
                    "dcim.macaddress",
                    outcome="skipped",
                )
                runner._record_issue(
                    "dcim.macaddress",
                    str(exc),
                    row,
                    exception=exc,
                    context=exc.context,
                    defaults=exc.defaults,
                )
                continue
            # A MAC whose target interface was not imported is benign — the same
            # condition the IP path treats as an aggregated skip, not a hard
            # ForwardSearchError "failed" issue. Keep it consistent so a MAC that
            # cannot attach does not paint the model red. (The deeper "why was the
            # interface not imported" is surfaced by the dcim.interface sync, not
            # here.)
            runner._record_aggregated_skip_warning(
                model_string="dcim.macaddress",
                reason="missing-interface",
                warning_message=(
                    f"Skipping MAC address `{row.get('mac')}` on `{device.name}` "
                    f"`{interface_name}` because the target interface was not "
                    "imported."
                ),
            )
            continue

        mac_key = _canonical_mac(mac_address)
        if mac_key in ambiguous_mac_keys:
            # Reported, not failed. The row cannot be applied — we genuinely
            # cannot tell which of the duplicate rows the customer means — but a
            # failed row permanently blocks baseline promotion, and this is a
            # pre-existing data condition in the destination rather than a fault
            # in the change being applied. Failing it would convert a latent
            # duplicate into a stuck sync on a customer's first upgrade. Skipping
            # leaves the assignment unconverged and visible in drift, which the
            # operator can act on without the sync being wedged.
            exc = ForwardSearchError(
                "Ambiguous coalesce lookup for `dcim.macaddress` with "
                f"{{'mac_address': {mac_address!r}}}; the destination holds more "
                "than one MAC row with this canonical address, so the assignment "
                "cannot be attributed to one of them.",
                model_string="dcim.macaddress",
                context={"mac_address": mac_address},
                data=row,
            )
            runner.logger.increment_statistics("dcim.macaddress", outcome="skipped")
            runner._record_issue(
                "dcim.macaddress",
                str(exc),
                row,
                exception=exc,
                context=exc.context,
                defaults=exc.defaults,
            )
            continue
        mac = macs_by_address.get(mac_key)
        if mac is None:
            mac = create_objects.get(mac_key)
        if mac is None:
            if preview:
                # A preview needs the COUNT of creates, not the objects. On the
                # deployment that measured this, constructing the MACAddress and
                # running `full_clean` on rows that are never saved was 55% of
                # this model's comparison time - and this model was 42% of the
                # whole report's. NetBox model construction is what costs: the
                # custom-field machinery queries `extras_customfield` and the
                # clean queries content types, per row.
                #
                # The DELIBERATE trade, decided rather than drifted into: a row
                # `full_clean` would reject is counted here as a create, where
                # the apply counts it failed. That overstates drift for invalid
                # rows - the safe direction, an operator investigates a number
                # that will not converge - and it is the one place preview and
                # apply are ALLOWED to disagree about a row. Pinned by
                # `test_an_invalid_row_counts_as_a_create_under_preview`, so
                # removing the divergence later is a decision, not an accident.
                #
                # The sentinel carries the two attributes a later duplicate row
                # in this batch reads for its unchanged-comparison, and pk=None
                # so the update branch treats it exactly as it treats an
                # unsaved in-memory create.
                from types import SimpleNamespace

                sentinel = SimpleNamespace(
                    pk=None,
                    assigned_object_type_id=interface_content_type.pk,
                    assigned_object_id=interface.pk,
                )
                create_objects[mac_key] = sentinel
                macs_by_address[mac_key] = sentinel
                runner.logger.increment_statistics("dcim.macaddress", outcome="applied")
                runner.events_clearer.increment()
                continue
            mac = MACAddress(
                mac_address=mac_address,
                assigned_object_type=interface_content_type,
                assigned_object_id=interface.pk,
            )
            # Identity proven absent above; skip the per-row validate_unique DB
            # query (constraint violations still surface via isolate).
            try:
                mac.full_clean(validate_unique=False, validate_constraints=False)
            except ValidationError as exc:
                # One invalid row must not abort the whole plan item: the
                # IntegrityError handler below re-raises unconditionally while a
                # branch is active, so without this the sync dies here.
                runner._mark_dependency_failed("dcim.macaddress", row)
                runner.logger.increment_statistics("dcim.macaddress", outcome="failed")
                runner._record_issue(
                    "dcim.macaddress",
                    str(exc),
                    row,
                    exception=exc,
                )
                continue
            create_objects[mac_key] = mac
            macs_by_address[mac_key] = mac
            runner.logger.increment_statistics("dcim.macaddress", outcome="applied")
            runner.events_clearer.increment()
            continue

        # Existing MAC: only write when the interface assignment actually
        # changes, otherwise every sync re-PATCHes unchanged rows.
        if (
            mac.assigned_object_type_id == interface_content_type.pk
            and mac.assigned_object_id == interface.pk
        ):
            runner.logger.increment_statistics("dcim.macaddress", outcome="unchanged")
            continue
        if preview:
            # Same reasoning as the create branch: the count, not the object.
            # The apply's work here - snapshot, mutation, a FULL `full_clean`
            # including the uniqueness query - exists to perform the
            # reassignment, and a preview performs nothing. Same deliberate
            # trade too: a reassignment NetBox would refuse (the MAC is an
            # object's primary) counts as an update here where the apply counts
            # it failed. Overstates drift, never understates it.
            #
            # `update_objects` is keyed by pk exactly as the apply keys it, so
            # duplicate incoming rows for one persisted MAC collapse to one
            # update either way, and a pk-less `mac` (an in-memory create from
            # an earlier duplicate row, or this preview's own sentinel) is
            # skipped here exactly as the apply's `if getattr(mac, "pk", ...)`
            # skips it below.
            if getattr(mac, "pk", None):
                update_objects[mac.pk] = mac
            runner.logger.increment_statistics("dcim.macaddress", outcome="applied")
            runner.events_clearer.increment()
            continue
        # `mac` may be a not-yet-saved in-memory create from an earlier row with
        # the same canonical MAC (duplicate MAC across interfaces/devices — only
        # surfaces at full-network scale); snapshot() touches tags and raises on
        # an unsaved object, so only snapshot already-persisted rows.
        if branch_active and getattr(mac, "pk", None) is not None:
            mac.snapshot()
        original_type_id = mac.assigned_object_type_id
        original_object_id = mac.assigned_object_id
        mac.assigned_object_type = interface_content_type
        mac.assigned_object_id = interface.pk
        try:
            mac.full_clean()
        except ValidationError as exc:
            # NetBox refuses to reassign a MAC that is an object's primary MAC.
            # Restore the assignment and drop the snapshot, or a row that was
            # never written still contributes a prechange snapshot to the branch
            # diff.
            mac.assigned_object_type_id = original_type_id
            mac.assigned_object_id = original_object_id
            if hasattr(mac, "_prechange_snapshot"):
                del mac._prechange_snapshot
            runner._mark_dependency_failed("dcim.macaddress", row)
            runner.logger.increment_statistics("dcim.macaddress", outcome="failed")
            runner._record_issue(
                "dcim.macaddress",
                str(exc),
                row,
                exception=exc,
            )
            continue
        if getattr(mac, "pk", None):
            update_objects[mac.pk] = mac
        runner.logger.increment_statistics("dcim.macaddress", outcome="applied")
        runner.events_clearer.increment()

    if preview:
        # Audited for hidden writes before being wired up: unlike the other
        # bespoke paths, this one touches no model but its own - no cross-model
        # bulk_update, no dependency creation, no deletes - so classifying and
        # returning here leaves NetBox untouched.
        return {"creates": len(create_objects), "updates": len(update_objects)}

    from django.db import IntegrityError

    mac_update_fields = ["assigned_object_type", "assigned_object_id"]
    using = _active_write_alias()
    with transaction.atomic(using=using):
        try:
            with transaction.atomic(using=using):
                if create_objects:
                    MACAddress.objects.bulk_create(
                        list(create_objects.values()),
                        batch_size=1000,
                    )
                if update_objects:
                    MACAddress.objects.bulk_update(
                        list(update_objects.values()),
                        fields=mac_update_fields,
                        batch_size=1000,
                    )
        except IntegrityError as exc:
            # Name the row before re-raising. Inside a branch this is all the
            # operator ever gets: the isolate path below cannot run, and the
            # rebuilt failure line drops the database's own DETAIL.
            annotate_integrity_error(
                exc,
                MACAddress,
                create_objects=list(create_objects.values()),
                update_objects=list(update_objects.values()),
                using=using,
            )
            if branch_active:
                raise
            runner.logger.log_warning(
                f"Bulk write for dcim.macaddress hit a constraint error ({exc}); "
                "retrying row-by-row to isolate the offending row(s).",
                obj=runner.sync,
            )
            _isolate_bulk_objects(
                MACAddress,
                list(create_objects.values()),
                "create",
                runner,
                "dcim.macaddress",
            )
            _isolate_bulk_objects(
                MACAddress,
                list(update_objects.values()),
                "update",
                runner,
                "dcim.macaddress",
                fields=mac_update_fields,
            )
        else:
            if branch_active:
                emit_branch_object_changes(
                    list(create_objects.values()), list(update_objects.values())
                )

    runner.events_clearer.clear()
    return True


def _interface_field_differs(existing, field, value) -> bool:
    """Return True if ``value`` differs from ``existing``'s stored ``field``.

    Relations are compared by id (``<field>_id``) so an incoming related
    instance does not trigger a lazy DB fetch just to compare equality.
    """
    field_obj = existing._meta.get_field(field)
    if field_obj.is_relation:
        incoming_id = value.pk if value is not None else None
        return getattr(existing, f"{field}_id") != incoming_id
    return getattr(existing, field) != value


def bulk_orm_apply_interface(
    runner,
    rows: list[dict[str, Any]],
    *,
    prechange_snapshots: dict[int, Any] | None = None,
    preview: bool = False,
):
    """Batched apply for dcim.interface.

    Plain interfaces are resolved with adapter-parity semantics (device skip/
    fail, optional mtu/speed/description, access/tagged mode + untagged VLAN) and
    written with bulk_create/bulk_update. LAG memberships are resolved after all
    interfaces in the shard have been created, then assigned with one bulk
    update in the same transaction. Existing cabled interfaces becoming LAGs,
    including a parent discovered through a member row, use an isolated atomic
    sequence which removes the cable before changing the type. Existing rows
    load from the DB, so fields absent from a row are written back unchanged
    (no clearing), matching the adapter upsert.
    """
    from dcim.models import Device
    from dcim.models import Interface
    from django.core.exceptions import ObjectDoesNotExist
    from django.core.exceptions import ValidationError
    from django.db import transaction

    from ..ports.exceptions import ForwardDependencySkipError
    from ..ports.exceptions import ForwardSearchError
    from ..ports.diagnostics import is_preexisting_rule_rejection
    from ..ports.interface_naming import canonical_interface_key
    from .sync_interface import _interface_untagged_vlan
    from .sync_interface import stale_cross_site_untagged_vlan
    from .sync_primitives import forget_lookup_object

    update_field_names = [
        "type",
        "enabled",
        "mtu",
        "speed",
        "description",
        "mode",
        "untagged_vlan",
        "lag",
        "parent",
    ]

    def _validate_interface(interface, row, device, written_fields):
        """Validate one interface. Returns "ok", "skipped" or "failed".

        A `ValidationError` raised here used to leave this function, the apply
        engine and the sync itself: it surfaced at `_record_forward_sync_failure`,
        which records phase `sync` with no model and no row. So a single
        interface NetBox would not accept failed an entire customer run of 172
        staged changes, and the only evidence produced named neither the device
        nor the interface — the row-oriented path and the cabled-LAG branch
        below both capture per row, and this loop was the one that did not.

        The caller counts the outcome, because only the caller knows whether an
        outcome slot has already been appended for the row; recording the issue
        happens here so all four call sites cannot describe it differently.

        `written_fields` is what this row actually writes, which decides the
        disposition. `full_clean` validates the whole object, so a rejection can
        name a field the row never touched — an untagged VLAN left behind by a
        device that moved sites is still on the interface when a later sync
        changes only its MTU. Refusing to write is right either way, but calling
        it *our* failure is not: it fails the row's dependents and it is not
        retryable, since nothing about the incoming data can change the answer.
        A rule the catalogue can name, on a field this row does not write, is
        therefore recorded and skipped. Anything else stays a failure.
        """
        # A device created earlier in the same native branch has no row in the
        # main schema. Django's ForeignKey field validation resolves its
        # queryset outside the active branch and rejects that valid branch-only
        # device. The device was already resolved explicitly above and the
        # branch FK enforces it at write time, so validate every other field and
        # the model contract without repeating that cross-schema lookup.
        try:
            interface.full_clean(
                exclude={"device"},
                validate_unique=False,
                validate_constraints=False,
            )
        except ValidationError as exc:
            # The instance was mutated in place before validation, so a cached
            # lookup would hand the rejected state to a later row in this same
            # shard and write it under a different row's outcome.
            forget_lookup_object(runner, interface)
            if is_preexisting_rule_rejection(exc, written_fields):
                runner._record_issue(
                    "dcim.interface",
                    f"Skipping interface `{row.get('name')}` on `{device.name}`: "
                    "NetBox rejects existing state on this interface that the "
                    "sync does not write.",
                    row,
                    exception=exc,
                    context={"device": device.name, "name": row.get("name")},
                    log_level="warning",
                )
                return "skipped"
            runner._mark_dependency_failed("dcim.interface", row)
            runner._record_issue(
                "dcim.interface",
                f"Interface `{row.get('name')}` on device `{device.name}` was "
                "rejected by NetBox validation.",
                row,
                exception=exc,
                context={"device": device.name, "name": row.get("name")},
            )
            return "failed"
        return "ok"

    device_names = {row.get("device") for row in rows if row.get("device")}
    devices_by_name = {}
    for batch in _chunks(list(device_names)):
        for device in _without_vmware_hosts(Device.objects.filter(name__in=batch)):
            devices_by_name[device.name] = device

    create_objects = {}
    update_objects = {}
    # Pending bulk creates indexed by canonical (device.pk, (type, number)) so a
    # second row whose name canonicalizes to one already staged (e.g. Forward
    # emits both ``po9`` and ``Port-channel9``) collapses onto the first instead
    # of staging a duplicate the lookup can't yet see (it isn't committed).
    pending_canonical = {}
    # Existing cabled interfaces becoming LAGs retain the established
    # cable-removal behavior through an isolated branch transaction. Ordinary
    # LAG memberships are collected and resolved in a second bulk phase.
    cabled_lag_rows = []
    lag_links = []
    # Subinterface rows (`parent` names another interface on the device). The
    # link is written after the create, because bulk_create needs the parent's
    # pk and row order is query order, so a child can precede its parent.
    parent_links = []
    subinterface_objects = set()
    # Names claimed by a top-level row in this batch, in either spelling. A
    # subinterface row never takes one, whichever row arrives first.
    top_level_names = set()
    for top_row in rows:
        if not top_row.get("parent"):
            top_level_names.add((top_row.get("device"), top_row.get("name")))
            canon = canonical_interface_key(top_row.get("name") or "")
            if canon is not None:
                top_level_names.add((top_row.get("device"), canon))
    row_outcomes = []
    snapshotted_pks = set()

    def _snapshot_once(interface):
        pk = getattr(interface, "pk", None)
        if not branch_active or pk is None or pk in snapshotted_pks:
            return
        # A cabled row becoming a LAG was snapshotted by the caller while its
        # cable was still attached. Reuse that snapshot so the staged update
        # keeps the cable release; re-snapshotting here would capture the
        # already-cleared cable and merge would drop it from the diff.
        carried = (prechange_snapshots or {}).get(pk)
        if carried is not None:
            interface._prechange_snapshot = carried
        else:
            interface.snapshot()
        snapshotted_pks.add(pk)

    def _apply_cabled_lag_row(row, cabled_interface):
        # Keep cable deletion and the row's complete bulk mutation/evidence on
        # the branch alias in one transaction. The cable's normal model signals
        # still run, but request tracking is suppressed because evidence is
        # emitted explicitly on the same alias before recursively applying the
        # now-uncabled row through this bulk path.
        from netbox.context import current_request

        try:
            with transaction.atomic(using=_active_write_alias()):
                cable = getattr(cabled_interface, "cable", None)
                if cable is None:
                    return bulk_orm_apply_interface(runner, [row])
                # Snapshot while the cable is still attached. The staged update
                # only carries fields that differ from its prechange snapshot,
                # so a snapshot taken after the delete hides the cable release
                # and merge applies `type=lag` to a row main still shows cabled,
                # which NetBox rejects.
                _snapshot_once(cabled_interface)
                cabled_snapshot = getattr(cabled_interface, "_prechange_snapshot", None)
                if branch_active:
                    emit_branch_object_changes([], [], [cable])
                request_token = current_request.set(None)
                try:
                    tenant_scope.get().guard_delete(runner.sync, cable)
                    cable.delete()
                finally:
                    current_request.reset(request_token)
                cabled_interface.cable_id = None
                cabled_interface._state.fields_cache.pop("cable", None)
                forget_lookup_object(runner, cabled_interface)
                # Carry the still-cabled snapshot onto whichever instance the
                # re-apply resolves, so the cable release stays in the diff.
                return bulk_orm_apply_interface(
                    runner,
                    [row],
                    prechange_snapshots={cabled_interface.pk: cabled_snapshot},
                )
        except ForwardDependencySkipError as exc:
            runner.logger.increment_statistics("dcim.interface", outcome="skipped")
            runner._record_issue(
                "dcim.interface",
                str(exc),
                row,
                exception=exc,
                context=getattr(exc, "context", None),
                defaults=getattr(exc, "defaults", None),
            )
        except JobTimeoutException:
            raise
        except (ForwardSearchError, Exception) as exc:  # noqa: BLE001
            forget_lookup_object(runner, cabled_interface)
            runner._mark_dependency_failed("dcim.interface", row)
            runner.logger.increment_statistics("dcim.interface", outcome="failed")
            runner._record_issue(
                "dcim.interface",
                str(exc),
                row,
                exception=exc,
                context=getattr(exc, "context", None),
                defaults=getattr(exc, "defaults", None),
            )

    def _reject_lag_self_parent(row, device):
        exc = ForwardSearchError(
            f"Interface `{row['name']}` on device `{device.name}` cannot be "
            "its own LAG parent.",
            model_string="dcim.interface",
            context={
                "device": device.name,
                "name": row["name"],
                "lag": row.get("lag"),
            },
            data=row,
        )
        runner._mark_dependency_failed("dcim.interface", row)
        runner.logger.increment_statistics("dcim.interface", outcome="failed")
        runner._record_issue(
            "dcim.interface",
            str(exc),
            row,
            exception=exc,
            context=getattr(exc, "context", None),
        )

    branch_active = _branch_is_active()
    for row in rows:
        device_name = row.get("device")
        try:
            device = devices_by_name.get(device_name) or runner._get_device_by_name(
                device_name
            )
        except ObjectDoesNotExist:
            key = (device_name,)
            if runner._dependency_failed("dcim.device", key):
                runner.logger.increment_statistics("dcim.interface", outcome="skipped")
                runner._record_issue(
                    "dcim.interface",
                    f"Skipping interface `{row.get('name')}` because dependency "
                    f"`dcim.device` failed for {key}.",
                    row,
                    exception=ForwardDependencySkipError(
                        "dependency dcim.device failed",
                        model_string="dcim.interface",
                    ),
                )
                continue
            runner._mark_dependency_failed("dcim.interface", row)
            runner.logger.increment_statistics("dcim.interface", outcome="failed")
            runner._record_issue(
                "dcim.interface",
                f"Unable to find device `{device_name}` for interface "
                f"`{row.get('name')}`.",
                row,
                exception=ForwardSearchError(
                    f"device {device_name} not found",
                    model_string="dcim.interface",
                ),
            )
            continue

        existing = runner._lookup_interface(device, row["name"])

        # `(device, name)` is the identity, so a subinterface row named like a
        # top-level interface would rewrite that interface (type, enabled,
        # parent). Never overwrite one: skip the row and say so.
        parentless_existing = existing is not None and existing.parent_id is None
        if row.get("parent") and (
            parentless_existing
            or (device_name, row["name"]) in top_level_names
            or (device_name, canonical_interface_key(row["name"])) in top_level_names
        ):
            runner._mark_dependency_failed("dcim.interface", row)
            runner.logger.increment_statistics("dcim.interface", outcome="skipped")
            runner._record_issue(
                "dcim.interface",
                f"Skipping subinterface `{row['name']}` on device `{device.name}`"
                " because a top-level interface already has that name.",
                row,
                exception=ForwardDependencySkipError(
                    "subinterface name collides with a top-level interface",
                    model_string="dcim.interface",
                    dependency="dcim.interface",
                    reason=(
                        "subinterface-name-taken-by-parentless-interface"
                        if parentless_existing
                        else "subinterface-name-taken-by-top-level-row"
                    ),
                    netbox_pk=existing.pk if parentless_existing else None,
                ),
            )
            continue

        # Reject raw or canonically equivalent self-parenting before the member
        # enters any create/update collection. Otherwise `Po1` with
        # `lag=Port-channel1` is reported failed but still written.
        if row.get("lag"):
            name_key = canonical_interface_key(row["name"])
            lag_key = canonical_interface_key(row["lag"])
            if row["lag"] == row["name"] or (
                name_key is not None and name_key == lag_key
            ):
                _reject_lag_self_parent(row, device)
                continue

            existing_parent = runner._lookup_interface(device, row["lag"])
            if (
                existing_parent is not None
                and existing_parent.type != "lag"
                and getattr(existing_parent, "cable", None) is not None
            ):
                cabled_lag_rows.append((row, existing_parent))
                continue

        # Cable removal remains deliberately row-oriented; it is destructive
        # and uncommon, unlike ordinary LAG membership at customer scale.
        needs_cabled_conversion = (
            row.get("type") == "lag"
            and existing is not None
            and getattr(existing, "cable", None) is not None
        )
        if needs_cabled_conversion:
            cabled_lag_rows.append((row, existing))
            continue

        defaults = {
            "device": device,
            "name": row["name"],
            "type": row["type"],
            "enabled": row["enabled"],
        }
        if row.get("mtu") not in ("", None):
            defaults["mtu"] = row["mtu"]
        if row.get("speed") not in ("", None):
            defaults["speed"] = row["speed"]
        if row.get("description") not in (None, ""):
            defaults["description"] = row["description"]
        if row.get("mode") in {"access", "tagged"}:
            defaults["mode"] = row["mode"]
            found_vlan, vlan = _interface_untagged_vlan(runner, device, row)
            if found_vlan:
                defaults["untagged_vlan"] = vlan

        if existing is None:
            key = (device.pk, row["name"])
            canon = canonical_interface_key(row["name"])
            canon_key = (device.pk, canon) if canon is not None else None
            interface = create_objects.get(key)
            if interface is None and canon_key is not None:
                # A differently-spelled but canonically-equal name already staged
                # for this device (po9 vs Port-channel9): reuse it, don't dup.
                interface = pending_canonical.get(canon_key)
            if interface is None:
                interface = Interface(**defaults)
                # Identity proven absent above; skip the per-row validate_unique
                # DB query (constraint violations still surface via isolate).
                # Every field of a new interface is written by this row, so a
                # rejection here is always ours and never pre-existing state.
                # `_validate_interface` runs `full_clean`, which a preview does
                # not need and which dominated this model's cost: at 16,000
                # first-sync rows it was 29,139 ms / 9,000 queries against
                # 1,467 ms / 36 without it. Constructing the Interface is
                # CHEAP - it is the validation that queries, so unlike the
                # macaddress path the object is still built and still flows
                # into LAG resolution unchanged.
                #
                # Same deliberate, pinned divergence as macaddress: a row
                # `full_clean` would reject counts here as a create rather than
                # failed. Overstates drift, never understates it. Held by
                # `test_an_invalid_row_counts_as_a_create_under_preview` in
                # `test_drift_comparison`.
                disposition = (
                    "ok"
                    if preview
                    else _validate_interface(interface, row, device, set(defaults))
                )
                if disposition != "ok":
                    # No outcome slot has been appended for this row yet, so the
                    # tail loop will not count it; count it here as the
                    # device-not-found paths above do.
                    runner.logger.increment_statistics(
                        "dcim.interface", outcome=disposition
                    )
                    continue
                create_objects[key] = interface
                if canon_key is not None:
                    pending_canonical[canon_key] = interface
            outcome = ["applied"]
            row_outcomes.append(outcome)
            if row.get("lag"):
                lag_links.append((row, device, interface, outcome))
            if row.get("parent"):
                subinterface_objects.add(id(interface))
                parent_links.append((row, device, interface, outcome))
            continue

        # An untagged VLAN left behind by a device that moved sites makes NetBox
        # refuse EVERY write to the interface, including one that only changes
        # its MTU. This row supplied no valid VLAN for the device's site, so the
        # old site's VLAN cannot be kept: clear it and let the row converge.
        if "untagged_vlan" not in defaults and stale_cross_site_untagged_vlan(
            runner, existing, device
        ):
            defaults["untagged_vlan"] = None

        # NetBox lets only a virtual interface (or a channel subinterface) have a
        # parent. A row Forward lists as a top-level, non-virtual interface
        # that NetBox still holds as a subinterface (Forward reclassified it)
        # cannot be written until the old parent link is dropped: it would be
        # rejected for a field the row does not carry. The row says the
        # interface has no parent, so clear it and let the row converge, as for
        # a stale untagged VLAN above.
        # NetBox's own rule (Interface.clean): only a virtual interface, or one
        # bound to a channel of its parent (`channel_id`), may have a parent.
        if (
            existing.parent_id is not None
            and not row.get("parent")
            and defaults.get("type") != "virtual"
            and getattr(existing, "channel_id", None) is None
        ):
            defaults["parent"] = None

        # Existing interface: only write when a field actually changes,
        # otherwise every sync re-PATCHes unchanged interfaces.
        changed_values = []
        for field, value in defaults.items():
            if _interface_field_differs(existing, field, value):
                changed_values.append((field, value))
        outcome = ["unchanged"]
        row_outcomes.append(outcome)
        if changed_values:
            if not preview:
                # Skipped under preview because the snapshot exists solely to
                # feed the branch diff of a write that never happens, and the
                # mutation solely to stage that write. `changed_values` already
                # decided the row differs.
                #
                # Honest scope, having tried to justify it more strongly and
                # failed: this is NOT fixing a laundering bug like the one in
                # `_ensure_fhrp_vip`. Duplicate rows for one interface are
                # deduplicated upstream, so no second row ever reads the
                # mutated object, and no test written here could distinguish
                # the two behaviours. Nor is it measurable - 36 queries either
                # way on the shapes benchmarked. It stands on being work a
                # preview provably does not need, and nothing more.
                _snapshot_once(existing)
                for field, value in changed_values:
                    setattr(existing, field, value)
            disposition = (
                "ok"
                if preview
                else _validate_interface(
                    existing, row, device, {field for field, _ in changed_values}
                )
            )
            if disposition != "ok":
                # The outcome slot is already appended, so the tail loop counts
                # this row; marking it here would count it twice.
                outcome[0] = disposition
                continue
            update_objects[existing.pk] = existing
            outcome[0] = "applied"
        if row.get("lag"):
            lag_links.append((row, device, existing, outcome))
        if row.get("parent"):
            subinterface_objects.add(id(existing))
            parent_links.append((row, device, existing, outcome))

    # Resolve every subinterface parent against this shard's pending creates and
    # the existing DB rows. A parent that is nowhere is not synthesised (unlike a
    # LAG): the subinterface is skipped and its IPs skip with it.
    # Links written after the create, because the parent has no pk until then.
    # A new child with an existing parent is given it before the create.
    created_child_links = []
    for row, device, child, outcome in parent_links:
        parent_name = row["parent"]
        parent = create_objects.get((device.pk, parent_name))
        if parent is None:
            canon = canonical_interface_key(parent_name)
            if canon is not None:
                parent = pending_canonical.get((device.pk, canon))
        if parent is None:
            parent = runner._lookup_interface(device, parent_name)
        if parent is None or parent is child or id(parent) in subinterface_objects:
            if getattr(child, "pk", None) is None:
                create_objects.pop((device.pk, row["name"]), None)
                canon = canonical_interface_key(row["name"])
                if canon is not None:
                    pending_canonical.pop((device.pk, canon), None)
            else:
                # Skipped means not written, even if another field changed.
                update_objects.pop(child.pk, None)
                forget_lookup_object(runner, child)
            runner._mark_dependency_failed("dcim.interface", row)
            runner._record_issue(
                "dcim.interface",
                f"Skipping subinterface `{row['name']}` on device `{device.name}`"
                f" because its parent interface `{parent_name}` was not found.",
                row,
                exception=ForwardDependencySkipError(
                    "subinterface parent not found",
                    model_string="dcim.interface",
                    dependency="dcim.interface",
                    reason=(
                        "subinterface-parent-is-itself"
                        if parent is child
                        else (
                            "subinterface-parent-is-a-subinterface"
                            if parent is not None
                            else "subinterface-parent-not-found"
                        )
                    ),
                    netbox_pk=getattr(child, "pk", None),
                ),
            )
            outcome[0] = "skipped"
            # A rejected child must not come back through the LAG pass, which
            # would write an existing one or bulk_update an unsaved new one.
            lag_links[:] = [link for link in lag_links if link[3] is not outcome]
            continue
        if child.pk is None:
            if parent.pk is None:
                created_child_links.append((child, parent, row, outcome))
            else:
                child.parent = parent
            continue
        if child.parent_id == parent.pk and parent.pk is not None:
            continue
        # An existing child whose parent changed (or whose parent is itself
        # still to be created) is an update, so it is snapshotted, written with
        # the other updates and reported to the branch.
        if not preview:
            _snapshot_once(child)
            if parent.pk is not None:
                child.parent = parent
            else:
                created_child_links.append((child, parent, row, outcome))
        update_objects[child.pk] = child
        outcome[0] = "applied"

    def child_was_created(child):
        return any(child is created for created in create_objects.values())

    def _link_created_children():
        """Write the parent of every child whose parent had no pk at resolve time."""
        pairs = []
        for child, parent, row, outcome in created_child_links:
            if child.pk is None:
                continue
            if parent.pk is None:
                # The parent's own save failed. Left in place with no parent, the
                # next sync would take the child for a top-level interface and
                # skip it for good, so remove it and report it.
                if outcome[0] != "applied" or not child_was_created(child):
                    continue
                Interface.objects.filter(pk=child.pk).delete()
                runner._mark_dependency_failed("dcim.interface", row)
                runner._record_issue(
                    "dcim.interface",
                    f"Subinterface `{row['name']}` on device `{child.device.name}`"
                    f" was not kept because its parent `{row['parent']}` could "
                    "not be saved.",
                    row,
                    exception=ForwardDependencySkipError(
                        "subinterface parent could not be saved",
                        model_string="dcim.interface",
                        dependency="dcim.interface",
                        reason="subinterface-parent-not-saved",
                    ),
                )
                outcome[0] = "failed"
                continue
            pairs.append((child, parent))
        for child, parent in pairs:
            child.parent = parent
        if pairs:
            Interface.objects.bulk_update(
                [child for child, _ in pairs], fields=["parent"], batch_size=1000
            )

    # Resolve every LAG relationship against the existing DB rows and this
    # shard's pending creates. The adapter creates a missing parent as a minimal
    # enabled LAG; preserve that behavior, but do it once per parent.
    resolved_lag_links = []
    for row, device, member, outcome in lag_links:
        lag_name = row["lag"]
        parent = create_objects.get((device.pk, lag_name))
        if parent is None:
            canon = canonical_interface_key(lag_name)
            if canon is not None:
                parent = pending_canonical.get((device.pk, canon))
        if parent is None:
            parent = runner._lookup_interface(device, lag_name)
        if parent is None:
            parent = Interface(
                device=device,
                name=lag_name,
                type="lag",
                enabled=True,
                mtu=None,
                description="",
                speed=None,
            )
            # The member row is what gets recorded: the parent is synthesised
            # here and has no row of its own, so attributing the rejection to
            # the member is the only attribution available. Every field of that
            # synthesised parent is written here.
            disposition = _validate_interface(
                parent,
                row,
                device,
                {"device", "name", "type", "enabled", "mtu", "description", "speed"},
            )
            if disposition != "ok":
                outcome[0] = disposition
                continue
            create_objects[(device.pk, lag_name)] = parent
            canon = canonical_interface_key(lag_name)
            if canon is not None:
                pending_canonical[(device.pk, canon)] = parent
            outcome[0] = "applied"
        elif parent.type != "lag":
            _snapshot_once(parent)
            parent.type = "lag"
            disposition = _validate_interface(parent, row, device, {"type"})
            if disposition != "ok":
                outcome[0] = disposition
                continue
            if getattr(parent, "pk", None) is not None:
                update_objects[parent.pk] = parent
            outcome[0] = "applied"

        if parent is member:
            # Canonical spellings can identify the same interface even when the
            # raw strings differ. Treat that as the same invalid self-parent as
            # an exact spelling.
            runner._mark_dependency_failed("dcim.interface", row)
            runner._record_issue(
                "dcim.interface",
                f"Interface `{row['name']}` on device `{device.name}` cannot be "
                "its own LAG parent.",
                row,
                exception=ForwardSearchError(
                    "interface cannot be its own LAG parent",
                    model_string="dcim.interface",
                ),
            )
            outcome[0] = "failed"
            continue

        if parent.pk is None or member.lag_id != parent.pk:
            _snapshot_once(member)
            if getattr(member, "pk", None) is not None:
                update_objects[member.pk] = member
            outcome[0] = "applied"
            resolved_lag_links.append((member, parent))

    if preview:
        # Two things make this path different from the others.
        #
        # It defers its per-row statistics to the end of the function instead of
        # incrementing inline, so a preview has to emit them here or the shim
        # sees nothing and reports zero drift.
        #
        # And the cabled-LAG conversions below are skipped outright. Each one
        # deletes a cable and re-enters this function, which is the one thing a
        # read-only measurement must not do. Those rows are still counted: an
        # existing cabled interface becoming a LAG is unambiguously a change to
        # a row NetBox already has, so it counts as an update. They are counted
        # without being performed, which is the whole distinction. They cannot
        # double-count, because both branches that fill `cabled_lag_rows`
        # `continue` before reaching `create_objects` or `update_objects`.
        for (outcome,) in row_outcomes:
            runner.logger.increment_statistics("dcim.interface", outcome=outcome)
        return {
            "creates": len(create_objects),
            "updates": len(update_objects) + len(cabled_lag_rows),
        }

    from django.db import IntegrityError

    using = _active_write_alias()
    with transaction.atomic(using=using):
        try:
            with transaction.atomic(using=using):
                if create_objects:
                    Interface.objects.bulk_create(
                        list(create_objects.values()), batch_size=1000
                    )
                created_lag_members = []
                for member, parent in resolved_lag_links:
                    member.lag = parent
                    if member.pk in update_objects:
                        continue
                    created_lag_members.append(member)
                if update_objects:
                    Interface.objects.bulk_update(
                        list(update_objects.values()),
                        fields=update_field_names,
                        batch_size=1000,
                    )
                if created_lag_members:
                    Interface.objects.bulk_update(
                        created_lag_members,
                        fields=["lag"],
                        batch_size=1000,
                    )
                _link_created_children()
        except IntegrityError as exc:
            # Name the row before re-raising. Inside a branch this is all the
            # operator ever gets: the isolate path below cannot run, and the
            # rebuilt failure line drops the database's own DETAIL.
            annotate_integrity_error(
                exc,
                Interface,
                create_objects=list(create_objects.values()),
                update_objects=list(update_objects.values()),
                using=using,
            )
            if branch_active:
                raise
            runner.logger.log_warning(
                f"Bulk write for dcim.interface hit a constraint error ({exc}); "
                "retrying row-by-row to isolate the offending row(s).",
                obj=runner.sync,
            )
            _isolate_bulk_objects(
                Interface,
                list(create_objects.values()),
                "create",
                runner,
                "dcim.interface",
            )
            _isolate_bulk_objects(
                Interface,
                list(update_objects.values()),
                "update",
                runner,
                "dcim.interface",
                fields=update_field_names,
            )
            # The isolate path saves rows one at a time, so a child whose parent
            # was created in the same shard still needs its link written.
            _link_created_children()
        else:
            if branch_active:
                emit_branch_object_changes(
                    list(create_objects.values()), list(update_objects.values())
                )

    # Reflect freshly-created interfaces in the runner lookup caches so the
    # deferred LAG rows (and any later same-run lookup) resolve them instead of
    # re-creating them off a stale negative-cache entry. Clear every negative for
    # a device that just gained an interface (cheap; negatives are only a hint)
    # so a canonically-equivalent spelling can no longer short-circuit to None.
    created = [iface for iface in create_objects.values() if getattr(iface, "pk", None)]
    if created:
        created_device_pks = {iface.device_id for iface in created}
        runner._missing_interface_by_device_name_cache = {
            miss_key
            for miss_key in runner._missing_interface_by_device_name_cache
            if miss_key[0] not in created_device_pks
        }
        for iface in created:
            dev_pk = iface.device_id
            runner._interface_by_device_name_cache[(dev_pk, iface.name)] = iface
            canon = canonical_interface_key(iface.name)
            if canon is not None:
                device_map = runner._interface_canonical_cache.get(dev_pk)
                if device_map is not None:
                    device_map.setdefault(canon, iface)

    # Apply isolated cabled conversions after unrelated rows are committed. Each
    # conversion re-enters this bulk path after its cable is removed, so its
    # parent/member/evidence state is all-or-nothing without slowing ordinary
    # LAG memberships.
    for row, cabled_lag_parent in cabled_lag_rows:
        _apply_cabled_lag_row(row, cabled_lag_parent)

    for (outcome,) in row_outcomes:
        runner.logger.increment_statistics("dcim.interface", outcome=outcome)
        if outcome == "applied":
            runner.events_clearer.increment()

    runner.events_clearer.clear()
    return True


def _device_field_differs(existing, field, value):
    if field in {"site", "role", "device_type", "platform"}:
        return getattr(existing, f"{field}_id") != (value.pk if value else None)
    return getattr(existing, field) != value


def bulk_orm_apply_device(runner, rows: list[dict[str, Any]], *, preview=False):
    """Batched apply for dcim.device with adapter-parity semantics.

    The clean common case — a device whose site/role/device-type (and optional
    platform) are already staged by their own workloads immediately before
    dcim.device, with no virtual-chassis membership — is resolved by batch FK
    lookup and written with bulk_create/bulk_update + branch ObjectChange
    synthesis. Opt-in device scope tags are resolved once and their missing
    TaggedItem relations are bulk-created before final Device serialization.
    Rows that need adapter sequencing (a missing parent the adapter would create
    on demand or virtual-chassis membership) delegate row-by-row to
    ``apply_dcim_device`` so their behavior stays byte-for-byte identical.
    Existing devices are written only when a field actually changes.
    """
    from dcim.models import Device
    from dcim.models import DeviceRole
    from dcim.models import DeviceType
    from dcim.models import Platform
    from dcim.models import Site
    from django.db import IntegrityError
    from django.db import transaction
    from django.db.models import Q
    from django.utils.text import slugify
    from extras.models import Tag
    from extras.models import TaggedItem

    from ..ports.exceptions import ForwardDependencySkipError
    from ..ports.exceptions import ForwardSearchError
    from .sync_device import _scope_tags_enabled
    from .sync_device import _VMWARE_TAG_SLUG
    from .sync_device import apply_dcim_device
    from .sync_device import hold_vmware_host_row
    from .sync_device import record_device_identity_candidate

    # `name` is written too. An exact-name match never changes it, so this was
    # never needed - until a case-only match: without it the device is matched,
    # its new spelling set in memory, and silently not saved, leaving a drift
    # that reappears on every run.
    update_field_names = [
        "name",
        "site",
        "role",
        "device_type",
        "platform",
        "serial",
        "status",
    ]

    def _delegate(row):
        try:
            apply_dcim_device(runner, row)
            runner.logger.increment_statistics("dcim.device", outcome="applied")
        except ForwardDependencySkipError as exc:
            runner.logger.increment_statistics("dcim.device", outcome="skipped")
            runner._record_issue(
                "dcim.device",
                str(exc),
                row,
                exception=exc,
                context=getattr(exc, "context", None),
                defaults=getattr(exc, "defaults", None),
            )
        except JobTimeoutException:
            raise
        except (ForwardSearchError, Exception) as exc:  # noqa: BLE001
            runner._mark_dependency_failed("dcim.device", row)
            runner.logger.increment_statistics("dcim.device", outcome="failed")
            runner._record_issue(
                "dcim.device",
                str(exc),
                row,
                exception=exc,
                context=getattr(exc, "context", None),
                defaults=getattr(exc, "defaults", None),
            )

    scope_tags_enabled = _scope_tags_enabled(runner)
    scope_tags_by_name = {}
    scope_names = set()
    if scope_tags_enabled:
        scope_names = {
            tag_name
            for row in rows
            for tag_name in runner._scope_matched_tags.get(row.get("name"), [])
        }

    # Endpoint-only platforms are absent from the network.devices-backed
    # Platform map. Their NQE rows explicitly mark manufacturer ownership as
    # authoritative (the Platform identity is the canonical manufacturer), so
    # repair/create those few dependencies before the bulk lookup indexes them.
    for row in rows:
        if row.get("platform") and row.get("platform_manufacturer_authoritative"):
            runner._ensure_platform(
                {
                    "name": row["platform"],
                    "slug": row.get("platform_slug"),
                    "manufacturer": row.get("manufacturer"),
                    "manufacturer_slug": row.get("manufacturer_slug"),
                },
                manufacturer_authoritative=True,
            )

    def _index(model, slug_values, name_values):
        objs = []
        for batch in _chunks(list(slug_values)):
            objs.extend(model.objects.filter(slug__in=batch))
        for batch in _chunks(list(name_values)):
            objs.extend(model.objects.filter(name__in=batch))
        by_slug, by_name = {}, {}
        for obj in objs:
            if obj.slug:
                by_slug[obj.slug] = obj
            if obj.name:
                by_name[obj.name] = obj
        return by_slug, by_name

    site_slug_v = {r.get("site_slug") for r in rows if r.get("site_slug")}
    site_name_v = {r.get("site") for r in rows if r.get("site")}
    sites_by_slug, sites_by_name = _index(Site, site_slug_v, site_name_v)
    role_slug_v = {r.get("role_slug") for r in rows if r.get("role_slug")}
    role_name_v = {r.get("role") for r in rows if r.get("role")}
    roles_by_slug, roles_by_name = _index(DeviceRole, role_slug_v, role_name_v)
    plat_slug_v = {r.get("platform_slug") for r in rows if r.get("platform_slug")}
    plat_name_v = {r.get("platform") for r in rows if r.get("platform")}
    plats_by_slug, plats_by_name = _index(Platform, plat_slug_v, plat_name_v)
    # DeviceType has no `name`; it is keyed by slug and `model`.
    dt_slug_v = {r.get("device_type_slug") for r in rows if r.get("device_type_slug")}
    dt_model_v = {r.get("device_type") for r in rows if r.get("device_type")}
    dts = []
    for batch in _chunks(list(dt_slug_v)):
        dts.extend(
            DeviceType.objects.filter(slug__in=batch).select_related("manufacturer")
        )
    for batch in _chunks(list(dt_model_v)):
        dts.extend(
            DeviceType.objects.filter(model__in=batch).select_related("manufacturer")
        )
    dt_by_slug = {}
    dt_by_model = {}
    for device_type in dts:
        manufacturer_keys = {
            device_type.manufacturer.slug,
            device_type.manufacturer.name,
        }
        for manufacturer_key in manufacturer_keys:
            if device_type.slug:
                dt_by_slug[(manufacturer_key, device_type.slug)] = device_type
            if device_type.model:
                dt_by_model[(manufacturer_key, device_type.model)] = device_type

    # Indexed by LOWERCASED name, because that is how NetBox decides two
    # devices are the same one: `dcim_device_unique_name_site_tenant` is
    # `UniqueConstraint(Lower("name"), "site")`. This used to fetch and match
    # by exact name, so a device Forward reports as `CORE-SW-01` against a
    # stored `core-sw-01` in the same site was classified as NEW - and the
    # database then refused the whole `bulk_create` on that constraint, taking
    # the sync down with it. A hostname whose case changed on the device was
    # enough. One query per chunk, as before; the exact match is still
    # preferred below, so nothing that matched before matches differently.
    from django.db.models.functions import Lower

    existing_by_folded_name = defaultdict(list)
    existing_device_names = {r["name"] for r in rows if r.get("name")}
    for batch in _chunks(sorted({name.lower() for name in existing_device_names})):
        for device in Device.objects.annotate(_forward_lname=Lower("name")).filter(
            _forward_lname__in=batch
        ):
            existing_by_folded_name[device.name.lower()].append(device)
    # A VMware sync's ESXi host is never matched by the device sync: a row with its name
    # is held, as the adapter holds it.
    vmware_host_names = set()
    for batch in _chunks(sorted({name.lower() for name in existing_device_names})):
        vmware_host_names.update(
            name.lower()
            for name in Device.objects.annotate(_forward_lname=Lower("name"))
            .filter(_forward_lname__in=batch, tags__slug=_VMWARE_TAG_SLUG)
            .values_list("name", flat=True)
        )

    # One writer per field: on a node device the Kubernetes step placed (both of its
    # owner tags), that step owns `role`, so the row's role is not written there, as the
    # adapter does.
    from dcim.models import DeviceRole

    from ..ports.kubernetes_ownership import kubernetes_node_role_ids

    kubernetes_role_ids = kubernetes_node_role_ids(existing_device_names)
    kubernetes_roles = DeviceRole.objects.in_bulk(
        set(kubernetes_role_ids.values()) - {None}
    )

    # A device whose site was relabeled in Forward reports under the SAME name
    # at a DIFFERENT site than the one already stored. Matched on (name, site)
    # alone, that miss used to create a second device rather than move the
    # existing one - stranding the old copy (still holding its primary IP,
    # any manual cables/journal) with no Forward-side match ever again.
    #
    # `ForwardDeviceIdentity` is this sync's own record of which NetBox
    # device it means by a given name; identity is finalized in main, so
    # read it there the same way `sync_ipam._release_plan` does. A device
    # this sync has never bound to any name is "unbound" - eligible to move
    # only when it is the SINGLE other-site device sharing the row's name, so
    # a coincidental same-name device elsewhere is never guessed at.
    from ..ports.models import ForwardDeviceIdentity

    # `runner.sync` is `_NullSync()` (drift_comparison.py) for the dependency
    # preview's structural "every model, no raising" check, or an unset
    # `Mock()` attribute in tests exercising an unrelated path - neither is a
    # real `ForwardSync` row, and a `Mock`'s auto-generated `.pk` is a Mock,
    # not None, so `is not None` alone is not enough. Real apply calls always
    # carry a saved sync with an integer pk; skip these two queries entirely
    # (there is nothing to look a relabel candidate up against anyway) rather
    # than let the ORM try to coerce a non-integer into an `id` value.
    sync_pk = getattr(runner.sync, "pk", None)
    if existing_device_names and isinstance(sync_pk, int):
        identity_device_by_name = dict(
            ForwardDeviceIdentity.objects.using("default")
            .filter(sync_id=sync_pk, source_device_key__in=existing_device_names)
            .values_list("source_device_key", "device_id")
        )
    else:
        identity_device_by_name = {}
    candidate_device_ids = [
        device.pk for devices in existing_by_folded_name.values() for device in devices
    ]
    if candidate_device_ids:
        bound_device_ids_any_sync = set(
            ForwardDeviceIdentity.objects.using("default")
            .filter(device_id__in=candidate_device_ids)
            .values_list("device_id", flat=True)
        )
    else:
        bound_device_ids_any_sync = set()

    def _relabel_move_candidate(name, site_pk):
        """(device_to_move, hold_reason) for a row with no same-site match.

        Exactly one of the two is set. `device_to_move` is None with no
        `hold_reason` when there is simply no other-site device sharing the
        name - the normal "this is a new device" case, unchanged. A
        `hold_reason` means a same-name device exists elsewhere but this sync
        will not guess which device the row means; the row is recorded as an
        issue and skipped rather than risking a second create.
        """
        candidates = [
            device
            for device in existing_by_folded_name.get(name.lower(), [])
            if device.site_id != site_pk
        ]
        if not candidates:
            return None, None
        bound_pk = identity_device_by_name.get(name)
        if bound_pk is not None:
            for device in candidates:
                if device.pk == bound_pk:
                    return device, None
            return None, (
                f"this sync's device identity for `{name}` (pk {bound_pk}) is "
                f"not among the same-named devices found at other sites"
            )
        if len(candidates) > 1:
            return None, (
                f"`{name}` exists at {len(candidates)} other sites with no "
                f"identity binding to disambiguate"
            )
        candidate = candidates[0]
        if candidate.pk in bound_device_ids_any_sync:
            return None, (
                f"the only same-named device at another site (pk {candidate.pk}) "
                f"is bound to a different sync"
            )
        return candidate, None

    create_objects = {}
    update_objects = {}
    identity_devices = {}
    row_devices = []
    row_outcomes = []
    branch_active = _branch_is_active()
    snapshotted_device_ids = set()

    def _snapshot_device_once(device):
        if (
            branch_active
            and getattr(device, "pk", None) is not None
            and device.pk not in snapshotted_device_ids
        ):
            device.snapshot()
            snapshotted_device_ids.add(device.pk)

    for row in rows:
        if not row.get("name"):
            runner.logger.increment_statistics("dcim.device", outcome="failed")
            runner._record_issue(
                "dcim.device", "Bulk ORM device row missing `name`.", row
            )
            continue
        if row["name"].lower() in vmware_host_names:
            hold_vmware_host_row(runner, row)
            runner.logger.increment_statistics("dcim.device", outcome="skipped")
            continue
        site = sites_by_slug.get(row.get("site_slug")) or sites_by_name.get(
            row.get("site")
        )
        role = roles_by_slug.get(row.get("role_slug")) or roles_by_name.get(
            row.get("role")
        )
        if row["name"].lower() in kubernetes_role_ids:
            role = (
                kubernetes_roles.get(kubernetes_role_ids[row["name"].lower()]) or role
            )
        device_type = None
        manufacturer_keys = (
            row.get("manufacturer_slug"),
            row.get("manufacturer"),
        )
        for manufacturer_key in manufacturer_keys:
            if not manufacturer_key:
                continue
            device_type = dt_by_slug.get(
                (manufacturer_key, row.get("device_type_slug"))
            ) or dt_by_model.get((manufacturer_key, row.get("device_type")))
            if device_type is not None:
                break
        platform = None
        wants_platform = bool(row.get("platform"))
        if wants_platform:
            platform = plats_by_slug.get(row.get("platform_slug")) or plats_by_name.get(
                row.get("platform")
            )
        # Anything needing adapter sequencing keeps exact parity via the adapter:
        # a parent not pre-staged (adapter creates it) or virtual-chassis rows.
        if (
            site is None
            or role is None
            or device_type is None
            or (wants_platform and platform is None)
            or row.get("virtual_chassis")
        ):
            _delegate(row)
            continue

        defaults = {
            "name": row["name"],
            "site": site,
            "role": role,
            "device_type": device_type,
            "platform": platform,
            "status": row["status"],
        }
        if row.get("serial") not in (None, ""):
            defaults["serial"] = row["serial"]
        try:
            same_site = [
                device
                for device in existing_by_folded_name.get(row["name"].lower(), [])
                if device.site_id == site.pk
            ]
            # Exact name first, so an estate holding both `core-sw-01` and
            # `CORE-SW-01` in one site (possible when their tenants differ)
            # resolves exactly as it always did. Only when nothing matches
            # exactly does a case-only difference count as the same device -
            # which the update below then renames to Forward's spelling.
            matching = [
                device for device in same_site if device.name == row["name"]
            ] or same_site
            if len(matching) > 1:
                raise ForwardSearchError(
                    f"Multiple NetBox devices named `{row['name']}` exist in "
                    f"site `{site.name}`.",
                    model_string="dcim.device",
                    context={"name": row["name"], "site": site.name},
                    data=row,
                )
            existing = matching[0] if matching else None
            if existing is None:
                relabel_candidate, relabel_hold_reason = _relabel_move_candidate(
                    row["name"], site.pk
                )
                if relabel_hold_reason is not None:
                    runner._mark_dependency_failed("dcim.device", row)
                    runner.logger.increment_statistics("dcim.device", outcome="failed")
                    runner._record_issue(
                        "dcim.device",
                        f"Holding device `{row['name']}` at site `{site.name}`; "
                        f"{relabel_hold_reason}. Not creating a duplicate.",
                        row,
                    )
                    continue
                if relabel_candidate is not None:
                    # Move rather than create: this row's device is the same
                    # device Forward now reports under a different site.
                    # `existing_by_folded_name` is keyed by folded name across
                    # ALL sites, so the update path below (which already moves
                    # `site` and calls `clear_cross_site_untagged_vlans`) is
                    # reused unchanged from here.
                    existing_by_folded_name[row["name"].lower()] = [
                        d
                        for d in existing_by_folded_name[row["name"].lower()]
                        if d.pk != relabel_candidate.pk
                    ] + [relabel_candidate]
                    existing = relabel_candidate
                else:
                    create_key = (row["name"], site.pk)
                    device = create_objects.get(create_key)
                    if device is None:
                        device = Device(**defaults)
                        _take(runner, device)
                        device.full_clean(
                            validate_unique=False, validate_constraints=False
                        )
                        create_objects[create_key] = device
                    outcome = ["applied"]
                    row_outcomes.append(outcome)
                    row_devices.append((row, device, outcome))
                    continue
            identity_devices[existing.pk] = existing
            _take(runner, existing, preview=preview)
            changed_values = []
            for field, value in defaults.items():
                if _device_field_differs(existing, field, value):
                    changed_values.append((field, value))
            if not changed_values:
                outcome = ["unchanged"]
                row_outcomes.append(outcome)
                row_devices.append((row, existing, outcome))
                continue
            _snapshot_device_once(existing)
            for field, value in changed_values:
                setattr(existing, field, value)
            existing.full_clean()
            if getattr(existing, "pk", None):
                update_objects[existing.pk] = existing
            outcome = ["applied"]
            row_outcomes.append(outcome)
            row_devices.append((row, existing, outcome))
        except JobTimeoutException:
            raise
        except Exception as exc:  # noqa: BLE001 - isolate one device, keep staging
            # e.g. a device deleted in main while the branch modifies it, or any
            # per-row validation conflict: record the issue + mark the dependency
            # failed so child interfaces/IPs skip cleanly, and keep the sync going.
            runner._mark_dependency_failed("dcim.device", row)
            runner.logger.increment_statistics("dcim.device", outcome="failed")
            runner._record_issue(
                "dcim.device",
                f"Skipping device `{row.get('name')}`; isolated after apply "
                f"error: {exc}",
                row,
                exception=exc,
            )
            continue

    using = _active_write_alias()

    def _ensure_scope_tags_in_transaction():
        """Resolve scope tags without framework signal writes on another alias."""
        if not scope_tags_enabled or not scope_names:
            return {}
        created = []
        updated = []
        resolved = {}
        for name in sorted(scope_names):
            slug = slugify(name)
            if not slug:
                resolved[name] = None
                continue
            matches = list(
                Tag.objects.using(using)
                .filter(Q(name=name) | Q(slug=slug))
                .order_by("pk")[:2]
            )
            if len(matches) > 1:
                raise ForwardSearchError(
                    f"Multiple NetBox tags match scope tag `{name}` / `{slug}`.",
                    model_string="extras.taggeditem",
                    context={"name": name, "slug": slug},
                )
            if not matches:
                tag = Tag(name=name, slug=slug, color="9e9e9e")
                tag.full_clean(validate_unique=False, validate_constraints=False)
                created.append(tag)
                resolved[name] = tag
                continue
            tag = matches[0]
            changed = False
            for field_name, value in (
                ("name", name),
                ("slug", slug),
                ("color", "9e9e9e"),
            ):
                if getattr(tag, field_name) == value:
                    continue
                if branch_active and not changed:
                    tag.snapshot()
                setattr(tag, field_name, value)
                changed = True
            if changed:
                tag.full_clean(validate_unique=False, validate_constraints=False)
                updated.append(tag)
            resolved[name] = tag
        if created:
            Tag.objects.using(using).bulk_create(created, batch_size=1000)
        if updated:
            Tag.objects.using(using).bulk_update(
                updated,
                fields=["name", "slug", "color"],
                batch_size=1000,
            )
        if branch_active and (created or updated):
            emit_branch_object_changes(created, updated)

        cache = getattr(runner, "_scope_tag_objs", None)
        if not isinstance(cache, dict):
            cache = runner._scope_tag_objs = {}
        cache.update(resolved)
        slug_cache = getattr(runner, "_tag_by_slug_cache", None)
        name_cache = getattr(runner, "_tag_by_name_cache", None)
        for tag in resolved.values():
            if tag is None:
                continue
            if isinstance(slug_cache, dict):
                slug_cache[tag.slug] = tag
            if isinstance(name_cache, dict):
                name_cache[tag.name] = tag
        return {name: tag for name, tag in resolved.items() if tag is not None}

    if preview:
        # Every write this path performs - the scope Tags, the Devices, and the
        # TaggedItem assignments - happens inside the transaction below, and
        # `_ensure_scope_tags_in_transaction` is called from within it rather
        # than during classification. So returning here performs none of them,
        # and no classification result depends on them having happened.
        #
        # Statistics are emitted first for the same reason as in the interface
        # path: this function defers them to the end via `row_outcomes`, so a
        # bare return would leave the shim seeing no rows and reporting zero
        # drift for the largest model in the estate.
        for (outcome,) in row_outcomes:
            runner.logger.increment_statistics("dcim.device", outcome=outcome)
        return {"creates": len(create_objects), "updates": len(update_objects)}

    with transaction.atomic(using=using):
        try:
            with transaction.atomic(using=using):
                # Tag creation is part of the same atomic branch mutation as
                # Device, TaggedItem, and ObjectChange writes. An assignment or
                # evidence failure must not leave an orphan managed Tag change.
                scope_tags_by_name = _ensure_scope_tags_in_transaction()
                if create_objects:
                    Device.objects.bulk_create(
                        list(create_objects.values()), batch_size=1000
                    )
                if update_objects:
                    Device.objects.bulk_update(
                        list(update_objects.values()),
                        fields=update_field_names,
                        batch_size=1000,
                    )
                    # `bulk_update` runs neither `save()` nor `clean()`, so a
                    # device written here is never revalidated - and its
                    # interfaces keep an untagged VLAN from whatever site it
                    # had before. One query for the batch; see the helper.
                    from ..ports.writer_services import clear_cross_site_untagged_vlans

                    clear_cross_site_untagged_vlans(
                        runner, list(update_objects), using=using
                    )

                if scope_tags_enabled and scope_tags_by_name:
                    device_content_type = runner._content_type_for(Device)
                    created_device_ids = {
                        device.pk for device in create_objects.values()
                    }
                    wanted = []
                    for row, device, outcome in row_devices:
                        for name in runner._scope_matched_tags.get(row["name"], []):
                            tag = scope_tags_by_name.get(name)
                            if tag is not None:
                                wanted.append((device, tag, outcome))
                    device_ids = {device.pk for device, _, _ in wanted}
                    tag_ids = {tag.pk for _, tag, _ in wanted}
                    existing_assignments = set()
                    if device_ids and tag_ids:
                        existing_assignments = set(
                            TaggedItem.objects.using(using)
                            .filter(
                                content_type=device_content_type,
                                object_id__in=device_ids,
                                tag_id__in=tag_ids,
                            )
                            .values_list("object_id", "tag_id")
                        )
                    assignment_objects = []
                    seen_assignments = set(existing_assignments)
                    for device, tag, outcome in wanted:
                        key = (device.pk, tag.pk)
                        if key in seen_assignments:
                            continue
                        if device.pk not in created_device_ids:
                            _snapshot_device_once(device)
                            update_objects[device.pk] = device
                        assignment_objects.append(
                            TaggedItem(
                                content_type=device_content_type,
                                object_id=device.pk,
                                tag=tag,
                            )
                        )
                        runner._device_tag_ids_cache.setdefault(device.pk, set()).add(
                            tag.pk
                        )
                        seen_assignments.add(key)
                        outcome[0] = "applied"
                    if assignment_objects:
                        TaggedItem.objects.using(using).bulk_create(
                            assignment_objects,
                            batch_size=1000,
                        )
        except IntegrityError as exc:
            # Name the row before re-raising. Inside a branch this is all the
            # operator ever gets: the isolate path below cannot run, and the
            # rebuilt failure line drops the database's own DETAIL.
            annotate_integrity_error(
                exc,
                Device,
                create_objects=list(create_objects.values()),
                update_objects=list(update_objects.values()),
                using=using,
            )
            if branch_active:
                raise
            runner.logger.log_warning(
                f"Bulk write for dcim.device hit a constraint error ({exc}); retrying "
                "row-by-row to isolate the offending row(s).",
                obj=runner.sync,
            )
            _isolate_bulk_objects(
                Device,
                list(create_objects.values()),
                "create",
                runner,
                "dcim.device",
            )
            _isolate_bulk_objects(
                Device,
                list(update_objects.values()),
                "update",
                runner,
                "dcim.device",
                fields=update_field_names,
            )
        else:
            if branch_active:
                emit_branch_object_changes(
                    list(create_objects.values()), list(update_objects.values())
                )

    for device in list(create_objects.values()) + list(identity_devices.values()):
        if getattr(device, "pk", None):
            record_device_identity_candidate(runner, device)

    for (outcome,) in row_outcomes:
        runner.logger.increment_statistics("dcim.device", outcome=outcome)
        if outcome == "applied":
            runner.events_clearer.increment()

    runner.events_clearer.clear()
    return True


def bulk_orm_apply_ipaddress(runner, rows: list[dict[str, Any]], *, preview=False):
    """Batched apply for ipam.ipaddress with adapter-parity semantics.

    Mirrors ``apply_ipam_ipaddress`` (sync_ipam.py) row-for-row — device and
    interface resolution, dependency skip/fail, network-id/broadcast skips, VRF
    ensure, and the null-VRF net_host vs (address, vrf) coalesce — but collects
    resolved IPAddress objects and writes them with bulk_create/bulk_update at
    the end instead of saving per row. The apply-engine decision limits this
    path to the parity-tested model set.
    """
    import operator
    from functools import reduce
    from ipaddress import ip_interface

    from dcim.models import Device
    from dcim.models import Interface
    from ipam.models import IPAddress
    from django.core.exceptions import ObjectDoesNotExist
    from django.db import transaction
    from django.db.models import Q

    from ..ports.exceptions import ForwardDependencySkipError
    from ..ports.exceptions import ForwardSearchError
    from .sync_ipam import primary_ip_holder_release_plan
    from .sync_ipam import record_unowned_primary_ip_holder_skip

    interface_ct = runner._content_type_for(Interface)
    update_field_names = [
        "address",
        "vrf",
        "status",
        "assigned_object_type",
        "assigned_object_id",
    ]

    device_names = {row.get("device") for row in rows if row.get("device")}
    interface_pairs = {
        (row.get("device"), row.get("interface"))
        for row in rows
        if row.get("device") and row.get("interface")
    }
    devices_by_name = {}
    for batch in _chunks(list(device_names)):
        for device in _without_vmware_hosts(Device.objects.filter(name__in=batch)):
            devices_by_name[device.name] = device
    interfaces_by_key = _interfaces_by_device_and_name(
        interface_pairs, devices_by_name=devices_by_name
    )

    # Pre-ensure VRFs once (the adapter ensures-or-creates per row).
    vrf_by_name = {}
    for vrf_name in {row.get("vrf") for row in rows if row.get("vrf")}:
        vrf_by_name[vrf_name] = runner._ensure_vrf(
            {
                "name": vrf_name,
                "rd": None,
                "description": "",
                "enforce_unique": False,
            },
            update_existing=False,
        )

    # Pre-fetch existing IPs keyed by (host_ip, vrf_id) for net_host coalesce.
    host_ips = set()
    for row in rows:
        try:
            host_ips.add(str(ip_interface(row["address"]).ip))
        except (KeyError, ValueError):
            continue
    existing_by_key = {}
    if host_ips:
        for batch in _chunks(list(host_ips)):
            host_filter = reduce(
                operator.or_, (Q(address__net_host=host) for host in batch)
            )
            # order_by("pk") + first-wins so a duplicate global IP (same host,
            # same VRF) resolves to the lowest pk deterministically.
            for ip in exclude_context_copies(
                IPAddress.objects.filter(host_filter)
            ).order_by("pk"):
                key = (str(ip.address.ip), ip.vrf_id)
                if key not in existing_by_key:
                    existing_by_key[key] = ip

    create_objects = {}
    update_objects = {}
    released_primary_devices = {}
    branch_active = _branch_is_active()

    for row in rows:
        device_name = row.get("device")
        interface_name = row.get("interface")
        try:
            device = devices_by_name.get(device_name) or runner._get_device_by_name(
                device_name
            )
        except ObjectDoesNotExist:
            key = (device_name,)
            if runner._dependency_failed("dcim.device", key):
                runner.logger.increment_statistics("ipam.ipaddress", outcome="skipped")
                runner._record_issue(
                    "ipam.ipaddress",
                    f"Skipping IP assignment because dependency `dcim.device` "
                    f"failed for {key}.",
                    row,
                    exception=ForwardDependencySkipError(
                        "dependency dcim.device failed",
                        model_string="ipam.ipaddress",
                    ),
                )
                continue
            runner._mark_dependency_failed("ipam.ipaddress", row)
            runner.logger.increment_statistics("ipam.ipaddress", outcome="failed")
            runner._record_issue(
                "ipam.ipaddress",
                f"Unable to find device `{device_name}` for IP assignment.",
                row,
                exception=ForwardSearchError(
                    f"device {device_name} not found",
                    model_string="ipam.ipaddress",
                ),
            )
            continue

        interface = interfaces_by_key.get(
            (device.name, interface_name)
        ) or runner._lookup_interface(device, interface_name)
        if interface is None:
            key = (device.name, interface_name)
            if runner._dependency_failed("dcim.interface", key):
                runner.logger.increment_statistics("ipam.ipaddress", outcome="skipped")
                runner._record_issue(
                    "ipam.ipaddress",
                    f"Skipping IP assignment because dependency `dcim.interface` "
                    f"failed for {key}.",
                    row,
                    exception=ForwardDependencySkipError(
                        "dependency dcim.interface failed",
                        model_string="ipam.ipaddress",
                    ),
                )
                continue
            runner._record_aggregated_skip_warning(
                model_string="ipam.ipaddress",
                reason="missing-interface",
                warning_message=(
                    f"Skipping IP address `{row['address']}` on `{device.name}` "
                    f"`{interface_name}` because the target interface was not "
                    "imported."
                ),
            )
            continue

        skip_reason = runner._ipaddress_assignment_skip_reason(row["address"])
        if skip_reason:
            reason_label = {
                "network-id": "subnet network IDs",
                "broadcast-address": "broadcast addresses",
            }[skip_reason]
            runner._record_aggregated_skip_warning(
                model_string="ipam.ipaddress",
                reason=skip_reason,
                warning_message=(
                    f"Skipping IP address `{row['address']}` on `{device.name}` "
                    f"`{interface_name}` because NetBox cannot assign "
                    f"{reason_label} to interfaces."
                ),
            )
            continue

        vrf = vrf_by_name.get(row.get("vrf")) if row.get("vrf") else None
        vrf_id = vrf.pk if vrf is not None else None
        host_ip = str(ip_interface(row["address"]).ip)
        lookup_key = (host_ip, vrf_id)

        ip = existing_by_key.get(lookup_key) or create_objects.get(lookup_key)
        if ip is None:
            ip = IPAddress(
                address=row["address"],
                vrf=vrf,
                status=row["status"],
                role=role_for_new_address(runner, row["address"], vrf),
            )
            _take(runner, ip)
            # Assign through the descriptor so the generic-FK fields_cache is
            # primed. Passing assigned_object_type/_id to the constructor leaves
            # it cold, and IPAddress.clean() then refetches the interface and its
            # device - two queries per created row. `interfaces_by_key` is built
            # with select_related("device"), so the cached object satisfies
            # clean()'s parent_object walk without touching the database.
            ip.assigned_object = interface
            # NetBox records _original_assigned_object_* in __init__ to detect
            # reassignment of a *persisted* IP away from an object whose primary
            # IP it is. On a never-saved row that check is dead logic - it ends
            # up comparing None to None - but it still costs the device and
            # interface queries above. Clear it so clean() skips the block.
            ip._original_assigned_object_id = None
            ip._original_assigned_object_type_id = None
            # Identity proven absent above; skip the per-row validate_unique DB
            # query (constraint violations still surface via isolate). IPAddress
            # has no unique global constraint here, so behaviour is unchanged.
            ip.full_clean(validate_unique=False, validate_constraints=False)
            create_objects[lookup_key] = ip
            existing_by_key[lookup_key] = ip
            runner.logger.increment_statistics("ipam.ipaddress", outcome="applied")
            runner.events_clearer.increment()
            continue

        _take(runner, ip, preview=preview)
        changed_values = []
        if str(ip.address) != str(row["address"]):
            changed_values.append(("address", row["address"]))
        if ip.vrf_id != vrf_id:
            changed_values.append(("vrf", vrf))
        if ip.status != row["status"]:
            changed_values.append(("status", row["status"]))
        if ip.assigned_object_type_id != interface_ct.pk:
            changed_values.append(("assigned_object_type", interface_ct))
        if ip.assigned_object_id != interface.pk:
            changed_values.append(("assigned_object_id", interface.pk))
        if not changed_values:
            runner.logger.increment_statistics("ipam.ipaddress", outcome="unchanged")
            continue
        # `ip` may be a not-yet-saved in-memory create from an earlier duplicate
        # row. Snapshot only a persisted object that will actually change.
        if branch_active and ip.pk is not None:
            ip.snapshot()
        primary_plan = primary_ip_holder_release_plan(
            runner,
            ip,
            destination_device_id=device.pk,
        )
        # Same gate as the row adapter, so the two engines cannot disagree about
        # which rows are stageable. Only a move can trip the destination rule;
        # a status- or address-only update must not be skipped.
        if primary_plan["unowned_holder_ids"] and any(
            field in ("assigned_object_type", "assigned_object_id")
            for field, _value in changed_values
        ):
            record_unowned_primary_ip_holder_skip(
                runner,
                ip_pk=ip.pk,
                holder_pks=primary_plan["unowned_holder_ids"],
                destination_device_pk=device.pk,
            )
            runner.logger.increment_statistics("ipam.ipaddress", outcome="skipped")
            continue
        for previous_owner, primary_fields in primary_plan["releases"]:
            tracked = released_primary_devices.get(previous_owner.pk)
            if tracked is None:
                released_primary_devices[previous_owner.pk] = (
                    previous_owner,
                    set(primary_fields),
                )
            else:
                tracked[1].update(primary_fields)
        for field, value in changed_values:
            setattr(ip, field, value)
        if getattr(ip, "pk", None):
            # Field-level validation only on update. IPAddress.clean() runs the
            # global-duplicate check, which would raise when a pre-existing
            # duplicate global IP exists for the same host; the adapter updates via
            # save(update_fields=...) with no clean() at all, so skipping clean()
            # here keeps the two engines consistent and avoids failing the row.
            ip.clean_fields()
            update_objects[ip.pk] = ip
        runner.logger.increment_statistics("ipam.ipaddress", outcome="applied")
        runner.events_clearer.increment()

    if preview:
        # Every direct write in this path - the released-primary Device
        # bulk_update as well as the IPAddress create and update - is inside the
        # block below, so returning here performs none of them.
        #
        # The VRF upsert this path also performs is NOT reached by that, because
        # it happens during classification through `runner._ensure_vrf`. The
        # preview runner overrides that method with a lookup, which is why the
        # shim is a write firewall rather than a convenience: a write behind a
        # runner call is neutralised by construction, and an unshimmed method
        # raises rather than writing.
        return {"creates": len(create_objects), "updates": len(update_objects)}

    from django.db import IntegrityError

    using = _active_write_alias()
    with transaction.atomic(using=using):
        try:
            with transaction.atomic(using=using):
                if released_primary_devices:
                    Device.objects.bulk_update(
                        [
                            device
                            for device, _fields in released_primary_devices.values()
                        ],
                        fields=["primary_ip4", "primary_ip6"],
                        batch_size=1000,
                    )
                if create_objects:
                    IPAddress.objects.bulk_create(
                        list(create_objects.values()), batch_size=1000
                    )
                if update_objects:
                    IPAddress.objects.bulk_update(
                        list(update_objects.values()),
                        fields=update_field_names,
                        batch_size=1000,
                    )
        except IntegrityError as exc:
            # Name the row before re-raising. Inside a branch this is all the
            # operator ever gets: the isolate path below cannot run, and the
            # rebuilt failure line drops the database's own DETAIL.
            annotate_integrity_error(
                exc,
                IPAddress,
                create_objects=list(create_objects.values()),
                update_objects=list(update_objects.values()),
                using=using,
            )
            if branch_active:
                raise
            runner.logger.log_warning(
                f"Bulk write for ipam.ipaddress hit a constraint error ({exc}); "
                "retrying row-by-row to isolate the offending row(s).",
                obj=runner.sync,
            )
            _isolate_bulk_objects(
                IPAddress,
                list(create_objects.values()),
                "create",
                runner,
                "ipam.ipaddress",
            )
            _isolate_bulk_objects(
                IPAddress,
                list(update_objects.values()),
                "update",
                runner,
                "ipam.ipaddress",
                fields=update_field_names,
            )
        else:
            if branch_active:
                emit_branch_object_changes(
                    list(create_objects.values()),
                    list(update_objects.values())
                    + [device for device, _fields in released_primary_devices.values()],
                )

    runner.events_clearer.clear()
    return True


def bulk_orm_apply_virtualchassis(runner, rows: list[dict[str, Any]]):
    # VirtualChassis staging is a two-phase write (the chassis plus member-device
    # reassignments) and is low-volume, so it is not worth synthesizing branch
    # ObjectChanges for. When staging into a branch, defer to the adapter
    # (per-object saves fire post_save -> tracked branch changes) by returning
    # False so the engine falls back to runner._apply_model_rows.
    if _branch_is_active():
        return False
    from dcim.models import Device
    from dcim.models import VirtualChassis
    from django.core.exceptions import ValidationError
    from django.db import IntegrityError
    from django.db import transaction

    from ..ports.exceptions import ForwardDependencySkipError
    from ..ports.exceptions import ForwardSearchError
    from ..ports.exceptions import ForwardSyncDataError

    usable_rows = []
    vc_names = set()
    device_names = set()
    for row in rows:
        vc_name = row.get("vc_name") or row.get("name")
        if row.get("device") and not row.get("vc_position"):
            runner._record_aggregated_skip_warning(
                model_string="dcim.virtualchassis",
                reason="virtual-chassis-without-position",
                warning_message=(
                    "Skipping incomplete virtual chassis assignment for device "
                    f"`{row['device']}` because the row has virtual chassis "
                    "membership but no `vc_position`."
                ),
            )
            runner.logger.increment_statistics(
                "dcim.virtualchassis",
                outcome="skipped",
            )
            continue
        if not vc_name:
            exc = ValidationError("Virtual chassis row is missing `vc_name`.")
            runner.logger.increment_statistics(
                "dcim.virtualchassis",
                outcome="failed",
            )
            runner._record_issue(
                "dcim.virtualchassis",
                str(exc),
                row,
                exception=exc,
                context={"required": ("vc_name", "name")},
            )
            continue
        usable_rows.append((row, vc_name))
        vc_names.add(vc_name)
        if row.get("device"):
            device_names.add(row["device"])

    if not usable_rows:
        runner.events_clearer.clear()
        return True

    existing_vcs = {}
    for batch in _chunks(list(vc_names)):
        for vc in VirtualChassis.objects.filter(name__in=batch):
            existing_vcs[vc.name] = vc
    existing_devices = {}
    for batch in _chunks(list(device_names)):
        for device in _without_vmware_hosts(Device.objects.filter(name__in=batch)):
            existing_devices[device.name] = device
    create_vcs = []
    update_vcs = []
    vcs_by_name = dict(existing_vcs)

    for row, vc_name in usable_rows:
        domain = row.get("vc_domain", row.get("domain", ""))
        vc = vcs_by_name.get(vc_name)
        if vc is None:
            vc = VirtualChassis(name=vc_name, domain=domain)
            try:
                vc.full_clean()
            except JobTimeoutException:
                raise
            except Exception as exc:  # noqa: BLE001 - isolate one row
                runner._record_issue(
                    "dcim.virtualchassis",
                    "Virtual-chassis row failed validation; isolated so the "
                    f"shard continues: {exc}",
                    row,
                    exception=exc,
                )
                runner.logger.increment_statistics(
                    "dcim.virtualchassis", outcome="failed"
                )
                continue
            create_vcs.append(vc)
            vcs_by_name[vc_name] = vc
            continue
        if vc.domain != domain:
            previous_domain = vc.domain
            vc.domain = domain
            try:
                vc.full_clean()
            except JobTimeoutException:
                raise
            except Exception as exc:  # noqa: BLE001 - isolate one row
                vc.domain = previous_domain
                if vc in create_vcs:
                    create_vcs.remove(vc)
                    vcs_by_name.pop(vc_name, None)
                if vc in update_vcs:
                    update_vcs.remove(vc)
                runner._record_issue(
                    "dcim.virtualchassis",
                    "Virtual-chassis row failed validation; isolated so the "
                    f"shard continues: {exc}",
                    row,
                    exception=exc,
                )
                runner.logger.increment_statistics(
                    "dcim.virtualchassis", outcome="failed"
                )
                continue
            update_vcs.append(vc)

    try:
        with transaction.atomic():
            if create_vcs:
                VirtualChassis.objects.bulk_create(create_vcs, batch_size=1000)
            if update_vcs:
                VirtualChassis.objects.bulk_update(
                    update_vcs,
                    fields=["domain"],
                    batch_size=1000,
                )
    except IntegrityError as exc:
        runner.logger.log_warning(
            f"Bulk write for dcim.virtualchassis hit a constraint error ({exc}); "
            "retrying row-by-row to isolate the offending row(s).",
            obj=runner.sync,
        )
        _isolate_bulk_objects(
            VirtualChassis,
            create_vcs,
            "create",
            runner,
            "dcim.virtualchassis",
        )
        _isolate_bulk_objects(
            VirtualChassis,
            update_vcs,
            "update",
            runner,
            "dcim.virtualchassis",
            fields=["domain"],
        )

    vcs_by_name = {}
    for batch in _chunks(list(vc_names)):
        for vc in VirtualChassis.objects.filter(name__in=batch):
            vcs_by_name[vc.name] = vc
    occupied_positions = {}
    virtual_chassis_ids = [
        vc.pk for vc in vcs_by_name.values() if getattr(vc, "pk", None)
    ]
    for batch in _chunks(virtual_chassis_ids):
        for device in Device.objects.filter(
            virtual_chassis_id__in=batch,
            vc_position__isnull=False,
        ):
            occupied_positions[(device.virtual_chassis_id, device.vc_position)] = device
    devices_to_update = []

    for row, vc_name in usable_rows:
        vc = vcs_by_name.get(vc_name)
        if vc is None:
            continue
        if not row.get("device"):
            runner.logger.increment_statistics(
                "dcim.virtualchassis",
                outcome="applied",
            )
            runner.events_clearer.increment()
            continue

        device_name = row["device"]
        device = existing_devices.get(device_name)
        if device is None:
            key = (device_name,)
            if runner._dependency_failed("dcim.device", key):
                exc = ForwardDependencySkipError(
                    "Skipping virtual chassis assignment because dependency "
                    f"`dcim.device` failed for {key}.",
                    model_string="dcim.virtualchassis",
                    context={"device": device_name},
                    data=row,
                )
                runner.logger.increment_statistics(
                    "dcim.virtualchassis",
                    outcome="skipped",
                )
                runner._record_issue(
                    "dcim.virtualchassis",
                    str(exc),
                    row,
                    exception=exc,
                    context=exc.context,
                    defaults=exc.defaults,
                )
                continue
            exc = ForwardSearchError(
                f"Unable to find device `{device_name}` for virtual chassis assignment.",
                model_string="dcim.virtualchassis",
                context={"device": device_name},
                data=row,
            )
            runner._mark_dependency_failed("dcim.virtualchassis", row)
            runner.logger.increment_statistics(
                "dcim.virtualchassis",
                outcome="failed",
            )
            runner._record_issue(
                "dcim.virtualchassis",
                str(exc),
                row,
                exception=exc,
                context=exc.context,
                defaults=exc.defaults,
            )
            continue

        position = row["vc_position"]
        position_key = (vc.pk, position)
        position_conflict = occupied_positions.get(position_key)
        if position_conflict is not None and position_conflict.pk != device.pk:
            exc = ForwardSyncDataError(
                f"Virtual chassis `{vc_name}` already has device "
                f"`{position_conflict.name}` at position `{position}`.",
                model_string="dcim.virtualchassis",
                context={
                    "device": device_name,
                    "virtual_chassis": vc_name,
                    "vc_position": position,
                    "conflicting_device": position_conflict.name,
                },
                data=row,
            )
            runner._mark_dependency_failed("dcim.virtualchassis", row)
            runner.logger.increment_statistics(
                "dcim.virtualchassis",
                outcome="failed",
            )
            runner._record_issue(
                "dcim.virtualchassis",
                str(exc),
                row,
                exception=exc,
                context=exc.context,
                defaults=exc.defaults,
            )
            continue

        if device.virtual_chassis_id == vc.pk and device.vc_position == position:
            # Already a member at this position — don't re-PATCH every sync.
            occupied_positions[position_key] = device
            runner.logger.increment_statistics(
                "dcim.virtualchassis",
                outcome="unchanged",
            )
            continue
        device.virtual_chassis = vc
        device.vc_position = position
        device.full_clean()
        devices_to_update.append(device)
        occupied_positions[position_key] = device
        runner.logger.increment_statistics(
            "dcim.virtualchassis",
            outcome="applied",
        )
        runner.events_clearer.increment()

    try:
        with transaction.atomic():
            if devices_to_update:
                Device.objects.bulk_update(
                    devices_to_update,
                    fields=["virtual_chassis", "vc_position"],
                    batch_size=1000,
                )
    except IntegrityError as exc:
        runner.logger.log_warning(
            f"Bulk device membership write for dcim.virtualchassis hit a "
            f"constraint error ({exc}); retrying row-by-row to isolate the "
            "offending row(s).",
            obj=runner.sync,
        )
        _isolate_bulk_objects(
            Device,
            devices_to_update,
            "update",
            runner,
            "dcim.virtualchassis",
            fields=["virtual_chassis", "vc_position"],
        )

    runner.events_clearer.clear()
    return True


# Encodes a null value for a nullable identity field (e.g. ipam.prefix global
# table where vrf is None) so it still forms a stable, matchable lookup key
# instead of bailing to None (which would create duplicates).
LOOKUP_NULL_SENTINEL = "\x00null"


def lookup_key_from_object(obj, lookup_set, *, model_string=None, nullable_fields=()):
    return _build_lookup_key(
        lambda field_name: getattr(obj, field_name, None),
        lookup_set,
        model_string,
        nullable_fields,
    )


def lookup_key_from_values(
    values, lookup_set, *, model_string=None, nullable_fields=()
):
    return _build_lookup_key(values.get, lookup_set, model_string, nullable_fields)


def _build_lookup_key(getter, lookup_set, model_string, nullable_fields):
    parts = []
    for field_name in lookup_set:
        value = _normalize_lookup_component(
            model_string, field_name, getter(field_name)
        )
        if value in ("", None):
            if field_name in nullable_fields:
                parts.append(LOOKUP_NULL_SENTINEL)
                continue
            return None
        parts.append(str(value))
    return "|".join(parts)


def _normalize_lookup_component(model_string, field_name, value):
    if hasattr(value, "pk"):
        return value.pk
    # NetBox stores ipam.prefix as a canonical CIDR IPNetwork (host bits cleared
    # on save), while incoming rows are raw strings — normalize both sides so the
    # lookup key matches regardless of input form.
    if (
        model_string == "ipam.prefix"
        and field_name == "prefix"
        and value not in ("", None)
    ):
        import netaddr

        try:
            return str(netaddr.IPNetwork(str(value)).cidr)
        except (ValueError, netaddr.AddrFormatError):
            return value
    return value


def lookup_key_value(value):
    if hasattr(value, "pk"):
        return value.pk
    return value


def bulk_orm_apply_tree_models(
    *,
    runner,
    model_string: str,
    model,
    fields: tuple[str, ...],
    lookup_sets: tuple[tuple[str, ...], ...],
    normalized_rows: list[dict[str, Any]],
    nullable_lookup_fields: tuple[str, ...] = (),
):
    from django.db import transaction

    from .sync_primitives import _model_field_value_matches

    create_only_fields = CREATE_ONLY_UPDATE_FIELDS_BY_MODEL.get(
        model_string, frozenset()
    )

    with transaction.atomic():
        lookup_values = {
            field_name: []
            for field_name in {
                field for lookup_set in lookup_sets for field in lookup_set
            }
        }
        for values in normalized_rows:
            for field_name in lookup_values:
                value = values.get(field_name)
                if value not in ("", None):
                    lookup_values[field_name].append(value)

        existing_objects = {}
        if any(lookup_values.values()):
            # Single combined-OR prefetch (one SELECT, reused across every row
            # in the shard). This simple-model path handles bounded reference
            # tables, so the lookup-cache-reuse test intentionally pins one
            # unchunked query.
            from django.db.models import Q

            query = Q()
            for field_name, values in lookup_values.items():
                if values:
                    query |= Q(**{f"{field_name}__in": values})
            # The lookup keys read the related object (`vlan.site`), not its
            # id, so a bare fetch pays one query per existing row to load it
            # again - 102,334 queries for 7,902 converged VLANs on one
            # deployment's drift page. Join the FKs the keys will read.
            related = [
                field_name
                for field_name in fields
                if getattr(model._meta.get_field(field_name), "many_to_one", False)
            ]
            queryset = model.objects.filter(query).order_by("pk")
            if related:
                queryset = queryset.select_related(*related)
            for obj in queryset:
                existing_objects[obj.pk] = obj

        lookup_cache = {lookup_set: {} for lookup_set in lookup_sets}
        for obj in sorted(existing_objects.values(), key=lambda item: item.pk):
            for lookup_set in lookup_sets:
                key = lookup_key_from_object(
                    obj,
                    lookup_set,
                    model_string=model_string,
                    nullable_fields=nullable_lookup_fields,
                )
                if key is not None and key not in lookup_cache[lookup_set]:
                    lookup_cache[lookup_set][key] = obj

        for values in normalized_rows:
            existing = None
            for lookup_set in lookup_sets:
                lookup_key = lookup_key_from_values(
                    values,
                    lookup_set,
                    model_string=model_string,
                    nullable_fields=nullable_lookup_fields,
                )
                if lookup_key is None:
                    continue
                if lookup_key in lookup_cache[lookup_set]:
                    existing = lookup_cache[lookup_set][lookup_key]
                if existing is not None:
                    break
            if existing is None:
                obj = model(**values)
                pre_row_events = runner.events_clearer.snapshot()
                try:
                    with transaction.atomic():
                        obj.full_clean()
                        obj.save()
                except JobTimeoutException:
                    raise
                except Exception as exc:  # noqa: BLE001 - isolate one row
                    runner.events_clearer.restore(pre_row_events)
                    runner._record_issue(
                        model_string,
                        "Tree-model row failed; isolated so the shard "
                        f"continues: {exc}",
                        values,
                        exception=exc,
                    )
                    runner.logger.increment_statistics(model_string, outcome="failed")
                    continue
                runner.logger.increment_statistics(model_string, outcome="applied")
                runner.events_clearer.increment()
                for lookup_set in lookup_sets:
                    lookup_key = lookup_key_from_values(
                        values,
                        lookup_set,
                        model_string=model_string,
                        nullable_fields=nullable_lookup_fields,
                    )
                    if lookup_key is not None:
                        lookup_cache[lookup_set][lookup_key] = obj
                continue

            pre_row_events = runner.events_clearer.snapshot()
            try:
                with transaction.atomic():
                    changed = False
                    for field_name in fields:
                        if field_name in create_only_fields:
                            continue
                        incoming = values.get(field_name)
                        if not _model_field_value_matches(
                            model, existing, field_name, incoming
                        ):
                            setattr(existing, field_name, incoming)
                            changed = True
                    if changed:
                        # Existing objects already satisfy DB constraints; skip
                        # validate_unique/validate_constraints (both issue DB queries).
                        existing.clean_fields()
                        existing.clean()
                        existing.save()
            except JobTimeoutException:
                raise
            except Exception as exc:  # noqa: BLE001 - isolate one row
                runner.events_clearer.restore(pre_row_events)
                existing.refresh_from_db()
                runner._record_issue(
                    model_string,
                    f"Tree-model row failed; isolated so the shard continues: {exc}",
                    values,
                    exception=exc,
                )
                runner.logger.increment_statistics(model_string, outcome="failed")
                continue
            if changed:
                runner.logger.increment_statistics(model_string, outcome="applied")
                runner.events_clearer.increment()
                continue
            runner.logger.increment_statistics(model_string, outcome="unchanged")
    runner.events_clearer.clear()
    return True
