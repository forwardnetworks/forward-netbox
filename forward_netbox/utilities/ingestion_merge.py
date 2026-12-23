from contextlib import contextmanager

from core.exceptions import SyncError
from django.db import DEFAULT_DB_ALIAS
from django.db import transaction
from django.db.models import signals
from django_pg_utils import advisory_lock
from netbox.constants import ADVISORY_LOCK_KEYS
from netbox_branching.choices import BranchStatusChoices
from netbox_branching.models import AppliedChange
from netbox_branching.models import ChangeDiff


@contextmanager
def suppress_ingest_side_effect_signals():
    """Suppress per-object post_save side effects that produce redundant work
    during bulk ingest (apply and merge phases).

    Suppressed:
    - notify_object_changed (extras): creates Notification rows per save for
      subscribers; no operator subscribes to ingest-driven churn and the lookup
      fires a DB query per object even with no subscribers.

    Does NOT suppress core.signals.handle_changed_object (ObjectChange /
    Branching diff tracking) — that is intentional and required for Branching
    review.

    The virtual chassis master differs by release. NetBox 4.7 has a post_save
    handler (`assign_virtualchassis_master`), disconnected here. 4.8 removed it and
    assigns the master inside `VirtualChassis.save()`, so there is nothing to
    disconnect; the sync upserts a chassis once, not per member.

    NOT suppressed on NetBox 4.7, and deliberately not replaced:
    `sync_cached_scope_fields` no longer exists. 4.7 maintains the
    CachedScopeMixin denormalized columns - Site's among them - with database
    triggers rather than a Python post_save handler, so the per-save cost this
    suppression avoided is gone rather than moved. What remains in Python is
    the Location and Rack scope cascade (`handle_location_site_change` and its
    Rack counterpart), and this sync writes neither model: `dcim.site` is the
    only one of the three in the query registry. Suppressing a handler for a
    model nothing here saves would be theatre.
    """
    # Imported here, not at module scope. `forward_netbox.models` imports this
    # module while Django is still loading models, and on NetBox 4.7
    # `extras.signals` runs `_connect_object_save_handlers()` at import time,
    # which calls `apps.get_model()` and raises `AppRegistryNotReady`. The
    # sibling signal modules are deferred with it so the next one to grow an
    # import-time side effect does not reintroduce the same failure.
    from extras.signals import notify_object_changed

    disconnect_pairs = [
        (notify_object_changed, None),
    ]
    try:
        # NetBox 4.7 only; 4.8 assigns the master inside VirtualChassis.save().
        from dcim.signals import assign_virtualchassis_master
    except ImportError:
        pass
    else:
        from dcim.models import VirtualChassis

        disconnect_pairs.append((assign_virtualchassis_master, VirtualChassis))

    for handler, sender in disconnect_pairs:
        if sender is None:
            signals.post_save.disconnect(handler)
            signals.pre_delete.disconnect(handler)
        else:
            signals.post_save.disconnect(handler, sender=sender)
    try:
        yield
    finally:
        for handler, sender in disconnect_pairs:
            if sender is None:
                signals.post_save.connect(handler)
                signals.pre_delete.connect(handler)
            else:
                signals.post_save.connect(handler, sender=sender)


@contextmanager
def suppress_branch_merge_side_effect_signals():
    with suppress_ingest_side_effect_signals():
        yield


# The `job-schedules` advisory lock, then a transaction under it: what scheduling a
# merge job holds while it reads and writes the ingestion and sync rows.
@contextmanager
def job_schedule_transaction():
    with advisory_lock(ADVISORY_LOCK_KEYS["job-schedules"]), transaction.atomic():
        yield


def cleanup_merged_branch(ingestion):
    with transaction.atomic(using=DEFAULT_DB_ALIAS):
        locked_ingestion = ingestion.__class__.objects.select_for_update().get(
            pk=ingestion.pk
        )
        if locked_ingestion.branch_id is None:
            ingestion.branch = None
            return

        branching_branch = (
            locked_ingestion.branch.__class__.objects.select_for_update().get(
                pk=locked_ingestion.branch_id
            )
        )
        if branching_branch.status != BranchStatusChoices.MERGED:
            raise SyncError(
                "Merged branch cleanup requires a persisted merged branch state."
            )

        # These rows are branch-owned indexes with no delete hooks. Delete them
        # as sets so Django's Collector does not hydrate millions of rows before
        # Branch.delete() performs its normal row and schema teardown.
        AppliedChange.objects.filter(branch_id=branching_branch.pk)._raw_delete(
            using=DEFAULT_DB_ALIAS
        )
        ChangeDiff.objects.filter(branch_id=branching_branch.pk)._raw_delete(
            using=DEFAULT_DB_ALIAS
        )
        branching_branch.delete()

    ingestion.branch = None
