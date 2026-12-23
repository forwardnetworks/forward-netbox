# The merge flow of one ingestion: moving a sync through its merge states, the
# post-merge bookkeeping and the catch-up check. Moved unchanged from
# `ingestion_merge.py`, which keeps the signal suppression, the job-schedule transaction
# and the merged-branch cleanup; this use case reaches them, the merge and the job
# module through ports.
from core.exceptions import SyncError
from core.models import Job
from django.utils import timezone
from netbox_branching.choices import BranchStatusChoices
from rq.timeouts import JobTimeoutException

from ..choices import ForwardCatchupStatusChoices
from ..choices import ForwardSourceStatusChoices
from ..choices import ForwardSyncStatusChoices
from ..exceptions import ForwardPartialMergeError
from ..ports import job_dispatch
from ..ports.unit_of_work import job_schedule_transaction
from ..ports.unit_of_work import suppress_branch_merge_side_effect_signals
from .job_queue import enqueue_forward_job
from .runtime_guidance import effective_merge_job_timeout
from .snapshot_freshness import latest_processed_catchup_decision
from .tenancy import require_source_tenant

__all__ = [
    "_complete_post_merge_bookkeeping",
    "enqueue_merge_job",
    "reconcile_catchup_if_ownership_complete",
    "reconcile_ingestion_catchup",
    "record_change_totals",
    "resume_post_merge_bookkeeping",
    "sync_merge_ingestion",
]


def _post_merge_context(ingestion, mark_baseline_ready):
    if mark_baseline_ready is None:
        mark_baseline_ready = True

    return {
        "mark_baseline_ready": bool(mark_baseline_ready),
    }


def _persist_catchup_state(
    ingestion,
    *,
    status,
    reason="",
    target_snapshot_id="",
    error_type="",
    checked_at=None,
):
    values = {
        "catchup_status": status,
        "catchup_reason": str(reason or "")[:100],
        "catchup_target_snapshot_id": str(target_snapshot_id or "")[:100],
        "catchup_error_type": str(error_type or "")[:255],
        "catchup_checked_at": checked_at,
    }
    ingestion.__class__.objects.filter(pk=ingestion.pk).update(**values)
    for field, value in values.items():
        setattr(ingestion, field, value)


def reconcile_ingestion_catchup(ingestion, *, current_job=None, client=None):
    """Persist and satisfy one finalized ingestion's dynamic-snapshot catch-up."""
    forwardsync = ingestion.sync
    try:
        decision = latest_processed_catchup_decision(
            forwardsync,
            current_snapshot_id=getattr(ingestion, "snapshot_id", ""),
            client=client,
            current_job=current_job,
        )
        reason = decision.get("reason") or ""
        target_snapshot_id = decision.get("latest_processed_snapshot_id") or ""
        queued_job = None
        if decision["should_queue"]:
            selector = decision.get("snapshot_selector") or "latestProcessed"
            forwardsync.logger.log_info(
                f"Forward {selector} advanced from "
                f"`{decision['current_snapshot_id']}` to "
                f"`{decision['latest_processed_snapshot_id']}` during the run; "
                "queuing a catch-up sync.",
                obj=forwardsync,
            )
            queued_job = forwardsync.enqueue_sync_job(
                adhoc=True,
                user=getattr(current_job, "user", None),
                current_job=current_job,
            )

        failed_reasons = {
            "latest_processed_lookup_failed",
            "missing_current_snapshot_id",
            "missing_latest_processed_snapshot_id",
            "missing_network_id",
        }
        if decision["should_queue"] or reason == "active_job_exists":
            status = ForwardCatchupStatusChoices.QUEUED
        elif reason == "sync_not_completed":
            if forwardsync.status in {
                ForwardSyncStatusChoices.QUEUED,
                ForwardSyncStatusChoices.SYNCING,
                ForwardSyncStatusChoices.MERGING,
            }:
                status = ForwardCatchupStatusChoices.QUEUED
            else:
                status = ForwardCatchupStatusChoices.FAILED
        elif reason == "fixed_snapshot_selector":
            status = ForwardCatchupStatusChoices.NOT_APPLICABLE
        elif reason in failed_reasons:
            status = ForwardCatchupStatusChoices.FAILED
        else:
            status = ForwardCatchupStatusChoices.CURRENT
        _persist_catchup_state(
            ingestion,
            status=status,
            reason=reason,
            target_snapshot_id=target_snapshot_id,
            checked_at=timezone.now(),
        )
        return {**decision, "job_id": getattr(queued_job, "pk", None)}
    except JobTimeoutException as exc:
        _persist_catchup_state(
            ingestion,
            status=ForwardCatchupStatusChoices.FAILED,
            reason="catchup_check_exception",
            error_type=exc.__class__.__name__,
            checked_at=timezone.now(),
        )
        raise
    except Exception as exc:
        _persist_catchup_state(
            ingestion,
            status=ForwardCatchupStatusChoices.FAILED,
            reason="catchup_check_exception",
            error_type=exc.__class__.__name__,
            checked_at=timezone.now(),
        )
        raise


def reconcile_catchup_if_ownership_complete(
    ingestion,
    *,
    current_job=None,
    client=None,
):
    """Claim and run catch-up only after this ingestion's ownership converges."""
    from .logging import SyncLogging
    from .ownership import ownership_generation_complete, ownership_write_lock

    with ownership_write_lock():
        locked = (
            ingestion.__class__.objects.select_for_update()
            .select_related("sync", "sync__source")
            .get(pk=ingestion.pk)
        )
        if not ownership_generation_complete(locked.sync, locked.pk):
            return {
                "checked": False,
                "reason": "ownership_pending",
                "job_id": None,
            }
        if locked.catchup_status not in {
            ForwardCatchupStatusChoices.PENDING,
            ForwardCatchupStatusChoices.FAILED,
        }:
            return {
                "checked": False,
                "reason": "catchup_already_claimed",
                "job_id": None,
            }
        _persist_catchup_state(
            locked,
            status=ForwardCatchupStatusChoices.CHECKING,
            reason="ownership_complete",
            checked_at=timezone.now(),
        )

    if getattr(locked.sync, "logger", None) is None:
        locked.sync.logger = SyncLogging(job=getattr(current_job, "pk", None))
    return reconcile_ingestion_catchup(
        locked,
        current_job=current_job,
        client=client,
    )


def _complete_post_merge_bookkeeping(ingestion, *, context, remove_branch):
    from .contributor_baseline import promote_contributor_baselines_fail_closed
    from .ownership import (
        _mark_ownership_pending_locked,
        finalize_device_identities_locked,
        ownership_write_lock,
        required_ownership_domains,
    )
    from .workload_state import promote_workload_states_locked

    with ownership_write_lock():
        locked_ingestion = (
            ingestion.__class__.objects.select_for_update()
            .select_related("sync")
            .get(pk=ingestion.pk)
        )
        if locked_ingestion.merge_applied_at is None:
            raise SyncError(
                "Post-merge bookkeeping requires durable merge-applied evidence."
            )
        forwardsync = locked_ingestion.sync.__class__.objects.select_for_update().get(
            pk=locked_ingestion.sync_id
        )
        parameters = dict(forwardsync.parameters or {})
        forwardsync.parameters = parameters
        forwardsync.status = ForwardSyncStatusChoices.COMPLETED
        forwardsync.last_synced = timezone.now()
        if parameters.get("stuck_recovery"):
            parameters.pop("stuck_recovery", None)

        finalize_device_identities_locked(locked_ingestion)
        promote_workload_states_locked(locked_ingestion)
        if context["mark_baseline_ready"]:
            promote_contributor_baselines_fail_closed(
                locked_ingestion,
                logger=forwardsync.logger,
            )
            locked_ingestion.baseline_ready = True
        domains = []
        if forwardsync.status == ForwardSyncStatusChoices.COMPLETED:
            domains = required_ownership_domains(forwardsync)
            _mark_ownership_pending_locked(
                forwardsync,
                locked_ingestion.pk,
                locked_ingestion.snapshot_id,
                domains,
            )
        finalized_at = timezone.now()
        locked_ingestion.merge_finalized_at = finalized_at
        locked_ingestion.catchup_status = ForwardCatchupStatusChoices.PENDING
        locked_ingestion.catchup_target_snapshot_id = ""
        locked_ingestion.catchup_reason = ""
        locked_ingestion.catchup_error_type = ""
        locked_ingestion.catchup_checked_at = None
        locked_ingestion.save(
            update_fields=[
                "baseline_ready",
                "merge_finalized_at",
                "catchup_status",
                "catchup_target_snapshot_id",
                "catchup_reason",
                "catchup_error_type",
                "catchup_checked_at",
            ]
        )
        forwardsync.save(update_fields=["parameters", "status", "last_synced"])

    ingestion.baseline_ready = locked_ingestion.baseline_ready
    ingestion.merge_applied_at = locked_ingestion.merge_applied_at
    ingestion.merge_finalized_at = locked_ingestion.merge_finalized_at
    ingestion.catchup_status = locked_ingestion.catchup_status
    ingestion.sync = forwardsync
    if remove_branch:
        ingestion._cleanup_merged_branch()
    if forwardsync.status != ForwardSyncStatusChoices.COMPLETED:
        return


def resume_post_merge_bookkeeping(
    ingestion,
    *,
    mark_baseline_ready=None,
    remove_branch=True,
):
    """Finish bookkeeping after a crash that occurred after branch merge.

    Return ``False`` without mutation unless durable merge-applied evidence is
    present. Return ``True`` after completion, including repeated recovery.
    """
    ingestion.refresh_from_db()
    forwardsync = ingestion.sync
    branch = ingestion.branch
    if ingestion.merge_applied_at is None:
        return False
    if branch is not None:
        branch.refresh_from_db()
        if branch.status != BranchStatusChoices.MERGED:
            return False

    if (
        ingestion.merge_finalized_at is not None
        and ingestion.baseline_ready
        and forwardsync.status == ForwardSyncStatusChoices.COMPLETED
    ):
        if remove_branch and branch is not None:
            ingestion._cleanup_merged_branch()
        if ingestion.catchup_status in {
            ForwardCatchupStatusChoices.PENDING,
            ForwardCatchupStatusChoices.FAILED,
        }:
            reconcile_catchup_if_ownership_complete(
                ingestion,
                current_job=ingestion.merge_job,
            )
        return True

    context = _post_merge_context(ingestion, mark_baseline_ready)
    _complete_post_merge_bookkeeping(
        ingestion,
        context=context,
        remove_branch=remove_branch,
    )
    return True


def sync_merge_ingestion(
    ingestion,
    *,
    mark_baseline_ready=None,
    remove_branch=True,
    claimed_job=None,
    merge_attempt=None,
    accept_reported_failures=False,
    user=None,
):
    from ..ports.branch_merge import merge_branch
    from .merge_observability import (
        begin_merge_attempt,
        capture_merge_signals,
        complete_merge_attempt,
        fail_merge_attempt,
    )

    forwardsync = ingestion.sync
    require_source_tenant(forwardsync.source)
    forwardsync.refresh_from_db(fields=["status"])
    claimed_job_id = getattr(claimed_job, "pk", None)
    # An explicit user wins: accepting reported failures is attributed to the
    # operator who typed it, not to whoever happens to own the sync.
    merge_user = user or getattr(claimed_job, "user", None) or forwardsync.user
    if merge_user is None:
        raise SyncError("Merge attribution requires an invoking user or sync owner.")
    if forwardsync.status == ForwardSyncStatusChoices.MERGING and (
        claimed_job_id is None or ingestion.merge_job_id != claimed_job_id
    ):
        raise SyncError("Cannot initiate merge; merge already in progress.")

    from core.signals import pre_sync

    pre_sync.send(sender=ingestion.__class__, instance=ingestion)
    context = _post_merge_context(ingestion, mark_baseline_ready)
    merge_attempt = merge_attempt or begin_merge_attempt(
        ingestion,
        job=claimed_job,
    )

    forwardsync.status = ForwardSyncStatusChoices.MERGING
    ForwardSync = forwardsync.__class__
    ForwardSync.objects.filter(pk=forwardsync.pk).update(status=forwardsync.status)

    try:
        with capture_merge_signals():
            try:
                with suppress_branch_merge_side_effect_signals():
                    merge_branch(
                        ingestion=ingestion,
                        sync_logger=forwardsync.logger,
                        user=merge_user,
                        merge_attempt=merge_attempt,
                        accept_reported_failures=accept_reported_failures,
                    )
                _complete_post_merge_bookkeeping(
                    ingestion,
                    context=context,
                    remove_branch=remove_branch,
                )
            except ForwardPartialMergeError:
                forwardsync.status = ForwardSyncStatusChoices.READY_TO_MERGE
                ForwardSync.objects.filter(pk=forwardsync.pk).update(
                    status=forwardsync.status,
                )
                forwardsync.source.status = ForwardSourceStatusChoices.READY
                forwardsync.source.__class__.objects.filter(
                    pk=forwardsync.source.pk
                ).update(status=forwardsync.source.status)
                raise
            except Exception:
                ingestion.refresh_from_db(
                    fields=["merge_applied_at", "merge_finalized_at"]
                )
                post_merge_failure = ingestion.merge_applied_at is not None
                forwardsync.status = (
                    ForwardSyncStatusChoices.MERGING
                    if post_merge_failure
                    else ForwardSyncStatusChoices.FAILED
                )
                ForwardSync.objects.filter(pk=forwardsync.pk).update(
                    status=forwardsync.status,
                )
                forwardsync.source.status = (
                    ForwardSourceStatusChoices.READY
                    if post_merge_failure
                    else ForwardSourceStatusChoices.FAILED
                )
                forwardsync.source.__class__.objects.filter(
                    pk=forwardsync.source.pk
                ).update(status=forwardsync.source.status)
                raise
    except BaseException as exc:
        fail_merge_attempt(merge_attempt, exc)
        raise
    else:
        complete_merge_attempt(merge_attempt)


def enqueue_merge_job(
    ingestion,
    user,
    remove_branch=False,
    *,
    recovery_sync_job_pks=None,
    accept_reported_failures=False,
):
    with job_schedule_transaction():
        locked = ingestion.__class__.objects.select_for_update().get(pk=ingestion.pk)
        existing_job = (
            Job.objects.filter(pk=locked.merge_job_id).first()
            if locked.merge_job_id
            else None
        )
        if existing_job is not None and not existing_job.completed:
            ingestion.merge_job = existing_job
            return existing_job
        sync = locked.sync.__class__.objects.select_for_update().get(pk=locked.sync_id)
        sync.status = ForwardSyncStatusChoices.QUEUED
        sync.__class__.objects.filter(pk=sync.pk).update(status=sync.status)
        change_count = (
            locked.branch.get_unmerged_changes().count() if locked.branch_id else 0
        )
        job = enqueue_forward_job(
            job_dispatch.get().merge_ingestion_job(),
            name=f"{locked.name} Merge",
            instance=locked,
            user=user,
            remove_branch=remove_branch,
            recovery_sync_job_pks=list(recovery_sync_job_pks or []),
            accept_reported_failures=bool(accept_reported_failures),
            job_timeout=effective_merge_job_timeout(change_count),
        )
        ingestion.__class__.objects.filter(pk=locked.pk).update(merge_job=job)
        ingestion.merge_job = job
    return job


def record_change_totals(
    ingestion,
    *,
    applied,
    failed,
    skipped=0,
    created=0,
    updated=0,
    deleted=0,
):
    ingestion.applied_change_count = max(0, int(applied))
    ingestion.failed_change_count = max(0, int(failed))
    ingestion.skipped_change_count = max(0, int(skipped))
    ingestion.created_change_count = max(0, int(created))
    ingestion.updated_change_count = max(0, int(updated))
    ingestion.deleted_change_count = max(0, int(deleted))
    ingestion.__class__.objects.filter(pk=ingestion.pk).update(
        applied_change_count=ingestion.applied_change_count,
        failed_change_count=ingestion.failed_change_count,
        skipped_change_count=ingestion.skipped_change_count,
        created_change_count=ingestion.created_change_count,
        updated_change_count=ingestion.updated_change_count,
        deleted_change_count=ingestion.deleted_change_count,
    )
