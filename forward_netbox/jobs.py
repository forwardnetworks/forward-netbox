import contextlib
import functools
import logging
from datetime import datetime
from datetime import timedelta

from core.choices import JobStatusChoices
from core.exceptions import JobFailed
from core.exceptions import SyncError
from core.models import Job
from django.core.exceptions import PermissionDenied
from django.db import IntegrityError
from django.db import transaction
from django_pg_utils import advisory_lock
from netbox.constants import ADVISORY_LOCK_KEYS
from netbox.context_managers import event_tracking
from netbox.jobs import JobRunner
from netbox_branching.choices import BranchStatusChoices
from netbox_branching.models import Branch
from rq.timeouts import JobTimeoutException
from utilities.datetime import local_now
from utilities.request import NetBoxFakeRequest

from .ports.choices import ForwardIngestionPhaseChoices
from .ports.choices import ForwardSyncStatusChoices
from .ports.diagnostics import exception_type
from .ports.diagnostics import failure_classifier
from .ports.diagnostics import REDACTED_DIAGNOSTIC
from .ports.diagnostics import safe_operation_failure
from .ports.exceptions import ForwardOwnershipDispatchError
from .ports.exceptions import ForwardPartialMergeError
from .ports.exceptions import ForwardSyncError
from .ports.models import ForwardIngestion
from .ports.models import ForwardIngestionIssue
from .ports.models import ForwardSync
from .ports.tenancy import tenancy
from .utilities.job_queue import enqueue_forward_job
from .utilities.job_queue import OBJECT_JOB_ACCESS
from .utilities.job_queue import running_job
from .utilities.json_safe import json_safe_value
from .utilities.logging import SyncLogging
from .utilities.post_sync import StalePostSyncSnapshotError
from .utilities.validation import ForwardValidationRunner

logger = logging.getLogger(__name__)
STAGE_LIVENESS_HEARTBEAT_SECONDS = 30
STAGE_LIVENESS_LOG_SECONDS = 300
# Ceiling on automatic stage-job retries for transient DB-connection pressure.
# Without it, sustained pressure (e.g. "too many clients already" on a large
# fabric) requeues the same shard forever. After this many retries we stop and
# fail the run so an operator can intervene instead of spinning indefinitely.
STAGE_DB_RETRY_LIMIT = 5
# Ceiling on automatic retries when a resumed shard's claimed index cannot be
# resolved against the rebuilt plan (e.g. a transient query failure truncated
# the rebuild). A bounded retry re-runs the plan build — usually resolving once
# the transient condition clears — instead of hard-crashing the whole sync.
STAGE_SHARD_RESOLUTION_RETRY_LIMIT = 3
JOB_NOTIFICATION_UNIQUE_CONSTRAINT = "extras_notification_unique_per_object_and_user"


def _resolve_request_user(*, sync, job=None):
    if job is not None and getattr(job, "user", None) is not None:
        return job.user
    if getattr(sync, "user", None) is not None:
        return sync.user
    raise ForwardSyncError(
        "Forward sync has no invoking user or owner. Edit the sync as the intended "
        "owner, then retry so every inventory write has durable attribution."
    )


def _normalize_job_log_level(level):
    return {
        "success": "info",
        "failure": "error",
    }.get(level, level)


def _build_job_log_entries(log_data):
    entries = []
    for entry in (log_data or {}).get("logs", []):
        if not isinstance(entry, (list, tuple)) or len(entry) < 5:
            continue
        timestamp = entry[0]
        if isinstance(timestamp, str):
            try:
                timestamp = datetime.fromisoformat(timestamp)
            except ValueError:
                timestamp = local_now()
        entries.append(
            {
                "timestamp": timestamp,
                "level": _normalize_job_log_level(entry[1]),
                "message": entry[4],
            }
        )
    return entries


def safe_save_job_data(job, obj_with_logger, *, exc=None):
    """Persist the run's log data, and on failure the traceback with it.

    The traceback goes into `job.data["traceback"]`, which is the one place it
    can be both visible and contained. An operator opens the job in NetBox and
    reads it; `sanitize_job_diagnostics` replaces that key wholesale on export,
    so the support bundle they send carries `<redacted diagnostic>` exactly as
    it does today.

    Until now it was nowhere. The job error is redacted at write time and the
    ingestion issue records schema identifiers only, so answering "where did it
    fail" meant reading RQ's failed-job registry out of Redis over a shell -
    which a deployment should never be asked to do, and which on the run that
    prompted this returned nothing newer than two months old.
    """
    try:
        obj_with_logger.logger.flush()
        log_data = json_safe_value(obj_with_logger.logger.log_data)
        if exc is not None:
            import traceback as _traceback

            log_data = dict(log_data or {})
            log_data["traceback"] = "".join(
                _traceback.format_exception(type(exc), exc, exc.__traceback__)
            )
        job.data = log_data
        job.log_entries = _build_job_log_entries(log_data)
        job.save(update_fields=["data", "log_entries"])
    except JobTimeoutException:
        raise
    except Exception as exc:
        logger.warning(
            "Failed to save job data for job %s (%s).",
            job.pk,
            exception_type(exc),
        )


def start_job_once(job):
    """Start a persisted NetBox job without reviving a terminal row."""
    if not isinstance(job, Job):
        job.start()
        return True

    with transaction.atomic():
        try:
            persisted_job = Job.objects.select_for_update().get(pk=job.pk)
        except Job.DoesNotExist:
            return False
        if (
            persisted_job.status
            not in (
                JobStatusChoices.STATUS_PENDING,
                JobStatusChoices.STATUS_SCHEDULED,
            )
            or persisted_job.started is not None
        ):
            job.status = persisted_job.status
            job.started = persisted_job.started
            job.completed = persisted_job.completed
            job.error = persisted_job.error
            return False
        persisted_job.start()
        job.status = persisted_job.status
        job.started = persisted_job.started
    return True


def _merge_job_runtime_evidence(persisted_job, job, *, worker_error=None):
    update_fields = []
    persisted_data = persisted_job.data
    worker_data = json_safe_value(job.data)
    if isinstance(persisted_data, dict) and isinstance(worker_data, dict):
        merged_data = {**persisted_data, **worker_data}
    elif worker_data not in (None, {}, []):
        merged_data = worker_data
    else:
        merged_data = persisted_data
    if worker_error:
        if not isinstance(merged_data, dict):
            merged_data = (
                {"worker_data": merged_data} if merged_data is not None else {}
            )
        merged_data = {
            **merged_data,
            "worker_terminal_error": REDACTED_DIAGNOSTIC,
        }
    if merged_data != persisted_job.data:
        persisted_job.data = merged_data
        update_fields.append("data")

    merged_logs = list(persisted_job.log_entries or [])
    for entry in job.log_entries or []:
        if entry not in merged_logs:
            merged_logs.append(entry)
    if merged_logs != list(persisted_job.log_entries or []):
        persisted_job.log_entries = merged_logs
        update_fields.append("log_entries")
    return update_fields


def terminate_job_once(
    job,
    status=JobStatusChoices.STATUS_COMPLETED,
    error=None,
):
    """Terminate a NetBox job without duplicating terminal notifications.

    Recovery and timeout handling can make the persisted job terminal while a
    long-running worker still holds a stale in-memory instance. NetBox's
    ``Job.terminate()`` always inserts a notification, so calling it again
    raises the unique notification constraint and obscures the actual sync
    outcome. Refresh first and tolerate only that exact terminal race.
    """
    if not isinstance(job, Job):
        if status == JobStatusChoices.STATUS_COMPLETED:
            job.terminate()
        else:
            job.terminate(status=status)
        return True

    try:
        with transaction.atomic():
            persisted_job = Job.objects.select_for_update().get(pk=job.pk)
            if persisted_job.status in JobStatusChoices.TERMINAL_STATE_CHOICES:
                update_fields = _merge_job_runtime_evidence(
                    persisted_job,
                    job,
                    worker_error=error,
                )
                if update_fields:
                    persisted_job.save(update_fields=update_fields)
                job.status = persisted_job.status
                job.completed = persisted_job.completed
                job.error = persisted_job.error
                job.data = persisted_job.data
                job.log_entries = persisted_job.log_entries
                return False
            _merge_job_runtime_evidence(persisted_job, job)
            persisted_job.interval = job.interval
            if error is None:
                if status == JobStatusChoices.STATUS_COMPLETED:
                    persisted_job.terminate()
                else:
                    persisted_job.terminate(status=status)
            else:
                persisted_job.terminate(status=status, error=error)
            job.status = persisted_job.status
            job.completed = persisted_job.completed
            job.error = persisted_job.error
    except IntegrityError as exc:
        if JOB_NOTIFICATION_UNIQUE_CONSTRAINT not in str(exc):
            raise
        job.refresh_from_db(fields=["status", "completed"])
        if job.status not in JobStatusChoices.TERMINAL_STATE_CHOICES:
            raise
        logger.info(
            "Job %s became terminal before duplicate notification handling; "
            "preserving status %s.",
            job.pk,
            job.status,
        )
        return False
    return True


def record_timeout_issue(ingestion, phase, message):
    if ingestion is None:
        return None
    existing = ForwardIngestionIssue.objects.filter(
        ingestion=ingestion,
        phase=phase,
        exception=JobTimeoutException.__name__,
    ).first()
    if existing:
        return existing
    return ForwardIngestionIssue.objects.create(
        ingestion=ingestion,
        phase=phase,
        message=message,
        exception=JobTimeoutException.__name__,
        raw_data={},
        coalesce_fields={},
        defaults={},
    )


def _sync_has_active_job(sync, name, *, exclude_job_id=None):
    """True if a pending/running job with ``name`` already exists for ``sync``.

    Post-sync overlays are enqueued after EVERY sync; a slow/large overlay (e.g.
    the vsys parent-link's full-network fetch) can still be running when the next
    sync fires, so without this guard duplicate jobs pile up in PENDING behind it
    and look 'hung'. Skipping the enqueue when one is already active keeps at most
    one overlay of each kind queued per sync.
    """
    active_jobs = sync.jobs.filter(
        name=name,
        status__in=[
            JobStatusChoices.STATUS_PENDING,
            JobStatusChoices.STATUS_RUNNING,
        ],
    )
    if exclude_job_id is not None:
        active_jobs = active_jobs.exclude(pk=exclude_job_id)
    return active_jobs.exists()


def _maybe_enqueue_device_analysis_refresh(
    sync,
    *,
    snapshot_id=None,
    ingestion_id=None,
    exclude_job_id=None,
):
    """Opt-in: after a successful sync, refresh the device-analysis overlay.

    Enabled per sync via the ``auto_refresh_device_analysis`` parameter. Never
    lets an analysis-refresh problem affect the sync result.
    """
    snapshot_id = str(snapshot_id or "").strip()
    if (
        sync.status != ForwardSyncStatusChoices.COMPLETED
        or not snapshot_id
        or not (sync.parameters or {}).get("auto_refresh_device_analysis")
    ):
        return
    try:
        name = f"{sync.name} - refresh device analysis (auto)"
        if _sync_has_active_job(sync, name, exclude_job_id=exclude_job_id):
            return
        return DeviceAnalysisRefreshJob.enqueue(
            instance=sync,
            user=sync.user,
            name=name,
            snapshot_id=snapshot_id,
            ingestion_id=ingestion_id,
        )
    except JobTimeoutException:
        raise
    except Exception as exc:  # pragma: no cover - defensive
        logger.warning("Auto device-analysis refresh enqueue failed: %s", exc)


def _maybe_enqueue_config_backup(
    sync,
    *,
    snapshot_id=None,
    ingestion_id=None,
    exclude_job_id=None,
):
    """Opt-in: after a successful sync, back up device configs to git.

    Enabled per source by ``config_backup_data_source`` naming a git data
    source. Gated here only on the parameter being set; the job itself
    validates it, so a misconfigured value fails visibly on the job rather
    than silently never enqueueing.
    """
    from .utilities.config_backup import CONFIG_BACKUP_PARAMETER_NAME

    snapshot_id = str(snapshot_id or "").strip()
    if (
        sync.status != ForwardSyncStatusChoices.COMPLETED
        or not snapshot_id
        or not (getattr(sync.source, "parameters", None) or {}).get(
            CONFIG_BACKUP_PARAMETER_NAME
        )
    ):
        return
    try:
        name = f"{sync.name} - config backup (auto)"
        if _sync_has_active_job(sync, name, exclude_job_id=exclude_job_id):
            return
        return ConfigBackupJob.enqueue(
            instance=sync,
            user=sync.user,
            name=name,
            snapshot_id=snapshot_id,
            ingestion_id=ingestion_id,
        )
    except JobTimeoutException:
        raise
    except Exception as exc:  # pragma: no cover - defensive
        logger.warning("Auto config-backup enqueue failed: %s", exc)


def _maybe_enqueue_backfilled_tag_refresh(
    sync,
    *,
    snapshot_id=None,
    ingestion_id=None,
    exclude_job_id=None,
):
    """Reconcile all plugin-managed device tags after a successful sync."""
    snapshot_id = str(snapshot_id or "").strip()
    if sync.status != ForwardSyncStatusChoices.COMPLETED or not snapshot_id:
        return None
    name = f"{sync.name} - reconcile device scope tags (auto)"
    if _sync_has_active_job(sync, name, exclude_job_id=exclude_job_id):
        return None
    return DeviceScopeTagReconciliationJob.enqueue(
        instance=sync,
        user=sync.user,
        name=name,
        snapshot_id=snapshot_id,
        ingestion_id=ingestion_id,
    )


def _maybe_enqueue_vsys_parent_link(
    sync,
    *,
    snapshot_id=None,
    ingestion_id=None,
    exclude_job_id=None,
):
    """After a successful sync, link virtual-context firewalls (Palo vsys /
    Fortinet vdom) to their physical chassis via the ``forward_parent_device``
    custom field. Non-destructive, idempotent, and never affects the sync result.

    Runs by DEFAULT (unlike the opt-in overlays): a blank ``Parent Device`` on
    every vsys/vdom is a confusing default, so the link auto-refreshes each sync
    unless the sync explicitly opts out with ``auto_link_vsys_parents=False``.
    """
    snapshot_id = str(snapshot_id or "").strip()
    from .ports.models import ForwardOwnershipReconciliation
    from .ports.models import ForwardVirtualParentClaim

    disabled = (sync.parameters or {}).get("auto_link_vsys_parents") is False
    has_parent_ownership = (
        ForwardVirtualParentClaim.objects.filter(sync=sync).exists()
        or ForwardOwnershipReconciliation.objects.filter(
            sync=sync,
            domain=ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS,
        ).exists()
    )
    if (
        sync.status != ForwardSyncStatusChoices.COMPLETED
        or not snapshot_id
        or (disabled and not has_parent_ownership)
    ):
        return None
    name = f"{sync.name} - link vsys/vdom parents (auto)"
    if _sync_has_active_job(sync, name, exclude_job_id=exclude_job_id):
        return None
    return VirtualParentReconciliationJob.enqueue(
        instance=sync,
        user=sync.user,
        name=name,
        snapshot_id=snapshot_id,
        ingestion_id=ingestion_id,
    )


def _enqueue_post_sync_overlays(
    sync,
    *,
    snapshot_id=None,
    ingestion_id=None,
    exclude_job_id=None,
):
    """Persist and dispatch required post-merge ownership work."""
    try:
        sync.refresh_from_db(fields=["status"])
        if sync.status != ForwardSyncStatusChoices.COMPLETED:
            return {"scheduled": False, "reason": "sync_not_completed"}
        snapshot_id = str(snapshot_id or "").strip()
        baseline = sync.latest_baseline_ingestion()
        if not snapshot_id:
            snapshot_id = str(getattr(baseline, "snapshot_id", "") or "").strip()
        if ingestion_id is None:
            ingestion_id = getattr(baseline, "pk", None)
        from .utilities.ownership import mark_ownership_pending
        from .utilities.ownership import required_ownership_domains

        domains = required_ownership_domains(sync)
        if domains and ingestion_id is None:
            raise RuntimeError(
                "Ownership reconciliation cannot be dispatched without a "
                "baseline ingestion."
            )
        if ingestion_id is not None:
            mark_ownership_pending(sync, ingestion_id, snapshot_id)
        analysis_job = _maybe_enqueue_device_analysis_refresh(
            sync,
            snapshot_id=snapshot_id,
            ingestion_id=ingestion_id,
            exclude_job_id=exclude_job_id,
        )
        tag_job = _maybe_enqueue_backfilled_tag_refresh(
            sync,
            snapshot_id=snapshot_id,
            ingestion_id=ingestion_id,
            exclude_job_id=exclude_job_id,
        )
        parent_job = _maybe_enqueue_vsys_parent_link(
            sync,
            snapshot_id=snapshot_id,
            ingestion_id=ingestion_id,
            exclude_job_id=exclude_job_id,
        )
        config_backup_job = _maybe_enqueue_config_backup(
            sync,
            snapshot_id=snapshot_id,
            ingestion_id=ingestion_id,
            exclude_job_id=exclude_job_id,
        )
        return {
            "scheduled": True,
            "ingestion_id": ingestion_id,
            "domains": domains,
            "tag_job_id": getattr(tag_job, "pk", None),
            "parent_job_id": getattr(parent_job, "pk", None),
            "analysis_job_id": getattr(analysis_job, "pk", None),
            "config_backup_job_id": getattr(config_backup_job, "pk", None),
        }
    except JobTimeoutException:
        raise
    except Exception as exc:
        logger.error(
            "Durable post-sync ownership dispatch failed for ForwardSync %s (%s).",
            sync.pk,
            exception_type(exc),
        )
        raise ForwardOwnershipDispatchError(
            "Ownership reconciliation is durable but could not be enqueued. "
            "Use Recover stuck sync on this sync's page to redispatch it."
        ) from exc


def _finish_completed_job_with_overlays(
    job,
    sync,
    *,
    snapshot_id=None,
    ingestion_id=None,
):
    """Dispatch durable ownership work before making the producer terminal."""
    try:
        dispatch = _enqueue_post_sync_overlays(
            sync,
            snapshot_id=snapshot_id,
            ingestion_id=ingestion_id,
        )
    except ForwardOwnershipDispatchError as exc:
        message = safe_operation_failure("Ownership reconciliation dispatch", exc)
        if getattr(sync, "logger", None) is None:
            sync.logger = SyncLogging(job=job.pk)
        sync.logger.log_failure(message, obj=sync)
        safe_save_job_data(job, sync)
        terminate_job_once(
            job,
            status=JobStatusChoices.STATUS_ERRORED,
            error=message,
        )
        return False
    if not dispatch.get("domains") and dispatch.get("ingestion_id") is not None:
        _reconcile_completed_ingestion_catchup(
            sync,
            dispatch["ingestion_id"],
            current_job=job,
        )
    terminate_job_once(job)
    return True


def _reconcile_completed_ingestion_catchup(sync, ingestion_id, *, current_job=None):
    """Attempt catch-up after a worker may have completed the last overlay."""
    from .ports.merge_driving import reconcile_catchup_if_ownership_complete

    if ingestion_id is None:
        return {"checked": False, "reason": "missing_ingestion", "job_id": None}
    try:
        ingestion = ForwardIngestion.objects.select_related("sync", "sync__source").get(
            pk=ingestion_id,
            sync=sync,
        )
        return reconcile_catchup_if_ownership_complete(
            ingestion,
            current_job=current_job,
        )
    except JobTimeoutException:
        raise
    except Exception as exc:
        logger.error(
            "Snapshot catch-up check failed after ownership convergence for "
            "ForwardIngestion %s; durable recovery will retry it (%s).",
            ingestion_id,
            exception_type(exc),
        )
        return {"checked": False, "reason": "catchup_failed", "job_id": None}


def _mark_overlay_ownership_failed(sync, kwargs, domains, exc):
    from .utilities.ownership import mark_ownership_failed

    generation = kwargs.get("ingestion_id")
    if generation is None:
        baseline = sync.latest_baseline_ingestion()
        generation = getattr(baseline, "pk", None)
    mark_ownership_failed(sync, generation, domains, exc)


def _overlay_job_data(payload, kwargs):
    """Bind overlay result evidence to the ingestion generation it evaluated."""
    data = dict(payload or {})
    generation = kwargs.get("ingestion_id")
    if generation is not None:
        data["forward_ingestion_id"] = int(generation)
    return data


def _complete_stale_post_sync_overlay(job, sync, **kwargs):
    """Complete an obsolete overlay and request the latest safe catch-up."""
    baseline = sync.latest_baseline_ingestion()
    latest_snapshot_id = str(getattr(baseline, "snapshot_id", "") or "").strip()
    latest_ingestion_id = getattr(baseline, "pk", None)
    job.data = _overlay_job_data(
        {
            "skipped": "stale_post_sync_snapshot",
            "catch_up_requested": bool(latest_snapshot_id),
        },
        kwargs,
    )
    job.save(update_fields=["data"])
    if latest_snapshot_id:
        try:
            _enqueue_post_sync_overlays(
                sync,
                snapshot_id=latest_snapshot_id,
                ingestion_id=latest_ingestion_id,
                exclude_job_id=job.pk,
            )
        except ForwardOwnershipDispatchError as exc:
            logger.error(
                "Latest ownership generation remains pending after stale overlay %s (%s).",
                job.pk,
                exception_type(exc),
            )
            return


def _batch_search_indexing(function):
    """Run a job body with NetBox's per-row search-index jobs collected into a few
    bounded batches; see `utilities.search_batching`."""

    @functools.wraps(function)
    def wrapper(*args, **kwargs):
        from .utilities.search_batching import batched_search_indexing
        from .utilities.search_batching import job_query_cache

        with job_query_cache(), batched_search_indexing():
            return function(*args, **kwargs)

    return wrapper


def _sync_forwardsync_work(job, *args, **kwargs):
    sync = ForwardSync.objects.get(pk=job.object_id)
    with advisory_lock(ADVISORY_LOCK_KEYS["job-schedules"]):
        if not start_job_once(job):
            return

    try:
        tenancy.get().require_job_user(job)
        execution_performed = sync.sync(
            job=job,
            force_unchanged=bool(kwargs.get("force_unchanged")),
        )
        safe_save_job_data(job, sync)
        if sync.status in (
            ForwardSyncStatusChoices.FAILED,
            ForwardSyncStatusChoices.TIMEOUT,
        ):
            terminate_job_once(
                job,
                status=JobStatusChoices.STATUS_ERRORED,
                error=f"Forward sync ended with status {sync.status}.",
            )
            return
        if execution_performed is False:
            terminate_job_once(job)
            return
        _finish_completed_job_with_overlays(job, sync)
    except Exception as exc:
        timeout = isinstance(exc, JobTimeoutException)
        ForwardSync.objects.filter(pk=sync.pk).update(
            status=(
                ForwardSyncStatusChoices.TIMEOUT
                if timeout
                else ForwardSyncStatusChoices.FAILED
            )
        )
        sync.status = (
            ForwardSyncStatusChoices.TIMEOUT
            if timeout
            else ForwardSyncStatusChoices.FAILED
        )
        if timeout:
            ingestion = (
                ForwardIngestion.objects.filter(sync=sync).order_by("-pk").first()
            )
            message = "Forward sync job timed out. Increase RQ worker timeout and rerun the sync."
            record_timeout_issue(
                ingestion,
                ForwardIngestionPhaseChoices.SYNC,
                message,
            )
            sync.logger.log_failure(message, obj=sync)
        expected_failure = isinstance(
            exc,
            (ForwardSyncError, SyncError, JobTimeoutException),
        )
        if expected_failure:
            logger.error(
                "Forward sync failed for ForwardSync %s (%s).",
                sync.pk,
                exception_type(exc),
            )
        safe_save_job_data(job, sync, exc=exc)
        terminate_job_once(
            job,
            status=JobStatusChoices.STATUS_ERRORED,
            error=safe_operation_failure("Forward sync", exc),
        )
        if timeout:
            raise
        if not expected_failure:
            raise
    finally:
        _reconcile_sync_run_schedules(
            sync,
            job,
            adhoc=bool(kwargs.get("adhoc")),
        )


def _reconcile_sync_run_schedules(sync, job, *, adhoc):
    """Restore both sync recurrence and standing schedules after an occurrence.

    Stuck-run recovery calls this same function after terminating a hard-killed
    producer so the recovery path cannot silently drop either schedule chain.
    """
    if sync.interval and not adhoc:
        new_scheduled_time = local_now() + timedelta(minutes=sync.interval)
        sync.refresh_from_db()
        from .utilities.sync_facade import sync_run_job_names

        job_anchor = job.started or job.created
        should_skip = not sync.scheduled or (
            sync.scheduled
            and job_anchor is not None
            and sync.scheduled > job_anchor
            # Name-scoped to sync RUNS: standing-schedule rows are permanently
            # SCHEDULED and would satisfy a status-only check.
            and sync.jobs.filter(
                status__in=[
                    JobStatusChoices.STATUS_SCHEDULED,
                    JobStatusChoices.STATUS_PENDING,
                    JobStatusChoices.STATUS_RUNNING,
                ],
                name__in=sync_run_job_names(sync),
            )
            .exclude(pk=job.pk)
            .exists()
        )
        if should_skip:
            logger.info(
                "Not scheduling a new job for ForwardSync %s because scheduling changed while the current job was running.",
                sync.pk,
            )
        if not should_skip:
            request = NetBoxFakeRequest(
                {
                    "META": {},
                    "POST": sync.parameters,
                    "GET": {},
                    "FILES": {},
                    "user": _resolve_request_user(sync=sync, job=job),
                    "path": "",
                    "id": job.job_id,
                }
            )

            with event_tracking(request):
                sync.scheduled = new_scheduled_time
                sync.full_clean()
                sync.save()
            logger.info(
                "Scheduled next sync for ForwardSync %s at %s.",
                sync.pk,
                new_scheduled_time,
            )
    # Self-heal standing schedules: core recurrence lives in JobRunner
    # handle()'s finally, so a hard-killed worker mid-occurrence silently drops
    # the chain. This is a no-op while the chain is healthy.
    try:
        from .utilities.sync_facade import reconcile_standing_schedules

        sync.refresh_from_db(fields=["parameters"])
        reconcile_standing_schedules(sync)
    except JobTimeoutException:
        raise
    except Exception as exc:
        logger.warning(
            "Standing-schedule reconcile failed for ForwardSync %s (%s).",
            sync.pk,
            exception_type(exc),
        )


def _trim_validation_runs(sync):
    """Retention for recurring validation: keep the newest N runs per sync.

    NetBox job housekeeping prunes old Job rows but the runs (job FK
    SET_NULL) would accumulate forever under a standing schedule. Configure
    with PLUGINS_CONFIG["forward_netbox"]["validation_run_retention"]
    (default 100; 0 disables trimming)."""
    from .ports.choices import forward_plugin_settings
    from .ports.models import ForwardValidationRun

    keep = int(forward_plugin_settings().get("validation_run_retention", 100) or 0)
    if keep <= 0:
        return
    stale_pks = (
        ForwardValidationRun.objects.filter(sync=sync)
        .order_by("-pk")
        .values_list("pk", flat=True)[keep:]
    )
    if stale_pks:
        deleted, _ = ForwardValidationRun.objects.filter(
            pk__in=list(stale_pks)
        ).delete()
        logger.info(
            "Trimmed %s old validation runs for ForwardSync %s (retention %s).",
            deleted,
            sync.pk,
            keep,
        )


def _validate_forwardsync_work(job):
    """Run validation for a JobRunner-managed sync job."""
    from .utilities.api_usage import record_forward_api_usage

    sync = ForwardSync.objects.get(pk=job.object_id)
    client = None
    try:
        sync.logger = SyncLogging(job=job.pk)
        client = sync.source.get_client()
        validation_run = ForwardValidationRunner(
            sync,
            client,
            sync.logger,
            job=job,
        ).run_query_validation()
        record_forward_api_usage(sync, client)
        safe_save_job_data(job, sync)
        # Keep the job bound to the SYNC. The pre-2.6 rebind of
        # object_type/object_id to the validation run would make JobRunner
        # recurrence re-enqueue with instance=job.object and silently re-target
        # the run instead of the sync; nothing consumed the rebind, so the run
        # is exposed via job.data instead.
        job.data = {**(job.data or {}), "validation_run_id": validation_run.pk}
        job.save(update_fields=["data"])
        try:
            _trim_validation_runs(sync)
        except JobTimeoutException:
            raise
        except Exception as exc:
            # Housekeeping must never mark a successful validation ERRORED.
            logger.warning(
                "Validation-run retention trim failed for sync %s (%s).",
                sync.pk,
                exception_type(exc),
            )
    except Exception as exc:
        if client is not None:
            record_forward_api_usage(sync, client)
        safe_save_job_data(job, sync)
        if type(exc) in (SyncError, JobTimeoutException):
            logger.error(
                "Forward validation failed for sync %s (%s).",
                sync.pk,
                exception_type(exc),
            )
        raise


def _recover_stuck_sync_work(job):
    """Recover one sync wedged by a worker that died mid-run.

    An RQ worker killed during a merge leaves the sync `MERGING` with no live
    execution behind it, and nothing times out. The classification and the
    recovery already existed and were reachable only from a command, so the
    only person who could unstick a sync was one with shell access - and the
    failure that causes it is announced in a job log, where a shell is exactly
    what the reader does not have.
    """
    from .utilities.stuck_recovery import classify_stuck_sync
    from .utilities.stuck_recovery import recover_stuck_sync

    sync = ForwardSync.objects.get(pk=job.object_id)
    verdict = classify_stuck_sync(sync)
    if verdict is None:
        # Not an error: the operator clicked a button offered by a report that
        # has since gone stale, or another recovery got there first.
        job.data = {
            "recovered": False,
            "reason": "nothing-stuck",
            "detail": (
                "This sync has no wedged job to recover. It either recovered on "
                "its own or another recovery already ran."
            ),
        }
        job.save(update_fields=["data"])
        return

    result = recover_stuck_sync(sync, verdict, user=job.user)
    job.data = {
        "recovered": True,
        "action": verdict.get("action"),
        "reason": verdict.get("reason"),
        "result": result,
    }
    job.save(update_fields=["data"])


def _asking_user(job):
    """The user whose object permissions bound a delete job.

    A job whose user was deleted while it waited has no permissions left to act
    with, so it deletes nothing.
    """
    user = getattr(job, "user", None)
    if user is None and isinstance(job, Job):
        raise PermissionDenied(
            "The user who queued this job no longer exists; nothing was deleted."
        )
    return user


def _permission_refusals(result):
    """The devices the job's user may not delete, when there are any."""
    count = result.get("permission_refused_device_count")
    return {"permission_refused_device_count": count} if count else {}


def _prune_uncovered_devices_work(
    job, *, include_quarantined=False, restrict_to_device_pks=None
):
    """Run reviewed uncovered-device pruning for a JobRunner-managed sync job.

    Same shape as the orphan prune, and the same reason for the flag: it
    arrives only from the operator button, and only when that operator ticked
    the box beside a named list of held devices. Nothing schedules this, so
    there is no unattended path that could override the quarantine.

    ``restrict_to_device_pks`` is the device page acting on one device. It can
    only narrow what the whole-set prune would delete; see
    `prune_uncovered_devices`.
    """
    from .utilities.scope_reconciliation import compute_scope_reconciliation
    from .utilities.scope_reconciliation import EmptyForwardScopeError
    from .utilities.scope_reconciliation import prune_uncovered_devices
    from .utilities.scope_reconciliation import ScopeCensusUnavailableError
    from .utilities.scope_reconciliation import ScopeShrinkGuardError

    sync = ForwardSync.objects.get(pk=job.object_id)
    try:
        report = compute_scope_reconciliation(sync)
        result = prune_uncovered_devices(
            sync,
            report=report,
            include_quarantined=include_quarantined,
            restrict_to_device_pks=restrict_to_device_pks,
            user=_asking_user(job),
        )
        job.data = {
            "pruned_device_count": result.get("pruned_device_count", 0),
            "pruned_object_count": result.get("pruned_object_count", 0),
            "out_of_scope_sample": result.get("out_of_scope_sample", []),
            # What was asked for, and why any of it was declined. Without both
            # a single-device request that deleted nothing is indistinguishable
            # from one that was never dispatched.
            "restricted_to_device_pks": list(restrict_to_device_pks or []),
            "refused_device_pks_by_reason": result.get("restricted_refusals", {}),
            "ownership_blocked_device_count": result.get(
                "ownership_blocked_device_count", 0
            ),
            "protected_device_count": result.get("protected_device_count", 0),
            # WHICH model refused, not just how many devices were refused. The
            # orphan prune has carried this since 2.5.5 and this one shipped
            # without it, so a device held by another plugin's rows - ten
            # netbox_routing BGP peers on its addresses, in the case that found
            # this - reported a bare count and named nothing to act on.
            "protected_by_model": result.get("protected_by_model", {}),
            "quarantine_held_device_count": result.get(
                "quarantine_held_device_count", 0
            ),
            "quarantine_overridden_device_count": result.get(
                "quarantine_overridden_device_count", 0
            ),
            "quarantine_required_runs": result.get("quarantine_required_runs"),
            "quarantine_required_hours": result.get("quarantine_required_hours"),
            **_permission_refusals(result),
        }
        job.save(update_fields=["data"])
    except ScopeCensusUnavailableError as exc:
        # Not a failure to hide behind a class name: without the census nothing
        # is known about WHY these devices are uncovered, and absent is the only
        # eligible reason. The message says exactly that.
        job.data = {"error": str(exc), "error_type": exception_type(exc)}
        job.save(update_fields=["data"])
        logger.error(
            "Forward uncovered pruning refused without a census (%s).",
            exception_type(exc),
        )
        raise
    except ScopeShrinkGuardError as exc:
        # Counts and a percentage only, never a device name, so the operator
        # gets the reason rather than a class name.
        job.data = {
            "error": str(exc),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        logger.error(
            "Forward uncovered pruning refused a shrinking scope (%s).",
            exception_type(exc),
        )
        raise
    except EmptyForwardScopeError as exc:
        job.data = {
            "error": safe_operation_failure("Forward uncovered pruning", exc),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        logger.error(
            "Forward uncovered pruning rejected an empty scope (%s).",
            exception_type(exc),
        )
        raise
    except Exception as exc:
        job.data = {
            "error": safe_operation_failure("Forward uncovered pruning", exc),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        raise


def _prune_unmanaged_devices_work(
    job, *, restrict_to_device_pks=(), release_routing=False
):
    """Run the reviewed prune of devices no sync is bound to.

    Operator button only, with the pks the operator reviewed and confirmed;
    nothing schedules it. See `prune_unmanaged_devices` for the eligibility
    allowlist and the per-run cap. Counts and pks are recorded, never names.
    """
    from .utilities.scope_reconciliation import compute_scope_reconciliation
    from .utilities.scope_reconciliation import EmptyForwardScopeError
    from .utilities.scope_reconciliation import prune_unmanaged_devices
    from .utilities.scope_reconciliation import ScopeCensusUnavailableError
    from .utilities.scope_reconciliation import summarize_held_devices

    sync = ForwardSync.objects.get(pk=job.object_id)
    try:
        report = compute_scope_reconciliation(sync)
        result = prune_unmanaged_devices(
            sync,
            report=report,
            restrict_to_device_pks=restrict_to_device_pks,
            release_routing=release_routing,
        )
        held = result.get("protected_by_device", {})
        job.data = {
            "pruned_device_count": result["pruned_device_count"],
            "pruned_object_count": result["pruned_object_count"],
            "restricted_to_device_pks": list(restrict_to_device_pks or []),
            "refused_device_pks_by_reason": result["refusals"],
            "ownership_blocked_device_count": result["ownership_blocked_device_count"],
            "protected_device_count": result["protected_device_count"],
            "protected_by_model": result.get("protected_by_model", {}),
            # WHICH device was held by WHAT: pks and model labels, never names.
            # A job that deleted nothing is otherwise a bare count, and the
            # operator cannot tell a refusal from a job that never ran.
            "protected_by_device": {str(pk): counts for pk, counts in held.items()},
            "held_summary": summarize_held_devices(
                held, option_was_on=bool(release_routing)
            ),
            "release_routing": bool(release_routing),
            "per_run_cap": result["cap"],
        }
        job.save(update_fields=["data"])
    except (ScopeCensusUnavailableError, EmptyForwardScopeError) as exc:
        job.data = {"error": str(exc), "error_type": exception_type(exc)}
        job.save(update_fields=["data"])
        logger.error(
            "Forward unmanaged-device pruning refused (%s).", exception_type(exc)
        )
        raise
    except Exception as exc:
        job.data = {
            "error": safe_operation_failure("Forward unmanaged-device pruning", exc),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        raise


def _merge_site_relabel_duplicates_work(job):
    """Repair existing site-relabel duplicate device pairs for this sync.

    Same discipline as the prunes above: the pair list is recomputed inside
    the job (`merge_site_relabel_duplicates` never trusts a caller-supplied
    set as final), a fraction-guard failure is reported by name rather than
    a bare class, and everything recorded is pks and counts - never a device
    or site name.
    """
    from .utilities.scope_reconciliation import merge_site_relabel_duplicates
    from .utilities.scope_reconciliation import SiteRelabelPairFractionGuardError

    sync = ForwardSync.objects.get(pk=job.object_id)
    try:
        result = merge_site_relabel_duplicates(sync, user=_asking_user(job))
        job.data = {
            "merged_count": result["merged_count"],
            "merged_pairs": result["merged_pairs"],
            "failed_count": result["failed_count"],
            "failed_pairs": result["failed_pairs"],
            "held_count": result["held_count"],
        }
        job.save(update_fields=["data"])
    except SiteRelabelPairFractionGuardError as exc:
        job.data = {"error": str(exc), "error_type": exception_type(exc)}
        job.save(update_fields=["data"])
        logger.error(
            "Site-relabel duplicate merge refused a large candidate set (%s).",
            exception_type(exc),
        )
        raise
    except Exception as exc:
        job.data = {
            "error": safe_operation_failure("Site-relabel duplicate merge", exc),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        raise


def _prune_out_of_scope_catalogue_work(job):
    """Delete routing policy entries no in-scope device holds, for this sync.

    Operator-initiated only. The candidate set is recomputed from a fresh
    Forward read inside the job, and only entries this sync provably created
    are ever deleted - see `routing_catalogue_cleanup`. Records counts per
    model and hold reasons, never a list name.
    """
    from .utilities.routing_catalogue_cleanup import CatalogueCleanupRefused
    from .utilities.routing_catalogue_cleanup import prune_out_of_scope_catalogue

    sync = ForwardSync.objects.get(pk=job.object_id)
    try:
        job.data = {"models": prune_out_of_scope_catalogue(sync)}
        job.save(update_fields=["data"])
    except CatalogueCleanupRefused as exc:
        job.data = {"refused": str(exc), "error_type": exception_type(exc)}
        job.save(update_fields=["data"])
        raise
    except Exception as exc:
        job.data = {
            "error": safe_operation_failure("Routing policy cleanup", exc),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        raise


def _preview_stale_device_rows_work(job, *, include_older_than_change_log=False):
    """Count the device rows Forward no longer returns that the state forgot.

    Read-only: a local comparison of the durable state, NetBox and the change
    log, no Forward call. Stores counts per model and hold reasons, never a
    name - see `stale_row_cleanup`. The operator's choice to also reach rows
    older than the change log is stored with the counts; the removal runs on
    that choice and no wider.
    """
    from .utilities.stale_row_cleanup import preview_stale_row_cleanup

    sync = ForwardSync.objects.get(pk=job.object_id)
    try:
        job.data = preview_stale_row_cleanup(
            sync, include_older_than_change_log=bool(include_older_than_change_log)
        )
        job.save(update_fields=["data"])
    except Exception as exc:
        job.data = {
            "error": safe_operation_failure("Stale device row preview", exc),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        raise


def _remove_stale_device_rows_work(
    job, *, preview_job_pk=None, include_older_than_change_log=None
):
    """Delete the stale device rows a reviewed preview counted.

    Operator-initiated only. The plan is recomputed inside the job and checked
    against the preview the operator saw; every delete goes through the sync's
    own delete adapters and is change-logged under the job's user. The removal
    takes the preview's choice about rows older than the change log and refuses
    a caller who asks for more (``include_older_than_change_log=True`` against a
    preview that did not opt in).
    """
    from .utilities.stale_row_cleanup import remove_stale_rows
    from .utilities.stale_row_cleanup import StaleRowCleanupRefused

    sync = ForwardSync.objects.get(pk=job.object_id)
    request = NetBoxFakeRequest(
        {
            "META": {},
            "POST": {},
            "GET": {},
            "FILES": {},
            "user": _resolve_request_user(sync=sync, job=job),
            "path": "",
            "id": job.job_id,
        }
    )
    try:
        with event_tracking(request):
            job.data = remove_stale_rows(
                sync,
                preview_job_pk=preview_job_pk,
                include_older_than_change_log=include_older_than_change_log,
            )
        job.save(update_fields=["data"])
    except StaleRowCleanupRefused as exc:
        job.data = {"refused": str(exc), "error_type": exception_type(exc)}
        job.save(update_fields=["data"])
        raise
    except Exception as exc:
        job.data = {
            "error": safe_operation_failure("Stale device row removal", exc),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        raise


def _site_move_preview_work(job):
    """List the VLANs a site move left that may be removed, and why others stay.

    Asks Forward for its complete VLAN result and
    reads main, never the branch the person had selected. Stores ids, numbers, site
    ids and reasons, no names; the page shows the newest completed one.
    """
    from netbox_branching.utilities import deactivate_branch

    from .utilities import site_move_leftovers
    from .utilities.scope_ipam_audit import site_move_audit
    from .utilities.scope_reconciliation import site_move_scope_report

    with deactivate_branch():
        sync = ForwardSync.objects.get(pk=job.object_id)
        try:
            job.data = site_move_leftovers.preview_for_job(
                sync,
                user=job.user,
                audit=site_move_audit(),
                scope_report=site_move_scope_report(sync),
            )
            job.save(update_fields=["data"])
        except site_move_leftovers.RemovalRefused as exc:
            job.data = {"refused": exc.reason, "error_type": exception_type(exc)}
            job.save(update_fields=["data"])
            raise
        except Exception as exc:
            job.data = {
                "error": safe_operation_failure("Site-move VLAN preview", exc),
                "error_type": exception_type(exc),
            }
            job.save(update_fields=["data"])
            raise


# How often the site-move removal saves what it has deleted so far to its job record,
# in VLANs. Under the worker's job timeout (`effective_forward_job_timeout`, at least
# 7,200 s) a removal that stops keeps its record: saved every this many VLANs while
# it runs, and in full when the timeout interrupts it.
SITE_MOVE_PROGRESS_EVERY = 25


def _site_move_removal_record(result, preview_job_pk, **extra):
    return {
        "deleted": list(result.get("deleted") or []),
        "kept": list(result.get("kept") or []),
        "preview_job": preview_job_pk,
        **extra,
    }


def _site_move_remove_vlans_work(job, *, preview_job_pk=None):
    """Delete the VLANs a named, reviewed preview listed, each tested again.

    Operator-initiated only: never a sync run,
    never a schedule. Refused, deleting nothing, without a completed preview of this
    sync or when a run finished merging after it, and while a sync run or merge of
    this sync is queued or running (asked again before each VLAN). Every delete is
    change-logged under the job's user, within that user's object permissions, in
    main. What it has deleted is saved to the job as it goes; when the worker's job
    timeout stops it, the job keeps that list and says it stopped.
    """
    from django.utils import timezone
    from netbox_branching.utilities import deactivate_branch
    from rq.timeouts import JobTimeoutException

    from .utilities import site_move_leftovers
    from .utilities.scope_ipam_audit import site_move_audit
    from .utilities.scope_reconciliation import site_move_scope_report
    from .utilities.sync_facade import sync_write_active
    from .utilities.sync_facade import sync_wrote_since

    so_far = {"result": None, "count": 0}
    # What the removal reads (the Forward result, the stored report's sites) is
    # read from here on; a sync that writes after this makes it stale.
    started = timezone.now()

    def progress(result):
        so_far["result"] = result
        so_far["count"] += 1
        if so_far["count"] % SITE_MOVE_PROGRESS_EVERY == 0:
            job.data = _site_move_removal_record(
                result, preview_job_pk, in_progress=True
            )
            job.save(update_fields=["data"])

    with deactivate_branch():
        sync = ForwardSync.objects.get(pk=job.object_id)
        try:
            job.data = site_move_leftovers.removal_for_job(
                sync,
                user=job.user,
                audit=site_move_audit(),
                scope_report=site_move_scope_report(sync),
                preview_job_pk=preview_job_pk,
                busy=lambda: sync_write_active(sync),
                wrote_since=lambda: sync_wrote_since(sync, started),
                request_id=job.job_id,
                progress=progress,
            )
            job.save(update_fields=["data"])
        except JobTimeoutException as exc:
            job.data = _site_move_removal_record(
                so_far["result"] or {},
                preview_job_pk,
                in_progress=False,
                stopped="job_timeout",
                error_type=exception_type(exc),
            )
            job.save(update_fields=["data"])
            raise
        except site_move_leftovers.RemovalRefused as exc:
            job.data = {"refused": exc.reason, "error_type": exception_type(exc)}
            job.save(update_fields=["data"])
            raise
        except Exception as exc:
            job.data = {
                "error": safe_operation_failure("Site-move VLAN removal", exc),
                "error_type": exception_type(exc),
            }
            job.save(update_fields=["data"])
            raise


def _preview_platform_restore_work(job):
    """Count what a sync run blanked the platform on, and what is restorable.

    Read-only: the NetBox change log and the device table, no Forward call.
    Stores counts and hold reasons only - see `platform_restore`.
    """
    from .utilities.platform_restore import preview_platform_restore

    sync = ForwardSync.objects.get(pk=job.object_id)
    try:
        job.data = preview_platform_restore(sync)
        job.save(update_fields=["data"])
    except Exception as exc:
        job.data = {
            "error": safe_operation_failure("Platform restore preview", exc),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        raise


def _restore_platforms_work(job, *, preview_job_pk=None):
    """Put back the platforms a reviewed preview counted.

    Operator-initiated only. Needs a completed preview newer than the latest
    finalized ingestion, restores no more than that preview counted, runs under
    the invoking user so each edit is change-logged to them, and is refused while
    a sync run is active.
    """
    from .utilities.platform_restore import PlatformRestoreRefused
    from .utilities.platform_restore import run_platform_restore

    sync = ForwardSync.objects.get(pk=job.object_id)
    try:
        job.data = run_platform_restore(
            sync,
            user=_resolve_request_user(sync=sync, job=job),
            preview_job_pk=preview_job_pk,
        )
        job.save(update_fields=["data"])
    except PlatformRestoreRefused as exc:
        job.data = {"refused": exc.reason, "error_type": exception_type(exc)}
        job.save(update_fields=["data"])
        raise
    except Exception as exc:
        job.data = {
            "error": safe_operation_failure("Platform restore", exc),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        raise


def _release_foreign_delete_blockers_work(
    job, *, device_pk=None, expected_blockers=None
):
    """Release exactly the netbox_routing rows an operator saw on the device panel.

    ``expected_blockers`` pins ``{label: count}`` as rendered when the
    operator clicked. A fresh `describe_delete_blockers` that no longer
    matches means something changed underneath them - another sync ran,
    another operator acted - and the job refuses rather than releasing a
    different set of rows than the one it showed and got confirmed.

    This action has no whole-set meaning - there is no device to act on
    without one being named - so unlike the prunes, calling it with neither
    argument is not a broader version of the same job, just a bad request.
    """
    from dcim.models import Device

    from .utilities.workload_state import describe_delete_blockers
    from .utilities.workload_state import ForeignDeleteBlockerNotAllowlisted
    from .utilities.workload_state import ForeignDeleteBlockerSafetyCapExceeded
    from .utilities.workload_state import release_foreign_delete_blockers

    if device_pk is None:
        job.data = {"error": "No device was named for this release."}
        job.save(update_fields=["data"])
        return
    expected_blockers = expected_blockers or {}

    try:
        device = Device.objects.get(pk=device_pk)
    except Device.DoesNotExist:
        job.data = {"error": f"Device #{device_pk} no longer exists."}
        job.save(update_fields=["data"])
        return

    current_blockers = dict(describe_delete_blockers(device))
    if current_blockers != dict(expected_blockers):
        job.data = {
            "error": (
                "The blocking rows changed since this was requested; nothing "
                "was released. Reload the device page and try again."
            ),
            "expected_blockers": dict(expected_blockers),
            "current_blockers": current_blockers,
        }
        job.save(update_fields=["data"])
        return

    try:
        released = release_foreign_delete_blockers(device)
    except ForeignDeleteBlockerNotAllowlisted as exc:
        job.data = {
            "error": str(exc),
            "error_type": exception_type(exc),
            "blocking_label": exc.label,
            "blocking_count": exc.count,
        }
        job.save(update_fields=["data"])
        raise
    except ForeignDeleteBlockerSafetyCapExceeded as exc:
        job.data = {
            "error": safe_operation_failure("Foreign delete-blocker release", exc),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        raise
    job.data = {"released": released}
    job.save(update_fields=["data"])


def _prune_forward_orphans_work(job, *, include_quarantined=False):
    """Run reviewed orphan pruning for a JobRunner-managed sync job.

    ``include_quarantined`` arrives only from the operator button, and only when
    that operator ticked the box next to a named list of held devices. A
    standing-schedule occurrence calls this with no kwargs, so the unattended
    path - the one that deleted 76 devices at a customer - can never override the
    quarantine.
    """
    from .utilities.scope_reconciliation import compute_scope_reconciliation
    from .utilities.scope_reconciliation import EmptyForwardScopeError
    from .utilities.scope_reconciliation import prune_orphan_devices
    from .utilities.scope_reconciliation import prune_orphan_sites
    from .utilities.scope_reconciliation import ScopeShrinkGuardError

    sync = ForwardSync.objects.get(pk=job.object_id)
    try:
        report = compute_scope_reconciliation(sync)
        device_result = prune_orphan_devices(
            sync,
            report=report,
            include_quarantined=include_quarantined,
            user=_asking_user(job),
        )
        site_result = prune_orphan_sites(sync, report=report, user=_asking_user(job))
        job.data = {
            "pruned_device_count": device_result.get("pruned_device_count", 0),
            "pruned_object_count": device_result.get("pruned_object_count", 0),
            "out_of_scope_sample": device_result.get("out_of_scope_sample", []),
            "pruned_site_count": site_result.get("pruned_site_count", 0),
            # Present only when no site was looked at, with why.
            **(
                {"site_prune_refused": site_result["site_prune_refused"]}
                if site_result.get("site_prune_refused")
                else {}
            ),
            "ownership_blocked_device_count": device_result.get(
                "ownership_blocked_device_count", 0
            ),
            "protected_device_count": device_result.get("protected_device_count", 0),
            "protected_by_model": device_result.get("protected_by_model", {}),
            "quarantine_held_device_count": device_result.get(
                "quarantine_held_device_count", 0
            ),
            "quarantine_overridden_device_count": device_result.get(
                "quarantine_overridden_device_count", 0
            ),
            "quarantine_required_runs": device_result.get("quarantine_required_runs"),
            "quarantine_required_hours": device_result.get("quarantine_required_hours"),
            **_permission_refusals(device_result),
        }
        job.save(update_fields=["data"])
    except ScopeShrinkGuardError as exc:
        # The refusal text carries only counts and a percentage, never a device
        # name, so the operator gets the actual reason rather than a class name.
        # Without it the button reports a bare exception for a refusal whose
        # whole point is telling them how much would have been deleted.
        job.data = {
            "error": str(exc),
            "error_type": exception_type(exc),
            "out_of_scope_count": report.get("netbox_out_of_scope", 0),
            "previously_managed_count": report.get("forward_previously_managed", 0),
        }
        job.save(update_fields=["data"])
        logger.error(
            "Forward orphan pruning refused a shrinking scope (%s).",
            exception_type(exc),
        )
        raise
    except EmptyForwardScopeError as exc:
        job.data = {
            "error": safe_operation_failure("Forward orphan pruning", exc),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        logger.error(
            "Forward orphan pruning rejected an empty scope (%s).",
            exception_type(exc),
        )
        raise
    except Exception as exc:
        # Record the failure on the job so it is visible in the UI (the Data panel)
        # instead of an empty Error field with null data.
        job.data = {
            "error": safe_operation_failure("Forward orphan pruning", exc),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        if type(exc) in (SyncError, JobTimeoutException):
            logger.error(
                "Forward orphan pruning failed (%s).",
                exception_type(exc),
            )
        raise


def _refresh_forward_device_analysis_work(job, *args, **kwargs):
    """Background refresh of per-device Forward analysis (reachability proxy,
    connectivity-degree blast radius, CVE exposure) into ForwardDeviceAnalysis."""
    from .utilities.device_analysis import refresh_device_analysis

    sync = ForwardSync.objects.get(pk=job.object_id)
    try:
        job.data = _overlay_job_data(
            refresh_device_analysis(
                sync,
                snapshot_id=kwargs.get("snapshot_id"),
                ingestion_id=kwargs.get("ingestion_id"),
            ),
            kwargs,
        )
        job.save(update_fields=["data"])
    except StalePostSyncSnapshotError:
        _complete_stale_post_sync_overlay(job, sync, **kwargs)
    except Exception as exc:
        # Record the failure on the job so it is visible in the UI (the Data
        # panel) instead of an empty Error field with null data.
        job.data = _overlay_job_data(
            {
                "error": safe_operation_failure("Forward device analysis", exc),
                "error_type": exception_type(exc),
            },
            kwargs,
        )
        job.save(update_fields=["data"])
        if type(exc) in (SyncError, JobTimeoutException):
            logger.error(
                "Forward device analysis failed (%s).",
                exception_type(exc),
            )
        raise


# Namespace for the per-sync config-backup lock (two-int advisory lock key).
_CONFIG_BACKUP_LOCK_NAMESPACE = 0x46574342  # "FWCB"


@contextlib.contextmanager
def _one_config_backup_per_sync(sync_pk):
    """Yield True when this job may run the backup for ``sync_pk``, else False.

    The backup no longer holds the ownership lock for its run, so two of them
    (an automatic one after back-to-back syncs, or the button during one) could
    overlap and the second git push would be refused as non-fast-forward with
    an error that reads like a protected branch. A session advisory lock, taken
    without waiting, keeps one per sync; Postgres releases it if the worker dies.
    """
    from django.db import connection

    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT pg_try_advisory_lock(%s, %s)",
            [_CONFIG_BACKUP_LOCK_NAMESPACE, int(sync_pk)],
        )
        acquired = bool(cursor.fetchone()[0])
    try:
        yield acquired
    finally:
        if acquired:
            # A connection lost during an hour-long backup already released the
            # lock; failing here would turn a pushed backup into an errored job
            # or hide the exception that ended it.
            try:
                with connection.cursor() as cursor:
                    cursor.execute(
                        "SELECT pg_advisory_unlock(%s, %s)",
                        [_CONFIG_BACKUP_LOCK_NAMESPACE, int(sync_pk)],
                    )
            except JobTimeoutException:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "Config backup lock release failed: %s", type(exc).__name__
                )


def _queue_backup_of_newer_snapshot(sync, job, snapshot_id, kwargs):
    """After an automatic backup, back up the newest synced snapshot if newer.

    A sync that finishes while a backup runs gets no backup of its own: the
    enqueue declines while one is active, and a job that does start finds the
    lock held. Without this, git kept the older snapshot's configs until some
    later sync happened to finish with no backup running.
    """
    if not kwargs.get("ingestion_id"):
        return  # The operator button backs up what it was asked to.
    try:
        latest = sync.latest_baseline_ingestion()
        latest_snapshot = str(getattr(latest, "snapshot_id", "") or "").strip()
        if not latest_snapshot or latest_snapshot == str(snapshot_id or "").strip():
            return
        sync.refresh_from_db()
        _maybe_enqueue_config_backup(
            sync,
            snapshot_id=latest_snapshot,
            ingestion_id=latest.pk,
            exclude_job_id=job.pk,
        )
    except JobTimeoutException:
        raise
    except Exception as exc:  # noqa: BLE001 - the backup itself succeeded
        logger.warning("Follow-up config backup enqueue failed: %s", exc)


def _run_forward_config_backup_work(job, *args, **kwargs):
    """Background config backup to the configured git data source.

    The result carries counts and durations only; configuration text never
    reaches job data, logs, or bundles.
    """
    from .utilities.config_backup import ConfigBackupError
    from .utilities.config_backup import run_config_backup
    from .utilities.post_sync import current_post_sync_snapshot

    sync = ForwardSync.objects.get(pk=job.object_id)
    try:
        sync.logger = SyncLogging(job=job.pk)
        snapshot_id = kwargs.get("snapshot_id")
        if not snapshot_id:
            # The post-sync overlay always supplies one. The operator button
            # does not, and `run_config_backup` skips with "no snapshot id"
            # rather than guessing - so resolve it here, in the job, where a
            # Forward call belongs. Resolved before the post-sync guard so the
            # guard has something to compare.
            snapshot_id = sync.resolve_snapshot_id(sync.source.get_client())
        # Prove the generation is current, then let go. The backup reads Forward
        # and writes a git repository for most of an hour on a large estate and
        # changes no NetBox state, so it must not hold the sync and source rows
        # or the global ownership lock while it runs: it used to, and every
        # sync, merge, prune and sync-form save waited behind it (a customer's
        # sync edit timed out at the gateway and was lost).
        with current_post_sync_snapshot(
            sync,
            kwargs.get("snapshot_id"),
            ingestion_id=kwargs.get("ingestion_id"),
        ):
            pass
        with _one_config_backup_per_sync(sync.pk) as acquired:
            if not acquired:
                job.data = _overlay_job_data(
                    {
                        "skipped": True,
                        # The key Health and the bundle read for a skip.
                        "skipped_reason": (
                            "another config backup for this sync is running"
                        ),
                    },
                    kwargs,
                )
                job.save(update_fields=["data"])
                sync.logger.log_info(
                    "Config backup skipped: another backup for this sync is "
                    "already running. When it finishes it queues a backup of "
                    "the newest synced snapshot if that is not the one it took."
                )
                return
            result = run_config_backup(
                sync,
                snapshot_id=snapshot_id,
                logger=sync.logger,
            )
        job.data = _overlay_job_data(result.as_dict(), kwargs)
        job.save(update_fields=["data"])
        _queue_backup_of_newer_snapshot(sync, job, snapshot_id, kwargs)
    except StalePostSyncSnapshotError:
        _complete_stale_post_sync_overlay(job, sync, **kwargs)
    except ConfigBackupError as exc:
        # This subclass's own message is already operator-safe - see its
        # docstring. Preserved verbatim rather than collapsed through
        # `safe_operation_failure`, which is why an unset `branch` parameter
        # or an unreachable remote used to show only "ForwardSyncError" with
        # no way to tell the two apart without a diagnostic script.
        # `stage` and `failure_category` are closed, value-free tokens: the
        # support bundle redacts `error` by key, so without them an exported
        # failure said nothing at all.
        job.data = _overlay_job_data(
            {
                "error": str(exc),
                "error_type": exception_type(exc),
                "stage": getattr(exc, "stage", None),
                "failure_category": getattr(exc, "category", None),
            },
            kwargs,
        )
        job.save(update_fields=["data"])
        logger.error("Forward config backup failed (%s).", str(exc))
        raise
    except Exception as exc:
        job.data = _overlay_job_data(
            {
                "error": safe_operation_failure("Forward config backup", exc),
                "error_type": exception_type(exc),
            },
            kwargs,
        )
        job.save(update_fields=["data"])
        logger.error(
            "Forward config backup failed (%s).",
            exception_type(exc),
            exc_info=type(exc) not in (SyncError, JobTimeoutException),
        )
        raise


def _log_site_relabel_backlog(job, sync):
    """One job-log warning after each sync while site-relabel duplicates exist.

    The report this job just stored is what proves which copy is current, so
    this is the moment the repair's count is freshest. Advisory: a failure to
    count never fails the tag pass.
    """
    from .utilities.scope_reconciliation import site_relabel_pairs

    try:
        report = site_relabel_pairs(sync, check_protecting=False)
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001 - advisory only
        return
    ready, held = len(report["pairs"]), len(report["held"])
    if not ready and not held:
        return
    message = (
        f"{ready} site-relabel duplicate device pair(s) are ready to merge and "
        f"{held} are held. Open Scope Reconciliation -> Merge site-relabel "
        "duplicates; the Health tab lists why each held pair is held."
    )
    job.log(
        logging.makeLogRecord(
            {"levelno": logging.WARNING, "levelname": "WARNING", "msg": message}
        )
    )


def _reconcile_forward_device_scope_tags_work(job, *args, **kwargs):
    """Background sync of the maintained device status tags for a sync.

    ``forward-backfilled``, ``forward-out-of-scope`` and ``forward-uncovered``.

    Runs as a job because it issues a live Forward scope query and may tag/untag
    many devices (with change-logging signals), which can exceed an HTTP gateway
    timeout on large fabrics.
    """
    from .utilities.scope_reconciliation import tag_backfilled_devices

    sync = ForwardSync.objects.get(pk=job.object_id)
    try:
        job.data = _overlay_job_data(
            tag_backfilled_devices(
                sync,
                snapshot_id=kwargs.get("snapshot_id"),
                ingestion_id=kwargs.get("ingestion_id"),
            ),
            kwargs,
        )
        job.save(update_fields=["data"])
        _log_site_relabel_backlog(job, sync)
        _reconcile_completed_ingestion_catchup(
            sync,
            kwargs.get("ingestion_id"),
            current_job=job,
        )
    except StalePostSyncSnapshotError:
        _complete_stale_post_sync_overlay(job, sync, **kwargs)
    except Exception as exc:
        from .ports.models import ForwardOwnershipReconciliation

        _mark_overlay_ownership_failed(
            sync,
            kwargs,
            [
                ForwardOwnershipReconciliation.Domain.SCOPE_TAGS,
                ForwardOwnershipReconciliation.Domain.STATUS_TAGS,
            ],
            exc,
        )
        # Record the failure on the job so it is visible in the UI (the Data
        # panel) instead of an empty Error field with null data.
        overlay_error = {
            "error": safe_operation_failure("Forward scope reconciliation", exc),
            "error_type": exception_type(exc),
        }
        if type(exc).__name__ == "OwnershipConflictError":
            from .ports.diagnostics import ownership_conflict_reason

            overlay_error["conflict_reason"] = ownership_conflict_reason(exc)
        job.data = _overlay_job_data(overlay_error, kwargs)
        job.save(update_fields=["data"])
        if type(exc) in (SyncError, JobTimeoutException):
            logger.error(
                "Forward scope reconciliation failed (%s).",
                exception_type(exc),
            )
        raise


def _link_forward_vsys_parents_work(job, *args, **kwargs):
    """Background linkage of virtual-context firewalls (Palo vsys / Fortinet vdom)
    to their physical chassis via the ``forward_parent_device`` custom field.

    Runs as a job because it issues a live Forward query and may update many
    devices. Non-destructive — only sets/clears the custom field.
    """
    from .utilities.logging import SyncLogging
    from .utilities.vsys_parent import link_vsys_parents

    sync = ForwardSync.objects.get(pk=job.object_id)
    try:
        client = sync.source.get_client()
        job.data = _overlay_job_data(
            link_vsys_parents(
                sync,
                client,
                SyncLogging(),
                snapshot_id=kwargs.get("snapshot_id"),
                ingestion_id=kwargs.get("ingestion_id"),
            ),
            kwargs,
        )
        job.save(update_fields=["data"])
        _reconcile_completed_ingestion_catchup(
            sync,
            kwargs.get("ingestion_id"),
            current_job=job,
        )
    except StalePostSyncSnapshotError:
        _complete_stale_post_sync_overlay(job, sync, **kwargs)
    except Exception as exc:
        from .ports.models import ForwardOwnershipReconciliation

        _mark_overlay_ownership_failed(
            sync,
            kwargs,
            [ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS],
            exc,
        )
        job.data = _overlay_job_data(
            {
                "error": safe_operation_failure("Forward parent reconciliation", exc),
                "error_type": exception_type(exc),
            },
            kwargs,
        )
        job.save(update_fields=["data"])
        if type(exc) in (SyncError, JobTimeoutException):
            logger.error(
                "Forward parent reconciliation failed (%s).",
                exception_type(exc),
            )
        raise


def _prune_stale_hardware_notices_work(job):
    """Delete DLM hardware notices Forward no longer emits.

    A notice whose device type is absent from the live hardware-notice result is
    stale; nothing else will ever refresh or remove it, because removals reach
    NetBox only from a Forward diff of the query now in use.

    Runs as a background job because it issues a live Forward fetch. Deliberately
    NOT keyed on "the device type holds no devices": notices are written
    network-wide while devices are imported tag-scoped, so hardware outside the
    include tags legitimately has none.
    """
    from .utilities.dlm_notice_audit import delete_stale_hardware_notices
    from .utilities.dlm_notice_audit import emitted_device_type_slugs
    from .utilities.dlm_notice_audit import fetch_emitted_hardware_notice_rows
    from .utilities.dlm_notice_audit import stale_hardware_notices

    sync = ForwardSync.objects.get(pk=job.object_id)
    sync.logger = SyncLogging(job=job.pk)
    rows, fetch_error = fetch_emitted_hardware_notice_rows(sync)
    if rows is None:
        job.data = {
            "available": False,
            "reason": fetch_error,
            "deleted_notice_count": 0,
        }
        job.save(update_fields=["data"])
        return
    report = stale_hardware_notices(emitted_device_type_slugs(rows), sample_limit=None)
    if not report["available"]:
        job.data = {
            "available": False,
            "reason": report["reason"],
            "deleted_notice_count": 0,
        }
        job.save(update_fields=["data"])
        return
    result = delete_stale_hardware_notices(report["stale_notice_ids"])
    job.data = {
        "available": True,
        "forward_emitted_device_types": report["forward_emitted_device_types"],
        "stale_notice_count": report["stale_notice_count"],
        "deleted_notice_count": result["deleted_notice_count"],
        # Device-type models are vendor hardware names, not customer data, and
        # they are what an operator needs to see to trust the deletion.
        "deleted_device_types": sorted(
            f"{row['manufacturer']} {row['model']}".strip()
            for row in report["stale_notices"]
        ),
    }
    job.save(update_fields=["data"])


def _tag_delete_eligible_ipam_work(job):
    """Run tag-only delete-eligibility reconciliation for a sync job."""
    from .utilities.logging import SyncLogging
    from .utilities.scope_ipam_audit import delete_eligible_remediation
    from .utilities.scope_ipam_audit import tag_delete_eligible_ipam

    sync = ForwardSync.objects.get(pk=job.object_id)
    try:
        client = sync.source.get_client()
        result = tag_delete_eligible_ipam(sync, client, SyncLogging())
        job.data = {**result, "remediation": delete_eligible_remediation(result)}
        job.save(update_fields=["data"])
    except Exception as exc:
        # Record the failure on the job so it is visible in the UI (the Data
        # panel) instead of an empty Error field with null data.
        job.data = {
            "error": safe_operation_failure(
                "Forward delete-eligibility reconciliation", exc
            ),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        if type(exc) in (SyncError, JobTimeoutException):
            logger.error(
                "Forward delete-eligibility reconciliation failed (%s).",
                exception_type(exc),
            )
        raise


def _tag_bgp_neighbour_ips_work(job):
    """Tag the addresses a BGP peer needs, change-logged to the invoking user."""
    from .utilities import tenant_scope
    from .utilities.bgp_neighbour_ips import tag_bgp_neighbour_ips

    sync = ForwardSync.objects.get(pk=job.object_id)
    try:
        with tenant_scope.active(sync):
            result = tag_bgp_neighbour_ips(
                user=_resolve_request_user(sync=sync, job=job)
            )
        job.data = {"available": result is not None, **(result or {})}
        job.save(update_fields=["data"])
    except Exception as exc:
        # Recorded on the job so the failure is visible in the UI, not an empty
        # Error field with null data.
        job.data = {
            "error": safe_operation_failure("Tagging BGP neighbour addresses", exc),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        raise


def _dependency_preview_work(job):
    """Run a dependency preview for a JobRunner-managed sync job."""
    from .utilities.dependency_preview import _dependency_dry_run_payload

    sync = ForwardSync.objects.get(pk=job.object_id)
    client = None
    try:
        sync.logger = SyncLogging(job=job.pk)
        client = sync.source.get_client()
        payload = _dependency_dry_run_payload(sync, client=client)
        job.data = json_safe_value(payload)
        job.save(update_fields=["data"])
    except Exception as exc:
        import traceback as _traceback

        from .utilities.api_usage import record_forward_api_usage
        from .ports.diagnostics import plugin_raise_site
        from .ports.diagnostics import with_raise_site

        # Record the failure on the job so it is visible in the UI (the Data
        # panel) instead of an empty Error field with null data.
        #
        # And name WHERE it failed. A deployment lost its whole drift report to
        # a bare `AttributeError` here - no file, no line, no attribute - which
        # is the same opacity the raise-site work removed from sync and merge
        # failures in 2.8.6. This path was never wired into it, so the one job
        # an operator runs to look at their estate was the one that could still
        # fail anonymously.
        raise_site = plugin_raise_site(exc)
        job.data = {
            "error": with_raise_site(
                safe_operation_failure("Forward dependency preview", exc),
                {"raise_site": raise_site},
            ),
            "error_type": exception_type(exc),
            # Redacted wholesale on export by `sanitize_job_diagnostics`, so it
            # is readable on the job page and never leaves the deployment.
            "traceback": "".join(
                _traceback.format_exception(type(exc), exc, exc.__traceback__)
            ),
            "forward_api_usage": record_forward_api_usage(sync, client),
        }
        job.save(update_fields=["data"])
        # Log every failure, and the UNEXPECTED ones with their traceback.
        #
        # The condition used to be the other way round: only `SyncError` and
        # `JobTimeoutException` were logged, and without `exc_info`. Those are
        # the two this code anticipated, so the exceptions it did NOT anticipate
        # - the ones actually worth a server-log entry - produced no log line at
        # all. An `AttributeError` here wrote nothing anywhere.
        expected = type(exc) in (SyncError, JobTimeoutException)
        logger.error(
            "Forward dependency preview failed (%s).",
            exception_type(exc),
            exc_info=not expected,
        )
        raise


def _scope_reconciliation_work(job):
    """Compute the scope reconciliation report off the request path.

    The view used to run this inline on GET. It issues two live NQE
    `fetch_all` queries — every device and every endpoint in the network — so on
    a fabric of any size the page exceeded the gateway timeout and returned 504
    with the queries still running. It also meant every page load hit Forward,
    which is the call volume Forward engineering has asked us to reduce.

    Mirrors `_dependency_preview_work`: compute once in the background, persist
    on the job, and let the page render the stored result.
    """
    from .utilities.scope_reconciliation import compute_scope_reconciliation
    from .utilities.scope_reconciliation import public_scope_report

    sync = ForwardSync.objects.get(pk=job.object_id)
    client = None
    try:
        sync.logger = SyncLogging(job=job.pk)
        client = sync.source.get_client()
        report = compute_scope_reconciliation(sync)
        job.data = public_scope_report(report)
        job.save(update_fields=["data"])
    except Exception as exc:
        from .utilities.api_usage import record_forward_api_usage
        from .utilities.ownership import OwnershipConflictError
        from .utilities.ownership import ownership_conflict_reason

        message = safe_operation_failure("Forward scope reconciliation", exc)
        data = {
            "error_type": exception_type(exc),
            "forward_api_usage": record_forward_api_usage(sync, client),
        }
        # safe_operation_failure already names the refusing rule in the
        # message; record it as a field too so it can be filtered on.
        if isinstance(exc, OwnershipConflictError):
            data["conflict_reason"] = ownership_conflict_reason(exc)
        data["error"] = message
        job.data = data
        job.save(update_fields=["data"])
        if type(exc) in (SyncError, JobTimeoutException):
            logger.error(
                "Forward scope reconciliation failed (%s).",
                exception_type(exc),
            )
        raise


def _module_readiness_work(job):
    """Compute the module-readiness report off the request path.

    The page used to compute this on GET: a live Forward fetch of every module
    row plus every device name and module bay loaded into memory. During a sync
    that contended for the same Forward throttle and database, and an operator
    got a 504 with the work still running. Compute once in the background,
    store the result on the job, and let the page render what is stored.
    """
    from .utilities.json_safe import json_safe_value
    from .utilities.module_readiness import compute_module_readiness_for_sync

    sync = ForwardSync.objects.get(pk=job.object_id)
    try:
        sync.logger = SyncLogging(job=job.pk)
        report = compute_module_readiness_for_sync(sync)
        job.data = json_safe_value(
            {
                "payload": report.as_dict(),
                "module_bay_plan_rows": list(report.module_bay_plan_rows),
                "missing_device_names": list(report.missing_device_names),
            }
        )
        job.save(update_fields=["data"])
    except Exception as exc:
        job.data = {
            "error": safe_operation_failure("Forward module readiness", exc),
            "error_type": exception_type(exc),
        }
        job.save(update_fields=["data"])
        if type(exc) in (SyncError, JobTimeoutException):
            logger.error("Forward module readiness failed (%s).", exception_type(exc))
        raise


def _complete_recovered_sync_producers(sync, producer_job_pks):
    producer_job_pks = list(dict.fromkeys(producer_job_pks or []))
    if not producer_job_pks:
        from .utilities.sync_facade import reconcile_standing_schedules

        sync.refresh_from_db(fields=["parameters"])
        reconcile_standing_schedules(sync)
        return
    producers = list(Job.objects.filter(pk__in=producer_job_pks))
    Job.objects.filter(
        pk__in=producer_job_pks,
        status__in=JobStatusChoices.ENQUEUED_STATE_CHOICES,
    ).update(
        status=JobStatusChoices.STATUS_COMPLETED,
        completed=local_now(),
        error="",
    )
    scheduled_name = f"{sync.name} - scheduled"
    scheduled = [producer for producer in producers if producer.name == scheduled_name]
    if scheduled:
        producer = max(
            scheduled,
            key=lambda item: (item.started or item.created, item.pk),
        )
        _reconcile_sync_run_schedules(sync, producer, adhoc=False)
    else:
        producer = max(
            producers,
            key=lambda item: (item.started or item.created, item.pk),
        )
        _reconcile_sync_run_schedules(sync, producer, adhoc=True)


def _merge_forwardingestion_work(
    job,
    remove_branch=True,
    recovery_sync_job_pks=None,
    accept_reported_failures=False,
    *args,
    **kwargs,
):
    ingestion = ForwardIngestion.objects.get(pk=job.object_id)
    with advisory_lock(ADVISORY_LOCK_KEYS["job-schedules"]):
        if not start_job_once(job):
            return
    try:
        request = NetBoxFakeRequest(
            {
                "META": {},
                "POST": ingestion.sync.parameters,
                "GET": {},
                "FILES": {},
                "user": _resolve_request_user(sync=ingestion.sync, job=job),
                "path": "",
                "id": job.job_id,
            }
        )

        if ingestion.merge_applied_at is not None:
            sync = ingestion.sync
            sync.logger = SyncLogging(job=job.pk)
            from .ports.merge_driving import resume_post_merge_bookkeeping

            if not resume_post_merge_bookkeeping(
                ingestion,
                remove_branch=remove_branch,
            ):
                raise SyncError(
                    "Ingestion branch is not merged; post-merge bookkeeping "
                    "cannot be resumed."
                )
            ingestion.refresh_from_db()
            sync.refresh_from_db()
            sync.logger.log_info(
                "Forward ingestion branch is already merged or no longer present; "
                "post-merge bookkeeping is complete.",
                obj=ingestion,
            )
            safe_save_job_data(job, sync)
            _finish_completed_job_with_overlays(
                job,
                sync,
                snapshot_id=ingestion.snapshot_id,
                ingestion_id=ingestion.pk,
            )
            _complete_recovered_sync_producers(sync, recovery_sync_job_pks)
            return
        if not _claim_ingestion_merge_job(ingestion, job):
            ingestion.sync.logger = SyncLogging(job=job.pk)
            ingestion.sync.logger.log_info(
                "Skipping a stale or duplicate merge job; only the current "
                "ingestion merge job may apply this branch.",
                obj=ingestion,
            )
            safe_save_job_data(job, ingestion.sync)
            terminate_job_once(job)
            return
        if isinstance(job, Job):
            ingestion.merge_job = job
        ingestion.save(update_fields=["merge_job"])
        ingestion.sync.logger = SyncLogging(job=job.pk)
        with event_tracking(request):
            ingestion.sync_merge(
                remove_branch=remove_branch,
                claimed_job=job,
                accept_reported_failures=accept_reported_failures,
            )
        safe_save_job_data(job, ingestion.sync)
        _finish_completed_job_with_overlays(
            job,
            ingestion.sync,
            snapshot_id=ingestion.snapshot_id,
            ingestion_id=ingestion.pk,
        )
        _complete_recovered_sync_producers(
            ingestion.sync,
            recovery_sync_job_pks,
        )
    except Exception as exc:
        timeout = isinstance(exc, JobTimeoutException)
        partial_merge = isinstance(exc, ForwardPartialMergeError)
        merge_not_ready_retryable = _is_merge_not_ready_retryable(exc)
        if not (timeout or partial_merge or merge_not_ready_retryable):
            logger.error(
                "Error during merge for ForwardIngestion %s (%s).",
                ingestion.pk,
                exception_type(exc),
            )
        if partial_merge:
            message = (
                f"Forward merge incomplete: {exc.applied} applied, "
                f"{exc.failed} failed. The branch remains ready for inspection "
                "and retry."
            )
            if getattr(ingestion.sync, "logger", None) is None:
                ingestion.sync.logger = SyncLogging(job=job.pk)
            ingestion.sync.logger.log_failure(message, obj=ingestion)
            ingestion.sync.status = ForwardSyncStatusChoices.READY_TO_MERGE
            ForwardSync.objects.filter(pk=ingestion.sync.pk).update(
                status=ForwardSyncStatusChoices.READY_TO_MERGE
            )
            safe_save_job_data(job, ingestion.sync)
            terminate_job_once(
                job,
                status=JobStatusChoices.STATUS_ERRORED,
                error=message,
            )
            logger.error(
                "Forward merge remained retryable for ForwardIngestion %s (%s).",
                ingestion.pk,
                exception_type(exc),
            )
            return
        if timeout or merge_not_ready_retryable:
            message = (
                "Forward merge job timed out. Increase RQ worker timeout and rerun the merge."
                if timeout
                else "The Forward branch is not ready to merge."
            )
            outcome, branch_status, transitioned = _resolve_authoritative_merge_failure(
                ingestion,
                retry_interrupted=True,
            )
            if outcome == "retryable":
                if timeout:
                    record_timeout_issue(
                        ingestion,
                        ForwardIngestionPhaseChoices.MERGE,
                        message,
                    )
                if transitioned:
                    ingestion.sync.logger.log_info(
                        "Reset the interrupted Branching merge state to ready.",
                        obj=ingestion,
                    )
                if timeout:
                    ingestion.sync.logger.log_failure(message, obj=ingestion)
                else:
                    ingestion.sync.logger.log_info(message, obj=ingestion)
                ingestion.sync.logger.log_info(
                    "The same branch remains ready for an operator merge retry.",
                    obj=ingestion,
                )
            elif outcome == "finalization":
                message = (
                    "Forward branch merge was applied while the interrupted job "
                    "was unwinding; post-merge finalization requires recovery."
                )
                ingestion.sync.logger.log_failure(message, obj=ingestion)
            elif outcome == "finalized":
                message = (
                    "Forward merge finalization completed while the interrupted "
                    "job was unwinding; the completed sync state was preserved."
                )
                ingestion.sync.logger.log_info(message, obj=ingestion)
            else:
                authoritative = str(branch_status or "missing")
                message = (
                    "Forward merge cannot be retried after the interrupted job; "
                    f"the authoritative branch state is {authoritative}."
                )
                if timeout:
                    record_timeout_issue(
                        ingestion,
                        ForwardIngestionPhaseChoices.MERGE,
                        message,
                    )
                ingestion.sync.logger.log_failure(message, obj=ingestion)
            safe_save_job_data(job, ingestion.sync)
            terminate_job_once(
                job,
                status=JobStatusChoices.STATUS_ERRORED,
                error=message,
            )
            logger.warning(
                "Forward merge interrupted for ForwardIngestion %s (%s).",
                ingestion.pk,
                exception_type(exc),
            )
            if timeout:
                raise
            return
        outcome, branch_status, transitioned = _resolve_authoritative_merge_failure(
            ingestion,
            retry_interrupted=False,
        )
        if outcome == "finalization":
            message = (
                "Forward branch merge was applied, but post-merge finalization "
                f"requires recovery ({failure_classifier(exc)})."
            )
            if getattr(ingestion.sync, "logger", None) is None:
                ingestion.sync.logger = SyncLogging(job=job.pk)
            ingestion.sync.logger.log_failure(message, obj=ingestion)
            safe_save_job_data(job, ingestion.sync)
            terminate_job_once(
                job,
                status=JobStatusChoices.STATUS_ERRORED,
                error=message,
            )
            logger.error(
                "Forward merge requires finalization recovery for ingestion %s (%s).",
                ingestion.pk,
                exception_type(exc),
            )
            return
        if outcome == "finalized":
            message = (
                "Forward merge finalization completed before the failed job "
                f"unwound; the completed sync state was preserved ({failure_classifier(exc)})."
            )
        else:
            message = safe_operation_failure("Forward merge job", exc)
            if transitioned and branch_status == BranchStatusChoices.FAILED:
                ingestion.sync.logger.log_failure(
                    "Marked the authoritative Branching branch failed after a "
                    "non-retryable merge error.",
                    obj=ingestion,
                )
        if getattr(ingestion.sync, "logger", None) is None:
            ingestion.sync.logger = SyncLogging(job=job.pk)
        ingestion.sync.logger.log_failure(message, obj=ingestion)
        safe_save_job_data(job, ingestion.sync)
        terminate_job_once(
            job,
            status=JobStatusChoices.STATUS_ERRORED,
            error=message,
        )
        logger.error(
            "Forward merge failed for ForwardIngestion %s (%s).",
            ingestion.pk,
            exception_type(exc),
        )
        return


class _SelfManagedJob(JobRunner):
    """A runner whose ``run`` owns the whole job lifecycle.

    Sync and merge choose their own terminal status, keep the run's log, and
    restore schedules, so ``JobRunner.handle``'s termination and rescheduling
    must not run around them.
    """

    @classmethod
    def handle(cls, job, *args, **kwargs):
        with running_job(job):
            cls(job).run(*args, **kwargs)


class ForwardSyncJob(_SelfManagedJob):
    class Meta:
        name = "sync"

    def run(self, *args, **kwargs):
        _sync_forwardsync_work(self.job, *args, **kwargs)


class ForwardMergeJob(_SelfManagedJob):
    class Meta:
        name = "merge"

    def run(self, *args, **kwargs):
        _merge_forwardingestion_work(self.job, *args, **kwargs)


# Jobs already queued or scheduled name these two functions, so they stay the entry points.
@_batch_search_indexing
def sync_forwardsync(job, *args, **kwargs):
    ForwardSyncJob.handle(job, *args, **kwargs)


@_batch_search_indexing
def merge_forwardingestion(job, *args, **kwargs):
    ForwardMergeJob.handle(job, *args, **kwargs)


def _claim_ingestion_merge_job(ingestion, job):
    """Claim one ingestion merge using persisted job and sync state."""
    if not isinstance(job, Job):
        return True
    with transaction.atomic():
        locked = (
            ForwardIngestion.objects.select_for_update()
            .select_related("sync")
            .get(pk=ingestion.pk)
        )
        sync = ForwardSync.objects.select_for_update().get(pk=locked.sync_id)
        if locked.merge_job_id not in (None, job.pk):
            return False
        if sync.status == ForwardSyncStatusChoices.MERGING:
            return False
        if locked.merge_job_id is None:
            ForwardIngestion.objects.filter(pk=locked.pk).update(merge_job=job)
            ingestion.merge_job = job
        ForwardSync.objects.filter(pk=sync.pk).update(
            status=ForwardSyncStatusChoices.MERGING
        )
        ingestion.sync.status = ForwardSyncStatusChoices.MERGING
    return True


def _is_merge_not_ready_retryable(exc):
    if not isinstance(exc, SyncError):
        return False
    message = str(exc or "").lower()
    return "not ready to merge" in message and "branch" in message


def _resolve_authoritative_merge_failure(ingestion, *, retry_interrupted):
    """Commit branch and sync recovery state under one lock order."""
    with transaction.atomic():
        locked_ingestion = ForwardIngestion.objects.select_for_update().get(
            pk=ingestion.pk
        )
        locked_sync = ForwardSync.objects.select_for_update().get(
            pk=locked_ingestion.sync_id
        )
        authoritative_branch = (
            Branch.objects.select_for_update()
            .filter(pk=locked_ingestion.branch_id)
            .first()
            if locked_ingestion.branch_id is not None
            else None
        )
        branch_status = (
            str(authoritative_branch.status or "")
            if authoritative_branch is not None
            else None
        )
        if locked_ingestion.merge_finalized_at is not None:
            outcome = "finalized"
            sync_status = ForwardSyncStatusChoices.COMPLETED
            transitioned = False
        else:
            transitioned = branch_status == BranchStatusChoices.MERGING
            if transitioned:
                target_status = (
                    BranchStatusChoices.READY
                    if retry_interrupted
                    else BranchStatusChoices.FAILED
                )
                last_updated = local_now()
                Branch.objects.filter(pk=authoritative_branch.pk).update(
                    status=target_status,
                    last_updated=last_updated,
                )
                branch_status = target_status
                authoritative_branch.status = target_status
                authoritative_branch.last_updated = last_updated

            if retry_interrupted and branch_status == BranchStatusChoices.READY:
                outcome = "retryable"
                sync_status = ForwardSyncStatusChoices.READY_TO_MERGE
            elif branch_status == BranchStatusChoices.MERGED or (
                authoritative_branch is None
                and locked_ingestion.merge_applied_at is not None
            ):
                outcome = "finalization"
                sync_status = ForwardSyncStatusChoices.MERGING
            else:
                outcome = "failed"
                sync_status = ForwardSyncStatusChoices.FAILED

        if locked_sync.status != sync_status:
            ForwardSync.objects.filter(pk=locked_sync.pk).update(status=sync_status)
            locked_sync.status = sync_status

    ingestion.merge_applied_at = locked_ingestion.merge_applied_at
    ingestion.merge_finalized_at = locked_ingestion.merge_finalized_at
    ingestion.sync.status = locked_sync.status
    branch = getattr(ingestion, "branch", None)
    if branch is not None and branch_status is not None:
        branch.status = branch_status
        if authoritative_branch is not None:
            branch.last_updated = authoritative_branch.last_updated
    return outcome, branch_status, transitioned


def _skip_if_immediate_equivalent_active(job, per_sync_suffix):
    """Standing-schedule occurrence guard, three checks in one:

    1. sync deleted -> stop the recurrence chain;
    2. stored intent disagrees with this occurrence -> cancelled (0) stops
       the chain, while a different interval re-aligns it;
    3. an immediate per-sync-named equivalent is pending/running -> skip
       this occurrence instead of stacking a duplicate heavy run.

    Returns True when the occurrence should be skipped."""
    sync = ForwardSync.objects.filter(pk=job.object_id).first()
    if sync is None:
        # Sync deleted out from under the schedule: record why and stop the
        # recurrence (handle()'s finally re-enqueues only when job.interval
        # is set on this in-memory instance).
        job.data = {"skipped": "sync_deleted"}
        job.interval = None
        job.save(update_fields=["data", "interval"])
        logger.warning(
            "Stopping standing '%s' schedule: bound ForwardSync %s no longer exists.",
            job.name,
            job.object_id,
        )
        return True
    if not job.interval:
        return False
    kind = {
        "validation": "validation",
        "dependency preview": "dependency_preview",
    }[job.name]
    from .utilities.sync_facade import STANDING_SCHEDULE_PARAM_KEYS

    key = STANDING_SCHEDULE_PARAM_KEYS[kind]
    parameters = sync.parameters or {}
    desired = int(parameters.get(key) or 0)
    if desired <= 0:
        job.data = {"skipped": "schedule_cancelled"}
        job.interval = None
        job.save(update_fields=["data", "interval"])
        logger.info(
            "Stopping standing '%s' schedule for sync %s: cancelled.",
            job.name,
            sync.pk,
        )
        return True
    if desired != job.interval:
        # Intent changed (e.g. mid-run replace): re-align this chain's
        # recurrence instead of leaving a duplicate interval behind.
        job.interval = desired
        job.save(update_fields=["interval"])
    duplicate = (
        sync.jobs.filter(
            name__startswith=f"{sync.name} - {per_sync_suffix}",
            status__in=[
                JobStatusChoices.STATUS_PENDING,
                JobStatusChoices.STATUS_RUNNING,
            ],
        )
        .exclude(pk=job.pk)
        .first()
    )
    if duplicate is not None:
        job.data = {"skipped": "immediate_equivalent_active", "job_id": duplicate.pk}
        job.save(update_fields=["data"])
        logger.info(
            "Skipping standing '%s' occurrence for sync %s: job %s is already %s.",
            job.name,
            sync.pk,
            duplicate.pk,
            duplicate.status,
        )
        return True
    return False


def _standing_schedule_sync(job):
    if job.name not in {"validation", "dependency preview"}:
        return None
    sync = job.object
    return sync if isinstance(sync, ForwardSync) else None


def _reconcile_terminal_standing_schedule(job):
    sync = _standing_schedule_sync(job)
    if sync is None:
        return
    try:
        from .utilities.sync_facade import STANDING_SCHEDULE_PARAM_KEYS
        from .utilities.sync_facade import reconcile_standing_schedules

        sync.refresh_from_db(fields=["parameters"])
        kind = "validation" if job.name == "validation" else "dependency_preview"
        desired = int(
            (sync.parameters or {}).get(STANDING_SCHEDULE_PARAM_KEYS[kind]) or 0
        )
        schedule_at_by_kind = {}
        if desired > 0:
            now = local_now()
            anchor = job.scheduled or job.started or now
            schedule_at_by_kind[kind] = max(
                anchor + timedelta(minutes=desired),
                now + timedelta(minutes=1),
            )
        reconcile_standing_schedules(
            sync,
            user=job.user,
            schedule_at_by_kind=schedule_at_by_kind,
        )
    except JobTimeoutException:
        raise
    except Exception as exc:
        logger.warning(
            "Standing-schedule recovery failed for terminal job %s (%s).",
            job.pk,
            exception_type(exc),
        )


class ForwardJobRunner(JobRunner):
    """NetBox job lifecycle with serialized standing recurrence."""

    @classmethod
    def enqueue(cls, *args, **kwargs):
        name = kwargs.pop("name", None) or cls.name
        return enqueue_forward_job(cls.handle, name=name, *args, **kwargs)

    @classmethod
    def handle(cls, job, *args, **kwargs):
        standing = _standing_schedule_sync(job) is not None
        with advisory_lock(ADVISORY_LOCK_KEYS["job-schedules"]):
            started = start_job_once(job)
            if not started:
                if standing:
                    _reconcile_terminal_standing_schedule(job)
                return None

        status = JobStatusChoices.STATUS_COMPLETED
        error = None
        try:
            from .utilities.search_batching import batched_search_indexing
            from .utilities.search_batching import job_query_cache

            with job_query_cache(), batched_search_indexing(), running_job(job):
                if isinstance(job.object, ForwardSync):
                    # A job with no user runs as the sync's owner, as before.
                    if job.user is not None:
                        tenancy.get().require_job_user(job)
                    tenancy.get().require_source_tenant(job.object.source)
                cls(job).run(*args, **kwargs)
        except JobFailed:
            logger.warning("Job %s failed", job)
            status = JobStatusChoices.STATUS_FAILED
        except JobTimeoutException as exc:
            traceback_record = logging.makeLogRecord(
                {
                    "levelno": logging.ERROR,
                    "levelname": "ERROR",
                    "msg": safe_operation_failure("Forward job", exc),
                }
            )
            job.log(traceback_record)
            status = JobStatusChoices.STATUS_ERRORED
            error = safe_operation_failure("Forward job", exc)
            logger.error(
                "Forward job %s timed out (%s).",
                job.pk,
                exception_type(exc),
            )
            raise
        except Exception as exc:  # noqa: BLE001 - preserve NetBox JobRunner semantics
            traceback_record = logging.makeLogRecord(
                {
                    "levelno": logging.ERROR,
                    "levelname": "ERROR",
                    "msg": safe_operation_failure("Forward job", exc),
                }
            )
            job.log(traceback_record)
            status = JobStatusChoices.STATUS_ERRORED
            error = safe_operation_failure("Forward job", exc)
            logger.error(
                "Forward job %s failed (%s).",
                job.pk,
                exception_type(exc),
            )
        finally:
            if standing:
                # Termination and desired-state reconciliation are one critical
                # section. An interval edit or cancellation either happens
                # before both operations or after both, so NetBox's unlocked
                # recurrence window cannot resurrect or duplicate the chain.
                with advisory_lock(ADVISORY_LOCK_KEYS["job-schedules"]):
                    terminate_job_once(job, status=status, error=error)
                    _reconcile_terminal_standing_schedule(job)
            else:
                terminate_job_once(job, status=status, error=error)
        return None


class DependencyPreviewJob(ForwardJobRunner):
    """Recurring-capable dependency preview.

    Standing schedules use the fixed ``Meta.name`` as their serialized identity;
    the name still satisfies the ``icontains "dependency preview"`` lookups on
    the preview/drift pages, and per-sync scoping rides on the ``instance=sync``
    binding. Immediate button/API runs use this same runner with an
    operator-facing per-sync name.
    """

    class Meta:
        name = "dependency preview"

    def run(self, *args, **kwargs):
        if _skip_if_immediate_equivalent_active(self.job, "dependency preview"):
            return
        _dependency_preview_work(self.job)


class ScopeReconciliationJob(ForwardJobRunner):
    """Background scope reconciliation; the GET path must not query Forward."""

    class Meta:
        name = "scope reconciliation"

    def run(self, *args, **kwargs):
        if _skip_if_immediate_equivalent_active(self.job, "scope reconciliation"):
            return
        _scope_reconciliation_work(self.job)


class ModuleReadinessJob(ForwardJobRunner):
    """Background module-readiness report; the GET path must not query Forward."""

    class Meta:
        name = "module readiness"

    def run(self, *args, **kwargs):
        if _skip_if_immediate_equivalent_active(self.job, "module readiness"):
            return
        _module_readiness_work(self.job)


class ValidationJob(ForwardJobRunner):
    """Recurring-capable sync validation (see DependencyPreviewJob notes)."""

    class Meta:
        name = "validation"

    def run(self, *args, **kwargs):
        if _skip_if_immediate_equivalent_active(self.job, "validation"):
            return
        _validate_forwardsync_work(self.job)


class ChangeValidationJob(JobRunner):
    """Run one pending validation run of a change against Forward."""

    class Meta:
        name = "validate change"
        access = OBJECT_JOB_ACCESS

    def run(self, *args, run_id=None, **kwargs):
        from .change_control.validation import execute_run
        from .ports.models import ForwardChangeValidationRun

        run = ForwardChangeValidationRun.objects.select_related("change").get(pk=run_id)
        execute_run(run)


class ChangeVerifyJob(JobRunner):
    """Verify a change against its post-change snapshot."""

    class Meta:
        name = "verify change"
        access = OBJECT_JOB_ACCESS

    def run(self, *args, **kwargs):
        from .change_control.runner import verify_change
        from .ports.models import ForwardChange

        from .change_control.actions import _journal

        change = ForwardChange.objects.get(pk=self.job.object_id)
        outcome = verify_change(change, self.job.user)
        reasons = " ".join(outcome.reasons or ()) or outcome.message
        if outcome.ok:
            _journal(
                change, self.job.user, f"Verified: {outcome.verdict}. {reasons}".strip()
            )
        else:
            _journal(
                change,
                self.job.user,
                f"Verification did not complete: {reasons or 'refused'}",
            )


class DeviceAnalysisRefreshJob(ForwardJobRunner):
    """Snapshot-guarded refresh of the auxiliary device-analysis read model."""

    class Meta:
        name = "refresh device analysis"

    def run(self, *args, **kwargs):
        _refresh_forward_device_analysis_work(self.job, *args, **kwargs)


class ConfigBackupJob(ForwardJobRunner):
    """Snapshot-guarded backup of device configurations to a git data source."""

    class Meta:
        name = "config backup"

    def run(self, *args, **kwargs):
        _run_forward_config_backup_work(self.job, *args, **kwargs)


class DeviceScopeTagReconciliationJob(ForwardJobRunner):
    """Generation-guarded materialization of managed scope and status tags."""

    class Meta:
        name = "reconcile device scope tags"

    def run(self, *args, **kwargs):
        _reconcile_forward_device_scope_tags_work(self.job, *args, **kwargs)


class VirtualParentReconciliationJob(ForwardJobRunner):
    """Generation-guarded materialization of virtual-parent ownership."""

    class Meta:
        name = "link vsys/vdom parents"

    def run(self, *args, **kwargs):
        _link_forward_vsys_parents_work(self.job, *args, **kwargs)


class RecoverStuckSyncJob(ForwardJobRunner):
    """Operator-triggered recovery of a sync wedged by a dead worker."""

    class Meta:
        # Byte-identical to BUTTON_JOB_SPECS["recover_stuck_sync"][1].
        name = "recover stuck sync"

    def run(self, *args, **kwargs):
        _recover_stuck_sync_work(self.job)


class PruneUncoveredDevicesJob(ForwardJobRunner):
    """Reviewed uncovered-device prune runner used by the HTML action."""

    class Meta:
        # Byte-identical to BUTTON_JOB_SPECS["prune_uncovered"][1]: the overlap
        # guard's exact-name arm depends on it.
        name = "prune uncovered devices"

    def run(self, *args, **kwargs):
        extra = {}
        if "include_quarantined" in kwargs:
            extra["include_quarantined"] = bool(kwargs["include_quarantined"])
        if kwargs.get("restrict_to_device_pks"):
            # Forwarded only when the caller supplied one, so the default lives
            # in the work function's signature rather than being restated here
            # where the two could drift apart.
            extra["restrict_to_device_pks"] = [
                int(pk) for pk in kwargs["restrict_to_device_pks"]
            ]
        _prune_uncovered_devices_work(self.job, **extra)


class PruneUnmanagedDevicesJob(ForwardJobRunner):
    """Reviewed prune of devices no sync is bound to; used by the HTML action."""

    class Meta:
        # Byte-identical to BUTTON_JOB_SPECS["prune_unmanaged"][1]: the overlap
        # guard's exact-name arm depends on it.
        name = "prune unmanaged devices"

    def run(self, *args, **kwargs):
        extra = {}
        if kwargs.get("restrict_to_device_pks"):
            # Forwarded only when named, so the default lives in the work
            # function's signature; naming nothing deletes nothing.
            extra["restrict_to_device_pks"] = [
                int(pk) for pk in kwargs["restrict_to_device_pks"]
            ]
        if kwargs.get("release_routing"):
            extra["release_routing"] = True
        _prune_unmanaged_devices_work(self.job, **extra)


class MergeSiteRelabelDuplicatesJob(ForwardJobRunner):
    """One-time repair for site-relabel duplicate pairs, used by the HTML action."""

    class Meta:
        # Byte-identical to BUTTON_JOB_SPECS["merge_site_relabel_duplicates"][1].
        name = "merge site-relabel duplicates"

    def run(self, *args, **kwargs):
        _merge_site_relabel_duplicates_work(self.job)


class PruneOutOfScopeCatalogueJob(ForwardJobRunner):
    """Operator cleanup of routing policy no in-scope device holds."""

    class Meta:
        # Byte-identical to BUTTON_JOB_SPECS["prune_out_of_scope_catalogue"][1].
        name = "prune out-of-scope routing policy"

    def run(self, *args, **kwargs):
        _prune_out_of_scope_catalogue_work(self.job)


class PreviewStaleDeviceRowsJob(ForwardJobRunner):
    """Counts device rows Forward stopped returning that the state forgot."""

    class Meta:
        # Byte-identical to BUTTON_JOB_SPECS["preview_stale_device_rows"][1],
        # and to stale_row_cleanup.PREVIEW_JOB_SUFFIX, which finds it.
        name = "preview stale device rows"

    def run(self, *args, **kwargs):
        # Forwarded only when the caller opted in, so the default lives in the
        # work function's signature.
        extra = {}
        if kwargs.get("include_older_than_change_log"):
            extra["include_older_than_change_log"] = True
        _preview_stale_device_rows_work(self.job, **extra)


class RemoveStaleDeviceRowsJob(ForwardJobRunner):
    """Removes the stale device rows a reviewed preview counted."""

    class Meta:
        # Byte-identical to BUTTON_JOB_SPECS["remove_stale_device_rows"][1].
        name = "remove stale device rows"

    def run(self, *args, **kwargs):
        # Forwarded only when the caller named a preview, so the default (the
        # latest completed preview) lives in the work function's signature.
        extra = {}
        if kwargs.get("preview_job_pk"):
            extra["preview_job_pk"] = int(kwargs["preview_job_pk"])
        if kwargs.get("include_older_than_change_log") is not None:
            extra["include_older_than_change_log"] = bool(
                kwargs["include_older_than_change_log"]
            )
        _remove_stale_device_rows_work(self.job, **extra)


class SiteMovePreviewJob(ForwardJobRunner):
    """Lists the VLANs a site move left that may be removed."""

    class Meta:
        # Byte-identical to BUTTON_JOB_SPECS["site_move_preview"][1], and to
        # site_move_leftovers.PREVIEW_JOB_SUFFIX, which finds it.
        name = "site move VLAN preview"

    def run(self, *args, **kwargs):
        _site_move_preview_work(self.job)


class SiteMoveRemoveVlansJob(ForwardJobRunner):
    """Removes the VLANs a named, reviewed site-move preview listed."""

    class Meta:
        # Byte-identical to BUTTON_JOB_SPECS["site_move_remove_vlans"][1].
        name = "site move VLAN removal"

    def run(self, *args, **kwargs):
        # Forwarded only when the caller named a preview; without one the work
        # function refuses, so nothing is deleted on a bare button press.
        extra = {}
        if kwargs.get("preview_job_pk"):
            extra["preview_job_pk"] = int(kwargs["preview_job_pk"])
        _site_move_remove_vlans_work(self.job, **extra)


class PreviewPlatformRestoreJob(ForwardJobRunner):
    """Counts what a sync run blanked the platform on."""

    class Meta:
        # Byte-identical to BUTTON_JOB_SPECS["preview_platform_restore"][1],
        # and to platform_restore.PREVIEW_JOB_SUFFIX, which finds it.
        name = "preview platform restore"

    def run(self, *args, **kwargs):
        _preview_platform_restore_work(self.job)


class RestorePlatformsJob(ForwardJobRunner):
    """Puts back the platforms a reviewed preview counted."""

    class Meta:
        # Byte-identical to BUTTON_JOB_SPECS["restore_platforms"][1].
        name = "restore platforms"

    def run(self, *args, **kwargs):
        # Forwarded only when the caller named a preview, so the default (the
        # latest completed preview) lives in the work function's signature.
        extra = {}
        if kwargs.get("preview_job_pk"):
            extra["preview_job_pk"] = int(kwargs["preview_job_pk"])
        _restore_platforms_work(self.job, **extra)


class ReleaseForeignDeleteBlockersJob(ForwardJobRunner):
    """Releases exactly the netbox_routing rows named on the device panel."""

    class Meta:
        # Byte-identical to BUTTON_JOB_SPECS["release_foreign_delete_blockers"][1]:
        # the overlap guard's exact-name arm depends on it.
        name = "release foreign delete blockers"

    def run(self, *args, **kwargs):
        # Forwarded only when the caller supplied one, so the default lives
        # in the work function's signature rather than being restated here
        # where the two could drift apart - same shape as prune_uncovered.
        extra = {}
        if "device_pk" in kwargs:
            extra["device_pk"] = int(kwargs["device_pk"])
        if "expected_blockers" in kwargs:
            extra["expected_blockers"] = dict(kwargs["expected_blockers"] or {})
        _release_foreign_delete_blockers_work(self.job, **extra)


class PruneOrphansJob(ForwardJobRunner):
    """Reviewed orphan-prune runner used by the HTML and REST actions."""

    class Meta:
        # Byte-identical to BUTTON_JOB_SPECS["prune_orphans"][1]: the overlap
        # guard's exact-name arm depends on it.
        name = "prune orphans"

    def run(self, *args, **kwargs):
        # Forward the flag only when the caller actually supplied one, so the
        # default lives in the work function's signature rather than being
        # restated here where the two could drift apart.
        extra = {}
        if "include_quarantined" in kwargs:
            extra["include_quarantined"] = bool(kwargs["include_quarantined"])
        _prune_forward_orphans_work(self.job, **extra)


class PruneStaleHardwareNoticesJob(ForwardJobRunner):
    """Operator-triggered cleanup of hardware notices Forward no longer emits."""

    class Meta:
        name = "prune stale hardware notices"

    def run(self, *args, **kwargs):
        _prune_stale_hardware_notices_work(self.job)


class TagDeleteEligibleIpamJob(ForwardJobRunner):
    """Tag-only delete-eligibility runner used by HTML and REST actions."""

    class Meta:
        name = "tag delete-eligible IPAM"

    def run(self, *args, **kwargs):
        _tag_delete_eligible_ipam_work(self.job)


class TagBgpNeighbourIpsJob(ForwardJobRunner):
    """Tag-only BGP neighbour address runner used by HTML and REST actions."""

    class Meta:
        name = "tag BGP neighbour addresses"

    def run(self, *args, **kwargs):
        _tag_bgp_neighbour_ips_work(self.job)


# --- Forward-backed audit reports (utilities/audit_reports.py) ---------------
#
# One work function and one runner per audit, so the button-job parity tests
# can enumerate them like every other kind. Each stores the audit's payload
# on the job; the report page renders the latest one.


def _audit_primary_ip_work(job):
    from .utilities.audit_reports import AUDIT_REPORTS, run_audit_job

    run_audit_job(job, AUDIT_REPORTS["primary_ip"])


def _audit_global_ipam_work(job):
    from .utilities.audit_reports import AUDIT_REPORTS, run_audit_job

    run_audit_job(job, AUDIT_REPORTS["global_ipam"])


def _audit_stale_hardware_notices_work(job):
    from .utilities.audit_reports import AUDIT_REPORTS, run_audit_job

    run_audit_job(job, AUDIT_REPORTS["stale_hardware_notices"])


def _audit_apply_identity_work(job):
    from .utilities.audit_reports import AUDIT_REPORTS, run_audit_job

    run_audit_job(job, AUDIT_REPORTS["apply_identity"])


def _audit_apic_cimc_readiness_work(job):
    from .utilities.audit_reports import AUDIT_REPORTS, run_audit_job

    run_audit_job(job, AUDIT_REPORTS["apic_cimc_readiness"])


def _audit_fast_baseline_preflight_work(job):
    from .utilities.audit_reports import AUDIT_REPORTS, run_audit_job

    run_audit_job(job, AUDIT_REPORTS["fast_baseline_preflight"])


class AuditPrimaryIpJob(ForwardJobRunner):
    class Meta:
        name = "audit primary IP resolution"

    def run(self, *args, **kwargs):
        _audit_primary_ip_work(self.job)


class AuditGlobalIpamJob(ForwardJobRunner):
    class Meta:
        name = "audit stale global IPAM"

    def run(self, *args, **kwargs):
        _audit_global_ipam_work(self.job)


class AuditStaleHardwareNoticesJob(ForwardJobRunner):
    class Meta:
        name = "audit stale hardware notices"

    def run(self, *args, **kwargs):
        _audit_stale_hardware_notices_work(self.job)


class AuditApplyIdentityJob(ForwardJobRunner):
    class Meta:
        name = "audit apply identity"

    def run(self, *args, **kwargs):
        _audit_apply_identity_work(self.job)


class AuditApicCimcReadinessJob(ForwardJobRunner):
    class Meta:
        name = "audit APIC CIMC readiness"

    def run(self, *args, **kwargs):
        _audit_apic_cimc_readiness_work(self.job)


class AuditFastBaselinePreflightJob(ForwardJobRunner):
    class Meta:
        name = "audit fast-baseline eligibility"

    def run(self, *args, **kwargs):
        _audit_fast_baseline_preflight_work(self.job)


class _JobDispatch:
    """What the use cases reach through the job-dispatch port.

    Each method looks the job function up in this module when it is called, so a test that
    replaces one of them here changes what the use cases run.
    """

    def enqueue_change_validation(self, change, user, *, name, run_id):
        return ChangeValidationJob.enqueue(
            instance=change, user=user, name=name, run_id=run_id
        )

    def enqueue_change_verify(self, change, user, *, name):
        return ChangeVerifyJob.enqueue(instance=change, user=user, name=name)

    def complete_recovered_sync_producers(self, sync, producer_job_pks):
        return _complete_recovered_sync_producers(sync, producer_job_pks)

    def enqueue_post_sync_overlays(self, sync, **kwargs):
        return _enqueue_post_sync_overlays(sync, **kwargs)

    def terminate_job_once(self, job, **kwargs):
        return terminate_job_once(job, **kwargs)

    def validation_job_class(self):
        return ValidationJob

    def dependency_preview_job_class(self):
        return DependencyPreviewJob

    def merge_ingestion_job(self):
        return merge_forwardingestion

    def sync_has_active_job(self, sync, name, *, exclude_job_id=None):
        return _sync_has_active_job(sync, name, exclude_job_id=exclude_job_id)


JOB_DISPATCH = _JobDispatch()
