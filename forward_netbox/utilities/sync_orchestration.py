import logging

from core.exceptions import SyncError
from core.signals import pre_sync
from django.core.exceptions import ValidationError
from django.utils import timezone
from rq.timeouts import JobTimeoutException

from . import tenant_scope
from ..choices import ForwardIngestionPhaseChoices
from ..choices import ForwardSourceStatusChoices
from ..choices import ForwardSyncStatusChoices
from ..choices import ForwardValidationStatusChoices
from ..models import ForwardIngestion
from ..models import ForwardIngestionIssue
from ..models import ForwardSource
from ..models import ForwardSync
from ..models import ForwardValidationRun
from ..utilities.logging import SyncLogging
from .api_usage import record_forward_api_usage
from .diagnostics import assert_export_safe_diagnosis
from .diagnostics import describe_failure
from .diagnostics import exception_type
from .diagnostics import safe_operation_failure
from .diagnostics import structured_failure_diagnosis
from .diagnostics import with_raise_site
from .export_redaction import OPERATOR_DETAIL_KEY
from .runtime_guidance import log_worker_timeout_guidance
from .tenancy import require_source_tenant

logger = logging.getLogger("forward_netbox.models")


def _prepare_forward_sync(sync, job=None):
    if job:
        sync.logger = SyncLogging(job=job.pk)
        user = job.user
    else:
        sync.logger = SyncLogging()
        user = sync.user

    pre_sync.send(sender=sync.__class__, instance=sync)

    sync.status = ForwardSyncStatusChoices.SYNCING
    ForwardSync.objects.filter(pk=sync.pk).update(status=sync.status)
    sync.source.status = ForwardSourceStatusChoices.SYNCING
    ForwardSource.objects.filter(pk=sync.source.pk).update(status=sync.source.status)
    return user


def _build_forward_ingestion(sync, job, executor):
    validation_run = getattr(executor, "last_validation_run", None)
    if not isinstance(validation_run, ForwardValidationRun):
        validation_run = None
    model_results = getattr(executor, "last_model_results", [])
    if not isinstance(model_results, list):
        model_results = []
    return ForwardIngestion.objects.create(
        sync=sync,
        job=job,
        validation_run=validation_run,
        model_results=model_results,
    )


def _with_validation_pointer(message, ingestion):
    """Say where the reason is when validation blocked the sync.

    The issue row is where an operator lands, and for a blocked sync it names
    only the line that raised. The reasons, and what to do about them, are on
    the validation run the ingestion links.
    """
    run = getattr(ingestion, "validation_run", None)
    if run is None or run.status != ForwardValidationStatusChoices.BLOCKED:
        return message
    return (
        f"{message} Validation blocked this sync: open the validation run "
        "linked on this ingestion for the blocking reasons and what to do."
    )


def _record_forward_sync_failure(sync, job, executor, ingestion, exc):
    # `exc_info=True` on purpose, and only here.
    #
    # This is the Python logger, which writes to the deployment's OWN server log
    # - journald, or wherever NetBox is configured to log. It is not the job
    # record, not the ingestion issue and not the support bundle, all of which
    # stay redacted; nothing exported gains a value it did not have.
    #
    # Until now the plugin passed `exc_info` nowhere, so every logger call
    # recorded the exception class and nothing more - exactly what the issue row
    # already showed. A deployment hit the same unhandled KeyError on two
    # consecutive releases, and the traceback survived only because RQ re-raises
    # and logs it itself. That is luck, not design: an operator asked "where did
    # it fail" had to be walked through reading RQ's failed-job registry out of
    # Redis.
    #
    # The server log is the one place a full traceback belongs, because it never
    # leaves the deployment.
    logger.error("Forward sync failed (%s).", exception_type(exc), exc_info=True)
    sync.status = ForwardSyncStatusChoices.FAILED
    if ingestion is None:
        ingestion = getattr(executor, "current_ingestion", None)
    # A direct-to-main ingestion is created inside the target transaction. If
    # that transaction rolls back, the executor still holds its Python object
    # and pk even though the database row no longer exists.
    if (
        ingestion is not None
        and not ForwardIngestion.objects.filter(
            pk=getattr(ingestion, "pk", None)
        ).exists()
    ):
        ingestion = None
    if ingestion is None:
        ingestion = _build_forward_ingestion(sync, job, executor)
    else:
        validation_run = getattr(executor, "last_validation_run", None)
        if (
            isinstance(validation_run, ForwardValidationRun)
            and not ingestion.validation_run
        ):
            ingestion.validation_run = validation_run
            ingestion.save(update_fields=["validation_run"])
    message = safe_operation_failure("Forward ingestion", exc)
    message = _with_validation_pointer(message, ingestion)
    # This is the row an operator lands on when a sync dies: it names the model
    # nothing and carried an empty `raw_data`, so the only failure that actually
    # stopped the run was the least explicable thing in the UI. Recording the
    # schema-level diagnosis here means the constraint or invalid field is
    # visible without reading server logs — the values behind them still are not
    # captured.
    diagnosis = structured_failure_diagnosis(exc)
    message = describe_failure(message, diagnosis)
    # Where it was raised, inside this package. A deployment hit the same
    # unhandled KeyError on two consecutive releases and neither the issue row,
    # the job error nor the plugin log recorded a location - the traceback
    # existed only because RQ re-raises, which is luck rather than design.
    message = with_raise_site(message, diagnosis)
    sync.logger.log_failure(message, obj=ingestion)
    operator_detail = getattr(exc, "operator_detail", None)
    if isinstance(operator_detail, dict) and operator_detail:
        # GUI-only tier; `export_safe_payload` drops it from every download.
        diagnosis = {**diagnosis, OPERATOR_DETAIL_KEY: operator_detail}
    assert_export_safe_diagnosis(diagnosis, where=" recording a sync failure")
    ForwardIngestionIssue.objects.create(
        ingestion=ingestion,
        phase=ForwardIngestionPhaseChoices.SYNC,
        message=message,
        exception=exc.__class__.__name__,
        raw_data=diagnosis,
    )
    return ingestion


def _finalize_forward_sync(sync, job):
    sync.last_synced = timezone.now()
    sync.source.last_synced = sync.last_synced
    if sync.status in (
        ForwardSyncStatusChoices.QUEUED,
        ForwardSyncStatusChoices.SYNCING,
    ):
        sync.source.status = ForwardSourceStatusChoices.SYNCING
    else:
        sync.source.status = (
            ForwardSourceStatusChoices.READY
            if sync.status
            in (
                ForwardSyncStatusChoices.READY_TO_MERGE,
                ForwardSyncStatusChoices.MERGING,
                ForwardSyncStatusChoices.COMPLETED,
            )
            else ForwardSourceStatusChoices.FAILED
        )
    ForwardSource.objects.filter(pk=sync.source.pk).update(
        last_synced=sync.source.last_synced,
        status=sync.source.status,
    )
    ForwardSync.objects.filter(pk=sync.pk).update(
        status=sync.status,
        last_synced=sync.last_synced,
    )
    if job:
        job.data = sync.logger.log_data
        job.save(update_fields=["data"])


def should_skip_unchanged_snapshot(sync, *, force_unchanged=False, client=None):
    """Return the resolved snapshot id when a scheduled run can no-op.

    When the target equals the last eligible baseline, there is nothing new to
    fetch. An explicit force flag, used by manual UI/API runs, remains the
    repair path for out-of-band NetBox changes on the same snapshot. Scheduled,
    webhook, and catch-up runs never force unchanged work. Any resolution error
    falls through to a normal run.
    """
    if force_unchanged:
        return None
    # A primary-IP setting saved since the step last ran: that step runs only in
    # a run that reaches the branch stage, so skipping here would leave the new
    # setting doing nothing until Forward's data changed.
    from .primary_ip import OVERLAY_RERUN_PARAMETER
    from .primary_ip import primary_ip_step_enabled

    if primary_ip_step_enabled(sync) and (sync.parameters or {}).get(
        OVERLAY_RERUN_PARAMETER
    ):
        return None
    baseline = sync.latest_baseline_ingestion()
    baseline_snapshot = str(getattr(baseline, "snapshot_id", "") or "").strip()
    if not baseline_snapshot:
        return None
    try:
        current_snapshot = str(sync.resolve_snapshot_id(client) or "").strip()
    except JobTimeoutException:
        raise
    except Exception:
        return None
    if current_snapshot and current_snapshot == baseline_snapshot:
        return current_snapshot
    return None


def _record_forward_api_usage(sync, executor):
    return record_forward_api_usage(sync, getattr(executor, "client", None))


def run_forward_sync(
    sync,
    job=None,
    *,
    max_changes_per_staging_item=None,
    force_unchanged=False,
):
    with tenant_scope.active(sync):
        return _run_forward_sync(sync, job, force_unchanged=force_unchanged)


def _run_forward_sync(sync, job, *, force_unchanged):
    from .single_branch_executor import ForwardSingleBranchExecutor

    sync.logger = SyncLogging(job=job.pk if job else None)
    # Before anything else: no tenant, no run and no write.
    require_source_tenant(sync.source)
    try:
        sync.full_clean()
    except ValidationError as exc:
        sync.logger.log_failure(
            safe_operation_failure("Forward sync configuration validation", exc),
            obj=sync,
        )
        raise

    if sync.status == ForwardSyncStatusChoices.READY_TO_MERGE:
        sync.logger.log_warning(
            "Forward sync is waiting for its branch to be merged.",
            obj=sync,
        )
        return False

    if sync.status in (
        ForwardSyncStatusChoices.SYNCING,
        ForwardSyncStatusChoices.MERGING,
    ):
        raise SyncError(
            "Cannot initiate sync; a Forward ingestion is already in progress."
        )

    skip_snapshot = should_skip_unchanged_snapshot(
        sync,
        force_unchanged=force_unchanged,
    )
    if skip_snapshot:
        sync.status = ForwardSyncStatusChoices.COMPLETED
        sync.logger.log_success(
            f"Snapshot `{skip_snapshot}` is unchanged since the last baseline "
            "ingestion; skipping query execution (no-op). Run the sync manually "
            "to force a re-sync.",
            obj=sync,
        )
        _finalize_forward_sync(sync, job)
        return False

    user = _prepare_forward_sync(sync, job=job)

    ingestion = None
    executor = None
    try:
        # Single-branch is the only execution path (2.0): one provisioned branch
        # per sync, bulk staged and bulk merged.
        log_worker_timeout_guidance(sync, sync.logger)
        executor = ForwardSingleBranchExecutor(
            sync,
            sync.source.get_client(),
            sync.logger,
            user=user,
            job=job,
        )
        ingestions = executor.run()
        if not ingestions:
            sync.status = ForwardSyncStatusChoices.COMPLETED
            sync.logger.log_success("Forward ingestion completed.", obj=sync)
            return True
        ingestion = ingestions[-1]
        if sync.status == ForwardSyncStatusChoices.READY_TO_MERGE:
            sync.logger.log_success(
                "Forward single-branch sync staged for review.",
                obj=sync,
            )
            return True
        sync.status = ForwardSyncStatusChoices.COMPLETED
        sync.logger.log_success(
            "Forward single-branch ingestion completed.",
            obj=sync,
        )
        return True
    except JobTimeoutException:
        sync.status = ForwardSyncStatusChoices.TIMEOUT
        raise
    except Exception as exc:
        ingestion = _record_forward_sync_failure(
            sync,
            job,
            executor,
            ingestion,
            exc,
        )
    finally:
        _record_forward_api_usage(sync, executor)
        _finalize_forward_sync(sync, job)
