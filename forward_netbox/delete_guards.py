# The guards that keep a sync, or an ingestion, from being deleted while a worker runs or the
# live baseline depends on it. They are called from the model's `delete()` and from the
# `pre_delete` receivers in `signals.py`, so the bulk and the single-instance path stop at the
# same place. The models are reached through the instance's own relations, so this module
# imports no project module.
from core.choices import JobStatusChoices
from core.models import Job
from django.contrib.contenttypes.models import ContentType
from django.db import connection
from django.db.models import Q
from django.db.models.deletion import ProtectedError
from netbox.constants import ADVISORY_LOCK_KEYS


def enforce_sync_job_safety(instance):
    """Cancel queued work and reject deletion while a worker is running.

    Called from two places, for two different delete paths:

    - the ``pre_delete`` signal below, which is what actually protects a
      **bulk** ``ForwardSync.objects.filter(...).delete()`` - Django's
      ``QuerySet.delete()`` never calls an instance's ``delete()`` method
      (only the Collector, which still dispatches ``pre_delete``), so
      ``ForwardSync.delete()`` below never runs for that path.
    - ``ForwardSync.delete()``, for a single-instance ``sync.delete()``.
      NetBox 4.6.9's #22812 fix made ``JobsMixin.delete()`` batch-delete the
      instance's own ``jobs`` GenericRelation *before* calling
      ``super().delete()`` - which is where ``pre_delete`` fires - so by the
      time this signal used to run, the very Job rows it needs to inspect
      were already gone and a running sync's job went unprotected. The
      override runs this check first, before ``JobsMixin.delete()`` ever
      touches the jobs.

    Historically, the JobsMixin GenericRelation cascade removed Job rows
    through the SQL collector, which skips Job.delete()'s RQ-cancel override
    - a standing schedule (2.5.6 JobRunner recurrence) would leave a live RQ
    scheduler entry firing against a deleted sync forever. A running Job
    cannot be cancelled safely: deleting it loses terminal diagnostics while
    its worker continues, so the sync remains protected until that
    occurrence finishes.
    """
    acquire_job_schedule_transaction_lock()
    ingestion_model = instance.forwardingestion_set.model
    ingestion_rows = list(
        ingestion_model.objects.filter(sync=instance).values_list(
            "pk", "job_id", "merge_job_id"
        )
    )
    ingestion_ids = [row[0] for row in ingestion_rows]
    referenced_job_ids = {
        job_id for row in ingestion_rows for job_id in row[1:] if job_id is not None
    }
    sync_type = ContentType.objects.get_for_model(
        type(instance), for_concrete_model=False
    )
    ingestion_type = ContentType.objects.get_for_model(
        ingestion_model, for_concrete_model=False
    )
    bound_jobs = Job.objects.filter(
        Q(object_type=sync_type, object_id=instance.pk)
        | Q(object_type=ingestion_type, object_id__in=ingestion_ids)
        | Q(pk__in=referenced_job_ids)
    )
    running = list(
        bound_jobs.filter(status=JobStatusChoices.STATUS_RUNNING).order_by("pk")
    )
    if running:
        raise ProtectedError(
            "Cannot delete a Forward sync while one of its jobs is running.",
            running,
        )
    for job in bound_jobs.filter(
        status__in=[
            JobStatusChoices.STATUS_PENDING,
            JobStatusChoices.STATUS_SCHEDULED,
        ]
    ):
        job.delete()


def protect_ingestion_from_deletion_while_live_or_running(instance):
    """Keep the live contributor baseline, and any ingestion still running.

    Two guarantees that used to belong to the database, moved here when
    `ForwardContributorBaseline.ingestion` became CASCADE so spent baselines
    could be collected. PROTECT could not distinguish the live generation from
    a superseded husk; this can, and unlike a check in the delete view it fires
    for `queryset.delete()` too, so no path loses a baseline the sync still
    depends on.

    The running-job half closes the same hole
    `protect_sync_from_deletion_while_jobs_active` closes for a sync, and for
    the same reason needs two call sites: the `pre_delete` signal below (the
    `queryset.delete()` / bulk path, where `JobsMixin.delete()` never runs)
    and `ForwardIngestion.delete()` (the single-instance path, where NetBox
    4.6.9's #22812 fix now empties `jobs` before `pre_delete` fires). Deleting
    a mid-flight ingestion would drop the job row while its worker kept
    running against it.
    """
    baseline_model = type(instance).contributor_baseline.related.related_model
    baseline = baseline_model.objects.filter(
        ingestion=instance,
        is_current=True,
    ).first()
    if baseline is not None:
        raise ProtectedError(
            "Cannot delete the ingestion holding this sync's current "
            "contributor baseline; run the sync again so a newer ingestion "
            "promotes its own, then delete this one.",
            [baseline],
        )

    ingestion_type = ContentType.objects.get_for_model(
        type(instance), for_concrete_model=False
    )
    referenced_job_ids = {
        job_id
        for job_id in (instance.job_id, instance.merge_job_id)
        if job_id is not None
    }
    running = list(
        Job.objects.filter(
            Q(object_type=ingestion_type, object_id=instance.pk)
            | Q(pk__in=referenced_job_ids),
            status=JobStatusChoices.STATUS_RUNNING,
        ).order_by("pk")
    )
    if running:
        raise ProtectedError(
            "Cannot delete a Forward ingestion while one of its jobs is " "running.",
            running,
        )


def acquire_job_schedule_transaction_lock():
    """Serialize deletion through the surrounding transaction's commit."""
    if not connection.in_atomic_block:
        raise RuntimeError("ForwardSync deletion requires an atomic transaction.")
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT pg_advisory_xact_lock(%s)",
            [ADVISORY_LOCK_KEYS["job-schedules"]],
        )
