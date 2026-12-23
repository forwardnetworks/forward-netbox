import contextlib
import contextvars
import uuid
from functools import partial

import django_rq
from core import choices as core_choices
from core.choices import JobNotificationChoices
from core.choices import JobStatusChoices
from core.models import Job
from core.models import ObjectType
from django.db import transaction
from django_pg_utils import advisory_lock
from netbox.constants import ADVISORY_LOCK_KEYS
from utilities.rqworker import get_queue_for_model

from .runtime_guidance import effective_forward_job_timeout

# NetBox 4.8 gives a job an access class; 4.7 has neither the choices nor the field,
# and who may read a job there is decided by object permissions on Job alone.
_JOB_ACCESS = getattr(core_choices, "JobAccessChoices", None)
OBJECT_JOB_ACCESS = getattr(_JOB_ACCESS, "ACCESS_OBJECT", None)
SHARED_JOB_ACCESS = getattr(_JOB_ACCESS, "ACCESS_SHARED", None)


def _access_fields(access, instance):
    """The ``Job`` fields that carry the access class on this NetBox."""
    if _JOB_ACCESS is None:
        return {}
    # A job bound to an object is readable by whoever may view it.
    default = OBJECT_JOB_ACCESS if instance is not None else SHARED_JOB_ACCESS
    return {"access": access or default}


# The job this worker is running, so that what it queues is recorded as its child.
_running_job = contextvars.ContextVar("forward_netbox_running_job", default=None)


@contextlib.contextmanager
def running_job(job):
    """Mark ``job`` as the one that queues whatever is enqueued inside the block."""
    token = _running_job.set(job)
    try:
        yield
    finally:
        _running_job.reset(token)


def _provenance(*, later):
    """The ``Job`` fields that record where a job came from, where NetBox has them.

    ``source`` and ``parent`` arrived in NetBox 4.8. A later occurrence (scheduled
    or recurring) is not the child of the run that queued it.
    """
    fields = {field.name for field in Job._meta.get_fields()}
    values = {}
    if "source" in fields:
        values.update(source="forward_netbox", is_system=False)
    parent = None if later else _running_job.get()
    if "parent" in fields and isinstance(parent, Job):
        # The producer's row may be gone; its absence must not stop the enqueue.
        if Job.objects.filter(pk=parent.pk).exists():
            values["parent_id"] = parent.pk
    return values


def _dispatch_persisted_job(job_pk, func, kwargs, job_timeout=None):
    """Dispatch only while the persisted job and its bound object still exist."""
    with advisory_lock(ADVISORY_LOCK_KEYS["job-schedules"]):
        with transaction.atomic():
            job = Job.objects.select_for_update().filter(pk=job_pk).first()
            if job is None or job.status not in (
                JobStatusChoices.STATUS_PENDING,
                JobStatusChoices.STATUS_SCHEDULED,
            ):
                return None
            if job.object_type_id is not None and job.object is None:
                job.delete()
                return None

            queue = django_rq.get_queue(job.queue_name)
            enqueue_kwargs = {
                "job_id": str(job.job_id),
                "job": job,
                **kwargs,
                "job_timeout": max(
                    effective_forward_job_timeout(),
                    int(job_timeout or 0),
                ),
            }
            if job.scheduled is not None:
                return queue.enqueue_at(job.scheduled, func, **enqueue_kwargs)
            return queue.enqueue(func, **enqueue_kwargs)


def enqueue_forward_job(
    func,
    instance=None,
    name="",
    user=None,
    schedule_at=None,
    interval=None,
    immediate=False,
    queue_name=None,
    notifications=None,
    job_timeout=None,
    access=None,
    **kwargs,
):
    """Persist and dispatch a plugin job under one serialized lifecycle.

    NetBox defers the Redis write until the surrounding transaction commits.
    The commit callback must reacquire the same lock used by job start and
    ForwardSync deletion; otherwise a form transaction can enqueue work after
    its bound sync and Job row were concurrently deleted.
    """
    if schedule_at is not None and immediate:
        raise ValueError(
            "enqueue_forward_job() cannot combine schedule_at and immediate."
        )

    # RQ rejects a class outright, but only at dispatch - which happens on
    # transaction commit, after the Job row is written. A caller that passed
    # `SomeJob` instead of `SomeJob.handle` therefore produced a 500 *and* a
    # background job that never ran, which is what an operator hit on the scope
    # reconciliation page. Fail here, where the mistake is, and name the fix.
    if isinstance(func, type):
        raise TypeError(
            "enqueue_forward_job() takes a callable, not a job class; pass "
            f"{func.__name__}.handle or call {func.__name__}.enqueue()."
        )

    with advisory_lock(ADVISORY_LOCK_KEYS["job-schedules"]):
        if instance is not None:
            object_type = ObjectType.objects.get_for_model(
                instance,
                for_concrete_model=False,
            )
            object_id = instance.pk
        else:
            object_type = object_id = None
        rq_queue_name = queue_name or get_queue_for_model(
            object_type.model if object_type else None
        )
        django_rq.get_queue(rq_queue_name)
        job = Job(
            object_type=object_type,
            object_id=object_id,
            name=name,
            status=(
                JobStatusChoices.STATUS_SCHEDULED
                if schedule_at is not None
                else JobStatusChoices.STATUS_PENDING
            ),
            scheduled=schedule_at,
            interval=interval,
            user=user,
            job_id=uuid.uuid4(),
            queue_name=rq_queue_name,
            notifications=(
                notifications
                if notifications is not None
                else JobNotificationChoices.NOTIFICATION_ALWAYS
            ),
            **_access_fields(access, instance),
            **_provenance(later=schedule_at is not None or interval is not None),
        )
        job.full_clean()
        job.save()

        if immediate:
            func(job_id=str(job.job_id), job=job, **kwargs)
        else:
            transaction.on_commit(
                partial(
                    _dispatch_persisted_job,
                    job.pk,
                    func,
                    dict(kwargs),
                    job_timeout,
                )
            )
        return job
