# The port the use cases call to queue, finish or end background jobs.
#
# The implementation is registered at start-up from `jobs.py`, so a use-case module names
# this port and never the job module. An empty registry refuses: it does not look for the
# job module itself.
from typing import Any
from typing import Protocol


class JobDispatchNotRegistered(RuntimeError):
    """No job-dispatch implementation was registered."""


class JobDispatch(Protocol):
    def enqueue_change_validation(self, change, user, *, name: str, run_id: Any) -> Any:
        """Queue a validation run of a change."""
        raise NotImplementedError

    def enqueue_change_verify(self, change, user, *, name: str) -> Any:
        """Queue verification of a change."""
        raise NotImplementedError

    def complete_recovered_sync_producers(self, sync, producer_job_pks) -> Any:
        """Finish the producer jobs a recovery replaced."""
        raise NotImplementedError

    def enqueue_post_sync_overlays(self, sync, **kwargs) -> Any:
        """Queue the post-merge ownership work of a sync."""
        raise NotImplementedError

    def terminate_job_once(self, job, **kwargs) -> Any:
        """End a job without a second terminal notification."""
        raise NotImplementedError

    def validation_job_class(self) -> Any:
        """The job class that runs a sync's validation."""
        raise NotImplementedError

    def dependency_preview_job_class(self) -> Any:
        """The job class that runs a sync's dependency preview."""
        raise NotImplementedError

    def merge_ingestion_job(self) -> Any:
        """The job function that merges an ingestion (`jobs.merge_forwardingestion`)."""
        raise NotImplementedError

    def sync_has_active_job(self, sync, name, *, exclude_job_id=None) -> Any:
        """True when a pending or running job of that name exists for the sync."""
        raise NotImplementedError


_registered = None


def register(implementation) -> None:
    """Make `implementation` what `get()` returns, replacing any earlier one."""
    global _registered
    _registered = implementation


def clear() -> None:
    global _registered
    _registered = None


def get() -> JobDispatch:
    if _registered is None:
        raise JobDispatchNotRegistered("no job-dispatch implementation is registered")
    return _registered
