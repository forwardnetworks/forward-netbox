# The unit-of-work port: the transaction, lock and branch-change primitives the use
# cases and the merge engine reach without importing the module that holds them. Each
# operation is the function it names, called through the implementation the composition
# root registers at start-up; none takes a different lock, opens a different transaction
# or uses a different connection.
#
# Lock order, unchanged by this port: the `job-schedules` advisory lock is taken before the
# transaction it guards and before any row lock inside it; the ownership write lock opens a
# transaction, or a savepoint inside one (its advisory lock then lasts until the outermost
# commit), and where the merge path takes it, it is taken before the ingestion and sync rows
# are locked; table locks are taken inside the current transaction before the rows they guard
# are written.
from typing import Any
from typing import Protocol

from ._slot import Slot


class UnitOfWork(Protocol):
    def suppress_ingest_side_effect_signals(self) -> Any:
        """A context in which NetBox's per-save side-effect signals are disconnected."""
        raise NotImplementedError

    def lock_tables_for_writes(self, table_names, *, using) -> Any:
        """Lock the named tables against writes for the current transaction."""
        raise NotImplementedError

    def lock_related_writes_for_delete(self, model, *, using) -> Any:
        """Lock the tables whose writes could race a delete of `model`."""
        raise NotImplementedError

    def collector_delete_without_model_signals(self, *args, **kwargs) -> Any:
        """Delete through Django's collector without the per-model signals."""
        raise NotImplementedError

    def branch_change_watermark(self, branch) -> Any:
        """The highest change id staged in `branch` so far, or 0."""
        raise NotImplementedError

    def branch_changes_since(self, branch, watermark) -> Any:
        """How many changes `branch` staged after `watermark`."""
        raise NotImplementedError

    def suppress_branch_merge_side_effect_signals(self) -> Any:
        """A context manager: the ingest signal suppression, held around a branch merge."""
        raise NotImplementedError

    def job_schedule_transaction(self) -> Any:
        """A context manager: the `job-schedules` advisory lock, then a transaction."""
        raise NotImplementedError


_slot = Slot("unit-of-work")
register = _slot.register
clear = _slot.clear
get = _slot.get


def suppress_ingest_side_effect_signals(*args, **kwargs):
    """`utilities.ingestion_merge.suppress_ingest_side_effect_signals`."""
    return get().suppress_ingest_side_effect_signals(*args, **kwargs)


def lock_tables_for_writes(*args, **kwargs):
    """`utilities.bulk_delete.lock_tables_for_writes`."""
    return get().lock_tables_for_writes(*args, **kwargs)


def lock_related_writes_for_delete(*args, **kwargs):
    """`utilities.bulk_delete.lock_related_writes_for_delete`."""
    return get().lock_related_writes_for_delete(*args, **kwargs)


def collector_delete_without_model_signals(*args, **kwargs):
    """`utilities.bulk_delete.collector_delete_without_model_signals`."""
    return get().collector_delete_without_model_signals(*args, **kwargs)


def branch_change_watermark(*args, **kwargs):
    """`utilities.branch_lifecycle.branch_change_watermark`."""
    return get().branch_change_watermark(*args, **kwargs)


def branch_changes_since(*args, **kwargs):
    """`utilities.branch_lifecycle.branch_changes_since`."""
    return get().branch_changes_since(*args, **kwargs)


def suppress_branch_merge_side_effect_signals(*args, **kwargs):
    """`utilities.ingestion_merge.suppress_branch_merge_side_effect_signals`."""
    return get().suppress_branch_merge_side_effect_signals(*args, **kwargs)


def job_schedule_transaction(*args, **kwargs):
    """`utilities.ingestion_merge.job_schedule_transaction`."""
    return get().job_schedule_transaction(*args, **kwargs)
