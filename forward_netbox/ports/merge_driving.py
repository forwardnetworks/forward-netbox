# The driving port the primary adapters (the job module, management commands) call to
# run an ingestion's merge flow. The implementation is registered at start-up by the
# composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class MergeDriving(Protocol):
    def sync_merge_ingestion(self, *args, **kwargs) -> Any:
        """Merge an ingestion and finish its bookkeeping."""
        raise NotImplementedError

    def reconcile_catchup_if_ownership_complete(self, *args, **kwargs) -> Any:
        """Run the catch-up check once ownership has converged."""
        raise NotImplementedError

    def resume_post_merge_bookkeeping(self, *args, **kwargs) -> Any:
        """Finish bookkeeping after a crash that followed the branch merge."""
        raise NotImplementedError


_slot = Slot("merge-driving")
register = _slot.register
clear = _slot.clear
get = _slot.get


def sync_merge_ingestion(*args, **kwargs):
    """`utilities.merge_flow.sync_merge_ingestion`, through the registered implementation."""
    return get().sync_merge_ingestion(*args, **kwargs)


def reconcile_catchup_if_ownership_complete(*args, **kwargs):
    """`utilities.merge_flow.reconcile_catchup_if_ownership_complete`, through the registered
    implementation."""
    return get().reconcile_catchup_if_ownership_complete(*args, **kwargs)


def resume_post_merge_bookkeeping(*args, **kwargs):
    """`utilities.merge_flow.resume_post_merge_bookkeeping`, through the registered
    implementation."""
    return get().resume_post_merge_bookkeeping(*args, **kwargs)
