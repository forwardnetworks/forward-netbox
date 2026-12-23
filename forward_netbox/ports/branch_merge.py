# The port the use cases and the primary adapters call to reach the branch-merge engine.
# The implementation is registered at start-up by the composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class BranchMerge(Protocol):
    def merge_branch(self, *args, **kwargs) -> Any:
        """Merge an ingestion's branch into main (`utilities.merge.merge_branch`)."""
        raise NotImplementedError

    def describe_protecting_references(self, *args, **kwargs) -> Any:
        """What protects a row from deletion (`utilities.bulk_merge`)."""
        raise NotImplementedError


_slot = Slot("branch-merge")
register = _slot.register
clear = _slot.clear
get = _slot.get


def merge_branch(*args, **kwargs):
    """`utilities.merge.merge_branch`, through the registered implementation."""
    return get().merge_branch(*args, **kwargs)


def describe_protecting_references(*args, **kwargs):
    """`utilities.bulk_merge.describe_protecting_references`, through the registered
    implementation."""
    return get().describe_protecting_references(*args, **kwargs)
