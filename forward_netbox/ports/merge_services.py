# What the branch-merge engine calls back into: profiling, the set-based MAC path, the
# job query cache, delete-signal memory, ownership release, the merge attempt's progress
# record and the serializer prefetch list. The engine is an adapter, so it reaches these
# through this port; the composition root registers the implementation at start-up.
from typing import Any
from typing import Protocol

from ._slot import Slot


class SyncLog(Protocol):
    """The sync logger the merge engine reports to."""

    def log_failure(self, *args, **kwargs) -> Any:
        raise NotImplementedError


class MergeServices(Protocol):
    def profile_scope(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def set_based_merge_decision(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def apply_set_based_mac_range(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def keep_job_query_cache(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def reset_delete_signal_memory(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def release_authoritative_device_delete_ownership(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def initialize_merge_attempt(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def checkpoint_merge_attempt(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def mark_merge_attempt_applied(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def serializer_prefetch_fields(self, *args, **kwargs) -> Any:
        raise NotImplementedError


_slot = Slot("merge-services")
register = _slot.register
clear = _slot.clear
get = _slot.get


def profile_scope(*args, **kwargs):
    """`utilities.merge_profiling.profile_scope`."""
    return get().profile_scope(*args, **kwargs)


def set_based_merge_decision(*args, **kwargs):
    """`utilities.merge_set_based.set_based_merge_decision`."""
    return get().set_based_merge_decision(*args, **kwargs)


def apply_set_based_mac_range(*args, **kwargs):
    """`utilities.merge_set_based.apply_set_based_mac_range`."""
    return get().apply_set_based_mac_range(*args, **kwargs)


def keep_job_query_cache(*args, **kwargs):
    """`utilities.search_batching.keep_job_query_cache`."""
    return get().keep_job_query_cache(*args, **kwargs)


def reset_delete_signal_memory(*args, **kwargs):
    """`utilities.sync_events.reset_delete_signal_memory`."""
    return get().reset_delete_signal_memory(*args, **kwargs)


def release_authoritative_device_delete_ownership(*args, **kwargs):
    """`utilities.ownership.release_authoritative_device_delete_ownership`."""
    return get().release_authoritative_device_delete_ownership(*args, **kwargs)


def initialize_merge_attempt(*args, **kwargs):
    """`utilities.merge_observability.initialize_merge_attempt`."""
    return get().initialize_merge_attempt(*args, **kwargs)


def checkpoint_merge_attempt(*args, **kwargs):
    """`utilities.merge_observability.checkpoint_merge_attempt`."""
    return get().checkpoint_merge_attempt(*args, **kwargs)


def mark_merge_attempt_applied(*args, **kwargs):
    """`utilities.merge_observability.mark_merge_attempt_applied`."""
    return get().mark_merge_attempt_applied(*args, **kwargs)


def serializer_prefetch_fields(*args, **kwargs):
    """`utilities.apply_engine_bulk._serializer_prefetch_fields`."""
    return get().serializer_prefetch_fields(*args, **kwargs)
