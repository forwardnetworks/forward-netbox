# The four background jobs the web pages queue: the device-analysis refresh, the scope
# reconciliation, the device-scope-tag reconciliation and the module readiness check. The
# pages call these functions and import no job module; the implementation is registered at
# start-up by the composition root, and an empty slot refuses.
from typing import Any
from typing import Protocol

from ._slot import Slot


class WebJobs(Protocol):
    def enqueue_device_analysis_refresh(self, sync, user, *, name) -> Any:
        """Queue `jobs.DeviceAnalysisRefreshJob` for the sync."""
        raise NotImplementedError

    def enqueue_scope_reconciliation(self, sync, user, *, name) -> Any:
        """Queue `jobs.ScopeReconciliationJob` for the sync."""
        raise NotImplementedError

    def enqueue_device_scope_tag_reconciliation(self, sync, user, *, name) -> Any:
        """Queue `jobs.DeviceScopeTagReconciliationJob` for the sync."""
        raise NotImplementedError

    def enqueue_module_readiness(self, sync, user, *, name) -> Any:
        """Queue `jobs.ModuleReadinessJob` for the sync."""
        raise NotImplementedError


_slot = Slot("web-jobs")
register = _slot.register
clear = _slot.clear
get = _slot.get


def enqueue_device_analysis_refresh(sync, user, *, name):
    return get().enqueue_device_analysis_refresh(sync, user, name=name)


def enqueue_scope_reconciliation(sync, user, *, name):
    return get().enqueue_scope_reconciliation(sync, user, name=name)


def enqueue_device_scope_tag_reconciliation(sync, user, *, name):
    return get().enqueue_device_scope_tag_reconciliation(sync, user, name=name)


def enqueue_module_readiness(sync, user, *, name):
    return get().enqueue_module_readiness(sync, user, name=name)
