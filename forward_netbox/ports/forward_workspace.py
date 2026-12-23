# The port the change-control use cases call to reach Forward: a change's workspace, its
# snapshots and its prediction. The use cases name this port and never the workspace or
# prediction adapter.
#
# The implementation is registered at start-up from the composition root. An empty registry
# refuses: it does not look for the adapter itself.
from typing import Any
from typing import Protocol

__all__ = [
    "ForwardWorkspace",
    "ForwardWorkspaceNotRegistered",
    "ForwardWorkspaceOperations",
    "clear",
    "discard_prediction",
    "get",
    "open_api",
    "open_workspace_api",
    "refresh_snapshots",
    "register",
]


class ForwardWorkspaceNotRegistered(RuntimeError):
    """No Forward workspace implementation was registered."""


class ForwardWorkspace(Protocol):
    """The Forward calls for one source that a change's workspace needs."""

    def network(self, network_id) -> Any:
        raise NotImplementedError

    def create_workspace(self, parent_id, *, name, devices, retention_days) -> Any:
        raise NotImplementedError

    def snapshots(self, network_id, *, include_predicted=False) -> Any:
        raise NotImplementedError

    def create_change_set(self, network_id, *, name, snapshot_id) -> Any:
        raise NotImplementedError

    def validate_commands(
        self, network_id, change_set_id, device_name, commands
    ) -> Any:
        raise NotImplementedError

    def set_commands(self, network_id, change_set_id, device_name, commands) -> Any:
        raise NotImplementedError

    def commit(self, network_id, change_set_id, note) -> Any:
        raise NotImplementedError

    def predict(self, network_id, change_set_id, note) -> Any:
        raise NotImplementedError

    def delete_change_set(self, network_id, change_set_id) -> Any:
        raise NotImplementedError

    def collection_access(self, network_id) -> Any:
        raise NotImplementedError

    def start_collection(self, network_id) -> Any:
        raise NotImplementedError

    def run_query(self, query_id, commit_id, network_id, snapshot_id) -> Any:
        raise NotImplementedError

    def capabilities(self, network_id) -> Any:
        raise NotImplementedError

    def resolve_query(self, query_path, commit_id=None) -> Any:
        raise NotImplementedError

    def checks(self, snapshot_id) -> Any:
        raise NotImplementedError

    def estate_device_names(self, network_id) -> Any:
        raise NotImplementedError

    def device_collection(self, network_id, snapshot_id) -> Any:
        raise NotImplementedError


class ForwardWorkspaceOperations(Protocol):
    def open_workspace_api(self, source) -> ForwardWorkspace:
        """The Forward calls for one source; raises when the source cannot be used."""
        raise NotImplementedError

    def open_api(self, change, api) -> Any:
        """`(api, None)`, or `(None, reason)` when the change's source cannot be used."""
        raise NotImplementedError

    def refresh_snapshots(self, change, **kwargs) -> Any:
        """Record the workspace's baseline and after snapshots."""
        raise NotImplementedError

    def discard_prediction(self, change, **kwargs) -> Any:
        """Delete the change's Forward change set; True when it is gone."""
        raise NotImplementedError


_registered = None


def register(implementation) -> None:
    """Make `implementation` what `get()` returns, replacing any earlier one."""
    global _registered
    _registered = implementation


def clear() -> None:
    global _registered
    _registered = None


def get() -> ForwardWorkspaceOperations:
    if _registered is None:
        raise ForwardWorkspaceNotRegistered(
            "no Forward workspace implementation is registered"
        )
    return _registered


def open_workspace_api(source):
    return get().open_workspace_api(source)


def open_api(change, api):
    return get().open_api(change, api)


def refresh_snapshots(change, **kwargs):
    return get().refresh_snapshots(change, **kwargs)


def discard_prediction(change, **kwargs):
    return get().discard_prediction(change, **kwargs)
