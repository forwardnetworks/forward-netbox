# The port the change page, the change API, the signal receivers and the branch page use to
# reach the change workflow: a change's Forward workspace, its prediction and the branch gate.
# They name this port and never the workspace or prediction adapter or the branch gate.
#
# The values the page reads are re-exported from the domain. The operations are reached through a
# registry the composition root fills at start-up. An empty registry refuses: it does not look
# for the adapter itself.
from typing import Any
from typing import Protocol

from ..change_control.workflow_values import COLLECTABLE_STATES
from ..change_control.workflow_values import COLLECTION_WARNING
from ..change_control.workflow_values import PREDICTABLE_STATES
from ..change_control.workflow_values import PredictOutcome
from ..change_control.workflow_values import PROPOSAL_STATES
from ..change_control.workflow_values import SCOPE_NOTE

__all__ = [
    "adopt_workspace",
    "ChangeWorkflow",
    "ChangeWorkflowNotRegistered",
    "clear",
    "collect_snapshot",
    "COLLECTABLE_STATES",
    "collection_access",
    "COLLECTION_WARNING",
    "create_workspace",
    "delete_remote_change_set",
    "get",
    "merge_gate",
    "predict_enabled",
    "PREDICTABLE_STATES",
    "prediction_is_stale",
    "PredictOutcome",
    "proposal_entries",
    "PROPOSAL_STATES",
    "refresh_prediction",
    "register",
    "render_predict_panel",
    "save_proposal",
    "SCOPE_NOTE",
    "start_prediction",
]


class ChangeWorkflowNotRegistered(RuntimeError):
    """No change workflow implementation was registered."""


class ChangeWorkflow(Protocol):
    def adopt_workspace(self, *args, **kwargs) -> Any:
        """Attach a Forward workspace the operator names to the change."""
        raise NotImplementedError

    def collect_snapshot(self, *args, **kwargs) -> Any:
        """Start a live collection of the change's workspace and record the snapshot."""
        raise NotImplementedError

    def collection_access(self, *args, **kwargs) -> Any:
        """What the signed-in user and the collector allow for a collection."""
        raise NotImplementedError

    def create_workspace(self, *args, **kwargs) -> Any:
        """Create the change's Forward workspace."""
        raise NotImplementedError

    def delete_remote_change_set(self, *args, **kwargs) -> Any:
        """Delete a Forward change set the change forgot; True when it is gone."""
        raise NotImplementedError

    def merge_gate(self, *args, **kwargs) -> Any:
        """May this branch merge? The branch gate's answer, for the branch page."""
        raise NotImplementedError

    def predict_enabled(self, *args, **kwargs) -> Any:
        """Whether the source opts in to asking Forward to predict."""
        raise NotImplementedError

    def prediction_is_stale(self, *args, **kwargs) -> Any:
        """Whether the saved prediction no longer matches the proposal."""
        raise NotImplementedError

    def proposal_entries(self, *args, **kwargs) -> Any:
        """The proposal's commands, by Forward device name."""
        raise NotImplementedError

    def refresh_prediction(self, *args, **kwargs) -> Any:
        """Read a pending prediction's snapshot again."""
        raise NotImplementedError

    def render_predict_panel(self, *args, **kwargs) -> Any:
        """How the page shows a prediction outcome."""
        raise NotImplementedError

    def save_proposal(self, *args, **kwargs) -> Any:
        """Save the proposal's commands for each device."""
        raise NotImplementedError

    def start_prediction(self, *args, **kwargs) -> Any:
        """Ask Forward to predict the change."""
        raise NotImplementedError


_registered = None


def register(implementation) -> None:
    """Make `implementation` what `get()` returns, replacing any earlier one."""
    global _registered
    _registered = implementation


def clear() -> None:
    global _registered
    _registered = None


def get() -> ChangeWorkflow:
    if _registered is None:
        raise ChangeWorkflowNotRegistered(
            "no change workflow implementation is registered"
        )
    return _registered


def adopt_workspace(*args, **kwargs):
    return get().adopt_workspace(*args, **kwargs)


def collect_snapshot(*args, **kwargs):
    return get().collect_snapshot(*args, **kwargs)


def collection_access(*args, **kwargs):
    return get().collection_access(*args, **kwargs)


def create_workspace(*args, **kwargs):
    return get().create_workspace(*args, **kwargs)


def delete_remote_change_set(*args, **kwargs):
    return get().delete_remote_change_set(*args, **kwargs)


def merge_gate(*args, **kwargs):
    return get().merge_gate(*args, **kwargs)


def predict_enabled(*args, **kwargs):
    return get().predict_enabled(*args, **kwargs)


def prediction_is_stale(*args, **kwargs):
    return get().prediction_is_stale(*args, **kwargs)


def proposal_entries(*args, **kwargs):
    return get().proposal_entries(*args, **kwargs)


def refresh_prediction(*args, **kwargs):
    return get().refresh_prediction(*args, **kwargs)


def render_predict_panel(*args, **kwargs):
    return get().render_predict_panel(*args, **kwargs)


def save_proposal(*args, **kwargs):
    return get().save_proposal(*args, **kwargs)


def start_prediction(*args, **kwargs):
    return get().start_prediction(*args, **kwargs)
