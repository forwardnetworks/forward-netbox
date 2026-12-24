# The port the change-control adapters (the Forward workspace and prediction modules) use
# for what they need from the rest of the plugin, so they import no domain module, use case
# or other adapter directly.
#
# The domain's values are re-exported. The three operations that live in use cases (writing
# the change's journal, reading the cached capability probe, classifying one probe call) are
# reached through a registry the composition root fills at start-up. An empty registry
# refuses: it does not look for the use case itself.
from typing import Any
from typing import Protocol

from ..change_control.choices import ForwardChangeStateChoices
from ..change_control.workspace_values import refuse
from ..change_control.workspace_values import SCOPABLE_STATES
from ..change_control.workspace_values import source_network
from ..change_control.workspace_values import workspace_device_names
from ..change_control.workspace_values import WorkspaceOutcome

__all__ = [
    "ChangeControlServices",
    "ChangeControlServicesNotRegistered",
    "ForwardChangeStateChoices",
    "SCOPABLE_STATES",
    "WorkspaceOutcome",
    "cached_capabilities",
    "clear",
    "get",
    "journal",
    "probe",
    "refuse",
    "register",
    "source_network",
    "workspace_device_names",
]


class ChangeControlServicesNotRegistered(RuntimeError):
    """No change-control services implementation was registered."""


class ChangeControlServices(Protocol):
    def journal(self, change, user, text) -> Any:
        """Write a journal entry on the change, on main."""
        raise NotImplementedError

    def cached_capabilities(self, source) -> Any:
        """What the last capability probe found for the source, or None."""
        raise NotImplementedError

    def probe(self, call) -> Any:
        """Run one read-only Forward call and classify what it says."""
        raise NotImplementedError


_registered = None


def register(implementation) -> None:
    """Make `implementation` what `get()` returns, replacing any earlier one."""
    global _registered
    _registered = implementation


def clear() -> None:
    global _registered
    _registered = None


def get() -> ChangeControlServices:
    if _registered is None:
        raise ChangeControlServicesNotRegistered(
            "no change-control services implementation is registered"
        )
    return _registered


def journal(change, user, text):
    return get().journal(change, user, text)


def cached_capabilities(source):
    return get().cached_capabilities(source)


def probe(call):
    return get().probe(call)
