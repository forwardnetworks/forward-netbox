# The plain values and rules a change's Forward workspace is described by, which the
# workspace and prediction adapters and the use cases share. Nothing here talks to
# Forward: the adapters reach these through `forward_netbox/ports/change_control.py`,
# and the use cases import them directly.
from dataclasses import dataclass

from .choices import ForwardChangeStateChoices as State


@dataclass(frozen=True)
class WorkspaceOutcome:
    ok: bool
    message: str = ""

    def __bool__(self):
        return self.ok


def refuse(message):
    return WorkspaceOutcome(False, message)


def workspace_device_names(change):
    """The classic-device names Forward scopes a workspace by, sorted.

    `create_workspace(devices=...)` takes Forward's own device names, which are kept
    on the change's device rows. There is no fallback to the NetBox name: the verify
    gate checks completeness by the Forward name, so a device scoped by one name and
    checked by another would be in the workspace and never checked.
    """
    return sorted(
        {
            (row.forward_device_key or "").strip()
            for row in change.devices.all()
            if (row.forward_device_key or "").strip()
        }
    )


def source_network(change):
    return (change.source.parameters or {}).get("network_id") or ""


# A workspace is forked from the network as it is NOW, so it can only be attached
# before the change is applied: a baseline taken afterwards already contains the
# change.
SCOPABLE_STATES = frozenset(
    {
        State.DRAFT,
        State.SCOPED,
        State.BASELINED,
        State.STAGED,
        State.PREDICTED,
        State.APPROVED,
    }
)
