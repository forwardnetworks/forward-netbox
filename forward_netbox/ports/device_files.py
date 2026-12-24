# The port a use case calls to read a file Forward collected from a device (the Kubernetes
# step's node tables), so it imports no module of the Forward client. The implementation is
# the client's facade module, registered at start-up by the composition root; the function
# looks the operation up on it when it is called, so a test that replaces it on the facade
# still changes what runs. An empty slot refuses.
from typing import Any
from typing import Protocol

from ._slot import Slot


class DeviceFiles(Protocol):
    def get_device_file(
        self, client, network_id, device_name, file_name, *, snapshot_id
    ) -> Any:
        """`utilities.forward_api.get_device_file`."""
        raise NotImplementedError


_slot = Slot("device-files")
register = _slot.register
clear = _slot.clear
get = _slot.get


def get_device_file(client, network_id, device_name, file_name, *, snapshot_id):
    """`utilities.forward_api.get_device_file`, through the registered implementation."""
    return get().get_device_file(
        client, network_id, device_name, file_name, snapshot_id=snapshot_id
    )
