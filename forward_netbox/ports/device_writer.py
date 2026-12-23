# The device writer functions the use cases call. The implementation is registered at
# start-up by the composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class DeviceWriter(Protocol):
    def apply_dcim_device(self, *args, **kwargs) -> Any:
        """Apply one device row."""
        raise NotImplementedError

    def apply_dcim_virtualchassis(self, *args, **kwargs) -> Any:
        """Apply one virtual-chassis row."""
        raise NotImplementedError

    def delete_dcim_device(self, *args, **kwargs) -> Any:
        """Delete one device row."""
        raise NotImplementedError

    def delete_dcim_virtualchassis(self, *args, **kwargs) -> Any:
        """Delete one virtual-chassis row."""
        raise NotImplementedError


_slot = Slot("device-writer")
register = _slot.register
clear = _slot.clear
get = _slot.get


def apply_dcim_device(*args, **kwargs):
    """`utilities.sync_device.apply_dcim_device`, through the registered implementation."""
    return get().apply_dcim_device(*args, **kwargs)


def apply_dcim_virtualchassis(*args, **kwargs):
    """`utilities.sync_device.apply_dcim_virtualchassis`, through the registered implementation."""
    return get().apply_dcim_virtualchassis(*args, **kwargs)


def delete_dcim_device(*args, **kwargs):
    """`utilities.sync_device.delete_dcim_device`, through the registered implementation."""
    return get().delete_dcim_device(*args, **kwargs)


def delete_dcim_virtualchassis(*args, **kwargs):
    """`utilities.sync_device.delete_dcim_virtualchassis`, through the registered implementation."""
    return get().delete_dcim_virtualchassis(*args, **kwargs)
