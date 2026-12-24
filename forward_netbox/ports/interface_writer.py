# The interface writer functions the use cases call. The implementation is registered at
# start-up by the composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class InterfaceWriter(Protocol):
    def apply_dcim_interface(self, *args, **kwargs) -> Any:
        """Apply one interface row."""
        raise NotImplementedError

    def apply_dcim_macaddress(self, *args, **kwargs) -> Any:
        """Apply one MAC address row."""
        raise NotImplementedError

    def apply_extras_taggeditem(self, *args, **kwargs) -> Any:
        """Apply one tagged-item row."""
        raise NotImplementedError

    def delete_dcim_interface(self, *args, **kwargs) -> Any:
        """Delete one interface row."""
        raise NotImplementedError

    def delete_dcim_macaddress(self, *args, **kwargs) -> Any:
        """Delete one MAC address row."""
        raise NotImplementedError

    def delete_extras_taggeditem(self, *args, **kwargs) -> Any:
        """Delete one tagged-item row."""
        raise NotImplementedError


_slot = Slot("interface-writer")
register = _slot.register
clear = _slot.clear
get = _slot.get


def apply_dcim_interface(*args, **kwargs):
    """`utilities.sync_interface.apply_dcim_interface`, through the registered implementation."""
    return get().apply_dcim_interface(*args, **kwargs)


def apply_dcim_macaddress(*args, **kwargs):
    """`utilities.sync_interface.apply_dcim_macaddress`, through the registered implementation."""
    return get().apply_dcim_macaddress(*args, **kwargs)


def apply_extras_taggeditem(*args, **kwargs):
    """`utilities.sync_interface.apply_extras_taggeditem`, through the registered implementation."""
    return get().apply_extras_taggeditem(*args, **kwargs)


def delete_dcim_interface(*args, **kwargs):
    """`utilities.sync_interface.delete_dcim_interface`, through the registered implementation."""
    return get().delete_dcim_interface(*args, **kwargs)


def delete_dcim_macaddress(*args, **kwargs):
    """`utilities.sync_interface.delete_dcim_macaddress`, through the registered implementation."""
    return get().delete_dcim_macaddress(*args, **kwargs)


def delete_extras_taggeditem(*args, **kwargs):
    """`utilities.sync_interface.delete_extras_taggeditem`, through the registered implementation."""
    return get().delete_extras_taggeditem(*args, **kwargs)
