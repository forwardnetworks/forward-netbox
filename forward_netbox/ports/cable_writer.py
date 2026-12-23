# The cable writer functions the use cases call. The implementation is registered at
# start-up by the composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class CableWriter(Protocol):
    def apply_dcim_cable(self, *args, **kwargs) -> Any:
        """Apply one cable row."""
        raise NotImplementedError

    def delete_dcim_cable(self, *args, **kwargs) -> Any:
        """Delete one cable row."""
        raise NotImplementedError

    def lookup_cable_between(self, *args, **kwargs) -> Any:
        """The cable between two interfaces."""
        raise NotImplementedError


_slot = Slot("cable-writer")
register = _slot.register
clear = _slot.clear
get = _slot.get


def apply_dcim_cable(*args, **kwargs):
    """`utilities.sync_cable.apply_dcim_cable`, through the registered implementation."""
    return get().apply_dcim_cable(*args, **kwargs)


def delete_dcim_cable(*args, **kwargs):
    """`utilities.sync_cable.delete_dcim_cable`, through the registered implementation."""
    return get().delete_dcim_cable(*args, **kwargs)


def lookup_cable_between(*args, **kwargs):
    """`utilities.sync_cable.lookup_cable_between`, through the registered implementation."""
    return get().lookup_cable_between(*args, **kwargs)
