# The sync_inventory_module functions the use cases call. The implementation is
# registered at start-up by the composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class InventoryModuleWriter(Protocol):
    def apply_dcim_inventoryitem(self, *args, **kwargs) -> Any:
        """`utilities.sync_inventory_module.apply_dcim_inventoryitem`."""
        raise NotImplementedError

    def apply_dcim_module(self, *args, **kwargs) -> Any:
        """`utilities.sync_inventory_module.apply_dcim_module`."""
        raise NotImplementedError

    def delete_dcim_inventoryitem(self, *args, **kwargs) -> Any:
        """`utilities.sync_inventory_module.delete_dcim_inventoryitem`."""
        raise NotImplementedError

    def delete_dcim_module(self, *args, **kwargs) -> Any:
        """`utilities.sync_inventory_module.delete_dcim_module`."""
        raise NotImplementedError


_slot = Slot("inventory-module-writer")
register = _slot.register
clear = _slot.clear
get = _slot.get


def apply_dcim_inventoryitem(*args, **kwargs):
    """`utilities.sync_inventory_module.apply_dcim_inventoryitem`, through the registered implementation."""
    return get().apply_dcim_inventoryitem(*args, **kwargs)


def apply_dcim_module(*args, **kwargs):
    """`utilities.sync_inventory_module.apply_dcim_module`, through the registered implementation."""
    return get().apply_dcim_module(*args, **kwargs)


def delete_dcim_inventoryitem(*args, **kwargs):
    """`utilities.sync_inventory_module.delete_dcim_inventoryitem`, through the registered implementation."""
    return get().delete_dcim_inventoryitem(*args, **kwargs)


def delete_dcim_module(*args, **kwargs):
    """`utilities.sync_inventory_module.delete_dcim_module`, through the registered implementation."""
    return get().delete_dcim_module(*args, **kwargs)
