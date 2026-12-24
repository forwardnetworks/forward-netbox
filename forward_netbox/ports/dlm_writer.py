# The sync_dlm functions the use cases call. The implementation is registered at
# start-up by the composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class DlmWriter(Protocol):
    def apply_netbox_dlm_cve(self, *args, **kwargs) -> Any:
        """`utilities.sync_dlm.apply_netbox_dlm_cve`."""
        raise NotImplementedError

    def apply_netbox_dlm_devicesoftware(self, *args, **kwargs) -> Any:
        """`utilities.sync_dlm.apply_netbox_dlm_devicesoftware`."""
        raise NotImplementedError

    def apply_netbox_dlm_hardwarenotice(self, *args, **kwargs) -> Any:
        """`utilities.sync_dlm.apply_netbox_dlm_hardwarenotice`."""
        raise NotImplementedError

    def apply_netbox_dlm_inventoryitemroleplatform(self, *args, **kwargs) -> Any:
        """`utilities.sync_dlm.apply_netbox_dlm_inventoryitemroleplatform`."""
        raise NotImplementedError

    def apply_netbox_dlm_inventoryitemsoftware(self, *args, **kwargs) -> Any:
        """`utilities.sync_dlm.apply_netbox_dlm_inventoryitemsoftware`."""
        raise NotImplementedError

    def apply_netbox_dlm_softwareversion(self, *args, **kwargs) -> Any:
        """`utilities.sync_dlm.apply_netbox_dlm_softwareversion`."""
        raise NotImplementedError

    def apply_netbox_dlm_vulnerability(self, *args, **kwargs) -> Any:
        """`utilities.sync_dlm.apply_netbox_dlm_vulnerability`."""
        raise NotImplementedError

    def delete_netbox_dlm_cve(self, *args, **kwargs) -> Any:
        """`utilities.sync_dlm.delete_netbox_dlm_cve`."""
        raise NotImplementedError

    def delete_netbox_dlm_devicesoftware(self, *args, **kwargs) -> Any:
        """`utilities.sync_dlm.delete_netbox_dlm_devicesoftware`."""
        raise NotImplementedError

    def delete_netbox_dlm_hardwarenotice(self, *args, **kwargs) -> Any:
        """`utilities.sync_dlm.delete_netbox_dlm_hardwarenotice`."""
        raise NotImplementedError

    def delete_netbox_dlm_inventoryitemsoftware(self, *args, **kwargs) -> Any:
        """`utilities.sync_dlm.delete_netbox_dlm_inventoryitemsoftware`."""
        raise NotImplementedError

    def delete_netbox_dlm_softwareversion(self, *args, **kwargs) -> Any:
        """`utilities.sync_dlm.delete_netbox_dlm_softwareversion`."""
        raise NotImplementedError

    def delete_netbox_dlm_vulnerability(self, *args, **kwargs) -> Any:
        """`utilities.sync_dlm.delete_netbox_dlm_vulnerability`."""
        raise NotImplementedError


_slot = Slot("dlm-writer")
register = _slot.register
clear = _slot.clear
get = _slot.get


def apply_netbox_dlm_cve(*args, **kwargs):
    """`utilities.sync_dlm.apply_netbox_dlm_cve`, through the registered implementation."""
    return get().apply_netbox_dlm_cve(*args, **kwargs)


def apply_netbox_dlm_devicesoftware(*args, **kwargs):
    """`utilities.sync_dlm.apply_netbox_dlm_devicesoftware`, through the registered implementation."""
    return get().apply_netbox_dlm_devicesoftware(*args, **kwargs)


def apply_netbox_dlm_hardwarenotice(*args, **kwargs):
    """`utilities.sync_dlm.apply_netbox_dlm_hardwarenotice`, through the registered implementation."""
    return get().apply_netbox_dlm_hardwarenotice(*args, **kwargs)


def apply_netbox_dlm_inventoryitemroleplatform(*args, **kwargs):
    """`utilities.sync_dlm.apply_netbox_dlm_inventoryitemroleplatform`, through the registered implementation."""
    return get().apply_netbox_dlm_inventoryitemroleplatform(*args, **kwargs)


def apply_netbox_dlm_inventoryitemsoftware(*args, **kwargs):
    """`utilities.sync_dlm.apply_netbox_dlm_inventoryitemsoftware`, through the registered implementation."""
    return get().apply_netbox_dlm_inventoryitemsoftware(*args, **kwargs)


def apply_netbox_dlm_softwareversion(*args, **kwargs):
    """`utilities.sync_dlm.apply_netbox_dlm_softwareversion`, through the registered implementation."""
    return get().apply_netbox_dlm_softwareversion(*args, **kwargs)


def apply_netbox_dlm_vulnerability(*args, **kwargs):
    """`utilities.sync_dlm.apply_netbox_dlm_vulnerability`, through the registered implementation."""
    return get().apply_netbox_dlm_vulnerability(*args, **kwargs)


def delete_netbox_dlm_cve(*args, **kwargs):
    """`utilities.sync_dlm.delete_netbox_dlm_cve`, through the registered implementation."""
    return get().delete_netbox_dlm_cve(*args, **kwargs)


def delete_netbox_dlm_devicesoftware(*args, **kwargs):
    """`utilities.sync_dlm.delete_netbox_dlm_devicesoftware`, through the registered implementation."""
    return get().delete_netbox_dlm_devicesoftware(*args, **kwargs)


def delete_netbox_dlm_hardwarenotice(*args, **kwargs):
    """`utilities.sync_dlm.delete_netbox_dlm_hardwarenotice`, through the registered implementation."""
    return get().delete_netbox_dlm_hardwarenotice(*args, **kwargs)


def delete_netbox_dlm_inventoryitemsoftware(*args, **kwargs):
    """`utilities.sync_dlm.delete_netbox_dlm_inventoryitemsoftware`, through the registered implementation."""
    return get().delete_netbox_dlm_inventoryitemsoftware(*args, **kwargs)


def delete_netbox_dlm_softwareversion(*args, **kwargs):
    """`utilities.sync_dlm.delete_netbox_dlm_softwareversion`, through the registered implementation."""
    return get().delete_netbox_dlm_softwareversion(*args, **kwargs)


def delete_netbox_dlm_vulnerability(*args, **kwargs):
    """`utilities.sync_dlm.delete_netbox_dlm_vulnerability`, through the registered implementation."""
    return get().delete_netbox_dlm_vulnerability(*args, **kwargs)
