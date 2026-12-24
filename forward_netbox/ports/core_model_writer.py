# The core-model writer functions the use cases call. The implementation is registered
# at start-up by the composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class CoreModelWriter(Protocol):
    def apply_dcim_site(self, *args, **kwargs) -> Any:
        """Apply one site row."""
        raise NotImplementedError

    def apply_dcim_manufacturer(self, *args, **kwargs) -> Any:
        """Apply one manufacturer row."""
        raise NotImplementedError

    def apply_dcim_platform(self, *args, **kwargs) -> Any:
        """Apply one platform row."""
        raise NotImplementedError

    def apply_dcim_devicerole(self, *args, **kwargs) -> Any:
        """Apply one device role row."""
        raise NotImplementedError

    def apply_dcim_devicetype(self, *args, **kwargs) -> Any:
        """Apply one device type row."""
        raise NotImplementedError

    def delete_dcim_site(self, *args, **kwargs) -> Any:
        """Delete one site row."""
        raise NotImplementedError

    def delete_dcim_manufacturer(self, *args, **kwargs) -> Any:
        """Delete one manufacturer row."""
        raise NotImplementedError

    def delete_dcim_platform(self, *args, **kwargs) -> Any:
        """Delete one platform row."""
        raise NotImplementedError

    def delete_dcim_devicerole(self, *args, **kwargs) -> Any:
        """Delete one device role row."""
        raise NotImplementedError

    def delete_dcim_devicetype(self, *args, **kwargs) -> Any:
        """Delete one device type row."""
        raise NotImplementedError


_slot = Slot("core-model-writer")
register = _slot.register
clear = _slot.clear
get = _slot.get


def apply_dcim_site(*args, **kwargs):
    """`utilities.sync_core_models.apply_dcim_site`, through the registered implementation."""
    return get().apply_dcim_site(*args, **kwargs)


def apply_dcim_manufacturer(*args, **kwargs):
    """`utilities.sync_core_models.apply_dcim_manufacturer`, through the registered implementation."""
    return get().apply_dcim_manufacturer(*args, **kwargs)


def apply_dcim_platform(*args, **kwargs):
    """`utilities.sync_core_models.apply_dcim_platform`, through the registered implementation."""
    return get().apply_dcim_platform(*args, **kwargs)


def apply_dcim_devicerole(*args, **kwargs):
    """`utilities.sync_core_models.apply_dcim_devicerole`, through the registered implementation."""
    return get().apply_dcim_devicerole(*args, **kwargs)


def apply_dcim_devicetype(*args, **kwargs):
    """`utilities.sync_core_models.apply_dcim_devicetype`, through the registered implementation."""
    return get().apply_dcim_devicetype(*args, **kwargs)


def delete_dcim_site(*args, **kwargs):
    """`utilities.sync_core_models.delete_dcim_site`, through the registered implementation."""
    return get().delete_dcim_site(*args, **kwargs)


def delete_dcim_manufacturer(*args, **kwargs):
    """`utilities.sync_core_models.delete_dcim_manufacturer`, through the registered implementation."""
    return get().delete_dcim_manufacturer(*args, **kwargs)


def delete_dcim_platform(*args, **kwargs):
    """`utilities.sync_core_models.delete_dcim_platform`, through the registered implementation."""
    return get().delete_dcim_platform(*args, **kwargs)


def delete_dcim_devicerole(*args, **kwargs):
    """`utilities.sync_core_models.delete_dcim_devicerole`, through the registered implementation."""
    return get().delete_dcim_devicerole(*args, **kwargs)


def delete_dcim_devicetype(*args, **kwargs):
    """`utilities.sync_core_models.delete_dcim_devicetype`, through the registered implementation."""
    return get().delete_dcim_devicetype(*args, **kwargs)
