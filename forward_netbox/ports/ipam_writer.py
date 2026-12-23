# The ipam writer functions the use cases call. The implementation is registered at
# start-up by the composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class IpamWriter(Protocol):
    def apply_ipam_fhrpgroup(self, *args, **kwargs) -> Any:
        """Apply one FHRP group row."""
        raise NotImplementedError

    def apply_ipam_ipaddress(self, *args, **kwargs) -> Any:
        """Apply one IP address row."""
        raise NotImplementedError

    def apply_ipam_prefix(self, *args, **kwargs) -> Any:
        """Apply one prefix row."""
        raise NotImplementedError

    def apply_ipam_vlan(self, *args, **kwargs) -> Any:
        """Apply one VLAN row."""
        raise NotImplementedError

    def apply_ipam_vrf(self, *args, **kwargs) -> Any:
        """Apply one VRF row."""
        raise NotImplementedError

    def delete_ipam_fhrpgroup(self, *args, **kwargs) -> Any:
        """Delete one FHRP group row."""
        raise NotImplementedError

    def delete_ipam_ipaddress(self, *args, **kwargs) -> Any:
        """Delete one IP address row."""
        raise NotImplementedError

    def delete_ipam_prefix(self, *args, **kwargs) -> Any:
        """Delete one prefix row."""
        raise NotImplementedError

    def delete_ipam_vlan(self, *args, **kwargs) -> Any:
        """Delete one VLAN row."""
        raise NotImplementedError

    def delete_ipam_vrf(self, *args, **kwargs) -> Any:
        """Delete one VRF row."""
        raise NotImplementedError


_slot = Slot("ipam-writer")
register = _slot.register
clear = _slot.clear
get = _slot.get


def apply_ipam_fhrpgroup(*args, **kwargs):
    """`utilities.sync_ipam.apply_ipam_fhrpgroup`, through the registered implementation."""
    return get().apply_ipam_fhrpgroup(*args, **kwargs)


def apply_ipam_ipaddress(*args, **kwargs):
    """`utilities.sync_ipam.apply_ipam_ipaddress`, through the registered implementation."""
    return get().apply_ipam_ipaddress(*args, **kwargs)


def apply_ipam_prefix(*args, **kwargs):
    """`utilities.sync_ipam.apply_ipam_prefix`, through the registered implementation."""
    return get().apply_ipam_prefix(*args, **kwargs)


def apply_ipam_vlan(*args, **kwargs):
    """`utilities.sync_ipam.apply_ipam_vlan`, through the registered implementation."""
    return get().apply_ipam_vlan(*args, **kwargs)


def apply_ipam_vrf(*args, **kwargs):
    """`utilities.sync_ipam.apply_ipam_vrf`, through the registered implementation."""
    return get().apply_ipam_vrf(*args, **kwargs)


def delete_ipam_fhrpgroup(*args, **kwargs):
    """`utilities.sync_ipam.delete_ipam_fhrpgroup`, through the registered implementation."""
    return get().delete_ipam_fhrpgroup(*args, **kwargs)


def delete_ipam_ipaddress(*args, **kwargs):
    """`utilities.sync_ipam.delete_ipam_ipaddress`, through the registered implementation."""
    return get().delete_ipam_ipaddress(*args, **kwargs)


def delete_ipam_prefix(*args, **kwargs):
    """`utilities.sync_ipam.delete_ipam_prefix`, through the registered implementation."""
    return get().delete_ipam_prefix(*args, **kwargs)


def delete_ipam_vlan(*args, **kwargs):
    """`utilities.sync_ipam.delete_ipam_vlan`, through the registered implementation."""
    return get().delete_ipam_vlan(*args, **kwargs)


def delete_ipam_vrf(*args, **kwargs):
    """`utilities.sync_ipam.delete_ipam_vrf`, through the registered implementation."""
    return get().delete_ipam_vrf(*args, **kwargs)
