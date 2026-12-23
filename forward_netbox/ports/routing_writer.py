# The routing writer functions and helpers the use cases call. The implementation is
# registered at start-up by the composition root. `__all__` is exactly the operations:
# `utilities/sync_routing.py` re-exports them with a star import.
from typing import Any
from typing import Protocol

from ._slot import Slot

__all__ = [
    "apply_netbox_peering_manager_peeringsession",
    "apply_netbox_routing_bgpaddressfamily",
    "apply_netbox_routing_bgppeer",
    "apply_netbox_routing_bgppeeraddressfamily",
    "apply_netbox_routing_ospfarea",
    "apply_netbox_routing_ospfinstance",
    "apply_netbox_routing_ospfinterface",
    "bgp_address_family_comments",
    "bgp_peer_address_family_comments",
    "bgp_peer_comments",
    "bgp_peer_name",
    "bgp_peer_values",
    "bgp_vrf",
    "delete_netbox_peering_manager_peeringsession",
    "delete_netbox_routing_bgpaddressfamily",
    "delete_netbox_routing_bgppeer",
    "delete_netbox_routing_bgppeeraddressfamily",
    "delete_netbox_routing_ospfarea",
    "delete_netbox_routing_ospfinstance",
    "delete_netbox_routing_ospfinterface",
    "ensure_bgp_address_family",
    "ensure_bgp_peer_address_family",
    "ensure_bgp_peer_ip",
    "ensure_bgp_router",
    "ensure_bgp_scope",
    "ensure_bgp_scope_for_row",
    "ensure_netbox_routing_bgppeer",
    "ensure_ospf_area",
    "ensure_ospf_instance",
    "ensure_ospf_interface",
    "ensure_peering_relationship",
    "host_address",
    "lookup_device_for_routing",
    "lookup_ipaddress_by_host",
    "normalize_bgp_address_family",
    "ospf_area_type",
    "ospf_instance_comments",
    "ospf_interface_comments",
    "ospf_process_values",
    "preview_leaf_outcome",
    "resolve_bgp_address_family_for_delete",
    "resolve_bgp_peer_for_delete",
    "resolve_bgp_scope_for_delete",
    "rib_presence_label",
    "routing_interface_lookup_candidates",
    "routing_vrf",
]


class RoutingWriter(Protocol):
    def apply_netbox_peering_manager_peeringsession(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.apply_netbox_peering_manager_peeringsession`."""
        raise NotImplementedError

    def apply_netbox_routing_bgpaddressfamily(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.apply_netbox_routing_bgpaddressfamily`."""
        raise NotImplementedError

    def apply_netbox_routing_bgppeer(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.apply_netbox_routing_bgppeer`."""
        raise NotImplementedError

    def apply_netbox_routing_bgppeeraddressfamily(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.apply_netbox_routing_bgppeeraddressfamily`."""
        raise NotImplementedError

    def apply_netbox_routing_ospfarea(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.apply_netbox_routing_ospfarea`."""
        raise NotImplementedError

    def apply_netbox_routing_ospfinstance(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.apply_netbox_routing_ospfinstance`."""
        raise NotImplementedError

    def apply_netbox_routing_ospfinterface(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.apply_netbox_routing_ospfinterface`."""
        raise NotImplementedError

    def bgp_address_family_comments(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.bgp_address_family_comments`."""
        raise NotImplementedError

    def bgp_peer_address_family_comments(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.bgp_peer_address_family_comments`."""
        raise NotImplementedError

    def bgp_peer_comments(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.bgp_peer_comments`."""
        raise NotImplementedError

    def bgp_peer_name(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.bgp_peer_name`."""
        raise NotImplementedError

    def bgp_peer_values(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.bgp_peer_values`."""
        raise NotImplementedError

    def bgp_vrf(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.bgp_vrf`."""
        raise NotImplementedError

    def delete_netbox_peering_manager_peeringsession(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.delete_netbox_peering_manager_peeringsession`."""
        raise NotImplementedError

    def delete_netbox_routing_bgpaddressfamily(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.delete_netbox_routing_bgpaddressfamily`."""
        raise NotImplementedError

    def delete_netbox_routing_bgppeer(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.delete_netbox_routing_bgppeer`."""
        raise NotImplementedError

    def delete_netbox_routing_bgppeeraddressfamily(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.delete_netbox_routing_bgppeeraddressfamily`."""
        raise NotImplementedError

    def delete_netbox_routing_ospfarea(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.delete_netbox_routing_ospfarea`."""
        raise NotImplementedError

    def delete_netbox_routing_ospfinstance(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.delete_netbox_routing_ospfinstance`."""
        raise NotImplementedError

    def delete_netbox_routing_ospfinterface(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.delete_netbox_routing_ospfinterface`."""
        raise NotImplementedError

    def ensure_bgp_address_family(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.ensure_bgp_address_family`."""
        raise NotImplementedError

    def ensure_bgp_peer_address_family(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.ensure_bgp_peer_address_family`."""
        raise NotImplementedError

    def ensure_bgp_peer_ip(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.ensure_bgp_peer_ip`."""
        raise NotImplementedError

    def ensure_bgp_router(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.ensure_bgp_router`."""
        raise NotImplementedError

    def ensure_bgp_scope(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.ensure_bgp_scope`."""
        raise NotImplementedError

    def ensure_bgp_scope_for_row(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.ensure_bgp_scope_for_row`."""
        raise NotImplementedError

    def ensure_netbox_routing_bgppeer(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.ensure_netbox_routing_bgppeer`."""
        raise NotImplementedError

    def ensure_ospf_area(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.ensure_ospf_area`."""
        raise NotImplementedError

    def ensure_ospf_instance(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.ensure_ospf_instance`."""
        raise NotImplementedError

    def ensure_ospf_interface(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.ensure_ospf_interface`."""
        raise NotImplementedError

    def ensure_peering_relationship(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.ensure_peering_relationship`."""
        raise NotImplementedError

    def host_address(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.host_address`."""
        raise NotImplementedError

    def lookup_device_for_routing(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.lookup_device_for_routing`."""
        raise NotImplementedError

    def lookup_ipaddress_by_host(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.lookup_ipaddress_by_host`."""
        raise NotImplementedError

    def normalize_bgp_address_family(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.normalize_bgp_address_family`."""
        raise NotImplementedError

    def ospf_area_type(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.ospf_area_type`."""
        raise NotImplementedError

    def ospf_instance_comments(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.ospf_instance_comments`."""
        raise NotImplementedError

    def ospf_interface_comments(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.ospf_interface_comments`."""
        raise NotImplementedError

    def ospf_process_values(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.ospf_process_values`."""
        raise NotImplementedError

    def preview_leaf_outcome(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.preview_leaf_outcome`."""
        raise NotImplementedError

    def resolve_bgp_address_family_for_delete(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.resolve_bgp_address_family_for_delete`."""
        raise NotImplementedError

    def resolve_bgp_peer_for_delete(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.resolve_bgp_peer_for_delete`."""
        raise NotImplementedError

    def resolve_bgp_scope_for_delete(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.resolve_bgp_scope_for_delete`."""
        raise NotImplementedError

    def rib_presence_label(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.rib_presence_label`."""
        raise NotImplementedError

    def routing_interface_lookup_candidates(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.routing_interface_lookup_candidates`."""
        raise NotImplementedError

    def routing_vrf(self, *args, **kwargs) -> Any:
        """`utilities.sync_routing_impl.routing_vrf`."""
        raise NotImplementedError


_slot = Slot("routing-writer")
register = _slot.register
clear = _slot.clear
get = _slot.get


def apply_netbox_peering_manager_peeringsession(*args, **kwargs):
    """`utilities.sync_routing_impl.apply_netbox_peering_manager_peeringsession`, through the registered implementation."""
    return get().apply_netbox_peering_manager_peeringsession(*args, **kwargs)


def apply_netbox_routing_bgpaddressfamily(*args, **kwargs):
    """`utilities.sync_routing_impl.apply_netbox_routing_bgpaddressfamily`, through the registered implementation."""
    return get().apply_netbox_routing_bgpaddressfamily(*args, **kwargs)


def apply_netbox_routing_bgppeer(*args, **kwargs):
    """`utilities.sync_routing_impl.apply_netbox_routing_bgppeer`, through the registered implementation."""
    return get().apply_netbox_routing_bgppeer(*args, **kwargs)


def apply_netbox_routing_bgppeeraddressfamily(*args, **kwargs):
    """`utilities.sync_routing_impl.apply_netbox_routing_bgppeeraddressfamily`, through the registered implementation."""
    return get().apply_netbox_routing_bgppeeraddressfamily(*args, **kwargs)


def apply_netbox_routing_ospfarea(*args, **kwargs):
    """`utilities.sync_routing_impl.apply_netbox_routing_ospfarea`, through the registered implementation."""
    return get().apply_netbox_routing_ospfarea(*args, **kwargs)


def apply_netbox_routing_ospfinstance(*args, **kwargs):
    """`utilities.sync_routing_impl.apply_netbox_routing_ospfinstance`, through the registered implementation."""
    return get().apply_netbox_routing_ospfinstance(*args, **kwargs)


def apply_netbox_routing_ospfinterface(*args, **kwargs):
    """`utilities.sync_routing_impl.apply_netbox_routing_ospfinterface`, through the registered implementation."""
    return get().apply_netbox_routing_ospfinterface(*args, **kwargs)


def bgp_address_family_comments(*args, **kwargs):
    """`utilities.sync_routing_impl.bgp_address_family_comments`, through the registered implementation."""
    return get().bgp_address_family_comments(*args, **kwargs)


def bgp_peer_address_family_comments(*args, **kwargs):
    """`utilities.sync_routing_impl.bgp_peer_address_family_comments`, through the registered implementation."""
    return get().bgp_peer_address_family_comments(*args, **kwargs)


def bgp_peer_comments(*args, **kwargs):
    """`utilities.sync_routing_impl.bgp_peer_comments`, through the registered implementation."""
    return get().bgp_peer_comments(*args, **kwargs)


def bgp_peer_name(*args, **kwargs):
    """`utilities.sync_routing_impl.bgp_peer_name`, through the registered implementation."""
    return get().bgp_peer_name(*args, **kwargs)


def bgp_peer_values(*args, **kwargs):
    """`utilities.sync_routing_impl.bgp_peer_values`, through the registered implementation."""
    return get().bgp_peer_values(*args, **kwargs)


def bgp_vrf(*args, **kwargs):
    """`utilities.sync_routing_impl.bgp_vrf`, through the registered implementation."""
    return get().bgp_vrf(*args, **kwargs)


def delete_netbox_peering_manager_peeringsession(*args, **kwargs):
    """`utilities.sync_routing_impl.delete_netbox_peering_manager_peeringsession`, through the registered implementation."""
    return get().delete_netbox_peering_manager_peeringsession(*args, **kwargs)


def delete_netbox_routing_bgpaddressfamily(*args, **kwargs):
    """`utilities.sync_routing_impl.delete_netbox_routing_bgpaddressfamily`, through the registered implementation."""
    return get().delete_netbox_routing_bgpaddressfamily(*args, **kwargs)


def delete_netbox_routing_bgppeer(*args, **kwargs):
    """`utilities.sync_routing_impl.delete_netbox_routing_bgppeer`, through the registered implementation."""
    return get().delete_netbox_routing_bgppeer(*args, **kwargs)


def delete_netbox_routing_bgppeeraddressfamily(*args, **kwargs):
    """`utilities.sync_routing_impl.delete_netbox_routing_bgppeeraddressfamily`, through the registered implementation."""
    return get().delete_netbox_routing_bgppeeraddressfamily(*args, **kwargs)


def delete_netbox_routing_ospfarea(*args, **kwargs):
    """`utilities.sync_routing_impl.delete_netbox_routing_ospfarea`, through the registered implementation."""
    return get().delete_netbox_routing_ospfarea(*args, **kwargs)


def delete_netbox_routing_ospfinstance(*args, **kwargs):
    """`utilities.sync_routing_impl.delete_netbox_routing_ospfinstance`, through the registered implementation."""
    return get().delete_netbox_routing_ospfinstance(*args, **kwargs)


def delete_netbox_routing_ospfinterface(*args, **kwargs):
    """`utilities.sync_routing_impl.delete_netbox_routing_ospfinterface`, through the registered implementation."""
    return get().delete_netbox_routing_ospfinterface(*args, **kwargs)


def ensure_bgp_address_family(*args, **kwargs):
    """`utilities.sync_routing_impl.ensure_bgp_address_family`, through the registered implementation."""
    return get().ensure_bgp_address_family(*args, **kwargs)


def ensure_bgp_peer_address_family(*args, **kwargs):
    """`utilities.sync_routing_impl.ensure_bgp_peer_address_family`, through the registered implementation."""
    return get().ensure_bgp_peer_address_family(*args, **kwargs)


def ensure_bgp_peer_ip(*args, **kwargs):
    """`utilities.sync_routing_impl.ensure_bgp_peer_ip`, through the registered implementation."""
    return get().ensure_bgp_peer_ip(*args, **kwargs)


def ensure_bgp_router(*args, **kwargs):
    """`utilities.sync_routing_impl.ensure_bgp_router`, through the registered implementation."""
    return get().ensure_bgp_router(*args, **kwargs)


def ensure_bgp_scope(*args, **kwargs):
    """`utilities.sync_routing_impl.ensure_bgp_scope`, through the registered implementation."""
    return get().ensure_bgp_scope(*args, **kwargs)


def ensure_bgp_scope_for_row(*args, **kwargs):
    """`utilities.sync_routing_impl.ensure_bgp_scope_for_row`, through the registered implementation."""
    return get().ensure_bgp_scope_for_row(*args, **kwargs)


def ensure_netbox_routing_bgppeer(*args, **kwargs):
    """`utilities.sync_routing_impl.ensure_netbox_routing_bgppeer`, through the registered implementation."""
    return get().ensure_netbox_routing_bgppeer(*args, **kwargs)


def ensure_ospf_area(*args, **kwargs):
    """`utilities.sync_routing_impl.ensure_ospf_area`, through the registered implementation."""
    return get().ensure_ospf_area(*args, **kwargs)


def ensure_ospf_instance(*args, **kwargs):
    """`utilities.sync_routing_impl.ensure_ospf_instance`, through the registered implementation."""
    return get().ensure_ospf_instance(*args, **kwargs)


def ensure_ospf_interface(*args, **kwargs):
    """`utilities.sync_routing_impl.ensure_ospf_interface`, through the registered implementation."""
    return get().ensure_ospf_interface(*args, **kwargs)


def ensure_peering_relationship(*args, **kwargs):
    """`utilities.sync_routing_impl.ensure_peering_relationship`, through the registered implementation."""
    return get().ensure_peering_relationship(*args, **kwargs)


def host_address(*args, **kwargs):
    """`utilities.sync_routing_impl.host_address`, through the registered implementation."""
    return get().host_address(*args, **kwargs)


def lookup_device_for_routing(*args, **kwargs):
    """`utilities.sync_routing_impl.lookup_device_for_routing`, through the registered implementation."""
    return get().lookup_device_for_routing(*args, **kwargs)


def lookup_ipaddress_by_host(*args, **kwargs):
    """`utilities.sync_routing_impl.lookup_ipaddress_by_host`, through the registered implementation."""
    return get().lookup_ipaddress_by_host(*args, **kwargs)


def normalize_bgp_address_family(*args, **kwargs):
    """`utilities.sync_routing_impl.normalize_bgp_address_family`, through the registered implementation."""
    return get().normalize_bgp_address_family(*args, **kwargs)


def ospf_area_type(*args, **kwargs):
    """`utilities.sync_routing_impl.ospf_area_type`, through the registered implementation."""
    return get().ospf_area_type(*args, **kwargs)


def ospf_instance_comments(*args, **kwargs):
    """`utilities.sync_routing_impl.ospf_instance_comments`, through the registered implementation."""
    return get().ospf_instance_comments(*args, **kwargs)


def ospf_interface_comments(*args, **kwargs):
    """`utilities.sync_routing_impl.ospf_interface_comments`, through the registered implementation."""
    return get().ospf_interface_comments(*args, **kwargs)


def ospf_process_values(*args, **kwargs):
    """`utilities.sync_routing_impl.ospf_process_values`, through the registered implementation."""
    return get().ospf_process_values(*args, **kwargs)


def preview_leaf_outcome(*args, **kwargs):
    """`utilities.sync_routing_impl.preview_leaf_outcome`, through the registered implementation."""
    return get().preview_leaf_outcome(*args, **kwargs)


def resolve_bgp_address_family_for_delete(*args, **kwargs):
    """`utilities.sync_routing_impl.resolve_bgp_address_family_for_delete`, through the registered implementation."""
    return get().resolve_bgp_address_family_for_delete(*args, **kwargs)


def resolve_bgp_peer_for_delete(*args, **kwargs):
    """`utilities.sync_routing_impl.resolve_bgp_peer_for_delete`, through the registered implementation."""
    return get().resolve_bgp_peer_for_delete(*args, **kwargs)


def resolve_bgp_scope_for_delete(*args, **kwargs):
    """`utilities.sync_routing_impl.resolve_bgp_scope_for_delete`, through the registered implementation."""
    return get().resolve_bgp_scope_for_delete(*args, **kwargs)


def rib_presence_label(*args, **kwargs):
    """`utilities.sync_routing_impl.rib_presence_label`, through the registered implementation."""
    return get().rib_presence_label(*args, **kwargs)


def routing_interface_lookup_candidates(*args, **kwargs):
    """`utilities.sync_routing_impl.routing_interface_lookup_candidates`, through the registered implementation."""
    return get().routing_interface_lookup_candidates(*args, **kwargs)


def routing_vrf(*args, **kwargs):
    """`utilities.sync_routing_impl.routing_vrf`, through the registered implementation."""
    return get().routing_vrf(*args, **kwargs)
