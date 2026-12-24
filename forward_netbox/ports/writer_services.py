# The use-case functions the NetBox writers call back into. The implementation is
# registered at start-up by the composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class WriterServices(Protocol):
    def annotate_integrity_error(self, *args, **kwargs) -> Any:
        """Name the constraint behind an integrity error."""
        raise NotImplementedError

    def exclude_context_copies(self, *args, **kwargs) -> Any:
        """Leave out the context copies of addresses."""
        raise NotImplementedError

    def role_for_new_address(self, *args, **kwargs) -> Any:
        """The role a new address gets."""
        raise NotImplementedError

    def clear_cross_site_untagged_vlans(self, *args, **kwargs) -> Any:
        """Clear untagged VLANs from another site."""
        raise NotImplementedError

    def increment_ingestion_delete_totals(self, *args, **kwargs) -> Any:
        """Count deletes on the ingestion."""
        raise NotImplementedError

    def record_issue(self, *args, **kwargs) -> Any:
        """Record an ingestion issue."""
        raise NotImplementedError

    def site_relabel_pairs(self, *args, **kwargs) -> Any:
        """The site-relabel duplicate pairs."""
        raise NotImplementedError

    def community_value(self, *args, **kwargs) -> Any:
        """A community list entry's value."""
        raise NotImplementedError

    def parse_route_map_clauses(self, *args, **kwargs) -> Any:
        """Parse a route map's clauses."""
        raise NotImplementedError

    def policy_object_name(self, *args, **kwargs) -> Any:
        """A routing-policy object's name."""
        raise NotImplementedError

    def prime_policy_link_objects(self, *args, **kwargs) -> Any:
        """Load the policy objects route maps link to."""
        raise NotImplementedError

    def resolve_policy_link(self, *args, **kwargs) -> Any:
        """Resolve a BGP peer's policy link."""
        raise NotImplementedError

    def route_map_link_names(self, *args, **kwargs) -> Any:
        """The names a route map's clauses link to."""
        raise NotImplementedError

    def TypeIndex(self, *args, **kwargs) -> Any:
        """Construct a type index."""
        raise NotImplementedError


_slot = Slot("writer-services")
register = _slot.register
clear = _slot.clear
get = _slot.get


def annotate_integrity_error(*args, **kwargs):
    """`utilities.constraint_diagnosis.annotate_integrity_error`, through the registered implementation."""
    return get().annotate_integrity_error(*args, **kwargs)


def exclude_context_copies(*args, **kwargs):
    """`utilities.context_ip_copies.exclude_context_copies`, through the registered implementation."""
    return get().exclude_context_copies(*args, **kwargs)


def role_for_new_address(*args, **kwargs):
    """`utilities.context_ip_copies.role_for_new_address`, through the registered implementation."""
    return get().role_for_new_address(*args, **kwargs)


def clear_cross_site_untagged_vlans(*args, **kwargs):
    """`utilities.interface_vlan_audit.clear_cross_site_untagged_vlans`, through the registered implementation."""
    return get().clear_cross_site_untagged_vlans(*args, **kwargs)


def increment_ingestion_delete_totals(*args, **kwargs):
    """`utilities.sync_reporting._increment_ingestion_delete_totals`, through the registered implementation."""
    return get().increment_ingestion_delete_totals(*args, **kwargs)


def record_issue(*args, **kwargs):
    """`utilities.sync_reporting.record_issue`, through the registered implementation."""
    return get().record_issue(*args, **kwargs)


def site_relabel_pairs(*args, **kwargs):
    """`utilities.scope_reconciliation.site_relabel_pairs`, through the registered implementation."""
    return get().site_relabel_pairs(*args, **kwargs)


def community_value(*args, **kwargs):
    """`utilities.sync_routing_policy.community_value`, through the registered implementation."""
    return get().community_value(*args, **kwargs)


def parse_route_map_clauses(*args, **kwargs):
    """`utilities.sync_routing_policy.parse_route_map_clauses`, through the registered implementation."""
    return get().parse_route_map_clauses(*args, **kwargs)


def policy_object_name(*args, **kwargs):
    """`utilities.sync_routing_policy.policy_object_name`, through the registered implementation."""
    return get().policy_object_name(*args, **kwargs)


def prime_policy_link_objects(*args, **kwargs):
    """`utilities.sync_routing_policy.prime_policy_link_objects`, through the registered implementation."""
    return get().prime_policy_link_objects(*args, **kwargs)


def resolve_policy_link(*args, **kwargs):
    """`utilities.sync_routing_policy.resolve_policy_link`, through the registered implementation."""
    return get().resolve_policy_link(*args, **kwargs)


def route_map_link_names(*args, **kwargs):
    """`utilities.sync_routing_policy.route_map_link_names`, through the registered implementation."""
    return get().route_map_link_names(*args, **kwargs)


def TypeIndex(*args, **kwargs):
    """`utilities.netbox_type_matching.TypeIndex`, through the registered implementation."""
    return get().TypeIndex(*args, **kwargs)
