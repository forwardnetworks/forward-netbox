# Plain constants the NetBox writers take from the use cases, moved here unchanged.
# sync_reporting.py and sync_routing_policy.py import them back, so every name they
# bound is still bound.
# Reasons recorded by sync_reporting.py.
# A holder this sync cannot prove it created is a systemic condition, not a
# per-row anomaly: one unadopted device can hold many addresses, and each would
# otherwise log its own warning.
UNOWNED_PRIMARY_IP_HOLDER_REASON = "primary-ip-held-by-unowned-device"
# A BGP peer address family names a route map or prefix list that is not
# imported under any spelling; see `ensure_bgp_peer_address_family`.
BGP_PEER_POLICY_UNRESOLVED_REASON = "bgp-peer-policy-link-unresolved"

# The routing-policy entry models of sync_routing_policy.py.
PREFIX_LIST_MODEL = "netbox_routing.prefixlistentry"
COMMUNITY_LIST_MODEL = "netbox_routing.communitylistentry"
ROUTE_MAP_MODEL = "netbox_routing.routemapentry"
