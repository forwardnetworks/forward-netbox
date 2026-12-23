# Which device-shard models the stale-row cleanup removes, and which it leaves out and why.
# The cleanup and the sync's permission check both read the list; it moved here from
# `stale_row_cleanup.py` so the sync facade does not import the cleanup.
# Delete order: what hangs off a row goes before the row, so a parent is only
# ever deleted bare. BGP first (a peer PROTECTs the address it points at, and an
# address family is held by the peer address families on it), then OSPF
# (interfaces before their instance), then everything that hangs off an
# interface, then the interface itself.
STALE_ROW_CLEANUP_MODELS = (
    "netbox_routing.bgppeeraddressfamily",
    "netbox_routing.bgpaddressfamily",
    "netbox_routing.bgppeer",
    "netbox_routing.ospfinterface",
    "netbox_routing.ospfinstance",
    "dcim.cable",
    "ipam.ipaddress",
    "dcim.macaddress",
    "dcim.inventoryitem",
    "dcim.module",
    "dcim.interface",
)

# Left out, and why (the plan file and the operations guide carry the same list):
#   ipam.fhrpgroup - the state's identity is a participant (protocol, group,
#     virtual address, VRF, device, interface), but the NetBox object that
#     carries it is split three ways: the assignment (device-scoped), the group
#     (shared by several devices) and the virtual IP (a separate address that
#     two groups may share, attached to only one of them). The delete adapter
#     finds the group by a name built from the address and VRF and, when the
#     last participant leaves, deletes the group AND the virtual IP. A group
#     without the shared IP cannot be mapped back to its row's address, and the
#     adapter's side effects land on objects no single device owns.
#   netbox_routing.ospfarea - a global catalogue row, not device-scoped (not in
#     DEVICE_SHARD_MODELS); shared by every device that uses the area.
#   netbox_peering_manager.peeringsession - its identity IS exact (it follows
#     its BGP peer), but it is not in BASELINE_REMOVAL_MODELS: the sync's own
#     durable-state path never removes a session by absence, only a Forward
#     diff or its peer's cascade does, and rule 1 will not widen past what the
#     sync itself may delete. A session on a stale peer holds that peer.
#   extras.taggeditem - a tag assignment, not a row; owned by the scope-tag job
#     (and not in BASELINE_REMOVAL_MODELS), whose claims decide what stays.

# One line per left-out device-shard model, kept next to the long reasons above
# so a test can insist every device-shard model is either covered or named here.
STALE_ROW_CLEANUP_LEFT_OUT = {
    "ipam.fhrpgroup": "group and virtual IP are shared across devices; row not mappable",
    "netbox_routing.ospfarea": "global catalogue row, not device-scoped",
    "netbox_peering_manager.peeringsession": "not removable by the sync's baseline path",
    "extras.taggeditem": "owned by the scope-tag job; not in the baseline allowlist",
}
