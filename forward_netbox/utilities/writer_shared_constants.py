# Literal constants the use cases take from the NetBox writers, moved here unchanged.
# The writers import them back through ports/writer_shared_constants.py, so every name
# they bound is still bound to the same object.
# sync_primitives.py
DEPENDENCY_LOOKUP_PAIR_CHUNK_SIZE = 500
# NetBox stores a VLAN id from 1 to 4094 (0 and 4095 are reserved by 802.1Q).
# Forward can report an id outside that, and one such row used to fail the
# whole VLAN apply. Every path that writes a VLAN id from a row skips the row
# (or, for an interface, leaves its VLAN unset) under this reason instead. The
# skip is at apply time, after the fetch, so the row still counts as present:
# nothing NetBox holds is read as gone because of it.
VLAN_ID_OUT_OF_RANGE_REASON = "vlan-id-out-of-range"
DEPENDENCY_PARENT_DEVICE_FIELDS = {
    "dcim.interface": ("device",),
    "dcim.macaddress": ("device",),
    "dcim.cable": ("device", "remote_device"),
    "dcim.inventoryitem": ("device",),
    "dcim.module": ("device",),
    "dcim.virtualchassis": ("device",),
    "extras.taggeditem": ("device",),
    "ipam.fhrpgroup": ("device",),
    "ipam.ipaddress": ("device",),
    "netbox_peering_manager.peeringsession": ("device",),
    "netbox_routing.bgpaddressfamily": ("device",),
    "netbox_routing.bgppeer": ("device",),
    "netbox_routing.bgppeeraddressfamily": ("device",),
    "netbox_routing.ospfinstance": ("device",),
    "netbox_routing.ospfinterface": ("device",),
    "netbox_dlm.devicesoftware": ("name",),
}
DEPENDENCY_PARENT_DEVICE_MODELS = tuple(DEPENDENCY_PARENT_DEVICE_FIELDS)

# sync_inventory_module.py
MODULE_NATIVE_ROW_NOT_COMPARABLE = "module-native-row-not-comparable"

# sync_routing_impl.py
#: Returned by `routing_vrf` under preview when the row NAMES a VRF that NetBox
#: does not have. Distinct from `None`, which means the row names no VRF at all
#: and the object genuinely belongs in the global table.
VRF_ABSENT = object()
# Where a collapsed group's merged text is carried. Set only by
# `row_collapsing` and only when one interface really did report more than one
# neighbour; a single-neighbour row never has it, so its comments stay exactly
# what they were.
COLLAPSED_COMMENTS_KEY = "_forward_collapsed_comments"
ROUTING_INTERFACE_PREFIX_ALIASES = (
    ("gigabitethernet", "GigabitEthernet"),
    ("gi", "GigabitEthernet"),
    ("tengigabitethernet", "TenGigabitEthernet"),
    ("te", "TenGigabitEthernet"),
    ("fastethernet", "FastEthernet"),
    ("fa", "FastEthernet"),
    ("hundredgige", "HundredGigE"),
    ("hu", "HundredGigE"),
    ("ethernet", "Ethernet"),
    ("eth", "Ethernet"),
    ("port-channel", "Port-channel"),
    ("portchannel", "Port-channel"),
    ("po", "Port-channel"),
    ("loopback", "Loopback"),
    ("lo", "Loopback"),
)
