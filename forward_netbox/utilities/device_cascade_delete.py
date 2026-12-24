# Deleting a device that carries routing rows.
#
# netbox-routing makes an OSPF interface PROTECT the OSPF instance it belongs
# to, and a device delete cascades through that instance, so NetBox refuses to
# delete any device that has OSPF configured: "Unable to delete <interfaces>.
# 2 dependent objects were found". Django raises that before any delete signal
# fires, so nothing can unblock it from a signal; the rows have to be removed
# first, by the caller, on purpose.
#
# The rows this removes are routing rows (see `is_releasable_routing_row`), which
# the sync builds per device and rebuilds on the next run. The duplicate-device
# repair keeps its own narrower list. Anything else that protects the device
# still refuses the delete.
from .routing_owners import is_releasable_routing_row
from .routing_owners import owning_device_ids
from .scope_reconciliation import _detach_addresses_foreign_routing_holds
from .scope_reconciliation import _release_routing_rows_protecting
from .tenant_scope import release_held


class DeviceCascadeRefused(Exception):
    """Something outside the allowlist protects a device from deletion.

    ``refused`` maps a model label to how many rows of it protect the device,
    so the message can name what blocks the delete without naming a device.
    """

    def __init__(self, refused):
        super().__init__("a device is protected by rows outside the allowlist")
        self.refused = dict(refused)


def release_routing_rows(devices, using=None):
    """Delete the routing rows that block ``devices``' deletion.

    Only rows that hang off the devices being deleted are removed; a blocker
    that belongs to another device refuses. Returns ``{model_label: count}`` of
    what was removed. Raises `DeviceCascadeRefused` when anything else blocks a
    device. The caller runs this inside the transaction that deletes the
    devices, so a refusal, or a later failure, rolls the removals back.
    """
    devices = list(devices)
    selected = {device.pk for device in devices}

    cache = {}

    def releasable(row):
        if not is_releasable_routing_row(row._meta.label_lower):
            return False
        owners = owning_device_ids(row, _cache=cache)
        if not owners or not owners <= selected:
            return False
        # Never a row that also reaches another tenant.
        return not release_held(device, row, owners)

    released = {}
    for device in devices:
        # A BGP peer on a surviving device that uses this device's address as
        # its neighbour keeps the peer and the address; the address only leaves
        # this device's interface.
        detached = _detach_addresses_foreign_routing_holds(
            device, selected, using=using
        )
        if detached:
            released["ipam.ipaddress (kept, unassigned)"] = (
                released.get("ipam.ipaddress (kept, unassigned)", 0) + detached
            )
        done, refused = _release_routing_rows_protecting(device, releasable=releasable)
        for label, count in done.items():
            released[label] = released.get(label, 0) + count
        if refused:
            raise DeviceCascadeRefused(refused)
    return released
