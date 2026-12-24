# Which devices a fetched row names. The fetch's shard scope, the durable workload state and
# the stale-row cleanup all read it; it moved here from `query_fetch_execution.py` so the
# workload state and the cleanup do not import the fetch.
from typing import Any


def _extract_device_names(value: Any) -> set[str]:
    names: set[str] = set()
    if isinstance(value, str):
        candidate = value.strip()
        if candidate:
            names.add(candidate)
        return names
    if isinstance(value, dict):
        nested_name = value.get("name")
        if isinstance(nested_name, str) and nested_name.strip():
            names.add(nested_name.strip())
        return names
    if isinstance(value, list):
        for item in value:
            names.update(_extract_device_names(item))
    return names


_DEVICE_FIELD_NAMES = {
    "device",
    "device_name",
    "peer_device",
    "local_device",
    "remote_device",
    "a_device",
    "z_device",
    "a_device_name",
    "z_device_name",
}


_PRIMARY_SCOPE_DEVICE_FIELD_BY_MODEL = {
    "netbox_routing.bgppeer": "device",
    "netbox_routing.bgpaddressfamily": "device",
    "netbox_routing.bgppeeraddressfamily": "device",
    "netbox_routing.ospfinstance": "device",
    "netbox_routing.ospfarea": "device",
    "netbox_routing.ospfinterface": "device",
    "netbox_peering_manager.peeringsession": "device",
    "netbox_dlm.devicesoftware": "name",
    "netbox_dlm.vulnerability": "name",
}


def _row_device_names(model_string: str, row: dict[str, Any]) -> set[str]:
    names: set[str] = set()
    if model_string == "dcim.device":
        device_name = str(row.get("name") or "").strip()
        if device_name:
            names.add(device_name)
        return names
    primary_field = _PRIMARY_SCOPE_DEVICE_FIELD_BY_MODEL.get(model_string)
    if primary_field:
        return _extract_device_names(row.get(primary_field))
    for key, value in row.items():
        key_lower = str(key).lower()
        if key_lower in _DEVICE_FIELD_NAMES:
            names.update(_extract_device_names(value))
        elif key_lower.endswith("_device"):
            names.update(_extract_device_names(value))
    return names
