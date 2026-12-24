# The identity a durable workload-state row is keyed by. The durable workload state and the
# refused-delete record both read it; it moved here from `workload_state.py` so the sync
# reporting does not import the workload state.
import json

from ..exceptions import ForwardQueryError
from .sync_contracts import canonical_cable_endpoint_identity
from .sync_contracts import row_coalesce_field_is_complete


def _canonical_json(value) -> str:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        default=str,
    )


def canonical_row_identity(model_string, row, coalesce_fields) -> str:
    if model_string == "dcim.cable":
        endpoints = canonical_cable_endpoint_identity(row)
        if endpoints is not None:
            return _canonical_json({"cable_endpoints": endpoints})
    if model_string == "ipam.fhrpgroup":
        # Durable full-state reconciliation must retain every participant.
        # Group-level coalesce alone would overwrite all but one assignment and
        # can manufacture a later delete for a still-present group member.
        fields = (
            "protocol",
            "group_id",
            "address",
            "vrf",
            "device",
            "interface",
        )
        if all(row.get(field) not in (None, "") for field in fields[:3] + fields[4:]):
            return _canonical_json(
                {"fhrp_participant": {field: row.get(field) for field in fields}}
            )

    for field_set in coalesce_fields:
        if all(
            row_coalesce_field_is_complete(model_string, row, field_name)
            for field_name in field_set
        ):
            return _canonical_json(
                {field_name: row.get(field_name) for field_name in field_set}
            )
    raise ForwardQueryError(
        f"Unable to derive durable workload identity for `{model_string}`."
    )
