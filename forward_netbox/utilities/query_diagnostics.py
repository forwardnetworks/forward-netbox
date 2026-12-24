from bisect import bisect_right
from dataclasses import replace
from ipaddress import ip_interface
from ipaddress import ip_network

from rq.timeouts import JobTimeoutException

from ..ports.forward_api import run_nqe_query
from .query_registry import aci_source_readiness_query
from .query_registry import ACI_SOURCE_READINESS_QUERY_NAME
from .query_registry import ipaddress_unassignable_diagnostic_query
from .query_registry import IPADDRESS_UNASSIGNABLE_DIAGNOSTIC_QUERY_NAME
from .query_registry import routing_import_diagnostic_query
from .query_registry import ROUTING_IMPORT_DIAGNOSTIC_QUERY_NAME

IPADDRESS_DIAGNOSTIC_DETAIL_LIMIT = 20
IPADDRESS_DIAGNOSTIC_LABELS = {
    "ipv4-subnet-network-id": "IPv4 subnet network IDs",
    "ipv4-broadcast-address": "IPv4 broadcast addresses",
    "ipv6-subnet-network-id": "IPv6 subnet network IDs",
}
IPADDRESS_PARENT_PREFIX_DETAIL_LIMIT = 20
ROUTING_DIAGNOSTIC_DETAIL_LIMIT = 20
ROUTING_DIAGNOSTIC_LABELS = {
    "bgp-neighbor-without-local-as": "BGP neighbors without local AS",
    "bgp-unsupported-address-family": "BGP unsupported address families",
    "ospf-neighbor-without-remote-peer": "OSPF neighbors without inferred remote peers",
    "ospf-neighbor-without-reverse-peer": "OSPF neighbors without reverse peer inference",
}
ROUTING_DIAGNOSTIC_MODELS = {
    "netbox_routing.bgppeer",
    "netbox_routing.bgpaddressfamily",
    "netbox_routing.bgppeeraddressfamily",
    "netbox_routing.ospfinstance",
    "netbox_routing.ospfarea",
    "netbox_routing.ospfinterface",
    "netbox_routing.prefixlistentry",
    "netbox_routing.communitylistentry",
    "netbox_routing.routemapentry",
    "netbox_routing.staticroute",
    "netbox_peering_manager.peeringsession",
}


def append_ipaddress_diagnostics(fetcher, context):
    ipaddress_has_rows = any(
        result.model_string == "ipam.ipaddress" and int(result.row_count or 0) > 0
        for result in fetcher.model_results
    )
    if not ipaddress_has_rows:
        return
    diagnostic = run_ipaddress_unassignable_diagnostic(fetcher, context)
    if not diagnostic:
        return
    fetcher.model_results = [
        (
            replace(result, diagnostics=[*result.diagnostics, diagnostic])
            if result.model_string == "ipam.ipaddress"
            else result
        )
        for result in fetcher.model_results
    ]


def append_ipaddress_parent_prefix_diagnostics(fetcher, workloads):
    enabled_models = set(fetcher.sync.get_model_strings())
    if not {"ipam.ipaddress", "ipam.prefix"}.issubset(enabled_models):
        return

    ip_workloads = []
    prefix_workloads = []
    for workload in workloads:
        if workload.model_string == "ipam.ipaddress":
            ip_workloads.append(workload)
        elif workload.model_string == "ipam.prefix":
            prefix_workloads.append(workload)
    if not ip_workloads or not prefix_workloads:
        return
    if any(
        workload.sync_mode != "full" for workload in [*ip_workloads, *prefix_workloads]
    ):
        return

    ip_rows = [row for workload in ip_workloads for row in workload.upsert_rows]
    prefix_rows = [row for workload in prefix_workloads for row in workload.upsert_rows]

    diagnostic = summarize_ipaddress_parent_prefix_rows(
        ip_rows,
        prefix_rows,
    )
    if diagnostic["total"] <= 0:
        return

    examples = "; ".join(
        f"{ex['address']} on {ex['device']}/{ex['interface']}"
        for ex in diagnostic["examples"][:3]
    )
    more = diagnostic["total"] - min(3, len(diagnostic["examples"]))
    suffix = f" (+{more} more)" if more > 0 else ""
    fetcher.logger.log_warning(
        f"Forward IP Addresses: {diagnostic['total']} address(es) have no imported "
        "covering prefix in NetBox — this is normal for /32 and /128 host addresses "
        "(loopbacks, anycast, some VIPs) that have no broader connected subnet to "
        "derive a prefix from; the addresses are still imported and assigned. "
        f"Examples: {examples}{suffix}.",
        obj=fetcher.sync,
    )

    fetcher.model_results = [
        (
            replace(result, diagnostics=[*result.diagnostics, diagnostic])
            if result.model_string == "ipam.ipaddress"
            else result
        )
        for result in fetcher.model_results
    ]


def summarize_ipaddress_parent_prefix_rows(
    ip_rows: list[dict],
    prefix_rows: list[dict],
) -> dict:
    prefix_intervals: dict[tuple[str, int], list[tuple[int, int]]] = {}
    for row in prefix_rows:
        try:
            prefix = ip_network(str(row.get("prefix") or ""), strict=False)
        except ValueError:
            continue
        key = (str(row.get("vrf") or ""), prefix.version)
        prefix_intervals.setdefault(key, []).append(
            (int(prefix.network_address), int(prefix.broadcast_address))
        )
    merged_intervals = {
        key: _merge_ip_intervals(intervals)
        for key, intervals in prefix_intervals.items()
    }
    interval_starts = {
        key: [start for start, _end in intervals]
        for key, intervals in merged_intervals.items()
    }

    counts = {"ipv4": 0, "ipv6": 0}
    examples: list[dict[str, str]] = []
    for row in ip_rows:
        try:
            address = ip_interface(str(row.get("address") or ""))
        except ValueError:
            continue
        key = (str(row.get("vrf") or ""), address.version)
        intervals = merged_intervals.get(key, [])
        starts = interval_starts.get(key, [])
        if _ip_is_in_intervals(int(address.ip), starts, intervals):
            continue
        version = "ipv4" if address.version == 4 else "ipv6"
        counts[version] += 1
        if len(examples) >= IPADDRESS_PARENT_PREFIX_DETAIL_LIMIT:
            continue
        examples.append(
            {
                "device": str(row.get("device") or ""),
                "interface": str(row.get("interface") or ""),
                "vrf": str(row.get("vrf") or "global"),
                "address": str(row.get("address") or ""),
            }
        )

    total = sum(counts.values())
    return {
        "name": "ipaddress_missing_parent_prefix",
        "query_name": "Forward IP Address Parent Prefix Diagnostics",
        "total": total,
        "counts": {key: value for key, value in counts.items() if value},
        "examples": examples,
        "suppressed_examples": max(total - len(examples), 0),
    }


def _merge_ip_intervals(intervals: list[tuple[int, int]]) -> list[tuple[int, int]]:
    merged = []
    for start, end in sorted(intervals):
        if not merged or start > merged[-1][1] + 1:
            merged.append((start, end))
            continue
        merged[-1] = (merged[-1][0], max(merged[-1][1], end))
    return merged


def _ip_is_in_intervals(
    value: int,
    starts: list[int],
    intervals: list[tuple[int, int]],
) -> bool:
    if not intervals:
        return False
    index = bisect_right(starts, value) - 1
    return index >= 0 and value <= intervals[index][1]


def _diagnostic_parameters(context):
    """The context's query parameters, less the site rules.

    The diagnostics are raw NQE that declares no parameters, and Forward rejects one
    a query does not declare. The rules ride in the context for the maps that name
    a site; they mean nothing to a diagnostic.
    """
    return {
        key: value
        for key, value in (context.query_parameters or {}).items()
        if key != "site_rules"
    }


def run_ipaddress_unassignable_diagnostic(fetcher, context):
    try:
        rows = run_nqe_query(
            fetcher.client,
            query=ipaddress_unassignable_diagnostic_query(),
            network_id=context.network_id,
            snapshot_id=context.snapshot_id,
            parameters=_diagnostic_parameters(context),
            fetch_all=True,
        )
    except JobTimeoutException:
        raise
    except Exception as exc:
        fetcher.logger.log_warning(
            "Unable to run Forward IP address assignment diagnostics; "
            f"filtered address counts will not be reported: {exc}",
            obj=fetcher.sync,
        )
        return None

    diagnostic = summarize_unassignable_ipaddress_rows(rows)
    if diagnostic["total"] <= 0:
        return None

    count_summary = ", ".join(
        f"{IPADDRESS_DIAGNOSTIC_LABELS.get(reason, reason)}={count}"
        for reason, count in sorted(diagnostic["counts"].items())
    )
    examples = "; ".join(
        f"{ex['address']} on {ex['device']}/{ex['interface']} ({ex['reason']})"
        for ex in diagnostic["examples"][:3]
    )
    more = diagnostic["total"] - min(3, len(diagnostic["examples"]))
    suffix = f" (+{more} more)" if more > 0 else ""
    fetcher.logger.log_warning(
        f"Forward IP Addresses: filtered {diagnostic['total']} interface "
        f"address(es) NetBox cannot assign ({count_summary}) — subnet, broadcast, "
        "and 0.0.0.0 addresses, which are not host IPs (expected). "
        f"Examples: {examples}{suffix}.",
        obj=fetcher.sync,
    )
    return diagnostic


def summarize_unassignable_ipaddress_rows(rows: list[dict]) -> dict:
    counts: dict[str, int] = {}
    examples: list[dict[str, str]] = []
    for row in rows:
        reason = str(row.get("reason") or "unknown")
        counts[reason] = counts.get(reason, 0) + 1
        if len(examples) >= IPADDRESS_DIAGNOSTIC_DETAIL_LIMIT:
            continue
        examples.append(
            {
                "reason": IPADDRESS_DIAGNOSTIC_LABELS.get(reason, reason),
                "device": str(row.get("device") or ""),
                "interface": str(row.get("interface") or ""),
                "address": str(row.get("address") or ""),
            }
        )
    return {
        "name": "unassignable_interface_addresses",
        "query_name": IPADDRESS_UNASSIGNABLE_DIAGNOSTIC_QUERY_NAME,
        "total": sum(counts.values()),
        "counts": counts,
        "examples": examples,
    }


def append_routing_diagnostics(fetcher, context):
    target_models = {
        result.model_string
        for result in fetcher.model_results
        if result.model_string in ROUTING_DIAGNOSTIC_MODELS
        and int(result.row_count or 0) > 0
    }
    if not target_models:
        return
    diagnostic = run_routing_import_diagnostic(fetcher, context)
    if not diagnostic:
        return
    fetcher.model_results = [
        (
            replace(result, diagnostics=[*result.diagnostics, diagnostic])
            if result.model_string in target_models
            else result
        )
        for result in fetcher.model_results
    ]


def run_routing_import_diagnostic(fetcher, context):
    try:
        rows = run_nqe_query(
            fetcher.client,
            query=routing_import_diagnostic_query(),
            network_id=context.network_id,
            snapshot_id=context.snapshot_id,
            parameters=_diagnostic_parameters(context),
            fetch_all=True,
        )
    except JobTimeoutException:
        raise
    except Exception as exc:
        fetcher.logger.log_warning(
            "Unable to run Forward routing import diagnostics; skipped routing "
            f"row counts will not be reported: {exc}",
            obj=fetcher.sync,
        )
        return None

    diagnostic = summarize_routing_import_diagnostic_rows(rows)
    if diagnostic["total"] <= 0:
        return None

    count_summary = ", ".join(
        f"{ROUTING_DIAGNOSTIC_LABELS.get(reason, reason)}={count}"
        for reason, count in sorted(diagnostic["counts"].items())
    )
    fetcher.logger.log_warning(
        "Forward routing diagnostics found "
        f"{diagnostic['total']} rows that the routing maps cannot import safely: "
        f"{count_summary}.",
        obj=fetcher.sync,
    )
    for example in diagnostic["examples"]:
        fetcher.logger.log_warning(
            "Routing diagnostic "
            f"`{example['reason']}` for `{example['device']}` "
            f"`{example['interface']}` ({example['detail']}).",
            obj=fetcher.sync,
        )
    suppressed = diagnostic.get("suppressed_examples", 0)
    if suppressed > 0:
        fetcher.logger.log_warning(
            "Suppressed "
            f"{suppressed} additional routing diagnostic examples after the "
            f"first {ROUTING_DIAGNOSTIC_DETAIL_LIMIT}.",
            obj=fetcher.sync,
        )
    return diagnostic


def summarize_routing_import_diagnostic_rows(rows: list[dict]) -> dict:
    counts: dict[str, int] = {}
    examples: list[dict[str, str]] = []
    for row in rows:
        reason = str(row.get("reason") or "unknown")
        count = diagnostic_row_count(row)
        counts[reason] = counts.get(reason, 0) + count
        if len(examples) >= ROUTING_DIAGNOSTIC_DETAIL_LIMIT:
            continue
        examples.append(
            {
                "reason": ROUTING_DIAGNOSTIC_LABELS.get(reason, reason),
                "model_target": str(row.get("model_target") or ""),
                "protocol": str(row.get("protocol") or ""),
                "device": str(row.get("device") or ""),
                "interface": str(row.get("interface") or ""),
                "detail": str(row.get("detail") or ""),
            }
        )
    return {
        "name": "routing_import_skipped_rows",
        "query_name": ROUTING_IMPORT_DIAGNOSTIC_QUERY_NAME,
        "total": sum(counts.values()),
        "counts": counts,
        "examples": examples,
        "suppressed_examples": max(len(rows) - len(examples), 0),
    }


def diagnostic_row_count(row: dict) -> int:
    try:
        count = int(row.get("count") or 1)
    except (TypeError, ValueError):
        return 1
    return max(count, 1)


# Which source command each bundled ACI map reads, and the sibling map that
# reads the same thing from the other side of the fabric. Every ACI map is a
# regex over raw command text, so a map that returns nothing is either a
# fabric with nothing to return, a snapshot whose collection lacks the command,
# or output the regex no longer matches - three different remedies, which is
# why zero rows must not be left to read as "no ACI hardware".
ACI_SOURCE_LABELS = {
    "fabric_nodes": "CISCO_ACI_FABRIC_NODES",
    "zoning_filter": "CISCO_ACI_ZONING_FILTER",
    "apic_detail": "CISCO_APIC_SWITCH / CISCO_APIC_CONTROLLER_DETAIL",
    "moquery_fvctx": "`moquery -c fvCtx`",
    "moquery_fvbd": "`moquery -c fvBD`",
    "moquery_l3extinstp": "`moquery -c l3extInstP`",
    "moquery_eqptch": "`moquery -c eqptCh -a all`",
    "moquery_vzfilter": "`moquery -c vzFilter`",
    "moquery_fvrsctx": "`moquery -c fvRsCtx` (the bridge domain to VRF binding, alongside `moquery -c fvBD`)",
    "moquery_l3extrsectx": "`moquery -c l3extRsEctx` (the L3Out to VRF binding)",
    "moquery_fvaepg": "`moquery -c fvAEPg`",
    "moquery_vzbrcp": "`moquery -c vzBrCP`",
    "moquery_vzsubj": "`moquery -c vzSubj`",
    "moquery_vzentry": "`moquery -c vzEntry`",
    "moquery_vzrssubjfiltatt": "`moquery -c vzRsSubjFiltAtt` (the subject to filter attachment)",
    "moquery_fvrspathatt": "`moquery -c fvRsPathAtt` (the EPG static port binding)",
}
ACI_MAP_SOURCES = {
    "Forward ACI Fabrics": ("apic_detail", ""),
    "Forward ACI Pods": ("fabric_nodes", "Forward ACI APIC Pods"),
    "Forward ACI APIC Pods": ("apic_detail", "Forward ACI Pods"),
    "Forward ACI Nodes": ("fabric_nodes", "Forward ACI APIC Nodes"),
    "Forward ACI APIC Nodes": ("apic_detail", "Forward ACI Nodes"),
    "Forward ACI Filters": ("zoning_filter", "Forward ACI APIC Filters"),
    "Forward ACI APIC Filters": ("moquery_vzfilter", "Forward ACI Filters"),
    "Forward ACI Tenants": ("moquery_fvctx", ""),
    "Forward ACI VRFs": ("moquery_fvctx", ""),
    "Forward ACI Bridge Domains": ("moquery_fvrsctx", ""),
    "Forward ACI L3Outs": ("moquery_l3extrsectx", ""),
    "Forward ACI Application Profiles": ("moquery_fvaepg", ""),
    "Forward ACI Endpoint Groups": ("moquery_fvaepg", ""),
    "Forward ACI Contracts": ("moquery_vzbrcp", ""),
    "Forward ACI Contract Subjects": ("moquery_vzsubj", ""),
    "Forward ACI Filter Entries": ("moquery_vzentry", ""),
    "Forward ACI Subject Filters": ("moquery_vzrssubjfiltatt", ""),
    "Forward ACI Static Port Bindings": ("moquery_fvrspathatt", ""),
    "Forward ACI APIC CIMC Inventory": ("moquery_eqptch", ""),
    "Forward DLM APIC CIMC Inventory Item Software": ("moquery_eqptch", ""),
}


def append_aci_source_diagnostics(fetcher, context):
    """Explain every enabled ACI map that returned nothing.

    One bounded readiness query, run only when there is something to explain:
    an ACI map that fetched cleanly and produced zero rows. Each such map gets
    a warning that says which of the three causes applies, and a diagnostic on
    its result so the support bundle carries the same answer.
    """
    empty = [
        result
        for result in fetcher.model_results
        if result.query_name in ACI_MAP_SOURCES
        and int(result.row_count or 0) == 0
        and int(result.failure_count or 0) == 0
    ]
    if not empty:
        return
    presence = run_aci_source_readiness(fetcher, context)
    if presence is None:
        return
    diagnostics_by_query = {}
    for result in empty:
        source, sibling = ACI_MAP_SOURCES[result.query_name]
        devices, with_output = presence.get(source, (0, 0))
        sibling_note = ""
        if sibling:
            sibling_source = ACI_MAP_SOURCES[sibling][0]
            sibling_devices = presence.get(sibling_source, (0, 0))[1]
            if sibling_devices:
                sibling_note = (
                    f" `{sibling}` reads {ACI_SOURCE_LABELS[sibling_source]}, "
                    f"present on {sibling_devices} device(s)."
                )
        if with_output:
            cause = "source_present_nothing_parsed"
            message = (
                f"`{result.query_name}` returned no rows although "
                f"{ACI_SOURCE_LABELS[source]} is collected with output on "
                f"{with_output} completed device(s): the output does not match "
                "what the map parses. Compare the command output on one of those "
                "devices with the map's regex."
            )
        elif devices:
            cause = "source_present_empty_output"
            message = (
                f"`{result.query_name}` returned no rows: "
                f"{ACI_SOURCE_LABELS[source]} is collected on {devices} completed "
                "device(s) but its output is empty in this snapshot."
            )
        else:
            cause = "source_not_collected"
            message = (
                f"`{result.query_name}` returned no rows because no completed "
                f"device in this snapshot carries {ACI_SOURCE_LABELS[source]}."
                f"{sibling_note} Zero rows here means the source is missing, not "
                "that the fabric is empty."
            )
        fetcher.logger.log_warning(message, obj=fetcher.sync)
        diagnostics_by_query[result.query_name] = {
            "name": "aci_source_readiness",
            "query_name": ACI_SOURCE_READINESS_QUERY_NAME,
            "source": source,
            "cause": cause,
            "devices_with_source": devices,
            "devices_with_output": with_output,
            "sibling": sibling,
        }
    fetcher.model_results = [
        (
            replace(
                result,
                diagnostics=[
                    *result.diagnostics,
                    diagnostics_by_query[result.query_name],
                ],
            )
            if result.query_name in diagnostics_by_query
            else result
        )
        for result in fetcher.model_results
    ]


def run_aci_source_readiness(fetcher, context):
    try:
        rows = run_nqe_query(
            fetcher.client,
            query=aci_source_readiness_query(),
            network_id=context.network_id,
            snapshot_id=context.snapshot_id,
            parameters=_diagnostic_parameters(context),
            fetch_all=True,
        )
    except JobTimeoutException:
        raise
    except Exception as exc:
        fetcher.logger.log_warning(
            "Unable to run Forward ACI source readiness diagnostics; empty ACI "
            f"maps will not be explained: {exc}",
            obj=fetcher.sync,
        )
        return None
    return summarize_aci_source_readiness_rows(rows)


def summarize_aci_source_readiness_rows(rows):
    """`{source: (devices carrying it, devices with non-empty output)}`."""
    devices = {}
    with_output = {}
    for row in rows:
        source = str(row.get("source") or "")
        device = str(row.get("device") or "")
        if not source or not device:
            continue
        devices.setdefault(source, set()).add(device)
        if row.get("has_output"):
            with_output.setdefault(source, set()).add(device)
    return {
        source: (len(names), len(with_output.get(source, ())))
        for source, names in devices.items()
    }
