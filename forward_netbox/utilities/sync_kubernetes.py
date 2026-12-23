# The opt-in Kubernetes sync: the planning half, pure.
#
# Forward 26.12 has no Kubernetes model in NQE. Its Kubernetes collector names
# every generated device `<cp>_<part>`, where `<cp>` is the control-plane
# source's name: a node is `<cp>_<node>` and a pod `<cp>_<namespace>_<pod>`.
# A node's interface named `<namespace>_<pod>` links to that pod's `node_port`.
#
# This module reads the rows of `forward_kubernetes_nodes.nqe` (run unsharded)
# and the node files Forward collected (read through the device files API by
# `sync_kubernetes_fetch.py`), and plans what the Kubernetes step writes:
#
#   - recognition (§3, §4): a node is a row whose counted pod links all give
#     one control plane; a link counts only when its pod is a returned pod row;
#   - one cluster per recognised control plane, named `<cp>` (§7);
#   - enrichment (§8): the node role from its labels, a VRF `k8s-<cp>`, each
#     node's pod block as a prefix, each service's cluster and load-balancer IPs
#     as addresses (an address equal to a node's own is counted, not created);
#   - the removal plan (§11): only prefixes and addresses this sync owns, only
#     from a measured cluster, behind the shared brakes.
#
# Nothing is invented (§12): no service range, no cluster name but `<cp>`, no
# pod objects. The node files are Forward's generated internal tables, not a
# documented schema: anything unreadable is counted and left unmeasured.
#
# Pure: no Django, no imports from the package, so the planning tests load this
# file by path. NetBox is read and written by `sync_kubernetes_fetch.py` and
# `sync_kubernetes_apply.py`.
import ipaddress
import json

SYNC_KUBERNETES_PARAMETER = "sync_kubernetes"
KUBERNETES_NODES_QUERY = "forward_kubernetes_nodes.nqe"

KUBERNETES_TAG_SLUG = "forward-kubernetes"
KUBERNETES_OWNER_TAG_PREFIX = "forward-kubernetes-sync-"
KUBERNETES_CLUSTER_TYPE = {"name": "Kubernetes", "slug": "kubernetes"}
CONTROL_PLANE_ROLE = "Kubernetes control plane"
WORKER_ROLE = "Kubernetes worker"
CONTROL_PLANE_LABELS = (
    "node-role.kubernetes.io/control-plane",
    "node-role.kubernetes.io/master",
)

CONFIG_FILE = "k8s_cni_config.gen"
OVERLAY_FILE = "k8s_cni_node_overlay.gen"
SERVICES_FILE = "k8s_cni_services_table.gen"
NODE_FILES = (CONFIG_FILE, OVERLAY_FILE, SERVICES_FILE)

PREFIX_MODEL = "ipam.prefix"
ADDRESS_MODEL = "ipam.ipaddress"
# The only models the Kubernetes step ever removes (§11). A cluster, a VRF, the
# cluster type and a node's cluster are never removed by a run.
KUBERNETES_REMOVAL_MODELS = frozenset({PREFIX_MODEL, ADDRESS_MODEL})

# The shared removal brakes (`sync_vmware.bounded_removals`,
# `full_removal_reconciliation`), restated because this module imports nothing:
# an empty result removes nothing, and at least 20 removals that are more than
# 30% of what the sync owns are refused whole.
_MIN_REMOVAL_ROWS = 20
_MAX_REMOVAL_PERCENT = 30

UNMEASURED_ROLE = "role"
UNMEASURED_POD_BLOCKS = "pod_blocks"
UNMEASURED_SERVICES = "services"


def sync_kubernetes_enabled(parameters) -> bool:
    """Whether the source's opt-in `sync_kubernetes` switch is on (default off)."""
    return (parameters or {}).get(SYNC_KUBERNETES_PARAMETER) is True


def requested_queries(parameters):
    """The Kubernetes queries a run requests: none with the switch off."""
    if not sync_kubernetes_enabled(parameters):
        return []
    return [KUBERNETES_NODES_QUERY]


def kubernetes_owner_tag_slug(sync_id) -> str:
    """The tag naming which sync's Kubernetes step made an object."""
    return f"{KUBERNETES_OWNER_TAG_PREFIX}{int(sync_id)}"


def vrf_name(cp) -> str:
    return f"k8s-{cp}"


def _control_plane(node, interface, linked_device):
    """`<cp>` from a pod link, or None when the names do not have that shape."""
    node = str(node or "")
    interface = str(interface or "")
    linked_device = str(linked_device or "")
    suffix = f"_{interface}"
    if not interface or not linked_device.endswith(suffix):
        return None
    cp = linked_device[: -len(suffix)]
    if not cp or not node.startswith(f"{cp}_"):
        return None
    return cp


def recognise_nodes(rows):
    """``{"nodes": {name: cp}, "unmatched": [names], "uncollected": [names]}``.

    A link counts only when its linked device is one of the returned pod rows
    (§3). A row whose counted links all give one control plane is a node of it;
    a row whose links give two or more is unmatched. A row with no counted
    link is not a node this run. ``uncollected`` lists the recognised nodes
    Forward did not collect completely in this snapshot.
    """
    rows = list(rows or ())
    pods = {
        str(row.get("name"))
        for row in rows
        if row.get("kind") == "pod" and row.get("name")
    }
    planes = {}
    collected = {}
    for row in rows:
        if row.get("kind") != "link":
            continue
        name = str(row.get("name") or "")
        linked = str(row.get("linkedDevice") or "")
        if not name or linked not in pods:
            continue
        if str(row.get("linkedInterface") or "node_port") != "node_port":
            continue
        cp = _control_plane(name, row.get("interface"), linked)
        if cp is None:
            continue
        planes.setdefault(name, set()).add(cp)
        collected[name] = (
            collected.get(name, True) and row.get("collected") is not False
        )
    nodes = {}
    unmatched = []
    for name in sorted(planes):
        if len(planes[name]) == 1:
            nodes[name] = next(iter(planes[name]))
        else:
            unmatched.append(name)
    return {
        "nodes": nodes,
        "unmatched": unmatched,
        "uncollected": sorted(name for name in nodes if not collected.get(name)),
    }


def _json(text):
    if text is None:
        return None
    try:
        value = json.loads(text)
    except (TypeError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def node_role(config_text):
    """The node's device role from its Node object's labels, or None.

    None when the file was not read or does not parse: no role is guessed.
    """
    node = _json(config_text)
    if node is None:
        return None
    labels = (node.get("metadata") or {}).get("labels")
    if not isinstance(labels, dict):
        return None
    if any(label in labels for label in CONTROL_PLANE_LABELS):
        return CONTROL_PLANE_ROLE
    return WORKER_ROLE


def _network(value):
    try:
        return str(ipaddress.ip_network(str(value).strip(), strict=False))
    except ValueError:
        return None


def _host(value):
    try:
        return str(ipaddress.ip_interface(str(value).strip()).ip)
    except ValueError:
        return None


def _address(host):
    parsed = ipaddress.ip_address(host)
    return f"{host}/{32 if parsed.version == 4 else 128}"


def _node_addresses(config):
    """The node's own addresses from its Node object (status.addresses)."""
    found = set()
    for entry in ((config or {}).get("status") or {}).get("addresses") or ():
        if isinstance(entry, dict) and entry.get("type") in (
            "InternalIP",
            "ExternalIP",
        ):
            host = _host(entry.get("address"))
            if host:
                found.add(host)
    return found


def _pod_cidrs(config):
    spec = (config or {}).get("spec") or {}
    values = spec.get("podCIDRs") or ([spec["podCIDR"]] if spec.get("podCIDR") else [])
    return [network for network in map(_network, values) if network]


def _table_rows(text):
    """``[{header: [values]}]`` from one of Forward's generated tables, or None."""
    table = _json(text)
    if table is None:
        return None
    headers = table.get("headers")
    data = table.get("data")
    if not isinstance(headers, list) or not isinstance(data, list):
        return None
    rows = []
    for entry in data:
        cells = entry.get("cells") if isinstance(entry, dict) else None
        if not isinstance(cells, list):
            return None
        row = {}
        for header, cell in zip(headers, cells):
            elements = cell.get("elements") if isinstance(cell, dict) else None
            row[header] = [
                str(element.get("value"))
                for element in elements or ()
                if isinstance(element, dict) and element.get("value") not in (None, "")
            ]
        rows.append(row)
    return rows


def _first(row, header):
    values = row.get(header) or []
    return values[0] if values else ""


def _empty_plan():
    return {
        "clusters": [],
        "nodes": {},
        "vrfs": [],
        "prefixes": [],
        "addresses": [],
        "counts": {
            "unmatched": 0,
            "load_balancer_on_node_address": 0,
            "file_failures": 0,
            "uncollected_nodes": 0,
        },
        "unmeasured": [],
        "measured": {},
    }


def plan_kubernetes(*, enabled, node_rows, files):
    """What the Kubernetes step writes, from the nodes query and the node files.

    ``files`` is ``{device: {file name: text, or None when the read failed}}``.
    A file that is missing, None or does not parse is counted in
    ``counts["file_failures"]`` and makes its enrichment unmeasured. ``measured``
    says, per control plane, whether its prefixes and its addresses were read
    completely enough for the removal plan to trust their absence.
    """
    plan = _empty_plan()
    if not enabled:
        return plan
    files = files or {}
    recognised = recognise_nodes(node_rows)
    plan["counts"]["unmatched"] = len(recognised["unmatched"])
    plan["counts"]["uncollected_nodes"] = len(recognised["uncollected"])
    uncollected = set(recognised["uncollected"])
    unmeasured = set()
    by_cluster = {}
    for name, cp in recognised["nodes"].items():
        by_cluster.setdefault(cp, []).append(name)

    for cp in sorted(by_cluster):
        names = sorted(by_cluster[cp])
        vrf = vrf_name(cp)
        plan["clusters"].append(cp)
        plan["vrfs"].append(vrf)
        node_hosts = set()
        blocks = []
        services = {}
        blocks_measured = True
        services_measured = True
        for name in names:
            node_files = files.get(name) or {}
            config = _json(node_files.get(CONFIG_FILE))
            if config is None:
                plan["counts"]["file_failures"] += 1
                unmeasured.add(UNMEASURED_ROLE)
            plan["nodes"][name] = {
                "cluster": cp,
                "role": node_role(node_files.get(CONFIG_FILE)),
            }
            node_hosts |= _node_addresses(config)
            overlay = _table_rows(node_files.get(OVERLAY_FILE))
            if overlay is None:
                plan["counts"]["file_failures"] += 1
                # The overlay table is the pod blocks' source; without it the
                # Node's own spec.podCIDRs stand in, and their removals are held.
                blocks_measured = False
                fallback = _pod_cidrs(config)
                if not fallback:
                    unmeasured.add(UNMEASURED_POD_BLOCKS)
                blocks.extend(fallback)
            else:
                for row in overlay:
                    host = _host(_first(row, "Node IP"))
                    if host:
                        node_hosts.add(host)
                    blocks.extend(
                        network
                        for network in map(_network, row.get("Pod CIDRs") or ())
                        if network
                    )
            table = _table_rows(node_files.get(SERVICES_FILE))
            if table is None:
                plan["counts"]["file_failures"] += 1
                unmeasured.add(UNMEASURED_SERVICES)
                services_measured = False
                continue
            for row in table:
                namespace = _first(row, "Namespace")
                service_name = _first(row, "Name")
                key = f"{namespace}/{service_name}" if namespace else service_name
                if not key:
                    continue
                entry = services.setdefault(key, {"cluster": set(), "lb": set()})
                entry["cluster"].update(
                    host for host in map(_host, row.get("Cluster IP") or ()) if host
                )
                entry["lb"].update(
                    host
                    for host in map(_host, row.get("Load Balancer IPs") or ())
                    if host
                )
        if names and uncollected & set(names):
            blocks_measured = False
            services_measured = False
        for block in sorted(set(blocks)):
            plan["prefixes"].append({"vrf": vrf, "prefix": block, "cluster": cp})
        seen = set()
        for key in sorted(services):
            entry = services[key]
            for host in sorted(entry["cluster"]):
                if host not in seen:
                    seen.add(host)
                    plan["addresses"].append(
                        {
                            "vrf": vrf,
                            "address": _address(host),
                            "description": key,
                            "cluster": cp,
                        }
                    )
            for host in sorted(entry["lb"]):
                if host in node_hosts:
                    # k3s's klipper-lb lists the nodes' own addresses; the node
                    # address the device sync wrote is that object (§8).
                    plan["counts"]["load_balancer_on_node_address"] += 1
                    continue
                if host not in seen:
                    seen.add(host)
                    plan["addresses"].append(
                        {
                            "vrf": vrf,
                            "address": _address(host),
                            "description": key,
                            "cluster": cp,
                        }
                    )
        plan["measured"][cp] = {
            PREFIX_MODEL: blocks_measured,
            ADDRESS_MODEL: services_measured,
        }
    plan["unmeasured"] = sorted(unmeasured)
    return plan


def _removal_key(model, value):
    if model == PREFIX_MODEL:
        return _network(value)
    return _host(value)


def bounded_removals(missing, *, owned_count, seen_count):
    """`(removals, refusal)` after the shared brakes; refusal None, "empty" or "brake"."""
    missing = list(missing)
    if not missing:
        return [], None
    if not seen_count:
        return [], "empty"
    if owned_count and len(missing) >= _MIN_REMOVAL_ROWS:
        if len(missing) / owned_count * 100 > _MAX_REMOVAL_PERCENT:
            return [], "brake"
    return missing, None


def plan_kubernetes_removals(owned, *, plan):
    """``{"remove": [key], "remove_items": [item], "held": n, "refused": n}``.

    For this sync's own objects. ``remove_items`` are the ``owned`` dicts
    themselves, in ``remove``'s order, so a caller that passes every cluster
    and model at once can map each removal back to its object.

    ``owned`` holds ``{"model", "cluster", "key"}`` for each prefix or address
    carrying both Kubernetes tags of this sync. An object is removed only when
    its cluster was recognised this run with every node collected and every
    file it needs read, and its key is no longer planned. A cluster with no
    recognised node holds everything in it (absence is not evidence), and so
    does an unmeasured model; held objects are left out of the brakes' totals.
    Each (cluster, model) passes the brakes on its own: an empty result removes
    nothing, a large removal is refused whole. What passes is then braked again
    over every measured object the sync owns, so many small clusters each under
    the 20-row minimum cannot together remove most of the estate.
    """
    planned = {}
    for item in plan.get("prefixes") or ():
        planned.setdefault((item.get("cluster"), PREFIX_MODEL), set()).add(
            _network(item["prefix"])
        )
    for item in plan.get("addresses") or ():
        planned.setdefault((item.get("cluster"), ADDRESS_MODEL), set()).add(
            _host(item["address"])
        )
    measured = plan.get("measured") or {}
    held = 0
    groups = {}
    for item in owned or ():
        model = item.get("model")
        if model not in KUBERNETES_REMOVAL_MODELS:
            continue
        cluster = item.get("cluster")
        if not (measured.get(cluster) or {}).get(model):
            held += 1
            continue
        groups.setdefault((cluster, model), []).append(item)
    remove_items = []
    refused = 0
    for group_key in sorted(groups, key=lambda key: (str(key[0]), key[1])):
        items = groups[group_key]
        seen = planned.get(group_key, set())
        missing = [
            item
            for item in items
            if _removal_key(group_key[1], item.get("key")) not in seen
        ]
        kept, refusal = bounded_removals(
            missing, owned_count=len(items), seen_count=len(seen)
        )
        if refusal is not None:
            refused += len(missing)
        remove_items.extend(kept)
    measured_owned = sum(len(items) for items in groups.values())
    if measured_owned and len(remove_items) >= _MIN_REMOVAL_ROWS:
        if len(remove_items) / measured_owned * 100 > _MAX_REMOVAL_PERCENT:
            refused += len(remove_items)
            remove_items = []
    return {
        "remove": [item.get("key") for item in remove_items],
        "remove_items": remove_items,
        "held": held,
        "refused": refused,
    }


def kubernetes_card_messages(summary):
    """The Kubernetes card's sentences for a run's stored summary."""
    summary = summary or {}
    messages = []
    result = str(summary.get("result") or "")
    if result.startswith("failed"):
        messages.append(
            "The Kubernetes step could not read Forward this run "
            f"({result[len('failed: '):] or 'unknown reason'}); nothing "
            "Kubernetes was written or removed."
        )
    if summary.get("published_queries_older"):
        messages.append(
            "This source runs published copies of the bundled queries that are "
            "older than the shipped ones. Until Publish Bundled Queries is run, "
            "the published copies lack the Kubernetes pod flag, so pods may be "
            "written as devices. The Kubernetes nodes query is not affected: "
            "it always runs the shipped copy."
        )
    if summary.get("unmeasured"):
        messages.append(
            "Unmeasured this run: "
            + ", ".join(str(item).replace("_", " ") for item in summary["unmeasured"])
            + ". A node file could not be read; nothing that depends on it was "
            "removed."
        )
    if summary.get("removals_held"):
        messages.append(
            f"{summary['removals_held']} Kubernetes removal(s) held: a cluster was "
            "not fully measured, or a person attached something."
        )
    return messages
