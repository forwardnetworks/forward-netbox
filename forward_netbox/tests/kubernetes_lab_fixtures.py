# Recorded shapes from the Kubernetes lab collection: Forward 26.12, k3s with Calico
# VXLAN, control plane `k8s2`, nodes `k3s-server` and `k3s-agent`. Plain Python, no
# Django: the pure Kubernetes sync tests under scripts/ load this file by path.
#
# The file bodies follow the device files API as read from the lab snapshot:
# `k8s_cni_config.gen` is the Node object (trimmed to the fields the sync reads:
# labels, spec.podCIDRs, status.addresses, nodeInfo); the two tables are
# Forward's generated table JSON, one `elements` entry per value, `[]` for an
# empty cell. Pod names other than `demo/web-6fd9d568fb-dq8nb` are illustrative.
import json
import re

CP = "k8s2"
SERVER = "k8s2_k3s-server"
AGENT = "k8s2_k3s-agent"
SERVER_IP = "198.18.1.181"
AGENT_IP = "198.18.0.201"

POD = "k8s2_demo_web-6fd9d568fb-dq8nb"
POD_IFACE = "demo_web-6fd9d568fb-dq8nb"
POD_IP = "192.168.68.5"
SERVER_PODS = (
    ("k8s2_kube-system_coredns-7f4d8b9c5-x2lqp", "kube-system_coredns-7f4d8b9c5-x2lqp"),
    ("k8s2_kube-system_traefik-5d8c7b6f9-m4k2z", "kube-system_traefik-5d8c7b6f9-m4k2z"),
)

CONFIG = "k8s_cni_config.gen"
OVERLAY = "k8s_cni_node_overlay.gen"
SERVICES = "k8s_cni_services_table.gen"
NEEDED_FILES = (CONFIG, OVERLAY, SERVICES)

CONTROL_PLANE_ROLE = "Kubernetes control plane"
WORKER_ROLE = "Kubernetes worker"
OWNER_TAG = "forward-kubernetes"


def owner_tag_for(sync_id):
    return f"forward-kubernetes-sync-{sync_id}"


def vrf_name(cp=CP):
    return f"k8s-{cp}"


# -- rows of the unsharded Kubernetes nodes query (forward_kubernetes_nodes.nqe)
# Two kinds of row (ADR §3): a pod row, and for a node candidate (vendor
# UNKNOWN, device type OTHER) one row per pod-link interface with the linked
# device's name. `collected` is the device's `snapshotInfo.result == completed`.


def pod_row(name):
    return {"kind": "pod", "name": name}


def link_row(node, interface, linked_device, collected=True):
    return {
        "kind": "link",
        "name": node,
        "interface": interface,
        "linkedDevice": linked_device,
        "linkedInterface": "node_port",
        "collected": collected,
    }


def lab_node_rows(*, agent_collected=True, server_collected=True):
    rows = [pod_row(POD)] + [pod_row(name) for name, _ in SERVER_PODS]
    rows.append(link_row(AGENT, POD_IFACE, POD, collected=agent_collected))
    for name, interface in SERVER_PODS:
        rows.append(link_row(SERVER, interface, name, collected=server_collected))
    return rows


# -- device files


def node_config(
    short_name, internal_ip, *, role_label=None, pod_cidrs=("10.42.0.0/24",)
):
    labels = {
        "beta.kubernetes.io/arch": "amd64",
        "beta.kubernetes.io/instance-type": "k3s",
        "beta.kubernetes.io/os": "linux",
        "kubernetes.io/arch": "amd64",
        "kubernetes.io/hostname": short_name,
        "kubernetes.io/os": "linux",
        "node.kubernetes.io/instance-type": "k3s",
    }
    if role_label:
        labels[role_label] = "true"
    body = {
        "metadata": {
            "name": short_name,
            "labels": labels,
            "annotations": {
                "k3s.io/internal-ip": internal_ip,
                "projectcalico.org/IPv4Address": f"{internal_ip}/32",
            },
        },
        "spec": {
            "podCIDR": pod_cidrs[0] if pod_cidrs else None,
            "podCIDRs": list(pod_cidrs),
            "providerID": f"k3s://{short_name}",
        },
        "status": {
            "addresses": [
                {"type": "InternalIP", "address": internal_ip},
                {"type": "Hostname", "address": short_name},
            ],
            "nodeInfo": {
                "kernelVersion": "6.8.0-147-generic",
                "osImage": "Ubuntu 24.04.5 LTS",
                "containerRuntimeVersion": "containerd://2.3.7-k3s1",
                "kubeletVersion": "v1.37.2+k3s1",
                "operatingSystem": "linux",
                "architecture": "amd64",
            },
        },
    }
    return json.dumps(body, indent=2)


def _cell(values):
    if isinstance(values, str):
        values = [values] if values != "" else []
    return {"elements": [{"value": value} for value in values]}


def table(device, file_name, table_type, headers, rows):
    return json.dumps(
        {
            "name": f"{device},{file_name}",
            "type": table_type,
            "headers": list(headers),
            "data": [
                {"cells": [_cell(value) for value in row], "metadata": []}
                for row in rows
            ],
            "hiddenHeaders": [],
            "metadataHeaders": [],
        },
        indent=2,
    )


OVERLAY_HEADERS = (
    "Node Name",
    "Node IP",
    "Underlay Interface",
    "Tunnel IP",
    "Pod CIDRs",
    "Pool Name",
    "Tunnel Protocol",
    "Tunnel Scope",
    "NAT Outgoing",
)
LAB_OVERLAY_ROWS = (
    (
        "k3s-agent",
        AGENT_IP,
        "eth0",
        "192.168.68.3",
        ["192.168.68.0/26"],
        "default-ipv4-ippool",
        "VXLAN",
        "ALWAYS",
        "true",
    ),
    (
        "k3s-server",
        SERVER_IP,
        "eth0",
        "192.168.161.140",
        ["192.168.161.128/26"],
        "default-ipv4-ippool",
        "VXLAN",
        "ALWAYS",
        "true",
    ),
)


def overlay_table(device, rows=LAB_OVERLAY_ROWS):
    return table(device, OVERLAY, "K8S_CNI_NODE_OVERLAY", OVERLAY_HEADERS, rows)


SERVICE_HEADERS = (
    "Id",
    "Name",
    "Namespace",
    "Type",
    "Cluster IP",
    "Load Balancer IPs",
    "External Traffic Policy",
    "Internal Traffic Policy",
    "Ports",
    "Selector",
)


def service(namespace, name, cluster_ip, *, kind="ClusterIP", lb_ips=(), ports=""):
    return (
        f"{namespace}/{name}",
        name,
        namespace,
        kind,
        cluster_ip,
        list(lb_ips),
        "Cluster" if lb_ips else [],
        "Cluster",
        ports,
        "",
    )


LAB_SERVICES = (
    service("default", "kubernetes", "10.43.0.1", ports="https:443->6443/TCP"),
    service("demo", "web", "10.43.72.135", ports="80/TCP"),
    service("kube-system", "kube-dns", "10.43.0.10", ports="dns:53/UDP"),
    service("kube-system", "metrics-server", "10.43.249.97", ports="https:443/TCP"),
    service(
        "kube-system",
        "traefik",
        "10.43.122.129",
        kind="LoadBalancer",
        lb_ips=(AGENT_IP, SERVER_IP),
        ports="web:80/TCP",
    ),
)
LAB_SERVICE_ADDRESSES = {
    "10.43.0.1": "default/kubernetes",
    "10.43.72.135": "demo/web",
    "10.43.0.10": "kube-system/kube-dns",
    "10.43.249.97": "kube-system/metrics-server",
    "10.43.122.129": "kube-system/traefik",
}


def services_table(device, services=LAB_SERVICES):
    return table(device, SERVICES, "K8S_CNI_SERVICE", SERVICE_HEADERS, services)


def lab_files(*, services=LAB_SERVICES):
    """`{device: {file name: text}}` for both lab nodes; None = not readable."""
    return {
        SERVER: {
            CONFIG: node_config(
                "k3s-server",
                SERVER_IP,
                role_label="node-role.kubernetes.io/control-plane",
            ),
            OVERLAY: overlay_table(SERVER),
            SERVICES: services_table(SERVER, services),
        },
        AGENT: {
            CONFIG: node_config("k3s-agent", AGENT_IP),
            OVERLAY: overlay_table(AGENT),
            SERVICES: services_table(AGENT, services),
        },
    }


def slugify(value):
    return re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")


# -- rows of the shipped device-keyed queries, as their selects return them,
# with the new `kubernetes_pod` column (ADR §1).


def device_row(name, *, kubernetes_pod=False, model="Ubuntu 24.04.5 LTS", **extra):
    row = {
        "name": name,
        "manufacturer": "Unknown",
        "manufacturer_slug": "unknown",
        "device_type": model,
        "device_type_slug": slugify(model),
        "site": "k8s-lab",
        "site_slug": "k8s-lab",
        "role": "OTHER",
        "role_slug": "other",
        "role_color": "9e9e9e",
        "platform": "unknown",
        "platform_slug": "unknown",
        "platform_manufacturer_authoritative": False,
        "status": "active",
        "kubernetes_pod": kubernetes_pod,
    }
    row.update(extra)
    return row


def pod_device_row(name=POD, model="docker.io/library/nginx:alpine"):
    return device_row(name, kubernetes_pod=True, model=model)


def interface_row(device, name, *, kubernetes_pod=False, **extra):
    row = {
        "device": device,
        "name": name,
        "type": "other",
        "lag": None,
        "mode": None,
        "untagged_vlan": None,
        "enabled": True,
        "mtu": 1500,
        "description": None,
        "speed": None,
        "parent": None,
        "kubernetes_pod": kubernetes_pod,
    }
    row.update(extra)
    return row


def mac_row(device, interface, mac, *, kubernetes_pod=False):
    return {
        "device": device,
        "interface": interface,
        "mac": mac,
        "mac_address": mac,
        "kubernetes_pod": kubernetes_pod,
    }


def ip_row(device, interface, address, *, kubernetes_pod=False, vrf=None):
    return {
        "device": device,
        "virtual_rank": 0,
        "interface": interface,
        "vrf": vrf,
        "address": address,
        "status": "active",
        "kubernetes_pod": kubernetes_pod,
    }


def cable_row(device, interface, remote_device, remote_interface, *, kubernetes_pod):
    return {
        "device": device,
        "interface": interface,
        "remote_device": remote_device,
        "remote_interface": remote_interface,
        "status": "connected",
        "kubernetes_pod": kubernetes_pod,
    }


# -- which shipped queries carry the flag (ADR §1 as amended 2026-12-12) -------
# Every shipped query that iterates `network.devices` and emits rows keyed by a
# device carries `kubernetes_pod`. The list is built from the queries folder, so
# a new query is covered unless it is named below with its reason.
# Catalogues: one row per catalogue key, not per device. They are excluded from
# the flag column because they filter instead: each leaves pod devices and
# pod-link interfaces out with a `where` (ADR §1, S61), so a container image
# never becomes a catalogue entry.
CATALOGUE_QUERIES = {
    "forward_locations.nqe": "dcim.site catalogue, keyed by location",
    "forward_device_vendors.nqe": "dcim.manufacturer catalogue, keyed by vendor",
    "forward_device_types.nqe": "dcim.devicerole catalogue, keyed by role",
    "forward_platforms.nqe": "dcim.platform catalogue, keyed by platform",
    "forward_device_models.nqe": "dcim.devicetype catalogue, keyed by model",
    "forward_device_models_with_netbox_aliases.nqe": (
        "dcim.devicetype catalogue, keyed by model"
    ),
    "forward_dlm_software_versions.nqe": "DLM catalogue, keyed by platform and version",
    "forward_dlm_hardware_notices.nqe": "DLM catalogue, keyed by device type",
    "forward_dlm_hardware_notices_with_netbox_aliases.nqe": (
        "DLM catalogue, keyed by device type"
    ),
    "forward_vlans.nqe": "ipam.vlan, keyed by site and VLAN id",
    "forward_vrfs.nqe": "ipam.vrf, keyed by VRF name",
    "forward_prefixes_ipv4.nqe": "ipam.prefix, keyed by VRF and prefix",
    "forward_prefixes_ipv6.nqe": "ipam.prefix, keyed by VRF and prefix",
    "forward_ospf_areas.nqe": "routing catalogue, keyed by area",
}
QUERY_EXCLUSIONS = {
    "netbox_utilities.nqe": "shared function library, emits no rows",
    "forward_kubernetes_nodes.nqe": "the Kubernetes nodes query itself (ADR §3)",
    **CATALOGUE_QUERIES,
    # Not a NetBox row sync.
    "forward_config_backup.nqe": "writes configurations to git, not NetBox rows",
    "forward_device_analysis.nqe": (
        "fills the plugin's ForwardDeviceAnalysis table, not a NetBox row; pod "
        "rows there are analysis noise, not written NetBox objects"
    ),
    "forward_routing_import_diagnostics.nqe": "diagnostics, writes nothing",
    "forward_ip_addresses_unassignable_diagnostics.nqe": "diagnostics, writes nothing",
    "forward_aci_source_readiness.nqe": "diagnostics, writes nothing",
    # Rows only from devices a pod cannot be (vendor VMWARE / ESXI, or ACI).
    "forward_vmware_clusters.nqe": "VMware step: VMWARE rows only",
    "forward_vmware_hosts.nqe": "VMware step: ESXI rows only",
    "forward_vmware_virtual_machines.nqe": "VMware step: ESXI rows only",
}
ACI_EXCLUSION = "ACI step: rows only from ACI fabric devices (Cisco APIC/NX-OS)"
# Rows that sit on an interface: these also need the pod-link test.
INTERFACE_ROW_QUERIES = (
    "forward_interfaces.nqe",
    "forward_mac_addresses.nqe",
    "forward_ip_addresses_ipv4.nqe",
    "forward_ip_addresses_ipv6.nqe",
    "forward_inferred_interface_cables.nqe",
    "forward_hsrp_groups.nqe",
    "forward_ospf_interfaces.nqe",
)


def query_exclusion(name):
    if name in QUERY_EXCLUSIONS:
        return QUERY_EXCLUSIONS[name]
    if name.startswith("forward_aci_") and name != "forward_aci_command_inventory.nqe":
        return ACI_EXCLUSION
    return None


def device_keyed_queries(queries_dir):
    """Sorted names of the shipped queries that must carry `kubernetes_pod`."""
    return sorted(
        path.name
        for path in queries_dir.glob("*.nqe")
        if "network.devices" in path.read_text(encoding="utf-8")
        and query_exclusion(path.name) is None
    )


_POD_TESTS = re.compile(r"\bisKubernetesPod(Link)?\s*\(")
# A top-level NQE definition: `name(...) =`, `export name(...) =` or `name =`.
_DEFINITION = re.compile(r"(?m)^(?:export\s+)?([A-Za-z_]\w*)\s*(?:\(|=)")


def _strip_comments(source):
    return re.sub(r"//[^\n]*|/\*.*?\*/", "", source, flags=re.S)


def nqe_definitions(source):
    """{name: body} for each top-level definition, comments removed."""
    text = _strip_comments(source)
    # A definition runs until the next line that starts at column 0 with
    # anything but a closing bracket (the next definition or the query body).
    boundaries = [m.start() for m in re.finditer(r"(?m)^[^\s)\]}]", text)]
    bodies = {}
    for match in _DEFINITION.finditer(text):
        later = [b for b in boundaries if b > match.start()]
        end = later[0] if later else len(text)
        bodies[match.group(1)] = text[match.start() : end]
    return bodies


def nqe_function_body(source, name):
    """The text of the top-level definition `name`, or None."""
    return nqe_definitions(source).get(name)


def pod_test_filters(source, *, ignore=()):
    """`where` lines that filter on the pod tests, directly or through a name.

    A name is tainted when a `let` binds it to an expression that uses a pod
    test or a tainted name, or when a top-level helper with no `select` (a
    predicate) does. A `where` that uses a pod test or a tainted name filters
    on it. Definitions named in `ignore` (the two tests themselves) are skipped.
    """
    text = _strip_comments(source)
    for name in ignore:
        body = nqe_function_body(text, name)
        if body:
            text = text.replace(body, "")
    bindings = re.findall(
        r"(?ms)^\s*let\s+(\w+)\s*=(.*?)(?=^\s*(?:let|where|select|foreach|group)\b|\Z)",
        text,
    )
    bindings += [
        (name, body)
        for name, body in nqe_definitions(text).items()
        if not re.search(r"\bselect\b", body)
    ]
    tainted = set()
    changed = True
    while changed:
        changed = False
        for name, expression in bindings:
            if name in tainted:
                continue
            if _POD_TESTS.search(expression) or any(
                re.search(rf"\b{re.escape(t)}\b", expression) for t in tainted
            ):
                tainted.add(name)
                changed = True
    filters = []
    for line in re.findall(r"(?m)^\s*where\b[^\n]*", text):
        if _POD_TESTS.search(line) or any(
            re.search(rf"\b{re.escape(t)}\b", line) for t in tainted
        ):
            filters.append(line.strip())
    return filters
