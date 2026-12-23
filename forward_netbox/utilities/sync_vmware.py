# The VMware hosts, clusters and virtual machines adapter.
#
# What Forward holds for VMware is thin: a vCenter is a device row (vendor VMWARE), an
# ESXi host appears as one row per host and virtual switch named `<host>_<switch>`
# (matched by `system.hostNames`), and virtual machines exist only as host rows under
# those devices, one per NIC. Forward holds no cluster, power state, CPU, memory, disk
# or datastore, so none is invented here. The shipped queries are checked by a live
# read-only probe; this module holds the grouping and mapping rules they feed, and
# imports nothing from Django (the sealed tests load it on its own). `sync_vmware_fetch`
# compares the plan with NetBox and `sync_vmware_apply` writes it.
_VMWARE_QUERIES = (
    "forward_vmware_hosts.nqe",
    "forward_vmware_clusters.nqe",
    "forward_vmware_virtual_machines.nqe",
)

_VMWARE_VENDOR = "VMWARE"
_ESXI_OS = "ESXI"
_RESOURCE_FIELDS = ("vcpus", "memory", "disk", "platform")


def sync_vmware_enabled(parameters):
    """The sync is opt-in: only an explicit True turns it on."""
    return bool((parameters or {}).get("sync_vmware") is True)


def shown_vmware_parameters(parameters):
    """The VMware switch as the source page and API show it, next to the
    masked parameters. It is kept out of `ForwardSource.get_masked_parameters`,
    whose definition a sealed test holds unchanged."""
    parameters = parameters or {}
    return (
        {"sync_vmware": parameters["sync_vmware"]}
        if "sync_vmware" in parameters
        else {}
    )


def requested_queries(parameters):
    """The VMware queries to request: none unless the sync is switched on."""
    return list(_VMWARE_QUERIES) if sync_vmware_enabled(parameters) else []


def _text(value):
    if value is None:
        return ""
    return str(value).strip()


def _is_vmware(row):
    return _text(row.get("vendor")).upper() == _VMWARE_VENDOR


def match_esx_hosts(rows, vcenters=()):
    """Match each per-switch ESXi row to its host: ``({host, vswitch}, unmatched)``.

    See `match_esx_rows`, which also returns the vCenter a prefixed row names.
    """
    hosts, unmatched = match_esx_rows(rows, vcenters=vcenters)
    return [{"host": h["host"], "vswitch": h["vswitch"]} for h in hosts], unmatched


def match_esx_rows(rows, vcenters=()):
    """Match each per-switch ESXi row to the host it belongs to, by host name.

    Forward names an ESXi row in one of two shapes:
    `<host>_<vswitch>`, or `<vcenter>_<host>_<vswitch>` where `<vcenter>` is
    exactly the name of a vCenter row in the same result. `<host>` is one of the
    host names Forward holds on the row (`hostNames`). The name is never split
    on `_`: every vCenter and host name is tried as a whole prefix. A row that
    fits no reading, or fits readings that name different vCenters, is returned
    in `unmatched` and never guessed.

    One returned entry per host, keyed by its device name (`_host_device_name`),
    so the same physical host is one host in both shapes.
    """
    hosts = {}
    vcenters_of = {}
    unmatched = []
    for row in rows or ():
        matched = _esx_row_host(row, vcenters)
        if matched is None:
            continue
        name, host, vcenter, vswitch = matched
        if host is None:
            unmatched.append(name)
            continue
        vcenters_of.setdefault(host, set())
        if vcenter is not None:
            vcenters_of[host].add(vcenter)
        # One host however many switch rows it has; the first switch is kept.
        hosts.setdefault(host, {"host": host, "vswitch": vswitch})
    for host, entry in hosts.items():
        named = vcenters_of[host]
        # The vCenter all its prefixed rows name, whatever the row order.
        entry["vcenter"] = next(iter(named)) if len(named) == 1 else None
    return [
        {"host": e["host"], "vcenter": e["vcenter"], "vswitch": e["vswitch"]}
        for e in hosts.values()
    ], unmatched


def _host_device_name(matched, host_names):
    """The one device name for the host a row's name matched as ``matched``.

    The longest of the row's host names that is ``matched`` or extends it with
    a domain (``matched`` + `.`), the alphabetically first on a tie. So `esx1`
    and `esx1.netlab` rows of one host make one device `esx1.netlab`, in either
    order Forward lists them, and an alias two hosts share (`localhost...`)
    never names either of them.
    """
    names = {
        name
        for name in (_text(n) for n in host_names or ())
        if name == matched or name.startswith(matched + ".")
    }
    return min(names, key=lambda name: (-len(name), name))


def _esx_row_host(row, vcenters=()):
    """``(row name, host, vcenter, vswitch)`` for an ESXi row; host None when
    no reading fits or the readings disagree on the vCenter; None for a row
    that is not an ESXi row at all. ``vcenter`` is None for an unprefixed row."""
    if not _is_vmware(row) or _text(row.get("os")).upper() != _ESXI_OS:
        return None
    name = _text(row.get("name"))
    host_names = [_text(h) for h in (row.get("hostNames") or ()) if _text(h)]
    readings = []
    for vcenter in [None, *sorted({_text(v) for v in vcenters or () if _text(v)})]:
        prefix = "" if vcenter is None else vcenter + "_"
        for host_name in host_names:
            head = prefix + host_name + "_"
            if name.startswith(head) and len(name) > len(head):
                readings.append((vcenter, host_name, name[len(head) :]))
    if not readings or len({vcenter for vcenter, _, _ in readings}) != 1:
        return name, None, None, None
    # Readings that agree on the vCenter name the same host; the longest host
    # name in the row's own name sets the switch, so the split is stable.
    vcenter, matched, vswitch = max(readings, key=lambda r: (len(r[1]), r[1]))
    return name, _host_device_name(matched, host_names), vcenter, vswitch


def cluster_for_hosts(clusters):
    """The cluster hosts join: the vCenter only when there is exactly one.

    With two or more vCenters Forward does not say which one an ESXi row belongs to,
    so hosts stay unassigned rather than guessed.
    """
    names = [cluster["name"] for cluster in clusters or ()]
    return names[0] if len(names) == 1 else None


def build_clusters(rows):
    """One cluster per vCenter: a VMware device row that is not an ESXi switch row."""
    clusters = []
    seen = set()
    for row in rows or ():
        if not _is_vmware(row) or _text(row.get("os")).upper() == _ESXI_OS:
            continue
        name = _text(row.get("name"))
        if name and name not in seen:
            seen.add(name)
            clusters.append({"name": name})
    return clusters


def build_vms(host_rows):
    """One virtual machine per name; unnamed rows are counted and skipped.

    Forward reports one row per NIC, so a name can repeat: its MACs and addresses
    are merged under one VM, in first-seen order, and the switch rows it sits under
    are kept in `devices`. `mac` is the first MAC seen, for the single-NIC case.
    Only name, MAC and addresses are set. vcpus, memory, disk and platform stay
    None and no status is derived: Forward does not hold them.
    """
    by_name = {}
    skipped = 0
    for row in host_rows or ():
        name = _text(row.get("name"))
        if not name:
            skipped += 1
            continue
        vm = by_name.get(name)
        if vm is None:
            vm = {
                "name": name,
                "mac": None,
                "macs": [],
                "addresses": [],
                "devices": [],
            }
            for field in _RESOURCE_FIELDS:
                vm[field] = None
            by_name[name] = vm
        mac = _text(row.get("macAddress"))
        if mac and mac not in vm["macs"]:
            vm["macs"].append(mac)
        for address in row.get("addresses") or ():
            if address and address not in vm["addresses"]:
                vm["addresses"].append(address)
        device = _text(row.get("device"))
        if device and device not in vm["devices"]:
            vm["devices"].append(device)
    vms = list(by_name.values())
    for vm in vms:
        vm["mac"] = vm["macs"][0] if vm["macs"] else None
    return vms, skipped


def normalize_mac(value):
    """A MAC as twelve lowercase hex digits, or None when it is not one.

    Forward's text form may use colons, dashes or dots and either case; the key
    and the interface name must not depend on which.
    """
    digits = "".join(ch for ch in _text(value).lower() if ch in "0123456789abcdef")
    separators_only = all(ch in "0123456789abcdef:-. " for ch in _text(value).lower())
    if len(digits) != 12 or not separators_only:
        return None
    return digits


def format_mac(digits):
    """Twelve hex digits as NetBox writes a MAC: `aa:bb:cc:dd:ee:ff`."""
    return ":".join(digits[index : index + 2] for index in range(0, 12, 2))


def vm_interface_name(digits):
    """The VM interface name: `nic-` and the MAC without separators, lowercase.

    Forward gives no interface name for a virtual machine NIC, and NetBox needs
    one; the MAC is the only stable thing Forward holds for it.
    """
    return f"nic-{digits}"


def _build_vm_interfaces(host_rows):
    """One interface per virtual machine and MAC, merged across rows.

    Keyed by the virtual machine's name and the MAC. Addresses are merged in
    first-seen order. A named row with no usable MAC gets no interface and is
    counted; an unnamed row is skipped here and counted by `build_vms`.
    """
    by_key = {}
    without_mac = 0
    for row in host_rows or ():
        name = _text(row.get("name"))
        if not name:
            continue
        digits = normalize_mac(row.get("macAddress"))
        if digits is None:
            without_mac += 1
            continue
        interface = by_key.get((name, digits))
        if interface is None:
            interface = {
                "name": name,
                "macAddress": format_mac(digits),
                "interface": vm_interface_name(digits),
                "addresses": [],
            }
            by_key[(name, digits)] = interface
        for address in row.get("addresses") or ():
            address = _text(address)
            if address and address not in interface["addresses"]:
                interface["addresses"].append(address)
    return list(by_key.values()), without_mac


def plan_removals(existing, *, seen_names, complete):
    """Names to remove: only owned objects missing from a complete result.

    A partial or unmeasured result (anything but True) removes nothing, and an
    object the sync does not own is never removed.
    """
    if complete is not True:
        return []
    return [
        item["name"]
        for item in existing or ()
        if item.get("owned") is True and item["name"] not in seen_names
    ]


def _plan_hosts(host_rows, *, cluster_name, vcenters):
    """The ESXi hosts as NetBox devices.

    One host per physical host, named by the host name its switch rows match.
    Its site is the one the device sync derives for those rows (the hosts query
    computes it with the same site rules); a host whose rows disagree on the
    site, or carry none, is held: counted, never guessed. A host whose rows
    carry a vCenter prefix joins that vCenter's cluster; rows prefixed by two
    vCenters leave it in none. A host with no prefixed row joins the vCenter's
    cluster only when exactly one vCenter exists. `seen` holds every matched
    host, held or not, so a held host is never a removal.
    """
    sites = {}
    host_vcenters = {}
    host_of_row = {}
    vcenter_of_row = {}
    unmatched = 0
    for row in host_rows or ():
        matched = _esx_row_host(row, vcenters)
        if matched is None:
            continue
        name, host, vcenter, _vswitch = matched
        if host is None:
            unmatched += 1
            continue
        host_of_row[name] = host
        vcenter_of_row[name] = vcenter
        host_vcenters.setdefault(host, set())
        if vcenter is not None:
            host_vcenters[host].add(vcenter)
        sites.setdefault(host, set()).add(
            (_text(row.get("site")), _text(row.get("site_slug")))
        )

    def cluster_of(host):
        named = host_vcenters.get(host) or set()
        if named:
            return next(iter(named)) if len(named) == 1 else None
        return cluster_name

    hosts = []
    conflicting = 0
    for host, found in sites.items():
        if len(found) != 1 or not all(next(iter(found))):
            conflicting += 1
            continue
        site, site_slug = next(iter(found))
        hosts.append(
            {
                "name": host,
                "site": site,
                "site_slug": site_slug,
                "cluster": cluster_of(host),
            }
        )
    return {
        "hosts": hosts,
        "seen": list(sites),
        "host_of_row": host_of_row,
        "vcenter_of_row": vcenter_of_row,
        "cluster_of_host": {host: cluster_of(host) for host in sites},
        "unmatched_esx_rows": unmatched,
        "unassigned_hosts": sum(1 for host in sites if cluster_of(host) is None),
        "conflicting": conflicting,
    }


def _vm_cluster(vm, host_plan, cluster_name):
    """A VM's cluster: the one vCenter its rows' prefixes name; with no
    prefixed row, the cluster of the one host its rows sit on (a host prefixed
    on another of its rows); else the single vCenter (or none). Two vCenters
    named: none."""
    devices = vm.get("devices") or ()
    vcenter_of_row = host_plan["vcenter_of_row"]
    named = {
        vcenter_of_row[device]
        for device in devices
        if vcenter_of_row.get(device) is not None
    }
    if named:
        return next(iter(named)) if len(named) == 1 else None
    hosts = {host_plan["host_of_row"].get(device) for device in devices}
    if len(hosts) == 1 and None not in hosts:
        host = hosts.pop()
        if host in host_plan["cluster_of_host"]:
            return host_plan["cluster_of_host"][host]
    return cluster_name


def _vm_host(vm, host_of_row, planned_hosts):
    """The one planned host every row of this VM sits on, or None."""
    hosts = {host_of_row.get(device) for device in vm.get("devices") or ()}
    if len(hosts) != 1:
        return None
    host = hosts.pop()
    return host if host in planned_hosts else None


def plan_vmware(*, enabled, cluster_rows, host_rows, vm_rows, interface_rows=None):
    """The VMware plan from the three queries' rows. Writes nothing.

    With the switch off the plan is empty. A virtual machine is planned only when
    exactly one vCenter exists: NetBox needs a cluster (or a site) for a VM and
    Forward does not say which vCenter a host belongs to, so with two or more none
    is guessed and the VMs are counted instead. Each planned virtual machine gets
    one interface per MAC, named `nic-<mac>` (Forward gives no interface name).

    `seen_vms` and `seen_interfaces` are everything Forward reported, placed or
    not: a virtual machine that cannot be placed is still in Forward, so it is
    not a removal. `interface_rows` are the VM interface map's rows when that map
    runs a query of its own; by default the virtual machine rows (one per NIC).
    """
    empty = {
        "clusters": [],
        "vms": [],
        "interfaces": [],
        "hosts": [],
        "seen_hosts": [],
        "seen_vms": [],
        "seen_interfaces": [],
        "counts": {
            "unnamed_vm_rows": 0,
            "unmatched_esx_rows": 0,
            "unassigned_hosts": 0,
            "vms_without_cluster": 0,
            "hosts": 0,
            "hosts_conflicting": 0,
            "vms": 0,
            "vm_nics_without_mac": 0,
            "uncollected_rows": 0,
        },
    }
    if not sync_vmware_enabled({"sync_vmware": enabled}):
        return empty
    clusters = build_clusters(cluster_rows)
    cluster_name = cluster_for_hosts(clusters)
    host_plan = _plan_hosts(
        host_rows,
        cluster_name=cluster_name,
        vcenters=[cluster["name"] for cluster in clusters],
    )
    planned_hosts = {host["name"] for host in host_plan["hosts"]}
    vms, unnamed = build_vms(vm_rows)
    for vm in vms:
        vm["host"] = _vm_host(vm, host_plan["host_of_row"], planned_hosts)
    interfaces, without_mac = _build_vm_interfaces(
        vm_rows if interface_rows is None else interface_rows
    )
    planned_vms = []
    without_cluster = 0
    for vm in vms:
        cluster = _vm_cluster(vm, host_plan, cluster_name)
        if cluster is None:
            without_cluster += 1
            continue
        vm["cluster"] = cluster
        planned_vms.append(vm)
    placed = {vm["name"]: vm["cluster"] for vm in planned_vms}
    planned_interfaces = []
    for interface in interfaces:
        if interface["name"] in placed:
            interface["cluster"] = placed[interface["name"]]
            planned_interfaces.append(interface)
    return {
        "clusters": clusters,
        "vms": planned_vms,
        "interfaces": planned_interfaces,
        "hosts": host_plan["hosts"],
        "seen_hosts": host_plan["seen"],
        "seen_vms": [vm["name"] for vm in vms],
        "seen_interfaces": [
            (interface["name"], interface["interface"]) for interface in interfaces
        ],
        "counts": {
            "unnamed_vm_rows": unnamed,
            "unmatched_esx_rows": host_plan["unmatched_esx_rows"],
            "unassigned_hosts": host_plan["unassigned_hosts"],
            "vms_without_cluster": without_cluster,
            "hosts": len(host_plan["seen"]),
            "hosts_conflicting": host_plan["conflicting"],
            "vms": len(vms),
            "vm_nics_without_mac": without_mac,
            # A separately queried interface map's rows say what is gone for
            # interfaces, so theirs count too; by default they are the VM rows.
            "uncollected_rows": _uncollected(
                cluster_rows,
                host_rows,
                vm_rows,
                () if interface_rows is None else interface_rows,
            ),
        },
    }


def _uncollected(*row_sets):
    """Rows whose device Forward did not collect completely in this snapshot.

    The queries return `collected` (the device's snapshot result is completed).
    Anything else, a missing field included, is counted: such a row says nothing
    about what is gone, so its presence makes the whole result unmeasured.
    """
    return sum(
        1 for rows in row_sets for row in rows or () if row.get("collected") is not True
    )


def vmware_result_measured(plan, *, queries_answered):
    """Whether this run's VMware result may remove anything at all.

    Every query answered, and every VMware row came from a device Forward
    collected completely. One uncollected vCenter or ESXi row stops every
    removal: Forward does not say which objects that device would have reported.
    """
    return queries_answered is True and not plan["counts"]["uncollected_rows"]


def vmware_owner_tag_slug(sync_id):
    """The tag naming which sync made a VMware object.

    Every VMware object carries `forward-vmware` and its sync's own tag. A sync
    updates and removes only objects carrying its own tag; another sync's are
    held and counted.
    """
    return f"forward-vmware-sync-{int(sync_id)}"


# The removal brake of the plugin's other removal producers
# (`full_removal_reconciliation.MAX_REMOVAL_PERCENT` and `MIN_REMOVAL_ROWS`),
# named here because this module imports nothing; a test pins them equal.
_MAX_REMOVAL_PERCENT = 30
_MIN_REMOVAL_ROWS = 20


def bounded_removals(missing, *, owned_count, seen_count):
    """`(removals, refusal)` for one model, after the shared removal brakes.

    An empty result removes nothing (a query that failed open looks the same as
    an estate that emptied). A removal set of at least 20 rows that is more than
    30% of what the sync owns is refused whole: a narrowed result looks exactly
    like this. `refusal` is None, "empty" or "brake".
    """
    missing = list(missing)
    if not missing:
        return [], None
    if not seen_count:
        return [], "empty"
    if owned_count and len(missing) >= _MIN_REMOVAL_ROWS:
        if len(missing) / owned_count * 100 > _MAX_REMOVAL_PERCENT:
            return [], "brake"
    return missing, None


def plan_vmware_removals(existing, *, seen_names, complete, enabled):
    """Removals for the VMware sync: none unless it is on and the result is complete.

    A switch turned off deletes nothing, because nothing is measured for it.
    """
    if not sync_vmware_enabled({"sync_vmware": enabled}):
        return []
    return plan_removals(existing, seen_names=seen_names, complete=complete)


# Models the opt-in VMware sync may remove, and only through its own producer
# (`sync_vmware_fetch`), which is narrower than all three
# generic ones:
#
#   - only objects carrying the sync's `forward-vmware` tag, so a cluster,
#     virtual machine or interface a person created is never removed;
#   - only when every VMware query answered in full this run (a failed or
#     partial result removes nothing);
#   - only while the source's `sync_vmware` switch is on (turning it off
#     removes nothing: the step does not run, and nothing is measured);
#   - a virtual machine Forward still reports is kept even when it cannot be
#     placed in a cluster, because absence from the plan is not absence from
#     Forward.
#
# `full_removal_reconciliation` refuses them in every generic producer (a diff,
# a baseline or a scope prune knows nothing of the tag or of the step) and
# checks so at import.
VMWARE_REMOVAL_MODELS = frozenset(
    {
        "virtualization.cluster",
        "virtualization.virtualmachine",
        "virtualization.vminterface",
    }
)


def vmware_removals_allowed(model_string, *, enabled, complete) -> bool:
    """Whether the VMware step may remove rows of this model this run.

    Fail closed: an unknown model, the switch off, or anything but a complete
    result removes nothing.
    """
    return (
        model_string in VMWARE_REMOVAL_MODELS and enabled is True and complete is True
    )
