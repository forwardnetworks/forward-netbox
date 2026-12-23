# The fetch half of the opt-in VMware sync: from the planned rows to what a run writes
# and removes.
#
# `ForwardQueryFetcher._fetch_vmware_workloads` runs the VMware queries in full
# and calls `plan_vmware` (sync_vmware.py, pure). This module compares that plan
# with NetBox, read-only, and returns:
#
#   - the rows that would change something (a missing or moved object, a missing
#     interface, MAC or address); an object this sync did not make (a person's,
#     or another sync's: it lacks this sync's owner tag) is counted as held and
#     never written;
#   - the removal rows: this sync's own objects that Forward no longer reports,
#     only on a measured result (every query answered, every VMware row from a
#     completely collected device) with the switch on, never from an empty
#     result, and never past the shared 30% / 20-row brake (`bounded_removals`);
#   - the figures the ingestion page shows and the support bundle carries.
#
# Rows that change nothing are dropped here so an unchanged VMware estate does
# not stage an empty branch on every run.
from ..choices import FORWARD_VMWARE_TAG_SLUG as VMWARE_TAG_SLUG
from .sync_vmware import bounded_removals
from .sync_vmware import format_mac
from .sync_vmware import normalize_mac
from .sync_vmware import plan_vmware_removals
from .sync_vmware import vm_interface_name
from .sync_vmware import vmware_owner_tag_slug
from .sync_vmware import vmware_removals_allowed
from .sync_vmware_apply import address_holder
from .sync_vmware_apply import CLUSTER_MODEL
from .sync_vmware_apply import ESXI_HOST_KIND
from .sync_vmware_apply import holds_person_objects
from .sync_vmware_apply import host_address
from .sync_vmware_apply import host_needs_write
from .sync_vmware_apply import interface_holds_person_objects
from .sync_vmware_apply import vm_holds_person_objects
from .sync_vmware_apply import VM_INTERFACE_MODEL
from .sync_vmware_apply import VM_MODEL


def _owned(queryset, owner):
    """Objects this sync made: both the VMware tag and its own owner tag."""
    return queryset.filter(tags__slug=VMWARE_TAG_SLUG).filter(tags__slug=owner)


def _by_name(model, owner):
    """``{name: [objects]}`` with whether this sync owns each, read once."""
    found = {}
    queryset = model.objects.all()
    owned_ids = set(_owned(queryset, owner).values_list("pk", flat=True))
    for obj in queryset.order_by("pk"):
        found.setdefault(obj.name, []).append((obj, obj.pk in owned_ids))
    return found


def _unreported_cluster_names(plan, owner):
    """The sync's own clusters whose vCenter row is not in this run."""
    from virtualization.models import Cluster

    return set(
        _owned(Cluster.objects.all(), owner)
        .exclude(name__in={cluster["name"] for cluster in plan["clusters"]})
        .values_list("name", flat=True)
    )


def _move_held(current_cluster, planned_cluster, unreported, counts):
    """Whether a move out of a cluster missing from the run is held.

    Forward reporting the object elsewhere while its vCenter is absent is not
    evidence it moved (the planner falls back to the one vCenter left), so the
    object stays where it is, counted; the same rule as the removal hold.
    """
    name = getattr(current_cluster, "name", None)
    if name in unreported and name != planned_cluster:
        counts["moves_held_no_vcenter"] += 1
        return True
    return False


def _pending_clusters(plan, counts, owner):
    from virtualization.models import Cluster

    existing = _by_name(Cluster, owner)
    rows = []
    for cluster in plan["clusters"]:
        matches = existing.get(cluster["name"]) or []
        if not matches:
            rows.append({"name": cluster["name"]})
        elif len(matches) > 1 or not matches[0][1]:
            counts["clusters_held"] += 1
        # The sync's own cluster is left as it is: its type is set once, on
        # create, and nothing else on it comes from Forward.
    return rows


def _pending_hosts(plan, counts, owner, *, hosts_enabled, unreported):
    """Host rows that would change something, and the hosts a VM may name.

    A device with the host's name, in any case (NetBox's name rule ignores
    case), that this sync did not make (a person, another sync or the device
    sync made it) is held: counted, never written, its cluster never set. A host
    joins only this sync's own cluster, so with anyone else's cluster of that
    name it has none.
    """
    from dcim.models import Device
    from django.db.models.functions import Lower
    from virtualization.models import Cluster

    names = {host["name"].lower() for host in plan["hosts"]}
    owned_ids = set(
        _owned(
            Device.objects.annotate(_lname=Lower("name")).filter(_lname__in=names),
            owner,
        ).values_list("pk", flat=True)
    )
    existing = {}
    for device in (
        Device.objects.annotate(_lname=Lower("name"))
        .filter(_lname__in=names)
        .select_related("site", "cluster", "role", "device_type")
        .order_by("pk")
    ):
        existing.setdefault(device._lname, []).append((device, device.pk in owned_ids))
    own_clusters = set(
        _owned(Cluster.objects.all(), owner).values_list("name", flat=True)
    )
    new_clusters = {cluster["name"] for cluster in plan["clusters"]}
    rows = []
    # The sync's own hosts a VM may name, with the cluster each is in once
    # this run is applied.
    usable = {}
    # A planned host names its vCenter (prefixed rows), the single vCenter, or none.
    foreign_clusters = set(
        Cluster.objects.filter(
            name__in={host["cluster"] for host in plan["hosts"] if host["cluster"]}
        )
        .exclude(name__in=own_clusters)
        .values_list("name", flat=True)
    )
    for host in plan["hosts"]:
        row = {"kind": ESXI_HOST_KIND, **host}
        cluster = row.get("cluster")
        if (
            cluster
            and cluster not in own_clusters
            and (cluster in foreign_clusters or cluster not in new_clusters)
        ):
            row["cluster"] = None
        matches = existing.get(host["name"].lower()) or []
        if not matches:
            if not hosts_enabled:
                continue
            rows.append(row)
            usable[host["name"]] = row["cluster"]
            continue
        if len(matches) > 1 or not matches[0][1]:
            counts["hosts_held"] += 1
            continue
        device = matches[0][0]
        current = getattr(device.cluster, "name", None)
        if _move_held(device.cluster, row["cluster"], unreported, counts):
            usable[host["name"]] = current  # left as it is
            continue
        if host_needs_write(device, row):
            rows.append(row)
        usable[host["name"]] = row["cluster"] if hosts_enabled else current
    return rows, usable


def _pending_vms(plan, counts, usable_hosts, owner, *, unreported):
    from virtualization.models import VirtualMachine

    existing = _by_name(VirtualMachine, owner)
    rows = []
    for vm in plan["vms"]:
        # The VM's host, only when it is the sync's own host (held hosts are
        # not used) and in the VM's cluster once applied, as the apply checks;
        # otherwise the row would differ from NetBox on every run.
        host = vm.get("host")
        if host not in usable_hosts or usable_hosts[host] != vm["cluster"]:
            host = None
        row = {"name": vm["name"], "cluster": vm["cluster"], "host": host}
        matches = existing.get(vm["name"]) or []
        if not matches:
            rows.append(row)
        elif len(matches) > 1 or not matches[0][1]:
            counts["vms_held"] += 1
        elif _move_held(matches[0][0].cluster, vm["cluster"], unreported, counts):
            continue
        elif (
            getattr(matches[0][0].cluster, "name", None) != vm["cluster"]
            or getattr(matches[0][0].device, "name", None) != host
        ):
            rows.append(row)
    return rows


def _interface_needs_write(interface, row, counts, owner):
    """Whether the apply would write for this row; counts held addresses."""
    if interface is None:
        needs = True
    else:
        primary = interface.primary_mac_address
        needs = primary is None or normalize_mac(primary.mac_address) != (
            normalize_mac(row["macAddress"])
        )
    for address in row["addresses"]:
        parsed = host_address(address)
        if parsed is None:
            continue
        state, _found = address_holder(parsed[0], interface, owner=owner)
        if state == "held":
            counts["addresses_held"] += 1
        elif state in ("free", "none"):
            needs = True
    return needs


def _pending_interfaces(plan, counts, owner):
    from virtualization.models import VirtualMachine
    from virtualization.models import VMInterface

    vms = _by_name(VirtualMachine, owner)
    owned_interface_ids = set(
        _owned(VMInterface.objects.all(), owner).values_list("pk", flat=True)
    )
    interfaces = {
        (interface.virtual_machine_id, interface.name): interface
        for interface in VMInterface.objects.filter(
            name__startswith="nic-"
        ).select_related("primary_mac_address")
    }
    rows = []
    for planned in plan["interfaces"]:
        row = {
            "name": planned["name"],
            "macAddress": planned["macAddress"],
            "interface": planned["interface"],
            "cluster": planned["cluster"],
            "addresses": list(planned["addresses"]),
        }
        matches = vms.get(planned["name"]) or []
        if len(matches) > 1 or (matches and not matches[0][1]):
            # Its virtual machine is held; that is counted once, as a VM.
            continue
        interface = None
        if matches:
            interface = interfaces.get((matches[0][0].pk, planned["interface"]))
            if interface is not None and interface.pk not in owned_interface_ids:
                counts["interfaces_held"] += 1
                continue
        if _interface_needs_write(interface, row, counts, owner):
            rows.append(row)
    return rows


def _removals(plan, enabled_models, counts, owner, *, complete):
    """Delete rows for this sync's own objects Forward no longer reports.

    Each model's removals pass the shared brakes (`bounded_removals`): none
    from an empty result, none past the 30% / 20-row limit. A refusal is
    counted in ``counts["removals_refused"]`` and removes nothing of that model.
    """
    from dcim.models import Device
    from virtualization.models import Cluster
    from virtualization.models import VirtualMachine
    from virtualization.models import VMInterface

    removals = {model: [] for model in (CLUSTER_MODEL, VM_MODEL, VM_INTERFACE_MODEL)}

    def allowed(model_string):
        return model_string in enabled_models and vmware_removals_allowed(
            model_string, enabled=True, complete=complete
        )

    def braked(missing, *, owned_count, seen_count):
        kept, refusal = bounded_removals(
            missing, owned_count=owned_count, seen_count=seen_count
        )
        if refusal is not None:
            counts["removals_refused"] += 1
        return kept

    # A cluster of this sync's whose vCenter row is not in this run: its
    # absence is not evidence that anything in it is gone (the vCenter may be
    # out of collection, renamed or replaced), so nothing in it is removed,
    # and neither is the cluster. A vCenter present but empty still removes.
    # The held objects are left out before the brakes, so they neither trip a
    # brake for the vCenters that are present nor hide behind one. They are
    # left out of the brake's total too, which makes its 30% slightly stricter
    # for the vCenters that are present: the safe direction.
    vcenter_names = {cluster["name"] for cluster in plan["clusters"]}
    unreported_clusters = set(
        _owned(Cluster.objects.all(), owner)
        .exclude(name__in=vcenter_names)
        .values_list("pk", flat=True)
    )

    # An object in no cluster cannot be told apart from one under the missing
    # vCenter (unprefixed rows, or several vCenters, leave hosts clusterless),
    # so while any owned cluster is unreported it is held too.
    def held_unreported(cluster_id):
        if cluster_id in unreported_clusters or (
            cluster_id is None and unreported_clusters
        ):
            counts["removals_held_no_vcenter"] += 1
            return True
        return False

    def owned_missing(
        model, model_string, seen_names, *, cluster_field="cluster_id", fold=str
    ):
        """Owned names missing from a measured result, after the vCenter hold
        and the brakes. ``fold`` normalizes names as ``seen_names`` holds them."""
        if not allowed(model_string):
            return []
        owned = []
        for name, cluster_id in (
            _owned(model.objects.all(), owner)
            .order_by("name")
            .values_list("name", cluster_field)
        ):
            name = fold(name)
            if name not in seen_names and held_unreported(cluster_id):
                continue
            owned.append(name)
        # The same rule the planning module states: owned, missing from a
        # measured result, switch on (this step runs only with it on).
        missing = plan_vmware_removals(
            [{"name": name, "owned": True} for name in owned],
            seen_names=seen_names,
            complete=complete,
            enabled=True,
        )
        return braked(missing, owned_count=len(owned), seen_count=len(seen_names))

    # Hosts first (a run never removes a cluster; see above). An ESXi row
    # whose host name did not match leaves its host unseen, which is not proof
    # the host is gone: no host is removed while any row is unmatched.
    host_removals = []
    hosts_measured = not plan["counts"]["unmatched_esx_rows"]
    # Compared without case, as NetBox compares device names.
    seen_hosts = {name.lower() for name in plan["seen_hosts"]}
    missing_hosts = (
        owned_missing(Device, CLUSTER_MODEL, seen_hosts, fold=str.lower)
        if hosts_measured
        else []
    )
    for name in missing_hosts:
        devices = list(_owned(Device.objects.filter(name__iexact=name), owner)[:2])
        if len(devices) == 1 and (
            holds_person_objects(devices[0])
            or devices[0].virtual_machines.exclude(tags__slug=owner).exists()
        ):
            continue  # kept by the apply; not counted as a removal
        host_removals.append({"kind": ESXI_HOST_KIND, "name": name})
    # A cluster is missing exactly when its vCenter row is, so every owned
    # missing cluster is held above: a run never removes a cluster.
    removals[CLUSTER_MODEL] = host_removals + [
        {"name": name}
        for name in owned_missing(
            Cluster, CLUSTER_MODEL, vcenter_names, cluster_field="pk"
        )
    ]
    seen_vms = set(plan["seen_vms"])
    removed_vms = []
    removed_vm_ids = []
    for name in owned_missing(VirtualMachine, VM_MODEL, seen_vms):
        vm = _owned(VirtualMachine.objects.filter(name=name), owner).first()
        # A VM holding anything a person added (on it, on one of its
        # interfaces or on an address or MAC they would take with them) is
        # kept by the apply; leave it out here so the card does not count a
        # removal that never happens.
        if vm is None or vm_holds_person_objects(vm, owner):
            continue
        removed_vms.append(name)
        removed_vm_ids.append(vm.pk)
    removals[VM_MODEL] = [{"name": name} for name in removed_vms]
    # Their interfaces go with them; the card counts those too.
    counts["interfaces_removed_with_vms"] = VMInterface.objects.filter(
        virtual_machine_id__in=removed_vm_ids
    ).count()
    if not allowed(VM_INTERFACE_MODEL):
        return removals
    # Every owned VM Forward no longer reports: removed above, kept by a
    # person's object, or refused by the brake. None of its interfaces is
    # removed one by one, so a refused VM is not stripped by the interface
    # brake, which counts a different, larger population.
    vanished_vms = set(
        _owned(VirtualMachine.objects.all(), owner)
        .exclude(name__in=seen_vms)
        .values_list("name", flat=True)
    )
    seen_interfaces = set(plan["seen_interfaces"])
    owned_interfaces = list(
        _owned(VMInterface.objects.select_related("virtual_machine"), owner).order_by(
            "virtual_machine__name", "name"
        )
    )
    # The brake's total is the interfaces this step could remove or keeps
    # seeing: not those of a vanished VM, a held vCenter or a name the sync
    # does not give, which would dilute its 30% and let a large share go.
    missing = []
    eligible = 0
    for interface in owned_interfaces:
        vm_name = interface.virtual_machine.name
        if vm_name in vanished_vms:
            continue  # goes with its virtual machine, or stays with it
        if (vm_name, interface.name) in seen_interfaces:
            eligible += 1
            continue
        digits = interface.name[4:] if interface.name.startswith("nic-") else ""
        if vm_interface_name(digits) != interface.name or not normalize_mac(digits):
            continue  # not a name this sync gives; never removed from here
        if held_unreported(interface.virtual_machine.cluster_id):
            continue
        eligible += 1
        missing.append((interface, vm_name, digits))
    for interface, vm_name, digits in braked(
        missing,
        owned_count=eligible,
        seen_count=len(seen_interfaces),
    ):
        if interface_holds_person_objects(interface, owner):
            continue  # kept by the apply; not counted as a removal
        removals[VM_INTERFACE_MODEL].append(
            {
                "name": vm_name,
                "macAddress": format_mac(digits),
                "interface": interface.name,
            }
        )
    return removals


def vmware_changes(plan, enabled_models, *, complete, sync_id):
    """What this run writes and removes for VMware, and the counts behind it.

    ``sync_id`` is the sync running: only objects carrying its owner tag are
    updated or removed. ``complete`` is whether the result is measured
    (`vmware_result_measured`). Returns ``(upserts, deletes, counts)``: two
    ``{model: rows}`` maps and the held and removal counts. Reads NetBox only.
    """
    owner = vmware_owner_tag_slug(sync_id)
    counts = {
        "clusters_held": 0,
        "hosts_held": 0,
        "vms_held": 0,
        "interfaces_held": 0,
        "addresses_held": 0,
        "removals_refused": 0,
        "interfaces_removed_with_vms": 0,
        "removals_held_no_vcenter": 0,
        "moves_held_no_vcenter": 0,
    }
    unreported = _unreported_cluster_names(plan, owner)
    host_rows, usable_hosts = _pending_hosts(
        plan,
        counts,
        owner,
        hosts_enabled=CLUSTER_MODEL in enabled_models,
        unreported=unreported,
    )
    upserts = {
        # Cluster rows first, then the hosts that join them. The hosts ride in
        # the cluster workload so they are written before the VMs naming them.
        CLUSTER_MODEL: _pending_clusters(plan, counts, owner) + host_rows,
        VM_MODEL: _pending_vms(
            plan, counts, usable_hosts, owner, unreported=unreported
        ),
        VM_INTERFACE_MODEL: _pending_interfaces(plan, counts, owner),
    }
    upserts = {
        model: rows for model, rows in upserts.items() if model in enabled_models
    }
    deletes = _removals(plan, set(enabled_models), counts, owner, complete=complete)
    counts["removals_measured"] = complete is True
    return upserts, deletes, counts


def _split_hosts(rows):
    rows = list(rows or ())
    hosts = [row for row in rows if row.get("kind") == ESXI_HOST_KIND]
    return len(rows) - len(hosts), len(hosts)


def vmware_summary(plan, upserts, deletes, counts):
    """The stored summary behind the VMware card: counts only, no names."""
    plan_counts = plan["counts"]
    clusters_to_write, hosts_to_write = _split_hosts(upserts.get(CLUSTER_MODEL))
    clusters_to_remove, hosts_to_remove = _split_hosts(deletes.get(CLUSTER_MODEL))
    return {
        "result": "complete",
        "clusters": len(plan["clusters"]),
        "hosts": plan_counts["hosts"],
        "unmatched_esx_rows": plan_counts["unmatched_esx_rows"],
        "unassigned_hosts": plan_counts["unassigned_hosts"],
        "vms": plan_counts["vms"],
        "unnamed_vm_rows": plan_counts["unnamed_vm_rows"],
        "vms_without_cluster": plan_counts["vms_without_cluster"],
        "vm_nics_without_mac": plan_counts["vm_nics_without_mac"],
        "hosts_conflicting": plan_counts["hosts_conflicting"],
        "clusters_to_write": clusters_to_write,
        "hosts_to_write": hosts_to_write,
        "vms_to_write": len(upserts.get(VM_MODEL, ())),
        "interfaces_to_write": len(upserts.get(VM_INTERFACE_MODEL, ())),
        "clusters_held": counts["clusters_held"],
        "hosts_held": counts["hosts_held"],
        "vms_held": counts["vms_held"],
        "interfaces_held": counts["interfaces_held"],
        "addresses_held": counts["addresses_held"],
        "uncollected_rows": plan_counts["uncollected_rows"],
        "removals_measured": counts["removals_measured"],
        "removals_refused": counts["removals_refused"],
        "removals_held_no_vcenter": counts.get("removals_held_no_vcenter", 0),
        "moves_held_no_vcenter": counts.get("moves_held_no_vcenter", 0),
        "clusters_to_remove": clusters_to_remove,
        "hosts_to_remove": hosts_to_remove,
        "vms_to_remove": len(deletes.get(VM_MODEL, ())),
        # Interfaces removed one by one plus those that go with a removed VM.
        "interfaces_to_remove": len(deletes.get(VM_INTERFACE_MODEL, ()))
        + counts.get("interfaces_removed_with_vms", 0),
    }


def vmware_failed_summary(reason):
    """The summary when a VMware query failed: nothing written or removed."""
    return {"result": f"failed: {reason}"}
