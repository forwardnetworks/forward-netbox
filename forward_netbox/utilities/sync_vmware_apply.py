# Writes for the opt-in VMware sync: clusters, ESXi host devices, virtual machines and
# VM interfaces.
#
# ESXi hosts are dcim.Device objects (owner, 2026-12-08: "whatever is native to
# the NetBox model"). They travel in the cluster workload as rows with
# `kind: esxi-host`, so they are written after the clusters they join and
# before the virtual machines that name them, and removed before the cluster.
#
# The rows are planned by `sync_vmware_fetch` from the VMware queries together;
# this module only writes them, one row at a time, inside the sync branch.
#
# Ownership is two tags: `forward-vmware` (a VMware sync made it) and the
# sync's own `forward-vmware-sync-<id>` (which sync made it). A sync updates and
# deletes only what carries its own tag. An object of another sync, or one a
# person created (no tag), is never changed or removed: the row is skipped and
# the skip is reported. To let a sync manage one, a person adds both tags.
#
# A delete is skipped too when anything a person added still points at the object
# (`holds_person_objects`): a journal entry, a tag, a disk, a service, a contact, an
# image, an FHRP, tunnel or L2VPN termination, any reverse or generic relation. This is
# read in the branch when the delete is staged, not again at merge, which leaves a
# window between staging and merge.
#
# Nothing is invented. A virtual machine gets its name and cluster; platform,
# vCPUs, memory, disk and status are never written (a new one takes NetBox's
# default status). An interface gets the `nic-<mac>` name, its MAC object and the
# addresses Forward reports. An address is assigned only when no other object
# holds it, and an existing unassigned one only when this sync made it.
from ipaddress import ip_interface

from ..choices import FORWARD_VMWARE_TAG_SLUG as VMWARE_TAG_SLUG
from ..exceptions import ForwardDependencySkipError
from ..ports.tenancy import tenant_scope
from .person_objects import holds_person_objects as _holds_person_objects
from .sync_vmware import vmware_owner_tag_slug

_VMWARE_TAG_NAME = "Forward VMware"
_VMWARE_TAG_COLOR = "607d8b"
_VMWARE_TAG_DESCRIPTION = (
    "Created by the Forward VMware sync, which updates and removes only objects "
    "that carry this tag."
)
_VMWARE_CLUSTER_TYPE_SLUG = "vmware-vcenter"
_VMWARE_CLUSTER_TYPE_NAME = "VMware vCenter"

ESXI_HOST_KIND = "esxi-host"
_HOST_MANUFACTURER = {"name": "VMware", "slug": "vmware"}
_HOST_DEVICE_TYPE = {"model": "ESXi Host", "slug": "vmware-esxi-host"}
_HOST_ROLE = {"name": "Hypervisor", "slug": "hypervisor", "color": "9e9e9e"}

CLUSTER_MODEL = "virtualization.cluster"
VM_MODEL = "virtualization.virtualmachine"
VM_INTERFACE_MODEL = "virtualization.vminterface"


# The per-context address copies (`context_ip_copies.CONTEXT_COPY_TAG_SLUG`) are
# not the address a VM interface takes. Named here rather than imported so this
# module stays out of the sync package's import cycle; a test pins the two equal.
_CONTEXT_COPY_TAG_SLUG = "forward-context-copy"
# Every sync's own owner tag starts so (`sync_vmware.vmware_owner_tag_slug`).
_OWNER_TAG_PREFIX = "forward-vmware-sync-"


def _exclude_context_copies(queryset):
    return queryset.exclude(tags__slug=_CONTEXT_COPY_TAG_SLUG)


def _vmware_tags(runner):
    """The two tags every object this sync creates carries."""
    from extras.models import Tag

    tag, _created = Tag.objects.get_or_create(
        slug=VMWARE_TAG_SLUG,
        defaults={
            "name": _VMWARE_TAG_NAME,
            "color": _VMWARE_TAG_COLOR,
            "description": _VMWARE_TAG_DESCRIPTION,
        },
    )
    sync_id = runner.sync.pk
    owner, _created = Tag.objects.get_or_create(
        slug=vmware_owner_tag_slug(sync_id),
        defaults={
            "name": f"Forward VMware sync {int(sync_id)}",
            "color": _VMWARE_TAG_COLOR,
            "description": (
                "Made by this Forward sync's VMware step, which updates and "
                "removes only objects carrying this tag."
            ),
        },
    )
    return tag, owner


def _tag_as_owned(runner, obj):
    obj.tags.add(*_vmware_tags(runner))


def _cluster_type():
    from virtualization.models import ClusterType

    cluster_type, _created = ClusterType.objects.get_or_create(
        slug=_VMWARE_CLUSTER_TYPE_SLUG,
        defaults={"name": _VMWARE_CLUSTER_TYPE_NAME},
    )
    return cluster_type


def _is_vmware_owned(runner, obj):
    """Whether this sync made the object: it carries both tags, read from the
    database. Another sync's object, or a person's, is not this sync's."""
    slugs = set(
        obj.tags.filter(
            slug__in=(VMWARE_TAG_SLUG, vmware_owner_tag_slug(runner.sync.pk))
        ).values_list("slug", flat=True)
    )
    return len(slugs) == 2


def _skip(runner, model_string, reason, message):
    runner._record_aggregated_skip_warning(
        model_string=model_string,
        reason=reason,
        warning_message=message,
    )
    return False


def _one_by_name(model, name, **filters):
    """The one object with this name, None for none, "ambiguous" for several."""
    matches = list(model.objects.filter(name=name, **filters).order_by("pk")[:2])
    if len(matches) > 1:
        return "ambiguous"
    return matches[0] if matches else None


# Rows of the Kubernetes step travel in the cluster workload too, after the
# devices they place; their kinds start so (`sync_kubernetes_apply`).
KUBERNETES_KIND_PREFIX = "kubernetes-"


def is_kubernetes_row(row):
    return str(row.get("kind") or "").startswith(KUBERNETES_KIND_PREFIX)


def _is_host_row(row):
    return row.get("kind") == ESXI_HOST_KIND


def apply_virtualization_cluster(runner, row):
    from virtualization.models import Cluster

    if is_kubernetes_row(row):
        # The Kubernetes step's rows ride this workload.
        from .sync_kubernetes_apply import apply_kubernetes_row

        return apply_kubernetes_row(runner, row)
    if _is_host_row(row):
        return _apply_esxi_host(runner, row)
    name = str(row["name"])
    cluster = _one_by_name(Cluster, name)
    if cluster == "ambiguous":
        return _skip(
            runner,
            CLUSTER_MODEL,
            "vmware-cluster-ambiguous",
            f"Skipping VMware cluster `{name}`: NetBox holds more than one "
            "cluster with that name.",
        )
    if cluster is not None:
        if not _is_vmware_owned(runner, cluster):
            return _skip(
                runner,
                CLUSTER_MODEL,
                "vmware-cluster-created-by-a-person",
                f"Skipping VMware cluster `{name}`: a cluster with that name "
                "exists that this sync did not make (a person or another sync "
                "made it), so the sync leaves it alone.",
            )
        return "unchanged"
    cluster = Cluster(name=name, type=_cluster_type())
    cluster.full_clean()
    cluster.save()
    _tag_as_owned(runner, cluster)
    return True


def _owned_cluster(runner, row, model_string):
    from virtualization.models import Cluster

    cluster_name = str(row.get("cluster") or "")
    cluster = _one_by_name(Cluster, cluster_name) if cluster_name else None
    if cluster is None:
        key = (cluster_name,)
        if runner._dependency_failed(CLUSTER_MODEL, key):
            raise ForwardDependencySkipError(
                f"Skipping {model_string} because dependency "
                f"`{CLUSTER_MODEL}` failed for {key}.",
                model_string=model_string,
                dependency=CLUSTER_MODEL,
                context={"cluster": cluster_name},
                data=row,
            )
        _skip(
            runner,
            model_string,
            "vmware-cluster-missing",
            f"Skipping `{row.get('name')}`: its VMware cluster `{cluster_name}` "
            "does not exist in NetBox.",
        )
        return None
    if cluster == "ambiguous" or not _is_vmware_owned(runner, cluster):
        _skip(
            runner,
            model_string,
            "vmware-cluster-not-owned",
            f"Skipping `{row.get('name')}`: cluster `{cluster_name}` is not one "
            "this sync made, or its name is not unique.",
        )
        return None
    return cluster


def apply_virtualization_virtualmachine(runner, row):
    from virtualization.models import VirtualMachine

    cluster = _owned_cluster(runner, row, VM_MODEL)
    if cluster is None:
        return False
    name = str(row["name"])
    vm = _one_by_name(VirtualMachine, name)
    if vm == "ambiguous":
        return _skip(
            runner,
            VM_MODEL,
            "vmware-vm-ambiguous",
            f"Skipping VMware virtual machine `{name}`: NetBox holds more than "
            "one virtual machine with that name.",
        )
    if vm is not None:
        if not _is_vmware_owned(runner, vm):
            return _skip(
                runner,
                VM_MODEL,
                "vmware-vm-created-by-a-person",
                f"Skipping VMware virtual machine `{name}`: one with that name "
                "exists that this sync did not make (a person or another sync "
                "made it), so the sync leaves it alone.",
            )
        device = _vm_host_device(runner, row, cluster)
        if vm.cluster_id == cluster.pk and vm.device_id == getattr(device, "pk", None):
            return "unchanged"
        vm.snapshot()
        vm.cluster = cluster
        vm.device = device
        vm.full_clean()
        vm.save()
        return True
    # Only the name, the cluster and the host. Status is not set (NetBox's
    # default applies to a new one); platform and resources are never written.
    vm = VirtualMachine(
        name=name, cluster=cluster, device=_vm_host_device(runner, row, cluster)
    )
    vm.full_clean()
    vm.save()
    _tag_as_owned(runner, vm)
    return True


def _vm_host_device(runner, row, cluster):
    """The VM's host device: the sync's own host, and only in the VM's cluster."""
    host = str(row.get("host") or "")
    if not host:
        return None
    device = _one_device_by_name(host)
    if (
        device is None
        or device == "ambiguous"
        or device.cluster_id != cluster.pk
        or not _is_vmware_owned(runner, device)
    ):
        return None
    return device


def _owned_vm(runner, row):
    from virtualization.models import VirtualMachine

    name = str(row["name"])
    vm = _one_by_name(VirtualMachine, name)
    if vm is None:
        key = (name,)
        if runner._dependency_failed(VM_MODEL, key):
            raise ForwardDependencySkipError(
                f"Skipping {VM_INTERFACE_MODEL} because dependency `{VM_MODEL}` "
                f"failed for {key}.",
                model_string=VM_INTERFACE_MODEL,
                dependency=VM_MODEL,
                context={"virtual_machine": name},
                data=row,
            )
        _skip(
            runner,
            VM_INTERFACE_MODEL,
            "vmware-vm-missing",
            f"Skipping interface `{row.get('interface')}`: virtual machine "
            f"`{name}` does not exist in NetBox.",
        )
        return None
    if vm == "ambiguous" or not _is_vmware_owned(runner, vm):
        _skip(
            runner,
            VM_INTERFACE_MODEL,
            "vmware-vm-not-owned",
            f"Skipping interface `{row.get('interface')}`: virtual machine "
            f"`{name}` is not one the sync manages.",
        )
        return None
    return vm


def _ensure_primary_mac(runner, interface, mac):
    """The interface's MAC object for this MAC, made primary. Returns changed."""
    from dcim.models import MACAddress
    from django.contrib.contenttypes.models import ContentType

    interface_type = ContentType.objects.get_for_model(interface)
    mac_object = (
        MACAddress.objects.filter(
            mac_address=mac,
            assigned_object_type=interface_type,
            assigned_object_id=interface.pk,
        )
        .order_by("pk")
        .first()
    )
    changed = False
    if mac_object is None:
        mac_object = MACAddress(
            mac_address=mac,
            assigned_object_type=interface_type,
            assigned_object_id=interface.pk,
        )
        mac_object.full_clean()
        mac_object.save()
        _tag_as_owned(runner, mac_object)
        changed = True
    if interface.primary_mac_address_id != mac_object.pk:
        interface.snapshot()
        interface.primary_mac_address = mac_object
        interface.full_clean()
        interface.save()
        changed = True
    return changed


def host_address(address):
    """`(host, address with a mask)` for Forward's text form, or None.

    Forward reports a virtual machine's address without a mask; it is a host
    address, so it is written as /32 (IPv4) or /128 (IPv6).
    """
    text = str(address or "").strip()
    if not text:
        return None
    try:
        parsed = ip_interface(text if "/" in text else text.split("%", 1)[0])
    except ValueError:
        return None
    if "/" not in text:
        parsed = ip_interface(f"{parsed.ip}/{parsed.max_prefixlen}")
    return str(parsed.ip), str(parsed)


def address_holder(host, interface=None, owner=None):
    """How NetBox holds this global host address now.

    ``("mine", address)`` when a copy is already on ``interface``; ``("free",
    address)`` for a copy assigned to nothing that this sync made (it carries
    ``owner``); ``("held", None)`` otherwise, including an unassigned copy a
    person or another sync made, which is never taken; ``("none", None)`` when
    none exists. The fetch-time plan and the apply both call this, so they read
    the rule the same way.
    """
    from django.contrib.contenttypes.models import ContentType
    from ipam.models import IPAddress

    matches = list(
        _exclude_context_copies(
            IPAddress.objects.filter(address__net_host=host, vrf__isnull=True)
        ).order_by("pk")
    )
    if not matches:
        return "none", None
    if interface is not None and interface.pk is not None:
        interface_type = ContentType.objects.get_for_model(interface)
        for match in matches:
            if (
                match.assigned_object_type_id == interface_type.pk
                and match.assigned_object_id == interface.pk
            ):
                return "mine", match
    for match in matches:
        if match.assigned_object_id is None and _this_syncs(match, owner):
            return "free", match
    return "held", None


def _this_syncs(obj, owner):
    """Whether this sync made the object (it carries ``owner``, the sync's own
    tag). With no owner given, nothing is."""
    if owner is None:
        return False
    return obj.tags.filter(slug=owner).exists()


def _assign_address(runner, interface, address):
    """Assign one address to the interface without taking it from anything.

    Returns True when it wrote, False when nothing changed or the address is
    held by another object (reported, never moved).
    """
    from django.contrib.contenttypes.models import ContentType
    from ipam.models import IPAddress

    parsed = host_address(address)
    if parsed is None:
        _skip(
            runner,
            VM_INTERFACE_MODEL,
            "vmware-address-unreadable",
            f"Skipping address `{address}` on `{interface.name}`: it is not an "
            "IP address.",
        )
        return False
    host, with_mask = parsed
    state, found = address_holder(
        host, interface, owner=vmware_owner_tag_slug(runner.sync.pk)
    )
    if state == "mine":
        return False
    if state == "held":
        _skip(
            runner,
            VM_INTERFACE_MODEL,
            "vmware-address-held-by-another-object",
            f"Not assigning `{with_mask}` to `{interface.virtual_machine}` "
            f"`{interface.name}`: another object holds it, and the VMware sync "
            "never moves an address.",
        )
        return False
    interface_type = ContentType.objects.get_for_model(interface)
    if state == "free":
        found.snapshot()
        found.assigned_object_type = interface_type
        found.assigned_object_id = interface.pk
        found.full_clean()
        found.save()
        return True
    created = IPAddress(
        address=with_mask,
        vrf=None,
        status="active",
        assigned_object_type=interface_type,
        assigned_object_id=interface.pk,
    )
    created.full_clean()
    created.save()
    _tag_as_owned(runner, created)
    return True


def _release_untagged_children(runner, interface):
    """Unassign the addresses and MACs on the interface this sync did not create.

    Deleting an interface deletes what is assigned to it. An address a person
    (or another sync) made and this sync only assigned here must survive the
    sync's delete, so it is unassigned first; the same for a MAC object.
    """
    from dcim.models import MACAddress
    from django.contrib.contenttypes.models import ContentType
    from ipam.models import IPAddress

    interface_type = ContentType.objects.get_for_model(interface)
    assigned = {
        "assigned_object_type": interface_type,
        "assigned_object_id": interface.pk,
    }
    owner = vmware_owner_tag_slug(runner.sync.pk)
    for address in IPAddress.objects.filter(**assigned).exclude(tags__slug=owner):
        address.snapshot()
        address.assigned_object_type = None
        address.assigned_object_id = None
        address.save()
    for mac in MACAddress.objects.filter(**assigned).exclude(tags__slug=owner):
        if interface.primary_mac_address_id == mac.pk:
            interface.snapshot()
            interface.primary_mac_address = None
            interface.save()
        mac.snapshot()
        mac.assigned_object_type = None
        mac.assigned_object_id = None
        mac.save()


def apply_virtualization_vminterface(runner, row):
    from virtualization.models import VMInterface

    vm = _owned_vm(runner, row)
    if vm is None:
        return False
    interface_name = str(row["interface"])
    interface = (
        VMInterface.objects.filter(virtual_machine=vm, name=interface_name)
        .order_by("pk")
        .first()
    )
    changed = False
    if interface is None:
        interface = VMInterface(virtual_machine=vm, name=interface_name)
        interface.full_clean()
        interface.save()
        _tag_as_owned(runner, interface)
        changed = True
    elif not _is_vmware_owned(runner, interface):
        return _skip(
            runner,
            VM_INTERFACE_MODEL,
            "vmware-interface-created-by-a-person",
            f"Skipping interface `{interface_name}` on `{vm.name}`: this sync "
            "did not make it, so the sync leaves it alone.",
        )
    if _ensure_primary_mac(runner, interface, str(row["macAddress"])):
        changed = True
    for address in row.get("addresses") or ():
        if _assign_address(runner, interface, address):
            changed = True
    return True if changed else "unchanged"


def delete_virtualization_vminterface(runner, row):
    from virtualization.models import VirtualMachine
    from virtualization.models import VMInterface

    vm = _one_by_name(VirtualMachine, str(row["name"]))
    if vm is None or vm == "ambiguous":
        return False
    interface = (
        VMInterface.objects.filter(virtual_machine=vm, name=str(row["interface"]))
        .order_by("pk")
        .first()
    )
    if interface is None or not _is_vmware_owned(runner, interface):
        return False
    if interface_holds_person_objects(interface, vmware_owner_tag_slug(runner.sync.pk)):
        return _skip(
            runner,
            VM_INTERFACE_MODEL,
            "vmware-interface-holds-person-objects",
            f"Not removing interface `{interface.name}` on `{vm.name}`: "
            "something a person added still points at it.",
        )
    _release_untagged_children(runner, interface)
    tenant_scope.get().guard_delete(runner.sync, interface)
    interface.delete()
    return True


def delete_virtualization_virtualmachine(runner, row):
    from virtualization.models import VirtualMachine

    vm = _one_by_name(VirtualMachine, str(row["name"]))
    if vm is None or vm == "ambiguous" or not _is_vmware_owned(runner, vm):
        return False
    # Deleting a virtual machine deletes its interfaces, disks and services and
    # what hangs off them. Anything a person added there keeps the VM.
    if vm_holds_person_objects(vm, vmware_owner_tag_slug(runner.sync.pk)):
        return _skip(
            runner,
            VM_MODEL,
            "vmware-vm-holds-person-objects",
            f"Not removing VMware virtual machine `{vm.name}`: something a "
            "person added still points at it or at one of its interfaces.",
        )
    for interface in vm.interfaces.all():
        _release_untagged_children(runner, interface)
    tenant_scope.get().guard_delete(runner.sync, vm)
    vm.delete()
    return True


def _cluster_still_used(cluster):
    """Whether anything still points at the cluster.

    Deleting a cluster clears a device's cluster and deletes or unscopes what is
    scoped to it (VLAN groups, prefixes). None of that is the sync's to change,
    so any such object keeps the cluster.
    """
    from django.contrib.contenttypes.models import ContentType
    from ipam.models import Prefix
    from ipam.models import VLANGroup

    if cluster.virtual_machines.exists() or cluster.devices.exists():
        return True
    cluster_type = ContentType.objects.get_for_model(cluster)
    return any(
        model.objects.filter(scope_type=cluster_type, scope_id=cluster.pk).exists()
        for model in (VLANGroup, Prefix)
    )


def _host_cluster(runner, row):
    """The cluster a host joins: the sync's own, created if this run has not yet.

    Rows can be split across branch items in any order, so a host does not rely
    on its cluster row having run first. A cluster a person made is not joined.
    """
    from virtualization.models import Cluster

    name = str(row.get("cluster") or "")
    if not name:
        return None
    cluster = _one_by_name(Cluster, name)
    if cluster is None:
        apply_virtualization_cluster(runner, {"name": name})
        cluster = _one_by_name(Cluster, name)
    if (
        cluster is None
        or cluster == "ambiguous"
        or not _is_vmware_owned(runner, cluster)
    ):
        return None
    return cluster


def _host_dependencies(runner, row):
    """Site, role and device type, ensured the way the device adapter does.

    An existing role or device type with the slug is used as it is, so this
    never renames one the device sync or a person owns.
    """
    from dcim.models import DeviceRole
    from dcim.models import DeviceType

    site = runner._ensure_site({"name": row["site"], "slug": row["site_slug"]})
    role = (
        DeviceRole.objects.filter(slug=_HOST_ROLE["slug"]).first()
        or DeviceRole.objects.filter(name__iexact=_HOST_ROLE["name"]).first()
    )
    if role is None:
        role = runner._ensure_role(dict(_HOST_ROLE))
    device_type = (
        DeviceType.objects.filter(
            manufacturer__slug=_HOST_MANUFACTURER["slug"],
            slug=_HOST_DEVICE_TYPE["slug"],
        )
        .select_related("manufacturer")
        .first()
    )
    if device_type is None:
        device_type = runner._ensure_device_type(
            {
                "manufacturer": _HOST_MANUFACTURER["name"],
                "manufacturer_slug": _HOST_MANUFACTURER["slug"],
                **_HOST_DEVICE_TYPE,
            }
        )
    return site, role, device_type


def host_needs_write(device, row):
    """Whether the sync's own host device differs from what Forward says."""
    return (
        getattr(device.site, "slug", None) != row["site_slug"]
        or getattr(device.cluster, "name", None) != (row.get("cluster") or None)
        or not (
            getattr(device.role, "slug", None) == _HOST_ROLE["slug"]
            or str(getattr(device.role, "name", "")).lower()
            == _HOST_ROLE["name"].lower()
        )
        or getattr(device.device_type, "slug", None) != _HOST_DEVICE_TYPE["slug"]
    )


def _one_device_by_name(name):
    from dcim.models import Device

    matches = list(Device.objects.filter(name__iexact=name).order_by("pk")[:2])
    if len(matches) > 1:
        return "ambiguous"
    return matches[0] if matches else None


def _detach_vms_outside(runner, device, cluster):
    """The sync's VMs on this host that are not in its new cluster lose the host
    first: NetBox requires a VM's host to be in the VM's cluster."""
    for vm in device.virtual_machines.exclude(cluster=cluster).filter(
        tags__slug=vmware_owner_tag_slug(runner.sync.pk)
    ):
        vm.snapshot()
        vm.device = None
        vm.save()


def _apply_esxi_host(runner, row):
    from dcim.models import Device

    name = str(row["name"])
    # NetBox's device name rule ignores case, so a person's `ESX07...` holds it.
    existing = _one_device_by_name(name)
    if existing == "ambiguous" or (
        existing is not None and not _is_vmware_owned(runner, existing)
    ):
        return _skip(
            runner,
            CLUSTER_MODEL,
            "vmware-host-held",
            f"Skipping ESXi host `{name}`: a device with that name exists that "
            "this sync did not make (a person, another sync or the device sync "
            "made it), so the sync leaves it alone and does not set its cluster.",
        )
    if existing is not None and not host_needs_write(existing, row):
        return "unchanged"
    site, role, device_type = _host_dependencies(runner, row)
    cluster = _host_cluster(runner, row)
    if existing is None:
        device = Device(
            name=name, site=site, role=role, device_type=device_type, cluster=cluster
        )
        device.full_clean()
        device.save()
        _tag_as_owned(runner, device)
        return True
    if existing.cluster_id != getattr(cluster, "pk", None):
        _detach_vms_outside(runner, existing, cluster)
    existing.snapshot()
    existing.site = site
    existing.role = role
    existing.device_type = device_type
    existing.cluster = cluster
    existing.full_clean()
    existing.save()
    return True


def _interface_releases():
    """What `_release_untagged_children` unassigns before an interface delete,
    so it survives the delete and does not keep the interface."""
    from dcim.models import MACAddress
    from ipam.models import IPAddress

    return (IPAddress, MACAddress)


def holds_person_objects(
    obj,
    *,
    released=(),
    own_tag=VMWARE_TAG_SLUG,
    owner_tag_prefix=_OWNER_TAG_PREFIX,
):
    """Whether anything that no VMware sync made points at the object
    (`person_objects.holds_person_objects`, with the VMware sync's tags by default)."""
    return _holds_person_objects(
        obj, own_tag=own_tag, owner_tag_prefix=owner_tag_prefix, released=released
    )


def _cascaded_children(interface, owner):
    """The addresses and MACs an interface delete takes with it: those this
    sync made (``owner``; any VMware sync's when no owner is given). The rest
    are unassigned first (`_release_untagged_children`)."""
    from dcim.models import MACAddress
    from django.contrib.contenttypes.models import ContentType
    from ipam.models import IPAddress

    assigned = {
        "assigned_object_type": ContentType.objects.get_for_model(interface),
        "assigned_object_id": interface.pk,
        "tags__slug": owner or VMWARE_TAG_SLUG,
    }
    for model in (IPAddress, MACAddress):
        yield from model.objects.filter(**assigned).distinct()


def interface_holds_person_objects(interface, owner=None, *, with_parent=False):
    """Whether removing the interface would remove or change what a person added.

    Something a person added to the interface; something a person attached to
    an address or MAC the delete would take with it (a journal entry, a tag, a
    Service using the address, another address's `nat_inside`, a device's
    primary IP); and, when the interface goes on its own (``with_parent`` False),
    an address on it that its virtual machine names as primary, which would
    leave the VM pointing at an address on no interface.
    """
    from django.contrib.contenttypes.models import ContentType
    from ipam.models import IPAddress

    if holds_person_objects(interface, released=_interface_releases()):
        return True
    parent = getattr(interface, "virtual_machine", None)
    if not with_parent and parent is not None:
        primaries = [pk for pk in (parent.primary_ip4_id, parent.primary_ip6_id) if pk]
        if (
            primaries
            and IPAddress.objects.filter(
                pk__in=primaries,
                assigned_object_type=ContentType.objects.get_for_model(interface),
                assigned_object_id=interface.pk,
            ).exists()
        ):
            return True
    return any(
        holds_person_objects(child) for child in _cascaded_children(interface, owner)
    )


def vm_holds_person_objects(vm, owner=None):
    """A VM is kept when it, or any interface its delete would take with it
    (or an address or MAC on one), holds something a person added; an
    interface of its own counts too."""
    if holds_person_objects(vm):
        return True
    return any(
        interface_holds_person_objects(interface, owner, with_parent=True)
        for interface in vm.interfaces.all()
    )


def _delete_esxi_host(runner, row):
    device = _one_device_by_name(str(row["name"]))
    if device is None or device == "ambiguous" or not _is_vmware_owned(runner, device):
        return False
    owner = vmware_owner_tag_slug(runner.sync.pk)
    if (
        holds_person_objects(device)
        or device.virtual_machines.exclude(tags__slug=owner).exists()
    ):
        return _skip(
            runner,
            CLUSTER_MODEL,
            "vmware-host-holds-person-objects",
            f"Not removing ESXi host `{device.name}`: something a person or "
            "another sync added still points at it.",
        )
    # This sync's own virtual machines on it lose their host first (NetBox
    # protects the relation); they stay in their cluster.
    for vm in device.virtual_machines.all():
        vm.snapshot()
        vm.device = None
        vm.save()
    tenant_scope.get().guard_delete(runner.sync, device)
    device.delete()
    return True


def delete_virtualization_cluster(runner, row):
    """Delete the sync's own cluster, and only once no virtual machine is in it.

    A virtual machine a person put in the cluster keeps it: NetBox would refuse
    the delete anyway, and the person's object is not the sync's to move.
    """
    from virtualization.models import Cluster

    if is_kubernetes_row(row):
        from .sync_kubernetes_apply import delete_kubernetes_row

        return delete_kubernetes_row(runner, row)
    if _is_host_row(row):
        return _delete_esxi_host(runner, row)
    cluster = _one_by_name(Cluster, str(row["name"]))
    if (
        cluster is None
        or cluster == "ambiguous"
        or not _is_vmware_owned(runner, cluster)
    ):
        return False
    if _cluster_still_used(cluster) or holds_person_objects(cluster):
        return _skip(
            runner,
            CLUSTER_MODEL,
            "vmware-cluster-still-holds-vms",
            f"Not removing VMware cluster `{cluster.name}`: it still holds "
            "virtual machines, devices or objects scoped to it, or something "
            "a person added points at it.",
        )
    tenant_scope.get().guard_delete(runner.sync, cluster)
    cluster.delete()
    return True
