# Writes for the opt-in Kubernetes sync.
#
# The rows are planned by `sync_kubernetes_fetch` and travel in the
# `virtualization.cluster` workload with a `kind` starting `kubernetes-`, so they
# are applied after the device sync's devices, interfaces and addresses, inside
# the sync branch, one row at a time (`sync_vmware_apply` dispatches here):
#
#   kubernetes-cluster  {name}                         a Kubernetes cluster
#   kubernetes-node     {name, cluster, role}          a node device's cluster/role
#   kubernetes-vrf      {name}                         the cluster's VRF
#   kubernetes-prefix   {name: prefix, vrf}            a pod block
#   kubernetes-address  {name: address, vrf, description}  a service address
#
# Ownership (§10): every object carries `forward-kubernetes` and the sync's own
# `forward-kubernetes-sync-<id>`. A sync updates and removes only what carries
# both of its own; a person's or another sync's object with the same key is held:
# skipped, counted, never written. A node device is claimed only when it carries
# no Kubernetes tag and no cluster; one a person placed in a cluster is held.
#
# Removals (§11) are only prefixes and addresses, planned by the fetch from a
# measured result; this module re-checks ownership and anything a person
# attached before each delete. A cluster, a VRF, the cluster type and a node's
# cluster are never removed here.
from ..ports.tenancy import tenant_scope
from .kubernetes_ownership import carries_any_kubernetes_tag
from .kubernetes_ownership import owned_by_sync
from .sync_kubernetes import KUBERNETES_CLUSTER_TYPE
from .sync_kubernetes import KUBERNETES_OWNER_TAG_PREFIX
from .sync_kubernetes import kubernetes_owner_tag_slug
from .sync_kubernetes import KUBERNETES_TAG_SLUG

CLUSTER_KIND = "kubernetes-cluster"
NODE_KIND = "kubernetes-node"
VRF_KIND = "kubernetes-vrf"
PREFIX_KIND = "kubernetes-prefix"
ADDRESS_KIND = "kubernetes-address"
_WORKLOAD_MODEL = "virtualization.cluster"

_TAG_NAME = "Forward Kubernetes"
_TAG_COLOR = "326ce5"
_ROLE_COLOR = "326ce5"


def _tags(runner):
    from extras.models import Tag

    tag, _created = Tag.objects.get_or_create(
        slug=KUBERNETES_TAG_SLUG,
        defaults={
            "name": _TAG_NAME,
            "color": _TAG_COLOR,
            "description": (
                "Made by the Forward Kubernetes sync, which updates and removes "
                "only objects that carry this tag and its own sync tag."
            ),
        },
    )
    sync_id = runner.sync.pk
    owner, _created = Tag.objects.get_or_create(
        slug=kubernetes_owner_tag_slug(sync_id),
        defaults={
            "name": f"Forward Kubernetes sync {int(sync_id)}",
            "color": _TAG_COLOR,
        },
    )
    return tag, owner


def _tag_as_owned(runner, obj):
    obj.tags.add(*_tags(runner))


def _owned(runner, obj):
    return owned_by_sync(obj, runner.sync.pk)


def _held(runner, reason, message):
    runner._record_aggregated_skip_warning(
        model_string=_WORKLOAD_MODEL, reason=reason, warning_message=message
    )
    return False


def _one(model, **filters):
    matches = list(model.objects.filter(**filters).order_by("pk")[:2])
    if len(matches) > 1:
        return "ambiguous"
    return matches[0] if matches else None


def _cluster_type():
    from virtualization.models import ClusterType

    cluster_type, _created = ClusterType.objects.get_or_create(
        slug=KUBERNETES_CLUSTER_TYPE["slug"],
        defaults={"name": KUBERNETES_CLUSTER_TYPE["name"]},
    )
    return cluster_type


def _apply_cluster(runner, row):
    from virtualization.models import Cluster

    name = str(row["name"])
    cluster = _one(Cluster, name=name)
    if cluster is None:
        cluster = Cluster(name=name, type=_cluster_type())
        cluster.full_clean()
        cluster.save()
        _tag_as_owned(runner, cluster)
        return True
    if cluster == "ambiguous" or not _owned(runner, cluster):
        return _held(
            runner,
            "kubernetes-cluster-held",
            f"Skipping Kubernetes cluster `{name}`: a cluster with that name exists "
            "that this sync's Kubernetes step did not make, so it is left alone.",
        )
    return "unchanged"


def _own_cluster(runner, name):
    """This sync's own cluster `name`, created when this run has not yet."""
    from virtualization.models import Cluster

    cluster = _one(Cluster, name=name)
    if cluster is None:
        _apply_cluster(runner, {"name": name})
        cluster = _one(Cluster, name=name)
    if cluster is None or cluster == "ambiguous" or not _owned(runner, cluster):
        return None
    return cluster


def _role(name):
    from dcim.models import DeviceRole
    from django.utils.text import slugify

    role = DeviceRole.objects.filter(name__iexact=name).first()
    if role is None:
        role = DeviceRole.objects.filter(slug=slugify(name)).first()
    if role is None:
        role = DeviceRole(name=name, slug=slugify(name), color=_ROLE_COLOR)
        role.full_clean()
        role.save()
    return role


def _node_claimable(runner, device):
    """This sync's own node, or a device no Kubernetes step and no person placed."""
    if _owned(runner, device):
        return True
    return device.cluster_id is None and not carries_any_kubernetes_tag(device)


def _apply_node(runner, row):
    from dcim.models import Device

    name = str(row["name"])
    device = _one(Device, name__iexact=name)
    if device is None:
        return _held(
            runner,
            "kubernetes-node-missing",
            f"Skipping Kubernetes node `{name}`: no NetBox device has that name "
            "(the device sync did not write it).",
        )
    if device == "ambiguous" or not _node_claimable(runner, device):
        return _held(
            runner,
            "kubernetes-node-held",
            f"Skipping Kubernetes node `{name}`: a person or another sync placed "
            "it, so its cluster and role are left alone.",
        )
    cluster = _own_cluster(runner, str(row.get("cluster") or ""))
    if cluster is None:
        return _held(
            runner,
            "kubernetes-node-cluster-held",
            f"Skipping Kubernetes node `{name}`: its cluster `{row.get('cluster')}` "
            "is not one this sync made.",
        )
    role = _role(row["role"]) if row.get("role") else None
    owned = _owned(runner, device)
    if (
        owned
        and device.cluster_id == cluster.pk
        and (role is None or device.role_id == role.pk)
    ):
        return "unchanged"
    device.snapshot()
    device.cluster = cluster
    if role is not None:
        device.role = role
    device.full_clean()
    device.save()
    if not owned:
        _tag_as_owned(runner, device)
    return True


def _own_vrf(runner, name):
    from ipam.models import VRF

    vrf = _one(VRF, name=name)
    if vrf is None or vrf == "ambiguous" or not _owned(runner, vrf):
        return None
    return vrf


def _apply_vrf(runner, row):
    from ipam.models import VRF

    name = str(row["name"])
    vrf = _one(VRF, name=name)
    if vrf is None:
        vrf = VRF(name=name, description="Kubernetes cluster (Forward)")
        vrf.full_clean()
        vrf.save()
        _tag_as_owned(runner, vrf)
        return True
    if vrf == "ambiguous" or not _owned(runner, vrf):
        return _held(
            runner,
            "kubernetes-vrf-held",
            f"Skipping Kubernetes VRF `{name}`: a VRF with that name exists that "
            "this sync's Kubernetes step did not make.",
        )
    return "unchanged"


def _vrf_for(runner, row):
    vrf = _own_vrf(runner, str(row.get("vrf") or ""))
    if vrf is None:
        _apply_vrf(runner, {"name": str(row.get("vrf") or "")})
        vrf = _own_vrf(runner, str(row.get("vrf") or ""))
    return vrf


def _apply_prefix(runner, row):
    from ipam.models import Prefix

    vrf = _vrf_for(runner, row)
    if vrf is None:
        return _held(
            runner,
            "kubernetes-prefix-held",
            f"Skipping Kubernetes pod block `{row['name']}`: VRF `{row.get('vrf')}` "
            "is not one this sync made.",
        )
    prefix = _one(Prefix, prefix=row["name"], vrf=vrf)
    if prefix is None:
        prefix = Prefix(prefix=row["name"], vrf=vrf, description="Kubernetes pod block")
        prefix.full_clean()
        prefix.save()
        _tag_as_owned(runner, prefix)
        return True
    if prefix == "ambiguous" or not _owned(runner, prefix):
        return _held(
            runner,
            "kubernetes-prefix-held",
            f"Skipping Kubernetes pod block `{row['name']}`: one in VRF "
            f"`{vrf.name}` exists that this sync did not make.",
        )
    return "unchanged"


def _apply_address(runner, row):
    from ipam.models import IPAddress

    vrf = _vrf_for(runner, row)
    if vrf is None:
        return _held(
            runner,
            "kubernetes-address-held",
            f"Skipping Kubernetes service address `{row['name']}`: VRF "
            f"`{row.get('vrf')}` is not one this sync made.",
        )
    description = str(row.get("description") or "")[:200]
    address = _one(IPAddress, address=row["name"], vrf=vrf)
    if address is None:
        address = IPAddress(address=row["name"], vrf=vrf, description=description)
        address.full_clean()
        address.save()
        _tag_as_owned(runner, address)
        return True
    if address == "ambiguous" or not _owned(runner, address):
        return _held(
            runner,
            "kubernetes-address-held",
            f"Skipping Kubernetes service address `{row['name']}`: one in VRF "
            f"`{vrf.name}` exists that this sync did not make.",
        )
    if address.description == description:
        return "unchanged"
    address.snapshot()
    address.description = description
    address.full_clean()
    address.save()
    return True


_APPLY = {
    CLUSTER_KIND: _apply_cluster,
    NODE_KIND: _apply_node,
    VRF_KIND: _apply_vrf,
    PREFIX_KIND: _apply_prefix,
    ADDRESS_KIND: _apply_address,
}


def apply_kubernetes_row(runner, row):
    handler = _APPLY.get(row.get("kind"))
    if handler is None:
        return _held(
            runner,
            "kubernetes-row-unknown",
            f"Skipping a Kubernetes row of unknown kind `{row.get('kind')}`.",
        )
    return handler(runner, row)


def holds_kubernetes_person_objects(obj):
    """Whether anything that no Kubernetes step made points at the object: a
    journal entry, a tag a person added, a service using an address, any
    reverse or generic relation."""
    from .person_objects import holds_person_objects

    return holds_person_objects(
        obj,
        own_tag=KUBERNETES_TAG_SLUG,
        owner_tag_prefix=KUBERNETES_OWNER_TAG_PREFIX,
    )


def delete_kubernetes_row(runner, row):
    """Remove one of this sync's own prefixes or addresses, and nothing else."""
    from ipam.models import IPAddress
    from ipam.models import Prefix

    kind = row.get("kind")
    if kind == PREFIX_KIND:
        model, field = Prefix, "prefix"
    elif kind == ADDRESS_KIND:
        model, field = IPAddress, "address"
    else:
        # A cluster, a VRF, a node's cluster: never removed by a run.
        return False
    vrf = _own_vrf(runner, str(row.get("vrf") or ""))
    if vrf is None:
        return False
    obj = _one(model, **{field: row["name"], "vrf": vrf})
    if obj is None or obj == "ambiguous" or not _owned(runner, obj):
        return False
    if holds_kubernetes_person_objects(obj):
        return _held(
            runner,
            "kubernetes-removal-held",
            f"Not removing Kubernetes {field} `{row['name']}`: something a person "
            "added still points at it.",
        )
    tenant_scope.get().guard_delete(runner.sync, obj)
    obj.delete()
    return True
