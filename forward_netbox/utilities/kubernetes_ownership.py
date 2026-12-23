# Who owns what the Kubernetes step makes.
#
# Every Kubernetes object (cluster, VRF, prefix, IP address) and every node
# device the step placed carries two tags: `forward-kubernetes` (a Kubernetes
# step made it) and `forward-kubernetes-sync-<id>` (which sync's step). A sync
# updates and removes only what carries both of its own; anything else with the
# same key is held and counted.
#
# One writer per field (§9): on a node device carrying both tags, the step owns
# `cluster` and `role`, so the device sync leaves `role` alone there. A device
# with one tag, or none, has its role written by the device sync as before.
from .sync_kubernetes import KUBERNETES_OWNER_TAG_PREFIX
from .sync_kubernetes import kubernetes_owner_tag_slug
from .sync_kubernetes import KUBERNETES_TAG_SLUG

_NAME_CHUNK_SIZE = 500


def owned_by_sync(obj, sync_id) -> bool:
    """Whether this sync's Kubernetes step made the object: both tags, read now."""
    slugs = set(
        obj.tags.filter(
            slug__in=(KUBERNETES_TAG_SLUG, kubernetes_owner_tag_slug(sync_id))
        ).values_list("slug", flat=True)
    )
    return len(slugs) == 2


def owned_queryset(queryset, sync_id):
    """The objects in ``queryset`` carrying both of this sync's tags."""
    return queryset.filter(tags__slug=KUBERNETES_TAG_SLUG).filter(
        tags__slug=kubernetes_owner_tag_slug(sync_id)
    )


def carries_any_kubernetes_tag(obj) -> bool:
    return obj.tags.filter(slug__startswith=KUBERNETES_TAG_SLUG).exists()


def kubernetes_node_role_ids(names):
    """``{lowercased name: role id}`` for node devices whose role the step owns.

    A device carrying `forward-kubernetes` and some sync's
    `forward-kubernetes-sync-<id>`: the device sync leaves its role alone.
    Names match case-insensitively, as the device match does, and are looked
    up in chunks so a large estate stays under the database's parameter limit.
    """
    from dcim.models import Device
    from django.db.models.functions import Lower

    names = sorted({str(name).lower() for name in names or () if name})
    if not names:
        return {}
    tagged = Device.objects.filter(tags__slug=KUBERNETES_TAG_SLUG)
    # Estates with no Kubernetes node pay one indexed EXISTS, not a name scan.
    if not tagged.exists():
        return {}
    roles = {}
    for index in range(0, len(names), _NAME_CHUNK_SIZE):
        batch = names[index : index + _NAME_CHUNK_SIZE]
        queryset = (
            tagged.annotate(_forward_lname=Lower("name"))
            .filter(_forward_lname__in=batch)
            .filter(tags__slug__startswith=KUBERNETES_OWNER_TAG_PREFIX)
            .values_list("name", "role_id")
            .distinct()
        )
        for name, role_id in queryset:
            roles[str(name).lower()] = role_id
    return roles
