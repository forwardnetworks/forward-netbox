# Which routing rows a device delete may release, and whose rows they are. Scope
# reconciliation's duplicate repair and the device cascade delete both read these; they
# moved here from those two modules so neither imports the other.
# The only rows the duplicate repair deletes on its own to free the newer
# device: routing rows the sync itself builds per device, which the next sync
# rebuilds against the surviving device. Anything else that protects the newer
# device still refuses the delete. Pinned by tests in both directions.
SITE_RELABEL_RELEASABLE_ROUTING_MODELS = frozenset(
    {
        "netbox_routing.bgppeeraddressfamily",
        "netbox_routing.bgppeer",
        "netbox_routing.bgpscope",
        # Built per scope by the sync; PROTECTs its BGPScope, so a scope that
        # still has one could not be released and refused the device delete.
        "netbox_routing.bgpaddressfamily",
        "netbox_routing.bgprouter",
        "netbox_routing.ospfinterface",
        "netbox_routing.ospfinstance",
        # Built from a BGPPeer this sync owns, one-to-one, PROTECTing it - so
        # deleting an allowlisted BGPPeer that still has a session fails
        # unless this is released first too. See `_delete_releasable_object`.
        "netbox_peering_manager.peeringsession",
    }
)


# What a manual device delete may remove to get past a PROTECT: a routing row
# (the `netbox_routing` app, plus the rows the duplicate repair already
# releases, which include a peering-manager session that PROTECTs a BGP peer)
# that hangs off one of the devices being deleted and no other. A BGP peer on a
# different device that merely uses a deleted device's address as its neighbour
# also protects that address, and is not this device's to remove: Django names
# it as a blocker all the same. Everything else, including any other plugin's
# rows, still refuses.
ROUTING_APPS = ("netbox_routing", "netbox_peering_manager")


_OWNER_WALK_DEPTH = 6


def is_releasable_routing_row(label):
    return label.startswith("netbox_routing.") or (
        label in SITE_RELABEL_RELEASABLE_ROUTING_MODELS
    )


def owning_device_ids(row, _depth=0, _cache=None):
    """The devices a routing row hangs off, found by following its own links.

    Empty means the owner could not be established, which the caller treats as
    "not this delete's to remove". Only links to a device, an interface, a
    virtual device context or another routing row are followed: an address or
    a VRF a row merely refers to says nothing about whose row it is. A link is
    checked against its target model before it is read, so an address or an
    ASN is never fetched, and a row reached twice is walked once.
    """
    from dcim.models import Device
    from dcim.models import Interface
    from dcim.models import VirtualDeviceContext
    from django.contrib.contenttypes.fields import GenericForeignKey

    if isinstance(row, Device):
        return {row.pk}
    if isinstance(row, (Interface, VirtualDeviceContext)):
        return {row.device_id} if row.device_id else set()
    if _depth >= _OWNER_WALK_DEPTH or row._meta.app_label not in ROUTING_APPS:
        return set()
    _cache = {} if _cache is None else _cache
    key = (row._meta.label_lower, row.pk)
    if key in _cache:
        return _cache[key]
    _cache[key] = set()  # a cycle contributes nothing the first visit won't
    owners = set()
    for field in row._meta.get_fields():
        if isinstance(field, GenericForeignKey):
            target = getattr(row, field.name, None)
        elif (
            field.concrete
            and (field.many_to_one or field.one_to_one)
            and not field.auto_created
            and _follows(field.related_model)
        ):
            target = getattr(row, field.name, None)
        else:
            continue
        if target is None:
            continue
        owners |= owning_device_ids(target, _depth + 1, _cache)
    _cache[key] = owners
    return owners


def _follows(model):
    from dcim.models import Device
    from dcim.models import Interface
    from dcim.models import VirtualDeviceContext

    return model in (Device, Interface, VirtualDeviceContext) or (
        model._meta.app_label in ROUTING_APPS
    )
