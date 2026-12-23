from django.core.exceptions import ObjectDoesNotExist

from ..ports.exceptions import ForwardDependencySkipError
from ..ports.exceptions import ForwardSearchError
from ..ports.tenancy import tenant_scope
from .sync_primitives import forget_lookup_object
from .sync_primitives import vlan_id_in_range
from .sync_primitives import vlan_id_out_of_range_message
from .sync_primitives import VLAN_ID_OUT_OF_RANGE_REASON


def _device_tag_ids(runner, device):
    cached = runner._device_tag_ids_cache.get(device.pk)
    if cached is None:
        cached = set(device.tags.values_list("pk", flat=True))
        runner._device_tag_ids_cache[device.pk] = cached
    return cached


def _device_has_tag(runner, device, tag):
    return tag.pk in _device_tag_ids(runner, device)


def _device_add_tag(runner, device, tag):
    if _device_has_tag(runner, device, tag):
        return False
    device.tags.add(tag)
    runner._device_tag_ids_cache.setdefault(device.pk, set()).add(tag.pk)
    return True


def _device_remove_tag(runner, device, tag):
    if not _device_has_tag(runner, device, tag):
        return False
    device.tags.remove(tag)
    runner._device_tag_ids_cache.setdefault(device.pk, set()).discard(tag.pk)
    return True


def delete_extras_taggeditem(runner, row):
    from extras.models import Tag

    device = runner._lookup_device_by_name(row.get("device"))
    tag = None
    if row.get("tag_slug"):
        tag = runner._get_unique_or_raise(Tag, {"slug": row.get("tag_slug")})
    if tag is None and row.get("tag"):
        tag = runner._get_unique_or_raise(Tag, {"name": row.get("tag")})
    if device is None or tag is None:
        return False
    return _device_remove_tag(runner, device, tag)


def delete_dcim_interface(runner, row):
    from dcim.models import Interface

    device = runner._lookup_device_by_name(row.get("device"))
    if device is None or not row.get("name"):
        return False
    return runner._delete_by_coalesce(
        Interface,
        [{"device": device, "name": row["name"]}],
    )


def delete_dcim_macaddress(runner, row):
    from dcim.models import MACAddress

    mac_address = row.get("mac_address") or row.get("mac")
    if not mac_address:
        return False
    return runner._delete_by_coalesce(
        MACAddress,
        [{"mac_address": mac_address}],
    )


def apply_extras_taggeditem(runner, row, *, preview=False):
    """Assign the feature tag, or - with ``preview`` - classify and write nothing.

    ``preview`` returns ``"creates"``, ``"updates"`` or ``"unchanged"`` for the
    one row and performs neither write this function normally makes. There are
    two, and only one of them is visible to a grep for ORM calls:

    * ``runner._upsert_values_from_defaults`` writes the ``Tag`` row itself. The
      preview runner overrides it with a lookup, the same treatment
      ``_ensure_vrf`` and ``_ensure_platform`` already get.
    * ``device.tags.add(tag)`` is an M2M write reached through a module-level
      helper rather than a ``runner.`` call, so the preview runner's firewall
      does NOT cover it. That is exactly why this function takes a flag instead
      of relying on the shim: the write has to be skipped here, by name.

    A tag NetBox does not have cannot already be assigned, so a row whose tag is
    absent classifies as a create rather than as unmeasured.
    """
    from extras.models import Tag

    try:
        device = runner._get_device_by_name(row["device"])
    except ObjectDoesNotExist as exc:
        key = (row["device"],)
        if runner._dependency_failed("dcim.device", key):
            raise ForwardDependencySkipError(
                f"Skipping feature tag `{row.get('tag')}` because dependency `dcim.device` failed for {key}.",
                model_string="extras.taggeditem",
                dependency="dcim.device",
                context={"device": row["device"], "tag": row.get("tag")},
                data=row,
            ) from exc
        raise ForwardSearchError(
            f"Unable to find device `{row['device']}` for feature tag `{row.get('tag')}`.",
            model_string="extras.taggeditem",
            context={"device": row["device"], "tag": row.get("tag")},
            data=row,
        ) from exc

    tag, _ = runner._upsert_values_from_defaults(
        "extras.taggeditem",
        Tag,
        values={
            "name": row["tag"],
            "slug": row["tag_slug"],
            "color": row["tag_color"],
        },
        # Match by slug first, then fall back to name: an existing NetBox tag
        # with the same name but a different slug (hand-created, or from an
        # older release) must be REUSED, not re-created — creating it fails the
        # unique-name constraint. Mirrors _ensure_scope_tag in sync_device.py.
        coalesce_sets=[("slug",), ("name",)],
    )
    if preview:
        if tag is None:
            # The preview runner's lookup found no such tag. NetBox cannot
            # already carry an assignment to a tag it does not have, so this is
            # a create - not an "unknown", and emphatically not an unchanged.
            return "creates"
        if not _device_has_tag(runner, device, tag):
            return "creates"
        # The assignment is already there. The apply would still rewrite the
        # `Tag` row if its name, slug or colour had drifted, and that is a write
        # this model's apply performs - so it is an update rather than a
        # no-change, and the preview runner reports it from the same comparator
        # the real upsert uses.
        return "updates" if runner.last_upsert_would_change else "unchanged"
    _device_add_tag(runner, device, tag)


def apply_dcim_macaddress(runner, row):
    from dcim.models import Interface
    from dcim.models import MACAddress

    try:
        device = runner._get_device_by_name(row["device"])
    except ObjectDoesNotExist as exc:
        key = (row["device"],)
        if runner._dependency_failed("dcim.device", key):
            raise ForwardDependencySkipError(
                f"Skipping MAC assignment because dependency `dcim.device` failed for {key}.",
                model_string="dcim.macaddress",
                dependency="dcim.device",
                context={
                    "device": row["device"],
                    "interface": row.get("interface"),
                },
                data=row,
            ) from exc
        raise ForwardSearchError(
            f"Unable to find device `{row['device']}` for MAC assignment.",
            model_string="dcim.macaddress",
            context={"device": row["device"], "interface": row.get("interface")},
            data=row,
        ) from exc
    interface = runner._lookup_interface(device, row["interface"])
    if interface is None:
        key = (device.name, row["interface"])
        if runner._dependency_failed("dcim.interface", key):
            raise ForwardDependencySkipError(
                f"Skipping MAC assignment because dependency `dcim.interface` failed for {key}.",
                model_string="dcim.macaddress",
                dependency="dcim.interface",
                context={"device": device.name, "interface": row["interface"]},
                data=row,
            )
        runner._record_aggregated_skip_warning(
            model_string="dcim.macaddress",
            reason="missing-interface",
            warning_message=(
                f"Skipping MAC address `{row['mac']}` on `{device.name}` "
                f"`{row['interface']}` because the target interface was not imported."
            ),
        )
        return False
    runner._upsert_values_from_defaults(
        "dcim.macaddress",
        MACAddress,
        values={
            "mac_address": row["mac"],
            "assigned_object_type": runner._content_type_for(Interface),
            "assigned_object_id": interface.pk,
        },
        coalesce_sets=runner._coalesce_sets_for(
            "dcim.macaddress",
            [("mac_address",)],
        ),
    )


def _interface_untagged_vlan(runner, device, row):
    from ipam.models import VLAN

    vid = row.get("untagged_vlan")
    if vid in (None, ""):
        return False, None
    try:
        vid = int(vid)
    except (TypeError, ValueError):
        runner._record_aggregated_skip_warning(
            model_string="dcim.interface",
            reason="invalid-untagged-vlan",
            warning_message=(
                f"Skipping untagged VLAN assignment for interface `{row.get('name')}` "
                f"on `{device.name}` because VLAN ID `{row.get('untagged_vlan')}` "
                "is not a valid integer."
            ),
        )
        return False, None
    if vlan_id_in_range(vid) is None:
        # The interface is still applied; only the VLAN NetBox cannot store is
        # left unset. Without this the row read as "VLAN not imported".
        runner._record_aggregated_skip_warning(
            model_string="dcim.interface",
            reason=VLAN_ID_OUT_OF_RANGE_REASON,
            warning_message=vlan_id_out_of_range_message(
                vid,
                f"untagged VLAN assignment for interface `{row.get('name')}` "
                f"on `{device.name}`",
            ),
        )
        return False, None
    if vid == 1:
        # VID 1 is the implicit access default: forward_vlans.nqe intentionally
        # does not import VLAN 1 (NetBox represents an unset untagged_vlan as
        # VLAN 1), so leave the interface untagged_vlan unset and skip silently
        # rather than warning that VLAN 1 "was not imported".
        return False, None
    vlan = runner._get_unique_or_raise(VLAN, {"site": device.site, "vid": vid})
    if vlan is None:
        runner._record_aggregated_skip_warning(
            model_string="dcim.interface",
            reason="missing-untagged-vlan",
            warning_message=(
                f"Skipping untagged VLAN `{vid}` assignment for interface "
                f"`{row.get('name')}` on `{device.name}` because the VLAN was not imported "
                f"for site `{device.site}`."
            ),
        )
        return False, None
    return True, vlan


def stale_cross_site_untagged_vlan(runner, existing, device):
    """True when `existing` holds an untagged VLAN NetBox will not accept.

    NetBox refuses an untagged VLAN that belongs to a site other than the
    interface's device (`untagged-vlan-outside-device-site`). The plugin leaves
    that state behind when a device moves sites, and then every later sync that
    changes ANY field of the interface is refused on a VLAN the row never
    mentions. Forward is the source of truth for the VLAN: when a row does not
    supply a valid one for the device's site, the old site's VLAN cannot be
    kept, so the caller clears it.

    One lookup per distinct VLAN per run, cached on the runner.
    """
    vlan_id = getattr(existing, "untagged_vlan_id", None)
    if vlan_id is None or device.site_id is None:
        return False
    cache = runner.__dict__.setdefault("_vlan_site_cache", {})
    if vlan_id not in cache:
        from ipam.models import VLAN

        cache[vlan_id] = (
            VLAN.objects.filter(pk=vlan_id).values_list("site_id", flat=True).first()
        )
    vlan_site_id = cache[vlan_id]
    return vlan_site_id is not None and vlan_site_id != device.site_id


def apply_dcim_interface(runner, row):
    from dcim.models import Interface

    try:
        device = runner._get_device_by_name(row["device"])
    except ObjectDoesNotExist as exc:
        key = (row["device"],)
        if runner._dependency_failed("dcim.device", key):
            raise ForwardDependencySkipError(
                f"Skipping interface `{row.get('name')}` because dependency `dcim.device` failed for {key}.",
                model_string="dcim.interface",
                dependency="dcim.device",
                context={"device": row["device"], "name": row.get("name")},
                data=row,
            ) from exc
        raise ForwardSearchError(
            f"Unable to find device `{row['device']}` for interface `{row.get('name')}`.",
            model_string="dcim.interface",
            context={"device": row["device"], "name": row.get("name")},
            data=row,
        ) from exc
    defaults = {
        "device": device,
        "name": row["name"],
        "type": row["type"],
        "enabled": row["enabled"],
    }
    if row.get("mtu") not in ("", None):
        defaults["mtu"] = row["mtu"]
    if row.get("speed") not in ("", None):
        defaults["speed"] = row["speed"]
    description = row.get("description")
    if description not in (None, ""):
        defaults["description"] = description
    if row.get("mode") in {"access", "tagged"}:
        defaults["mode"] = row["mode"]
        found_vlan, vlan = _interface_untagged_vlan(runner, device, row)
        if found_vlan:
            defaults["untagged_vlan"] = vlan
    existing_interface = runner._lookup_interface(device, row["name"])
    if (
        "untagged_vlan" not in defaults
        and existing_interface is not None
        and stale_cross_site_untagged_vlan(runner, existing_interface, device)
    ):
        defaults["untagged_vlan"] = None
    # Same rule as the bulk path: a top-level non-virtual row for an interface
    # NetBox still holds as a subinterface drops the stale parent link (only a
    # virtual interface, or one bound to a channel of its parent, may have one).
    if (
        existing_interface is not None
        and existing_interface.parent_id is not None
        and not row.get("parent")
        and row["type"] != "virtual"
        and getattr(existing_interface, "channel_id", None) is None
    ):
        defaults["parent"] = None
    if row["type"] == "lag" and existing_interface is not None:
        existing_cable = getattr(existing_interface, "cable", None)
        if existing_cable is not None:
            runner.logger.log_warning(
                f"Removing existing cable from LAG interface `{row['name']}` on device `{device.name}` before updating interface type.",
                obj=runner.sync,
            )
            tenant_scope.get().guard_delete(runner.sync, existing_cable)
            existing_cable.delete()
            forget_lookup_object(runner, existing_interface)
    if row.get("lag"):
        if row["lag"] == row["name"]:
            raise ForwardSearchError(
                f"Interface `{row['name']}` on device `{device.name}` cannot be its own LAG parent.",
                model_string="dcim.interface",
                context={
                    "device": device.name,
                    "name": row["name"],
                    "lag": row["lag"],
                },
                data=row,
            )
        create_values = {
            "device": device,
            "name": row["lag"],
            "type": "lag",
            "enabled": True,
            "mtu": None,
            "description": "",
            "speed": None,
        }
        update_values = {
            "device": device,
            "name": row["lag"],
            "type": "lag",
            # Do NOT force enabled here: the LAG parent's own interface row carries
            # Forward's operStatus-derived enabled. Forcing True on the member-ensure
            # update fights that row (parent often reports operStatus DOWN), so every
            # sync flip-flops enabled True<->False — perpetual churn. Existence +
            # type=lag is all the member needs; enabled follows the parent's own row.
        }
        lag, _ = runner._upsert_row(
            "dcim.interface",
            Interface,
            row={"device": device, "name": row["lag"]},
            create_values=create_values,
            update_values=update_values,
            coalesce_sets=runner._coalesce_sets_for(
                "dcim.interface",
                [("device", "name")],
            ),
        )
        defaults["lag"] = lag
    if row.get("parent"):
        # A subinterface row. `(device, name)` is the identity, so a row named
        # like a top-level interface would rewrite it: skip, never overwrite.
        # A missing parent is not synthesised (unlike a LAG): the subinterface
        # is skipped and its IPs skip with it. Mirrors the bulk path.
        if existing_interface is not None and existing_interface.parent_id is None:
            raise ForwardDependencySkipError(
                f"Skipping subinterface `{row['name']}` on device `{device.name}` "
                "because a top-level interface already has that name.",
                model_string="dcim.interface",
                dependency="dcim.interface",
                reason="subinterface-name-taken-by-parentless-interface",
                netbox_pk=existing_interface.pk,
                context={"device": device.name, "name": row["name"]},
                data=row,
            )
        parent = runner._lookup_interface(device, row["parent"])
        if parent is None or parent.pk == getattr(existing_interface, "pk", None):
            raise ForwardDependencySkipError(
                f"Skipping subinterface `{row['name']}` on device `{device.name}` "
                f"because its parent interface `{row['parent']}` was not found.",
                model_string="dcim.interface",
                dependency="dcim.interface",
                reason="subinterface-parent-not-found",
                netbox_pk=getattr(existing_interface, "pk", None),
                context={"device": device.name, "name": row["name"]},
                data=row,
            )
        defaults["parent"] = parent
    runner._upsert_values_from_defaults(
        "dcim.interface",
        Interface,
        values=defaults,
        coalesce_sets=runner._coalesce_sets_for(
            "dcim.interface",
            [("device", "name")],
        ),
    )
