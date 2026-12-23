from ipaddress import ip_interface

from django.core.exceptions import ObjectDoesNotExist
from rq.timeouts import JobTimeoutException

from ..ports.exceptions import ForwardDependencySkipError
from ..ports.exceptions import ForwardSearchError
from ..ports.tenancy import tenant_scope
from ..ports.writer_constants import UNOWNED_PRIMARY_IP_HOLDER_REASON
from ..ports.writer_services import exclude_context_copies
from ..ports.writer_services import record_issue
from ..ports.writer_services import role_for_new_address
from .sync_primitives import record_vlan_row_out_of_range
from .sync_primitives import vlan_id_in_range


def delete_ipam_vlan(runner, row):
    from ipam.models import VLAN

    site = None
    if row.get("site_slug"):
        from dcim.models import Site

        site = runner._get_unique_or_raise(Site, {"slug": row["site_slug"]})
    if site is None and row.get("site"):
        from dcim.models import Site

        site = runner._get_unique_or_raise(Site, {"name": row["site"]})
    # A VLAN id NetBox cannot store was skipped on apply, so NetBox holds no
    # such VLAN and there is nothing to delete.
    vid = vlan_id_in_range(row.get("vid"))
    if site is None or vid is None:
        return False
    return runner._delete_by_coalesce(
        VLAN,
        [{"site": site, "vid": vid}],
    )


def delete_ipam_vrf(runner, row):
    from ipam.models import VRF

    lookups = []
    if row.get("rd"):
        lookups.append({"rd": row["rd"]})
    if row.get("name"):
        lookups.append({"name": row["name"]})
    return runner._delete_by_coalesce(VRF, lookups)


def delete_ipam_prefix(runner, row):
    from ipam.models import Prefix
    from ipam.models import VRF

    vrf = None
    if row.get("vrf"):
        vrf = runner._get_unique_or_raise(VRF, {"name": row["vrf"]})
        if vrf is None:
            return False
    lookups = []
    if row.get("prefix") and vrf is not None:
        lookups.append({"prefix": row["prefix"], "vrf": vrf})
    elif row.get("prefix"):
        lookups.append({"prefix": row["prefix"], "vrf__isnull": True})
    return runner._delete_by_coalesce(Prefix, lookups)


def delete_ipam_ipaddress(runner, row):
    from ipam.models import IPAddress
    from ipam.models import VRF

    vrf = None
    if row.get("vrf"):
        vrf = runner._get_unique_or_raise(VRF, {"name": row["vrf"]})
    lookups = []
    if row.get("address") and vrf is not None:
        lookups.append({"address": row["address"], "vrf": vrf})
    if row.get("address"):
        lookups.append({"address": row["address"]})
    return runner._delete_by_coalesce(IPAddress, lookups)


def delete_ipam_fhrpgroup(runner, row):
    from dcim.models import Interface
    from ipam.models import FHRPGroup
    from ipam.models import FHRPGroupAssignment
    from ipam.models import IPAddress

    group = _lookup_fhrp_group(runner, row)
    if group is None:
        return False
    device = runner._lookup_device_by_name(row.get("device"))
    interface = (
        runner._lookup_interface(device, row.get("interface")) if device else None
    )
    deleted = False
    if interface is not None:
        assignment = FHRPGroupAssignment.objects.filter(
            interface_type=runner._content_type_for(Interface),
            interface_id=interface.pk,
            group=group,
        ).first()
        if assignment is not None:
            tenant_scope.get().guard_delete(runner.sync, assignment)
            assignment.delete()
            deleted = True

    if not FHRPGroupAssignment.objects.filter(group=group).exists():
        vrf = _fhrp_vrf(runner, row)
        ip_address = runner._get_unique_or_raise(
            IPAddress,
            {
                "address": row.get("address"),
                "vrf": vrf,
            },
        )
        # Only delete the VIP if it actually belongs to THIS group. A virtual IP
        # shared across two FHRP groups stays attached to the other group, so
        # removing this group must not delete the other group's VIP.
        fhrp_ct = runner._content_type_for(FHRPGroup)
        if (
            ip_address is not None
            and ip_address.assigned_object_type_id == fhrp_ct.pk
            and ip_address.assigned_object_id == group.pk
        ):
            tenant_scope.get().guard_delete(runner.sync, ip_address)
            ip_address.delete()
            deleted = True
        tenant_scope.get().guard_delete(runner.sync, group)
        group.delete()
        deleted = True
    return deleted


def apply_ipam_vlan(runner, row):
    # Checked before the site is ensured: a row NetBox cannot store creates nothing.
    vid = vlan_id_in_range(row.get("vid"))
    if vid is None:
        record_vlan_row_out_of_range(runner, row)
        return False
    site = (
        runner._ensure_site({"name": row["site"], "slug": row["site_slug"]})
        if row.get("site")
        else None
    )
    runner._ensure_vlan(
        vid=vid,
        name=row["name"],
        status=row["status"],
        site=site,
    )


def apply_ipam_vrf(runner, row):
    runner._ensure_vrf(row)


def apply_ipam_prefix(runner, row):
    from ipam.models import Prefix

    vrf = (
        runner._ensure_vrf(
            {
                "name": row["vrf"],
                "rd": None,
                "description": "",
                "enforce_unique": False,
            },
            update_existing=False,
        )
        if row.get("vrf")
        else None
    )
    coalesce_lookups = (
        [{"prefix": row["prefix"], "vrf": vrf}]
        if vrf is not None
        else [{"prefix": row["prefix"], "vrf__isnull": True}]
    )
    values = {
        "prefix": row["prefix"],
        "vrf": vrf,
        "status": row["status"],
    }
    _, created, changed = runner._coalesce_upsert(
        "ipam.prefix",
        Prefix,
        coalesce_lookups=coalesce_lookups,
        create_values=values,
        update_values=values,
        return_change=True,
    )
    return True if created or changed else "unchanged"


def _fhrp_vrf(runner, row):
    return (
        runner._ensure_vrf(
            {
                "name": row["vrf"],
                "rd": None,
                "description": "",
                "enforce_unique": False,
            },
            update_existing=False,
        )
        if row.get("vrf")
        else None
    )


def _fhrp_group_name(row):
    protocol = str(row.get("protocol") or "fhrp").strip().lower()
    group_id = str(row.get("group_id") or "").strip()
    address = str(row.get("address") or "").split("/", 1)[0]
    vrf = str(row.get("vrf") or "").strip()
    parts = [protocol, group_id]
    if vrf:
        parts.append(vrf)
    if address:
        parts.append(address)
    return "-".join(part for part in parts if part)[:100]


def _fhrp_vip_role(protocol):
    protocol = str(protocol or "").strip().lower()
    if protocol in {"vrrp2", "vrrp3"}:
        return "vrrp"
    return protocol or "vip"


def _lookup_fhrp_group(runner, row):
    from ipam.models import FHRPGroup

    return runner._get_unique_or_raise(
        FHRPGroup,
        {
            "protocol": row.get("protocol") or "hsrp",
            "group_id": int(row["group_id"]),
            "name": _fhrp_group_name(row),
        },
    )


def _find_fhrp_group_by_vip(runner, host_ip, vrf, protocol, group_id):
    """Return the FHRPGroup that currently owns the VIP at host_ip/vrf, or None.

    Used as a pre-lookup in apply_ipam_fhrpgroup so that name changes (e.g.
    VRF now present in NQE where it was absent before) don't produce a spurious
    create+delete cycle: we find the existing group via its stable VIP assignment
    instead of its mutable name field.
    """
    from ipam.models import FHRPGroup
    from ipam.models import IPAddress

    existing_ip = runner._get_unique_or_raise(
        IPAddress,
        {"address__net_host": host_ip, "vrf": vrf},
    )
    if existing_ip is None:
        return None
    ct = runner._content_type_for(FHRPGroup)
    if existing_ip.assigned_object_type_id != ct.pk:
        return None
    return FHRPGroup.objects.filter(
        pk=existing_ip.assigned_object_id,
        protocol=protocol,
        group_id=group_id,
    ).first()


def _ensure_fhrp_vip(runner, row, *, group, vrf, protocol, preview=False):
    """Attach the virtual IP, or - with ``preview`` - say what would happen.

    Under ``preview`` returns ``"creates"``, ``"updates"``, ``"unchanged"`` or
    ``False``, and performs neither of this function's two DIRECT saves. Both
    are outside any ``runner.`` call, so the preview runner's firewall does not
    reach them - the same shape as cables.

    The two skip paths keep their meaning: a VIP already owned by ANOTHER FHRP
    group is a legitimate shared VIP and still lets the group and assignment
    proceed, and a VIP owned by some other kind of object is a conflict the
    apply refuses.
    """
    from ipam.models import FHRPGroup
    from ipam.models import IPAddress

    desired_assigned_object_type = runner._content_type_for(FHRPGroup)
    desired_assigned_object_id = group.pk
    desired_role = _fhrp_vip_role(protocol)
    host_ip = str(ip_interface(row["address"]).ip)
    existing = runner._get_unique_or_raise(
        IPAddress,
        {"address__net_host": host_ip, "vrf": vrf},
    )
    if existing is None:
        if preview:
            return "creates"
        ip_address = IPAddress(
            address=row["address"],
            vrf=vrf,
            status=row["status"],
            role=desired_role,
            assigned_object_type=desired_assigned_object_type,
            assigned_object_id=desired_assigned_object_id,
        )
        ip_address.full_clean()
        ip_address.save()
        return True

    current_type_id = existing.assigned_object_type_id
    current_object_id = existing.assigned_object_id
    is_unassigned = current_type_id is None and current_object_id is None
    is_same_fhrp_group = (
        current_type_id == desired_assigned_object_type.pk
        and current_object_id == desired_assigned_object_id
    )
    if not is_unassigned and not is_same_fhrp_group:
        existing_on_other_fhrp_group = (
            current_type_id == desired_assigned_object_type.pk
        )
        if existing_on_other_fhrp_group:
            # Two distinct FHRP groups (different group_id) legitimately share a
            # virtual IP. NetBox attaches a VIP IPAddress to exactly ONE group,
            # so leave it with the group that already owns it and do NOT create a
            # duplicate (which also trips NetBox's unique-IP guard). Returning
            # True lets the caller still create the group + its interface
            # assignment, so the second group PERSISTS instead of being created
            # and deleted on every sync — the root of the pernicious 13-group
            # FHRP add/remove churn. Reported once (rolled up), not per row.
            runner._record_aggregated_skip_warning(
                model_string="ipam.fhrpgroup",
                reason="shared-vip",
                warning_message=(
                    f"FHRP VIP `{row['address']}` is shared by more than one "
                    f"group; it stays on the first group, and group "
                    f"`{row['group_id']}` is kept without a duplicate VIP."
                ),
                sample=f"{row.get('device')}/group {row['group_id']}",
            )
            # A shared VIP is not drift: the apply deliberately leaves it on the
            # group that owns it and writes nothing here, while still letting
            # the group and its assignment proceed.
            return "unchanged" if preview else True
        runner._record_aggregated_skip_warning(
            model_string="ipam.fhrpgroup",
            reason="vip-conflict",
            warning_message=(
                f"Skipping FHRP VIP `{row['address']}` for group "
                f"`{row['group_id']}` because an existing IP address is "
                "assigned to another object."
            ),
        )
        return False

    # Decide what differs BEFORE changing anything on the instance.
    #
    # `get_unique_or_raise` caches the resolved object, so this instance is
    # shared with every later row that resolves the same VIP. Mutating it while
    # merely computing a preview handed the next row an already-corrected
    # object, which then compared clean - two routers in one HSRP group, and
    # the second one's drift silently disappeared. Ordinary topology, and
    # exactly the confident-zero failure this feature exists to prevent.
    desired = []
    if str(existing.address) != str(row["address"]):
        desired.append(("address", row["address"]))
    if existing.status != row["status"]:
        desired.append(("status", row["status"]))
    if existing.role != desired_role:
        desired.append(("role", desired_role))
    if is_unassigned:
        desired.append(("assigned_object_type", desired_assigned_object_type))
        desired.append(("assigned_object_id", desired_assigned_object_id))
    if preview:
        return "updates" if desired else "unchanged"
    update_fields = []
    for field, value in desired:
        setattr(existing, field, value)
        update_fields.append(field)
    if update_fields:
        existing.full_clean()
        existing.save(update_fields=update_fields)
    return True


def apply_ipam_fhrpgroup(runner, row, *, preview=False):
    """Apply the FHRP group, or - with ``preview`` - classify and write nothing.

    A single row means up to THREE persisted objects: the `FHRPGroup`, its
    virtual-IP `IPAddress`, and the `FHRPGroupAssignment` binding it to an
    interface. The row's verdict is the strongest of the three - a create if
    any would be created, an update if any would be rewritten, unchanged only
    when all three already match.

    Writes come in both shapes here. The group and the assignment go through
    `runner._coalesce_update_or_create`, which the preview runner overrides;
    the VIP saves directly inside `_ensure_fhrp_vip`, and the canonical-name
    migration is a direct `group.save()` right here. The rollback
    `group.delete()` is unreachable under preview because nothing is ever
    created to roll back.
    """
    from dcim.models import Interface
    from ipam.models import FHRPGroup
    from ipam.models import FHRPGroupAssignment

    try:
        device = runner._get_device_by_name(row["device"])
    except ObjectDoesNotExist as exc:
        key = (row["device"],)
        if runner._dependency_failed("dcim.device", key):
            raise ForwardDependencySkipError(
                f"Skipping FHRP group because dependency `dcim.device` failed for {key}.",
                model_string="ipam.fhrpgroup",
                dependency="dcim.device",
                context={
                    "device": row["device"],
                    "interface": row.get("interface"),
                },
                data=row,
            ) from exc
        raise ForwardSearchError(
            f"Unable to find device `{row['device']}` for FHRP group.",
            model_string="ipam.fhrpgroup",
            context={"device": row["device"], "interface": row.get("interface")},
            data=row,
        ) from exc
    interface = runner._lookup_interface(device, row["interface"])
    if interface is None:
        key = (device.name, row["interface"])
        if runner._dependency_failed("dcim.interface", key):
            raise ForwardDependencySkipError(
                f"Skipping FHRP group because dependency `dcim.interface` failed for {key}.",
                model_string="ipam.fhrpgroup",
                dependency="dcim.interface",
                context={"device": device.name, "interface": row["interface"]},
                data=row,
            )
        runner._record_aggregated_skip_warning(
            model_string="ipam.fhrpgroup",
            reason="missing-interface",
            warning_message=(
                f"Skipping FHRP group `{row['group_id']}` on `{device.name}` "
                f"`{row['interface']}` because the target interface was not imported."
            ),
        )
        return False

    vrf = _fhrp_vrf(runner, row)
    protocol = row.get("protocol") or "hsrp"
    group_name = _fhrp_group_name(row)

    # VIP-first lookup: find the group that already owns this VIP.  This
    # handles name-change scenarios (e.g. VRF data newly present in NQE)
    # without creating a spurious duplicate that immediately hits VIP conflict.
    group_created = False
    host_ip = str(ip_interface(row["address"]).ip) if row.get("address") else None
    group = (
        _find_fhrp_group_by_vip(runner, host_ip, vrf, protocol, int(row["group_id"]))
        if host_ip
        else None
    )
    group_would_change = False
    if group is not None:
        # Migrate name to canonical form if it changed (e.g. VRF appeared).
        if group.name != group_name:
            group_would_change = True
            if not preview:
                group.name = group_name
                group.save(update_fields=["name"])
    else:
        group, group_created = runner._coalesce_update_or_create(
            FHRPGroup,
            coalesce_lookups=[
                {
                    "protocol": protocol,
                    "group_id": int(row["group_id"]),
                    "name": group_name,
                }
            ],
            create_values={
                "protocol": protocol,
                "group_id": int(row["group_id"]),
                "name": group_name,
                "description": "Forward FHRP group",
                "comments": "",
            },
            update_values={
                "description": "Forward FHRP group",
                "comments": "",
            },
        )
        if preview:
            if group is None:
                # Preview only: the shim reports what WOULD be created and
                # returns no object. Nothing downstream can be resolved against
                # a group NetBox does not have - not its VIP, not its
                # assignment - so the whole row is a create and there is
                # nothing further to inspect.
                return "creates"
            # `last_upsert_would_change` exists only on the preview runner.
            # Reading it unconditionally raised AttributeError on the real one
            # and broke fourteen existing FHRP tests.
            group_would_change = group_would_change or runner.last_upsert_would_change

    vip_outcome = _ensure_fhrp_vip(
        runner,
        row,
        group=group,
        vrf=vrf,
        protocol=protocol,
        preview=preview,
    )
    if preview:
        if vip_outcome is False:
            # The VIP belongs to some other kind of object; the apply refuses
            # the row and writes nothing.
            return False
        assignment_lookup = {
            "interface_type": runner._content_type_for(Interface),
            "interface_id": interface.pk,
            "group": group,
        }
        assignment = runner._get_unique_or_raise(FHRPGroupAssignment, assignment_lookup)
        if assignment is None:
            return "creates"
        assignment_would_change = int(getattr(assignment, "priority", 0) or 0) != int(
            row.get("priority") or 100
        )
        if vip_outcome == "creates":
            return "creates"
        if vip_outcome == "updates" or group_would_change or assignment_would_change:
            return "updates"
        return "unchanged"

    vip_applied = vip_outcome
    if not vip_applied:
        if (
            group_created
            and not FHRPGroupAssignment.objects.filter(group=group).exists()
        ):
            group.delete()
        return False

    runner._coalesce_update_or_create(
        FHRPGroupAssignment,
        coalesce_lookups=[
            {
                "interface_type": runner._content_type_for(Interface),
                "interface_id": interface.pk,
                "group": group,
            }
        ],
        create_values={
            "interface_type": runner._content_type_for(Interface),
            "interface_id": interface.pk,
            "group": group,
            "priority": int(row.get("priority") or 100),
        },
        update_values={"priority": int(row.get("priority") or 100)},
    )


def apply_ipam_ipaddress(runner, row):
    from dcim.models import Interface
    from ipam.models import IPAddress

    try:
        device = runner._get_device_by_name(row["device"])
    except ObjectDoesNotExist as exc:
        key = (row["device"],)
        if runner._dependency_failed("dcim.device", key):
            raise ForwardDependencySkipError(
                f"Skipping IP assignment because dependency `dcim.device` failed for {key}.",
                model_string="ipam.ipaddress",
                dependency="dcim.device",
                context={
                    "device": row["device"],
                    "interface": row.get("interface"),
                },
                data=row,
            ) from exc
        raise ForwardSearchError(
            f"Unable to find device `{row['device']}` for IP assignment.",
            model_string="ipam.ipaddress",
            context={"device": row["device"], "interface": row.get("interface")},
            data=row,
        ) from exc
    interface = runner._lookup_interface(device, row["interface"])
    if interface is None:
        key = (device.name, row["interface"])
        if runner._dependency_failed("dcim.interface", key):
            raise ForwardDependencySkipError(
                f"Skipping IP assignment because dependency `dcim.interface` failed for {key}.",
                model_string="ipam.ipaddress",
                dependency="dcim.interface",
                context={"device": device.name, "interface": row["interface"]},
                data=row,
            )
        runner._record_aggregated_skip_warning(
            model_string="ipam.ipaddress",
            reason="missing-interface",
            warning_message=(
                f"Skipping IP address `{row['address']}` on `{device.name}` "
                f"`{row['interface']}` because the target interface was not imported."
            ),
        )
        return False
    skip_reason = runner._ipaddress_assignment_skip_reason(row["address"])
    if skip_reason:
        reason_label = {
            "network-id": "subnet network IDs",
            "broadcast-address": "broadcast addresses",
        }[skip_reason]
        runner._record_aggregated_skip_warning(
            model_string="ipam.ipaddress",
            reason=skip_reason,
            warning_message=(
                f"Skipping IP address `{row['address']}` on `{device.name}` "
                f"`{row['interface']}` because NetBox cannot assign {reason_label} "
                "to interfaces."
            ),
        )
        return False
    vrf = (
        runner._ensure_vrf(
            {
                "name": row["vrf"],
                "rd": None,
                "description": "",
                "enforce_unique": False,
            },
            update_existing=False,
        )
        if row.get("vrf")
        else None
    )
    if vrf is None:
        host_ip = row.get("host_ip") or str(ip_interface(row["address"]).ip)
        desired_type = runner._content_type_for(Interface)
        # A reused /30 link range can leave several global (VRF-less) IPs with the
        # same host. _get_unique_or_raise would fail the row; instead resolve
        # deterministically — prefer the copy already on this interface, else the
        # lowest pk — and warn so the duplicate is visible without breaking sync.
        rules = tenant_scope.get()
        scope = rules.scope_of(runner)
        global_matches = rules.matching(
            scope,
            exclude_context_copies(
                IPAddress.objects.filter(address__net_host=host_ip, vrf__isnull=True)
            ),
            {"address__net_host": host_ip},
            limit=None,
        )
        if len(global_matches) > 1:
            runner._record_aggregated_skip_warning(
                model_string="ipam.ipaddress",
                reason="duplicate-global-ip",
                warning_message=(
                    f"Multiple global IP addresses exist for `{host_ip}`; assigning "
                    f"`{row['address']}` to `{device.name}` `{row['interface']}` to "
                    "one of them. Deduplicate the global table to remove the others."
                ),
            )
        existing = next(
            (
                match
                for match in global_matches
                if match.assigned_object_type_id == desired_type.pk
                and match.assigned_object_id == interface.pk
            ),
            global_matches[0] if global_matches else None,
        )
        if existing is None:
            existing = IPAddress(
                address=row["address"],
                vrf=None,
                status=row["status"],
                assigned_object_type=desired_type,
                assigned_object_id=interface.pk,
                role=role_for_new_address(runner, row["address"], None),
            )
            rules.stamp(scope, existing)
            existing.full_clean()
            existing.save()
            return True
        rules.admit(scope, existing)
        desired_assigned_object_type = desired_type
        update_fields = []
        if str(existing.address) != str(row["address"]):
            existing.address = row["address"]
            update_fields.append("address")
        if existing.vrf_id is not None:
            existing.vrf = None
            update_fields.append("vrf")
        if existing.status != row["status"]:
            existing.status = row["status"]
            update_fields.append("status")
        if existing.assigned_object_type_id != desired_assigned_object_type.pk:
            existing.assigned_object_type = desired_assigned_object_type
            update_fields.append("assigned_object_type")
        if existing.assigned_object_id != interface.pk:
            existing.assigned_object_id = interface.pk
            update_fields.append("assigned_object_id")
        if update_fields:
            plan = primary_ip_holder_release_plan(
                runner,
                existing,
                destination_device_id=device.pk,
            )
            # Only a move can trip `primary-ip-reassignment-blocked`; a
            # status-only or address-only update must never be skipped for a
            # holder it does not disturb.
            reassigning = bool(
                {"assigned_object_type", "assigned_object_id"} & set(update_fields)
            )
            if reassigning and plan["unowned_holder_ids"]:
                record_unowned_primary_ip_holder_skip(
                    runner,
                    ip_pk=existing.pk,
                    holder_pks=plan["unowned_holder_ids"],
                    destination_device_pk=device.pk,
                )
                return False
            for previous_owner, primary_fields in plan["releases"]:
                previous_owner.save(update_fields=primary_fields)
            existing.save(update_fields=update_fields)
        return True
    values = {
        "address": row["address"],
        "vrf": vrf,
        "status": row["status"],
        "assigned_object_type": runner._content_type_for(Interface),
        "assigned_object_id": interface.pk,
    }
    # Only when per-context copies of this address exist, and then only the role
    # NetBox requires for a duplicate; otherwise the role is not this apply's.
    role = role_for_new_address(runner, row["address"], vrf)
    if role:
        values["role"] = role
    runner._upsert_values_from_defaults(
        "ipam.ipaddress",
        IPAddress,
        values=values,
        coalesce_sets=runner._coalesce_sets_for(
            "ipam.ipaddress",
            [("address", "vrf")],
        ),
    )


def _site_relabel_partners(runner):
    """``{device pk: [other pks sharing its name]}`` for known relabel duplicates.

    Computed at most once per run and cached on the runner: the lookup reads
    every duplicated device name, which is fine once and wasteful per address.
    A runner without a real sync (a dependency preview's `_NullSync`, a test
    `Mock`) gets no hints rather than a query against a fake primary key.
    """
    cached = getattr(runner, "_site_relabel_partners_cache", None)
    if isinstance(cached, dict):
        return cached
    partners = {}
    sync = getattr(runner, "sync", None)
    if isinstance(getattr(sync, "pk", None), int):
        try:
            from ..ports.writer_services import site_relabel_pairs

            report = site_relabel_pairs(sync, check_protecting=False)
            for entry in [*report["pairs"], *report["held"]]:
                members = entry.get("members") or [entry["older_pk"], entry["newer_pk"]]
                for pk in members:
                    partners[pk] = [other for other in members if other != pk]
        except JobTimeoutException:
            raise
        except Exception:  # noqa: BLE001 - a hint must never fail the apply
            partners = {}
    runner._site_relabel_partners_cache = partners
    return partners


def record_unowned_primary_ip_holder_skip(
    runner, *, ip_pk, holder_pks, destination_device_pk
):
    """Record, once per address per run, a move this sync must not stage.

    This replaces a count-only log warning that named neither object and did
    not stop the move. The address was staged anyway, the merge refused it as
    `primary-ip-reassignment-blocked`, and the row came back every run forever
    with no operator remedy on it.

    Primary keys, never names: the pks resolve to the object pages in the
    operator's own NetBox, which is exactly where the fix happens, and device
    names are customer data this module does not persist.
    """
    holders = ", ".join(f"#{pk}" for pk in holder_pks)
    message = (
        f"IP address #{ip_pk} was not moved to device #{destination_device_pk}: "
        f"device(s) {holders} hold it as a primary IP and carry no identity "
        "from this sync, so the pointer cannot be released. Clear the primary "
        "IP on those devices, or let this sync adopt them, to let the address "
        "move."
    )
    partners = _site_relabel_partners(runner)
    for holder_pk in holder_pks:
        others = partners.get(holder_pk)
        if others:
            message += (
                f" Device #{holder_pk} is a site-relabel duplicate of "
                + ", ".join(f"#{pk}" for pk in others)
                + ": Scope Reconciliation -> Merge site-relabel duplicates "
                "keeps the older device and releases this address."
            )
    runner._record_aggregated_skip_warning(
        model_string="ipam.ipaddress",
        reason=UNOWNED_PRIMARY_IP_HOLDER_REASON,
        warning_message=message,
        sample=str(ip_pk),
    )
    # One issue row per address per run. `record_issue` dedupes on the whole
    # (phase, model, exception, message, context, defaults) tuple, and the
    # message carries the address pk, so a second observation of the same
    # address in one run collapses into the first.
    record_issue(
        runner,
        "ipam.ipaddress",
        message,
        {},
        context={
            "row_pk": ip_pk,
            "holder_device_pks": list(holder_pks),
            "destination_device_pk": destination_device_pk,
        },
        log_level="warning",
        # No retry can satisfy this while the holder is unowned, which is
        # exactly what "skipped" means to the Issues table.
        disposition="skipped",
    )


def primary_ip_holder_release_plan(runner, ip_address, *, destination_device_id):
    """Who holds this address as primary, and which of them this sync may release.

    Returns ``{"releases": [(device, fields), ...], "unowned_holder_ids": [pk],
    "evaluated": bool}``.

    ``evaluated`` is False only on the fail-closed exits - no active branch, no
    address pk, or a runner whose scope context was never populated. Those must
    keep behaving exactly as they did: stage the move and let the merge refuse
    it. Treating "could not evaluate" as "nothing is owned" would silently skip
    every reassignment the moment a runner lacked scope context.

    ``unowned_holder_ids`` is the reason the caller may decline to stage at all.
    It is non-empty only when a holder exists that this sync cannot prove it
    created - the one case the merge can never satisfy. Note it includes the
    MIXED case: if one holder is owned and another is not, releasing the owned
    half still leaves the merge rejecting, so the caller skips and reports both.
    """
    return _release_plan(runner, ip_address, destination_device_id)


def release_owned_primary_ip_claims(runner, ip_address, *, destination_device_id):
    """Stage safe releases of primary pointers blocking an IP reassignment.

    The pointer belongs to a Device, not the IPAddress, so it has to be its own
    branch-native update. An exact-sync identity proves the holder is managed.
    Missing runner scope is deliberately fail-closed.

    Current scope membership used to be required as well, on top of the identity
    proof, for any tag-scoped run. That guard protected nothing and cost a
    customer a permanently unsynced address, because refusing the release does
    not refuse the reassignment: the branch moves the address regardless, and
    the merge then replays that UPDATE against a main where the holder still
    names it primary. `IPAddress.clean()` refuses exactly there, so the outcome
    was not "the out-of-scope device is left alone" but
    `primary-ip-reassignment-blocked` on every run, with no operator remedy -
    re-running cannot change a NetBox validation rejection.

    A device that leaves the Forward tag scope is precisely when this happens:
    it keeps its NetBox row and its primary pointer while its address moves to a
    device that is still in scope. The identity proof is what makes the release
    safe, and it is unaffected by scope membership - the sync demonstrably
    created and owns that row either way. Leaving the pointer behind is not the
    conservative choice; it is invalid state that NetBox will not accept.

    Returns ``[(device, update_fields), ...]`` with snapshotted, mutated branch
    objects. The adapter persists them; the bulk path writes them in its batch.

    This is the releases half of `primary_ip_holder_release_plan`, kept as its
    own name because the bulk apply path and its tests call it directly.
    """
    return _release_plan(runner, ip_address, destination_device_id)["releases"]


def _release_plan(runner, ip_address, destination_device_id):
    from dcim.models import Device
    from django.db.models import Q
    from netbox_branching.contextvars import active_branch

    from ..ports.models import ForwardDeviceIdentity

    unevaluated = {"releases": [], "unowned_holder_ids": [], "evaluated": False}
    if active_branch.get() is None or getattr(ip_address, "pk", None) is None:
        return unevaluated
    # These two remain a check that the sync context was populated at all - a
    # runner with no resolved scope is one whose provenance cannot be trusted,
    # so it stays fail-closed. They are no longer a membership filter: which
    # devices are currently in scope does not bear on whether this sync owns the
    # row it is about to correct.
    scope_names = getattr(runner, "_primary_ip_reassignment_scope_names", None)
    if scope_names is None:
        return unevaluated
    scope_restricted = bool(
        getattr(runner, "_primary_ip_reassignment_scope_restricted", True)
    )
    if scope_restricted and not scope_names:
        return unevaluated

    holders = Device.objects.filter(
        Q(primary_ip4_id=ip_address.pk) | Q(primary_ip6_id=ip_address.pk)
    ).exclude(pk=destination_device_id)
    holder_ids = list(holders.values_list("pk", flat=True))
    if not holder_ids:
        # Evaluated, and there is simply nothing in the way.
        return {"releases": [], "unowned_holder_ids": [], "evaluated": True}
    # Identity provenance is control-plane evidence in main. A branch only
    # contains the snapshot it was provisioned from; querying it through the
    # active branch can therefore miss an identity finalized after provision
    # and incorrectly suppress a safe, in-scope release. Keep the holder
    # lookup/mutation branch-native, but read ownership proof from main.
    owned_ids = set(
        ForwardDeviceIdentity.objects.using("default")
        .filter(
            sync=runner.sync,
            device_id__in=holder_ids,
        )
        .values_list("device_id", flat=True)
    )
    unowned_holder_ids = sorted(set(holder_ids) - owned_ids)
    if unowned_holder_ids:
        # The remaining way this reassignment can still be refused, and it is
        # refused correctly - the plugin will not clear a primary pointer on a
        # device it cannot prove it created.
        #
        # Reported rather than logged, and reported by the CALLER: staging the
        # move anyway produced `primary-ip-reassignment-blocked` at merge on
        # every run, forever, on a row that named neither device. The caller
        # declines to stage and records the holders' pks with the remedy, so
        # the merge never sees a row it cannot satisfy.
        #
        # Mixed ownership counts as unowned: releasing only the owned holders
        # leaves the others still naming the address, and the merge rejects
        # exactly as before.
        return {
            "releases": [],
            "unowned_holder_ids": unowned_holder_ids,
            "evaluated": True,
        }

    releases = []
    for holder in holders.filter(pk__in=owned_ids):
        update_fields = []
        for attr in ("primary_ip4", "primary_ip6"):
            if getattr(holder, f"{attr}_id") == ip_address.pk:
                if not update_fields:
                    holder.snapshot()
                setattr(holder, attr, None)
                update_fields.append(attr)
        if update_fields:
            releases.append((holder, update_fields))
    return {"releases": releases, "unowned_holder_ids": [], "evaluated": True}
