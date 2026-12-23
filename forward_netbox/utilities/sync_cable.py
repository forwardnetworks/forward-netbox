from django.core.exceptions import ObjectDoesNotExist

from ..ports.exceptions import ForwardDependencySkipError
from ..ports.exceptions import ForwardSyncDataError
from ..ports.tenancy import tenant_scope
from .sync_primitives import forget_lookup_object


def _cable_between_cache_key(interface, remote_interface):
    interface_id = getattr(interface, "pk", None)
    remote_interface_id = getattr(remote_interface, "pk", None)
    if not interface_id or not remote_interface_id:
        return None
    return tuple(sorted((interface_id, remote_interface_id)))


def _termination_cables_for_interfaces(interfaces):
    """Resolve authoritative cable terminations when endpoint caches are absent.

    NetBox Branching does not retain the signal-derived ``Interface.cable``
    cache when CableTermination rows are merged.  The termination rows are the
    durable relationship, so existing-cable detection must not depend solely
    on that optional cache.
    """
    from dcim.models import CableTermination

    interface_ids = {
        interface.pk for interface in interfaces if getattr(interface, "pk", None)
    }
    if not interface_ids:
        return {}
    terminations = CableTermination.objects.filter(
        termination_type__app_label="dcim",
        termination_type__model="interface",
        termination_id__in=interface_ids,
    ).select_related("cable")
    return {
        termination.termination_id: termination.cable for termination in terminations
    }


def remember_cable_between(runner, interface, remote_interface, cable):
    cache_key = _cable_between_cache_key(interface, remote_interface)
    if cache_key is None:
        return
    runner._cable_between_cache[cache_key] = cable


def forget_cable_between(runner, interface, remote_interface):
    cache_key = _cable_between_cache_key(interface, remote_interface)
    if cache_key is None:
        return
    runner._cable_between_cache.pop(cache_key, None)


def lookup_cable_between(runner, interface, remote_interface):
    from dcim.models import Cable

    cache_key = _cable_between_cache_key(interface, remote_interface)
    if cache_key is not None and cache_key in runner._cable_between_cache:
        return runner._cable_between_cache[cache_key]
    if interface.cable_id and interface.cable_id == remote_interface.cable_id:
        cable = runner._get_unique_or_raise(Cable, {"pk": interface.cable_id})
        if cable is not None:
            remember_cable_between(runner, interface, remote_interface, cable)
            return cable
    termination_cables = _termination_cables_for_interfaces(
        (interface, remote_interface)
    )
    cable = termination_cables.get(interface.pk)
    remote_cable = termination_cables.get(remote_interface.pk)
    if cable is not None and cable.pk == getattr(remote_cable, "pk", None):
        remember_cable_between(runner, interface, remote_interface, cable)
        return cable
    return None


def interface_is_lag(interface):
    return str(getattr(interface, "type", "") or "").lower() == "lag"


def delete_dcim_cable(runner, row):
    device = runner._lookup_device_by_name(row.get("device"))
    remote_device = runner._lookup_device_by_name(row.get("remote_device"))
    if device is None or remote_device is None:
        return False
    interface = runner._lookup_interface(device, row.get("interface"))
    remote_interface = runner._lookup_interface(
        remote_device, row.get("remote_interface")
    )
    if interface is None or remote_interface is None:
        return False
    cable = lookup_cable_between(runner, interface, remote_interface)
    if cable is None:
        return False
    tenant_scope.get().guard_delete(runner.sync, cable)
    cable.delete()
    forget_cable_between(runner, interface, remote_interface)
    forget_lookup_object(runner, interface)
    forget_lookup_object(runner, remote_interface)
    return True


def apply_dcim_cable(runner, row, *, preview=False):
    """Cable the two interfaces, or - with ``preview`` - classify and write.

    ``preview`` returns ``"creates"``, ``"updates"``, ``"unchanged"`` or
    ``"rejected"`` for the one row and performs neither write.

    Unlike the bulk paths, both writes here are DIRECT - ``cable.save()`` for a
    status change and ``Cable(...).save()`` for a new one - so the preview
    runner's firewall does not cover either, and ``Cable.save()`` additionally
    makes NetBox core persist the ``CableTermination`` rows. A flag is the only
    way to stop them.

    The refusals matter as much as the writes. A LAG endpoint and an
    already-cabled interface are both rows the apply declines to write, so a
    preview must not count either as a create - that would report drift no
    apply would ever resolve, and it would never converge.
    """
    from dcim.models import Cable

    try:
        device = runner._get_device_by_name(row["device"])
    except ObjectDoesNotExist as exc:
        key = (row["device"],)
        if runner._dependency_failed("dcim.device", key):
            raise ForwardDependencySkipError(
                f"Skipping cable because dependency `dcim.device` failed for {key}.",
                model_string="dcim.cable",
                dependency="dcim.device",
                context={
                    "device": row["device"],
                    "interface": row.get("interface"),
                },
                data=row,
            ) from exc
        runner._record_aggregated_skip_warning(
            model_string="dcim.cable",
            reason="missing-device",
            warning_message=(
                f"Skipping cable row because device `{row['device']}` was not found."
            ),
        )
        return False

    try:
        remote_device = runner._get_device_by_name(row["remote_device"])
    except ObjectDoesNotExist as exc:
        key = (row["remote_device"],)
        if runner._dependency_failed("dcim.device", key):
            raise ForwardDependencySkipError(
                f"Skipping cable because dependency `dcim.device` failed for {key}.",
                model_string="dcim.cable",
                dependency="dcim.device",
                context={
                    "device": row["remote_device"],
                    "interface": row.get("remote_interface"),
                },
                data=row,
            ) from exc
        runner._record_aggregated_skip_warning(
            model_string="dcim.cable",
            reason="missing-remote-device",
            warning_message=(
                f"Skipping cable row because remote device `{row['remote_device']}` was not found."
            ),
        )
        return False

    interface = runner._lookup_interface(device, row["interface"])
    if interface is None:
        key = (device.name, row["interface"])
        if runner._dependency_failed("dcim.interface", key):
            raise ForwardDependencySkipError(
                f"Skipping cable because dependency `dcim.interface` failed for {key}.",
                model_string="dcim.cable",
                dependency="dcim.interface",
                context={"device": device.name, "interface": row["interface"]},
                data=row,
            )
        runner._record_aggregated_skip_warning(
            model_string="dcim.cable",
            reason="missing-interface",
            warning_message=(
                f"Skipping cable row because interface `{row['interface']}` was not found on `{device.name}`."
            ),
        )
        return False

    remote_interface = runner._lookup_interface(remote_device, row["remote_interface"])
    if remote_interface is None:
        key = (remote_device.name, row["remote_interface"])
        if runner._dependency_failed("dcim.interface", key):
            raise ForwardDependencySkipError(
                f"Skipping cable because dependency `dcim.interface` failed for {key}.",
                model_string="dcim.cable",
                dependency="dcim.interface",
                context={
                    "device": remote_device.name,
                    "interface": row["remote_interface"],
                },
                data=row,
            )
        runner._record_aggregated_skip_warning(
            model_string="dcim.cable",
            reason="missing-remote-interface",
            warning_message=(
                f"Skipping cable row because interface `{row['remote_interface']}` was not found on `{remote_device.name}`."
            ),
        )
        return False

    if interface_is_lag(interface) or interface_is_lag(remote_interface):
        runner._record_aggregated_conflict_warning(
            model_string="dcim.cable",
            reason="lag-endpoint-not-cableable",
            warning_message=(
                "Skipping cable row because NetBox does not allow cables terminated directly to LAG interfaces."
            ),
        )
        return False

    cable = lookup_cable_between(runner, interface, remote_interface)
    if cable is not None:
        if str(getattr(cable, "status", "") or "") == str(row["status"]):
            return "unchanged" if preview else cable
        if preview:
            # The cable exists and its status differs, so the apply would
            # rewrite it. Classified before the save, not after.
            return "updates"
        cable.status = row["status"]
        cable.full_clean()
        cable.save()
        remember_cable_between(runner, interface, remote_interface, cable)
        return cable

    interface.refresh_from_db(fields=["cable"])
    remote_interface.refresh_from_db(fields=["cable"])
    termination_cables = _termination_cables_for_interfaces(
        (interface, remote_interface)
    )
    if (
        interface.cable_id
        or remote_interface.cable_id
        or termination_cables.get(interface.pk) is not None
        or termination_cables.get(remote_interface.pk) is not None
    ):
        if runner._conflict_policy("dcim.cable") == "skip_warn_aggregate":
            runner._record_aggregated_conflict_warning(
                model_string="dcim.cable",
                reason="interface-already-cabled",
                warning_message=(
                    "Skipping cable row because one or both interfaces are already connected to a different cable."
                ),
            )
            return False
        raise ForwardSyncDataError(
            "Unable to create cable because one or both interfaces are already connected to a different cable.",
            model_string="dcim.cable",
            context={
                "device": row.get("device"),
                "interface": row.get("interface"),
                "remote_device": row.get("remote_device"),
                "remote_interface": row.get("remote_interface"),
            },
            data=row,
        )

    if preview:
        # Both interfaces are free and neither is a LAG, so the apply would
        # create the cable. Returned before `Cable.save()`, which would also
        # make NetBox core write the two CableTermination rows.
        return "creates"

    cable = Cable(
        a_terminations=[interface],
        b_terminations=[remote_interface],
        status=row["status"],
    )
    cable.full_clean()
    cable.save()
    interface.cable_id = cable.pk
    remote_interface.cable_id = cable.pk
    remember_cable_between(runner, interface, remote_interface, cable)
    forget_lookup_object(runner, interface)
    forget_lookup_object(runner, remote_interface)
