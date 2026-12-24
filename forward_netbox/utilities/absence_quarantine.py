# How long a device must be absent before the sync may delete it, and how large a prune is
# refused as a scope fault. Scope reconciliation, the durable workload state and the device
# pages read these; they moved here from `scope_reconciliation.py` so the workload state does
# not import scope reconciliation.
from datetime import timedelta

from django.utils import timezone


SAMPLE_LIMIT = 25


# How long an absence must persist before the prune is allowed to believe it.
#
# A device disabled in Forward is absent from `network.devices` and from the REST
# inventory alike, so the plugin cannot tell "disabled for a maintenance window"
# from "decommissioned". The deletion is permanent; the disabling usually is not.
# Both thresholds must be met, because either alone is defeated by a plausible
# sync schedule: three runs is three hours on an hourly sync, and 72 hours is one
# confirmation on a weekly one. Requiring both means at least three confirmations
# AND at least three days, whatever the schedule.
DEFAULT_PRUNE_ABSENCE_RUNS = 3


DEFAULT_PRUNE_ABSENCE_HOURS = 72


def absence_quarantine_thresholds(sync) -> tuple:
    """Resolve (runs, hours) for this sync, falling back to the defaults.

    Source parameters, not plugin settings, so an operator changes them in the
    same form as the prune toggle itself rather than on a shell.
    """
    parameters = getattr(getattr(sync, "source", None), "parameters", None) or {}

    def _positive_int(key, default):
        raw = parameters.get(key)
        if raw is None or raw == "":
            return default
        try:
            value = int(raw)
        except (TypeError, ValueError):
            return default
        # A negative or non-numeric override must not silently disable the
        # quarantine; zero is a deliberate "no delay" and is honoured.
        return value if value >= 0 else default

    return (
        _positive_int("device_tag_prune_absence_runs", DEFAULT_PRUNE_ABSENCE_RUNS),
        _positive_int("device_tag_prune_absence_hours", DEFAULT_PRUNE_ABSENCE_HOURS),
    )


def partition_quarantined_orphans(sync, orphan_pks) -> dict:
    """Split orphans into those past the quarantine and those still inside it.

    Fails closed: an orphan with no absence row at all is held, not released. A
    device we have never recorded as absent has, by this table's reckoning, been
    absent for zero confirmed runs.
    """
    from ..models import ForwardDeviceAbsence

    candidate_ids = list(orphan_pks or ())
    required_runs, required_hours = absence_quarantine_thresholds(sync)
    if not candidate_ids:
        return {
            "eligible_pks": [],
            "held_pks": [],
            "required_runs": required_runs,
            "required_hours": required_hours,
        }
    if not required_runs and not required_hours:
        # Both thresholds zeroed is an operator saying "no quarantine", and it
        # has to mean that. Falling through would hold everything forever
        # instead, because the fail-closed branch below holds any orphan with no
        # absence row - which, with no quarantine ever recorded, is all of them.
        return {
            "eligible_pks": list(candidate_ids),
            "held_pks": [],
            "required_runs": required_runs,
            "required_hours": required_hours,
        }
    cutoff = timezone.now() - timedelta(hours=required_hours)
    rows = {
        device_id: (runs, first_absent_at)
        for device_id, runs, first_absent_at in ForwardDeviceAbsence.objects.filter(
            sync=sync,
            device_id__in=candidate_ids,
        ).values_list("device_id", "consecutive_absent_runs", "first_absent_at")
    }
    eligible = []
    held = []
    for device_id in candidate_ids:
        row = rows.get(device_id)
        if row is None:
            held.append(device_id)
            continue
        runs, first_absent_at = row
        if runs >= required_runs and first_absent_at <= cutoff:
            eligible.append(device_id)
        else:
            held.append(device_id)
    return {
        "eligible_pks": eligible,
        "held_pks": held,
        "required_runs": required_runs,
        "required_hours": required_hours,
    }


# A prune deleting more than this share of what the sync previously claimed is
# treated as a scope fault rather than attrition. Real decommissioning arrives
# in small batches; a query returning half the fleet does not.
SCOPE_SHRINK_REFUSAL_RATIO = 0.25


# ...but only once the absolute count is past what an operator can read. A
# ratio over small numbers is noise - three orphans out of eight claimed is
# 38% and means nothing - and a guard that fires on a lab or a small sync is a
# guard that gets switched off. `SAMPLE_LIMIT` is the natural line: at or below
# it the report shows every orphan by name, so the blast radius is reviewable
# by eye and the ratio adds nothing.
SCOPE_SHRINK_REFUSAL_FLOOR = SAMPLE_LIMIT
