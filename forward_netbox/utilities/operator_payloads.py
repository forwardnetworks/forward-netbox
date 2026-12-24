# What the operator pages and the support bundle both read: the stored platform-restore and
# unmanaged-delete results, the ingestion issue summary, the scope-reconciliation checklist,
# and the helpers they share. They are use-case logic; the views and the bundle both call them.
from dcim.models import Device
from django.urls import reverse
from rq.timeouts import JobTimeoutException

from ..models import ForwardSync


def ingestion_issue_summary(queryset, limit=5000):
    """Issue counts by model, exception and matched rule, over all rows."""
    from collections import Counter

    by_model_exception = Counter()
    by_rule = Counter()
    by_reason = Counter()
    rows = queryset.values_list("model", "exception", "raw_data", "coalesce_fields")[
        :limit
    ]
    seen = 0
    suppressed_total = 0
    for model, exception, raw_data, coalesce_fields in rows:
        seen += 1
        reason = (coalesce_fields or {}).get("skip_reason")
        if reason:
            by_reason[(model or "-", str(reason))] += 1
        # Rows past the per-model detail cap have no issue of their own; the
        # rollup issue carries how many of each reason were suppressed.
        for suppressed, count in (
            (coalesce_fields or {}).get("beyond_cap_reasons") or {}
        ).items():
            by_reason[(model or "-", str(suppressed))] += int(count)
            suppressed_total += int(count)
        by_model_exception[(model or "-", exception or "-")] += 1
        rules = (raw_data or {}).get("validation_rules") if raw_data else None
        for rule in rules or ():
            by_rule[(model or "-", str(rule))] += 1
    from .skip_reason_catalogue import is_informational

    informational = sum(
        count
        for (_model, reason), count in by_reason.items()
        if is_informational(reason)
    )
    return {
        "counted": seen,
        # Expected behaviour (for example dotted names that are real top-level
        # interfaces) is counted apart, so "83 issues" does not hide that only 2
        # need anyone.
        "informational": informational,
        # Rows past the per-model cap have no issue row of their own, only a
        # rollup carrying their count; they are in `informational`, so they must
        # be in the total too or this reads 0 on a run that has both.
        "needs_attention": max(seen + suppressed_total - informational, 0),
        "by_model_and_exception": [
            {"model": model, "exception": exception, "count": count}
            for (model, exception), count in by_model_exception.most_common(40)
        ],
        "by_validation_rule": [
            {"model": model, "rule": rule, "count": count}
            for (model, rule), count in by_rule.most_common(40)
        ],
        # WHY rows were skipped, which the exception class and the dependency
        # model cannot say: every subinterface skip waited on `dcim.interface`.
        "by_skip_reason": [
            {"model": model, "reason": reason, "count": count}
            for (model, reason), count in by_reason.most_common(40)
        ],
    }


def latest_scope_reconciliation_job(sync):
    """See `scope_reconciliation.latest_scope_report_job`.

    Kept as a name in this module because the views and their tests call it
    here; the logic lives beside the report it reads so the device-page panel
    can use it without importing views.
    """
    from .scope_reconciliation import latest_scope_report_job

    return latest_scope_report_job(sync)


# The "Platforms a Sync Run Blanked" card's figures, in page order, and the stored
# key behind each. The card renders these labels and the bundle repeats them
# (`ui_figures`), so a number read off the card can be found there by its words.
PLATFORM_RESTORE_FIGURES = (
    ("Blanked by this sync", "blanked_by_this_sync"),
    ("Restorable", "restorable"),
    ("Held", "held_total"),
)


# The restorable count split by what is edited: the same figure, by model.
_PLATFORM_RESTORE_SPLIT = (
    ("Restorable: devices", "dcim.device"),
    ("Restorable: virtual machines", "virtualization.virtualmachine"),
    ("Restorable: config contexts", "extras.configcontext"),
)


PLATFORM_RESTORE_CARD = "Platforms a Sync Run Blanked"


UNMANAGED_DELETE_CARD = "Unmanaged Delete: Last Result"


# (card label, key in the payload's `values`); the card renders these labels and
# the bundle repeats them in `ui_figures`.
UNMANAGED_DELETE_FIGURES = (
    ("Deleted", "deleted"),
    ("Held by routing records", "held_by_routing"),
    ("Held by other records", "held_by_other"),
    ("Refused, not eligible", "refused"),
    ("Left for a later run (over the cap)", "over_cap"),
    ("Held and still in NetBox", "still_in_netbox"),
)


def unmanaged_delete_payload(sync, *, with_names=False):
    """The last unmanaged delete: what it removed, what it held, and why.

    A local read of the stored job. Held devices are listed by pk, with their
    names only for the page (``with_names``); the bundle never carries names.
    """
    from core.choices import JobStatusChoices
    from core.models import Job
    from django.contrib.contenttypes.models import ContentType

    from .scope_reconciliation import summarize_held_devices

    job = (
        Job.objects.filter(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=sync.pk,
            name__icontains="prune unmanaged",
            status=JobStatusChoices.STATUS_COMPLETED,
        )
        .order_by("-created")
        .first()
    )
    data = job.data if job is not None and isinstance(job.data, dict) else {}
    card = {"page": "Scope Reconciliation", "card": UNMANAGED_DELETE_CARD}
    if "pruned_device_count" not in data:
        return {
            "available": False,
            "figures": [],
            "ui_figures": [],
            "held": [],
            "next_step": "",
        }
    # A job from before the per-device record only has counts. Say so, instead of
    # reading its missing detail as "nothing was held".
    legacy = "protected_by_device" not in data
    held_by_device = {
        int(pk): counts
        for pk, counts in (data.get("protected_by_device") or {}).items()
        if str(pk).isdigit()
    }
    still_here = set(
        Device.objects.filter(pk__in=list(held_by_device)).values_list("pk", flat=True)
    )
    held_here = {pk: held_by_device[pk] for pk in sorted(still_here)}
    still = summarize_held_devices(
        held_here, option_was_on=bool(data.get("release_routing"))
    )
    reasons = data.get("refused_device_pks_by_reason") or {}
    over_cap = len(reasons.get("over_cap") or ())
    refused = sum(len(pks) for key, pks in reasons.items() if key != "over_cap")
    not_recorded = "not recorded (older run)"
    values = {
        "deleted": int(data.get("pruned_device_count") or 0),
        "held_by_routing": not_recorded if legacy else still["freed_by_routing_option"],
        "held_by_other": not_recorded if legacy else still["needs_other_records"],
        "refused": refused,
        "over_cap": over_cap,
        "still_in_netbox": not_recorded if legacy else still["held_devices"],
    }
    if legacy:
        next_step = "legacy" if int(data.get("protected_device_count") or 0) else ""
    elif still["freed_by_routing_option"]:
        next_step = "release_routing"
    elif still["held_devices"]:
        next_step = "other_records"
    else:
        next_step = ""
    figures = [(label, values[key]) for label, key in UNMANAGED_DELETE_FIGURES]
    when = job.completed.isoformat() if getattr(job, "completed", None) else None
    held_rows = []
    if with_names:
        shown = list(held_here)[:25]
        devices = {d.pk: d for d in Device.objects.filter(pk__in=shown)}
        held_rows = [
            {"device": devices[pk], "held_by": blocker_labels(held_here[pk])}
            for pk in shown
            if pk in devices
        ]
    return {
        "available": True,
        "job": job.pk,
        "finished_at": when,
        "finished_label": (
            job.completed.strftime("%Y-%m-%d %H:%M UTC")
            if getattr(job, "completed", None)
            else ""
        ),
        "release_routing_used": bool(data.get("release_routing")),
        "legacy": legacy,
        "legacy_held_count": int(data.get("protected_device_count") or 0),
        "legacy_held_by_model": data.get("protected_by_model") or {},
        "values": values,
        "figures": figures,
        "held": [{"pk": pk, "held_by": counts} for pk, counts in held_here.items()],
        "held_rows": held_rows,
        "held_still_in_netbox": still,
        "next_step": next_step,
        "ui_figures": [
            {
                **card,
                "model": None,
                "label": label,
                "value": value,
                "computed_at": when,
            }
            for label, value in figures
        ],
    }


def platform_restore_payload(sync):
    """The latest platform-restore preview and restore, as the card shows them.

    A local read of the stored jobs: the preview job computed the counts (the
    figure's "when" is its `generated_at`), and the restore job recomputes its
    own plan and restores no more than the preview showed.
    """
    from core.choices import JobStatusChoices
    from core.models import Job
    from django.contrib.contenttypes.models import ContentType

    from .platform_restore import latest_preview_job
    from .platform_restore import PlatformRestoreRefused
    from .platform_restore import PREVIEW_JOB_SUFFIX
    from .platform_restore import reviewed_preview

    object_type = ContentType.objects.get_for_model(ForwardSync)
    preview = latest_preview_job(sync)
    data = (
        preview.data if preview is not None and isinstance(preview.data, dict) else {}
    )
    available = "restorable" in data and bool(data.get("generated_at"))
    held = dict(data.get("held") or {})
    values = {
        "blanked_by_this_sync": int(data.get("blanked_by_this_sync") or 0),
        "restorable": int(data.get("restorable") or 0),
        "held_total": sum(int(count or 0) for count in held.values()),
    }
    # A run that finalized after the preview makes it too old to restore from.
    refused = None
    if available:
        try:
            reviewed_preview(sync, preview.pk)
        except PlatformRestoreRefused as exc:
            refused = exc.reason
    restore = (
        Job.objects.filter(
            object_type=object_type,
            object_id=sync.pk,
            name__icontains="restore platforms",
        )
        .exclude(status__in=(JobStatusChoices.STATUS_PENDING,))
        .order_by("-created")
        .first()
    )
    restore_data = (
        restore.data if restore is not None and isinstance(restore.data, dict) else {}
    )
    failed = (
        Job.objects.filter(
            object_type=object_type,
            object_id=sync.pk,
            name__icontains=PREVIEW_JOB_SUFFIX,
            status__in=(
                JobStatusChoices.STATUS_FAILED,
                JobStatusChoices.STATUS_ERRORED,
            ),
        )
        .order_by("-created")
        .first()
    )
    error = None
    if failed is not None and (preview is None or failed.created > preview.created):
        error = (
            (failed.data or {}).get("error") if isinstance(failed.data, dict) else None
        )
        error = error or "The last preview failed; see its job."
    generated_at = data.get("generated_at")
    card = {"page": "Scope Reconciliation", "card": PLATFORM_RESTORE_CARD}
    figures = [(label, values[key]) for label, key in PLATFORM_RESTORE_FIGURES]
    by_model = data.get("restorable_by_model") or {}
    split = [
        (label, int(by_model.get(model) or 0))
        for label, model in _PLATFORM_RESTORE_SPLIT
    ]
    figures[2:2] = split
    return {
        "available": available,
        "preview_job": getattr(preview, "pk", None),
        "generated_at": generated_at,
        "error": error,
        "preview_refused": refused,
        "blanked_by_this_sync": values["blanked_by_this_sync"],
        "restorable": values["restorable"],
        "held": values["held_total"],
        "held_by_reason": sorted(held.items()),
        "figures": figures,
        "last_restore": {
            "job": getattr(restore, "pk", None),
            "status": getattr(restore, "status", None),
            "finished_at": restore_data.get("finished_at"),
            "refused": restore_data.get("refused"),
            "restored": restore_data.get("restored"),
        },
        # The card's figures under the card's labels, for the support bundle.
        "ui_figures": [
            {
                **card,
                "model": None,
                "label": label,
                "value": value,
                "computed_at": generated_at,
            }
            for label, value in figures
        ]
        + [
            {
                **card,
                "model": None,
                "label": f"Held: {reason}",
                "value": count,
                "computed_at": generated_at,
            }
            for reason, count in sorted(held.items())
        ]
        + [
            {
                **card,
                "model": None,
                "label": "Last restore ... restored",
                "value": restore_data.get("restored"),
                "computed_at": restore_data.get("finished_at"),
            }
        ],
    }


def scope_reconciliation_payload(job):
    """See `scope_reconciliation.stored_scope_report`."""
    from .scope_reconciliation import stored_scope_report

    return stored_scope_report(job)


# The half whose members are derived from `unclaimed`, not stored with it.
UNCLAIMED_TWINS = "unclaimed_twins"


def unclaimed_name_twins(sync, unclaimed_ids):
    """The unclaimed devices that share a name with a device this sync manages.

    Forward names a device once, and a NetBox site holds a name once, so the
    same name at two sites is two NetBox devices for one Forward device: the
    managed one, and an older copy another source or an earlier version of this
    sync left behind. The site-relabel repair only pairs devices this sync
    created, so these were counted as "not claimed" and nothing said they were
    copies. Names are compared case-insensitively, as NetBox does.
    """
    from ..models import ForwardDeviceIdentity

    if not unclaimed_ids:
        return []
    managed = {
        str(name).casefold()
        for name in Device.objects.filter(
            pk__in=ForwardDeviceIdentity.objects.filter(
                sync=sync, device__isnull=False
            ).values("device_id")
        )
        .exclude(pk__in=unclaimed_ids)
        .values_list("name", flat=True)
        if name
    }
    return [
        pk
        for pk, name in Device.objects.filter(pk__in=unclaimed_ids).values_list(
            "pk", "name"
        )
        if str(name or "").casefold() in managed
    ]


def stored_device_ids(sync, section, half):
    """The device primary keys one stored report list names, and its metadata."""
    report_job = latest_scope_reconciliation_job(sync)
    payload, generated_at, report_error = scope_reconciliation_payload(report_job)
    holder = payload.get(section) or {} if section else payload
    key = "unclaimed" if half == UNCLAIMED_TWINS else half
    device_ids = [
        device_id
        for device_id in holder.get(f"{key}_device_ids") or []
        if isinstance(device_id, int)
    ]
    if half == UNCLAIMED_TWINS:
        device_ids = unclaimed_name_twins(sync, device_ids)
    return device_ids, generated_at, report_error, report_job is None


def blocker_labels(counts):
    return ", ".join(f"{label} x{count}" for label, count in sorted(counts.items()))


def _primary_ip_unrecorded_count(sync, outcomes):
    """Devices with an address but no primary IP that the last management step
    recorded nothing for (0 when the log carries no per-device lines)."""
    if outcomes is None:
        return 0
    from dcim.models import Device

    from ..models import ForwardDeviceIdentity
    from .primary_ip_reasons import classify_primary_ip_devices
    from .primary_ip_reasons import outcome_split

    bound = ForwardDeviceIdentity.objects.filter(sync=sync).values_list(
        "device_id", flat=True
    )
    bare = Device.objects.filter(
        pk__in=bound, primary_ip4__isnull=True, primary_ip6__isnull=True
    )
    classified = classify_primary_ip_devices(bare, outcomes)
    split = outcome_split(classified, outcomes)
    return split.get("has_an_address_but_none_was_chosen", {}).get(None, 0)


def scope_cleanup_items(sync, payload, platform_restorable=0, unmanaged_held=None):
    """The ordered "what do I do" checklist; see `cleanup_checklist`.

    ``platform_restorable`` is the restorable count of the stored platform
    restore preview (0 when there is none).
    """
    from .cleanup_checklist import cleanup_items
    from .scope_reconciliation import site_relabel_held_by_reason
    from .scope_reconciliation import site_relabel_pairs

    if (
        not payload
        and not platform_restorable
        and not (unmanaged_held or {}).get("held_devices")
    ):
        return []

    def url(name):
        return reverse(
            f"plugins:forward_netbox:forwardsync_{name}", kwargs={"pk": sync.pk}
        )

    try:
        relabel = site_relabel_pairs(sync, check_protecting=False)
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001 - the checklist must not sink the page
        relabel = {}
    from .context_ip_copies import context_copies_enabled
    from .management_interfaces import management_interfaces_enabled
    from .primary_ip import primary_ip_log_facts

    try:
        summary, _outcomes = primary_ip_log_facts(sync)
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001 - the checklist must not sink the page
        summary = None
        _outcomes = None
    try:
        unrecorded = _primary_ip_unrecorded_count(sync, _outcomes)
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001 - the checklist must not sink the page
        unrecorded = 0
    return cleanup_items(
        payload,
        no_primary_ip_unrecorded=unrecorded,
        shared_primary=(summary or {}).get("shared_with_another_device", 0),
        context_copies_on=context_copies_enabled(sync),
        on_no_interface=(summary or {}).get("address_on_no_synced_interface", 0),
        management_interfaces_on=management_interfaces_enabled(sync),
        platform_restorable=platform_restorable,
        unmanaged_held=unmanaged_held,
        twin_count=len(stored_device_ids(sync, "unmanaged", UNCLAIMED_TWINS)[0]),
        relabel={
            "pair_count": len(relabel.get("pairs") or ()),
            "held_count": len(relabel.get("held") or ()),
            "held_by_reason": site_relabel_held_by_reason(relabel),
        },
        urls={
            "same_name_more_than_once": url("unclaimed_twins"),
            "unmanaged_not_in_forward": url("unclaimed_absent_devices"),
            "created_by_sync_not_in_forward": url("uncovered_devices"),
            "out_of_scope_orphans": url("out_of_scope_devices"),
            "in_forward_not_in_scope": url("uncovered_devices"),
            "forward_could_not_collect": url("present_backfilled_devices"),
            "shared_management_address": url("explained"),
            "generic_endpoints_not_imported": url("uncovered_devices"),
        },
    )
