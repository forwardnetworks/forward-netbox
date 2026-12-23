# Shared device-scope reconciliation + orphan prune logic.
#
# Used by both the forward_device_scope_reconciliation_audit management command
# and the sync-detail UI panel so the CLI and UI always agree.
import heapq
import re
from datetime import datetime
from datetime import timezone as dt_timezone

from dcim.models import Device
from django.db import transaction
from django.db.models.deletion import ProtectedError
from django.utils import timezone
from rq.timeouts import JobTimeoutException

from . import tenant_scope
from ..choices import FORWARD_VMWARE_TAG_SLUG as VMWARE_TAG_SLUG
from ..ports.forward_api import build_device_tag_scope_where
from ..ports.forward_api import build_endpoint_device_eligibility_where
from ..ports.forward_api import build_endpoint_tag_scope_where
from ..ports.forward_api import get_classic_device_collection
from ..ports.forward_api import get_configured_device_tags
from ..ports.forward_api import run_nqe_query
from .absence_quarantine import absence_quarantine_thresholds
from .absence_quarantine import partition_quarantined_orphans
from .absence_quarantine import SAMPLE_LIMIT
from .absence_quarantine import SCOPE_SHRINK_REFUSAL_FLOOR
from .absence_quarantine import SCOPE_SHRINK_REFUSAL_RATIO
from .bulk_delete import lock_related_writes_for_delete
from .json_safe import json_safe_value
from .kubernetes_pod_rows import is_kubernetes_pod_row
from .kubernetes_pod_rows import KUBERNETES_POD_NQE
from .post_sync import current_post_sync_snapshot
from .routing_owners import SITE_RELABEL_RELEASABLE_ROUTING_MODELS
from .site_tag import normalize_site_rules
from .site_tag import query_site_rules
from .site_tag import site_name_nqe
from .site_tag import site_slug
from .site_tag import site_tag_nqe_let
from .site_tag import SiteRuleError
from .site_tag import summarize_site_rule_matches
from .site_tag import with_site_rules
from .sync_facade import device_tag_scope
from .sync_facade import effective_scope_endpoints_by_include_tags

# Forward renders a failed collection result as
# ``DeviceSnapshotResult.collectionFailed(DeviceCollectionError.AUTHENTICATION_FAILED)``.
# Pull the specific DeviceCollectionError token so operators can see *why* a
# device is backfilled (auth vs timeout vs incomplete setup) without a manual
# Forward API probe.
_COLLECTION_ERROR_RE = re.compile(
    r"Device(?:Collection|Processing)Error\.([A-Za-z0-9_]+)"
)


def _collection_failure_reason(reason_str):
    """Map a stringified ``device.snapshotInfo.result`` to a short reason token.

    ``DeviceSnapshotResult.collectionFailed(DeviceCollectionError.X)`` -> ``X``;
    ``DeviceSnapshotResult.completed`` -> ``completed``; anything unparseable
    (including a missing reason on older payloads) -> ``unknown``.
    """
    if not reason_str:
        return "unknown"
    match = _COLLECTION_ERROR_RE.search(str(reason_str))
    if match:
        return match.group(1)
    token = str(reason_str).rsplit(".", 1)[-1].strip().rstrip(")")
    return token or "unknown"


def _stale_days(ts_str):
    """Whole days between an ISO collection/backfill timestamp and now.

    Returns ``None`` when the timestamp is missing or unparseable so callers can
    render a placeholder instead of a misleading ``0``.
    """
    if not ts_str:
        return None
    try:
        parsed = datetime.fromisoformat(str(ts_str).replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt_timezone.utc)
    return max(0, (timezone.now() - parsed).days)


# NetBox tag applied to devices that are tagged-in-scope but were backfilled
# (not freshly collected) in the latest Forward snapshot, so operators can find
# them with a normal device-list filter (?tag=forward-backfilled).
BACKFILLED_TAG_SLUG = "forward-backfilled"
BACKFILLED_TAG_NAME = "Forward Backfilled"
BACKFILLED_TAG_COLOR = "ffc107"
BACKFILLED_TAG_DESCRIPTION = (
    "Tagged in scope but backfilled (not freshly collected) in the latest "
    "Forward snapshot. Maintained by the Forward sync scope reconciliation."
)

# NetBox tag applied to devices that match NONE of the sync's included Forward
# tags (out of scope). Unlike backfilled devices (in scope, kept), these are the
# removable orphans — review and delete them via Scope Reconciliation -> Prune
# orphans. Maintained alongside the backfilled tag so operators can filter
# /dcim/devices/?tag=forward-out-of-scope.
OUT_OF_SCOPE_TAG_SLUG = "forward-out-of-scope"
OUT_OF_SCOPE_TAG_NAME = "Forward Out Of Scope"
OUT_OF_SCOPE_TAG_COLOR = "f44336"
OUT_OF_SCOPE_TAG_DESCRIPTION = (
    "Matches none of the sync's included Forward device tags (out of scope). "
    "Removable via Scope Reconciliation -> Prune orphans. Maintained by the "
    "Forward sync scope reconciliation."
)

# NetBox tag applied to devices this sync CREATED that the current Forward
# result no longer covers - the `owned_untagged` half of "carry no include tag".
#
# It exists because that bucket is the only one an operator could not enumerate.
# The panel showed a count and a 25-name sample, and the count is the one that
# grows: a device disabled in Forward drops out of the tag-scope result, and
# since the absence quarantine it is deliberately kept rather than pruned, so it
# lands here and stays. A customer reading 552 had no way, in the UI or on a
# shell, to list them - the CLI audit prints the same truncated sample.
#
# Deliberately NOT applied to the `unclaimed` half. A device this sync never
# created is not this sync's to label, and the claim machinery enforces that on
# its own: an unclaimed device has no `ForwardDeviceIdentity`, so it resolves as
# `missing` and is skipped.
UNCOVERED_TAG_SLUG = "forward-uncovered"
UNCOVERED_TAG_NAME = "Forward Uncovered"
UNCOVERED_TAG_COLOR = "ff9800"
UNCOVERED_TAG_DESCRIPTION = (
    "Created by this sync but absent from the current Forward tag-scope "
    "result. Not an orphan, and never pruned on this tag alone. Maintained by "
    "the Forward sync scope reconciliation."
)


def record_device_absence(
    sync, out_of_scope_pks, *, uncovered_pks=(), snapshot_id=""
) -> dict:
    """Advance the absence streak for absent devices, clear it for the rest.

    Two sets are tracked, because two sets can be deleted. Orphans are devices
    this sync claimed in the run that produced the current result. The
    uncovered set is devices it created at some point and the current result no
    longer covers - which is not a subset of the first, and before streaks were
    recorded for it, it was the only one that had members at a sync that applies
    no scope tags. Streaks were
    kept for orphans alone, so an uncovered device could never leave quarantine
    no matter how long it had been gone, and nothing could clean it up.

    Called once per promoted sync from ``tag_backfilled_devices`` - the
    post-sync "reconcile device scope tags" job - which already holds the
    out-of-scope set, so this costs no Forward call.

    That job maintains the backfilled and out-of-scope tags for every sync,
    whether or not scope tags are applied, so every sync accumulates streaks.
    When it fails, streaks stand still and the prune deletes less, which is the
    direction a failure should push.

    A device that is no longer out of scope has its row DELETED rather than
    decremented. The streak only means anything as an unbroken run: two absences
    either side of a presence are two separate absences, and the second one has
    to earn the operator's trust from the start.

    A run that fails before this point never advances anything, which is the
    right direction - an absence we could not confirm is not evidence.
    """
    from ..models import ForwardDeviceAbsence

    now = timezone.now()
    absent_ids = set(out_of_scope_pks or ()) | set(uncovered_pks or ())
    returned = ForwardDeviceAbsence.objects.filter(sync=sync).exclude(
        device_id__in=absent_ids
    )
    cleared = returned.count()
    returned.delete()
    if not absent_ids:
        return {"absent": 0, "started": 0, "advanced": 0, "cleared": cleared}

    existing = {
        row.device_id: row
        for row in ForwardDeviceAbsence.objects.filter(
            sync=sync,
            device_id__in=absent_ids,
        )
    }
    started = 0
    for device_id in sorted(absent_ids):
        row = existing.get(device_id)
        if row is None:
            ForwardDeviceAbsence.objects.create(
                sync=sync,
                device_id=device_id,
                consecutive_absent_runs=1,
                first_absent_at=now,
                last_absent_at=now,
                last_absent_snapshot_id=snapshot_id or "",
            )
            started += 1
            continue
        row.consecutive_absent_runs += 1
        row.last_absent_at = now
        row.last_absent_snapshot_id = snapshot_id or ""
        row.save(
            update_fields=[
                "consecutive_absent_runs",
                "last_absent_at",
                "last_absent_snapshot_id",
            ]
        )
    return {
        "absent": len(absent_ids),
        "started": started,
        "advanced": len(absent_ids) - started,
        "cleared": cleared,
    }


def _quarantine_summary(sync, out_of_scope_pks) -> dict:
    """Report-shaped view of the quarantine, for the panel and the audit command."""
    partition = partition_quarantined_orphans(sync, out_of_scope_pks)
    return {
        "required_runs": partition["required_runs"],
        "required_hours": partition["required_hours"],
        "prune_eligible": len(partition["eligible_pks"]),
        "held": len(partition["held_pks"]),
    }


def _forward_device_sites(sync, *, snapshot_id=None):
    """``({casefolded name: {site pk}}, source)`` from the sync's device map.

    The site a device belongs at is whatever the sync's own `dcim.device` map
    says - its `site`/`site_slug` columns, from whichever variant and pinned
    query the sync runs - resolved to a NetBox site exactly as the apply
    resolves one (slug first, then name). Re-deriving a slug from Forward's
    `locationName` is not that answer: it matched none of a real estate's
    sites. Read-only; a failure yields no sites, and a caller then knows
    nothing about sites rather than something wrong.

    The fetch asks for the complete result. The sync's own fetch is narrowed to
    what changed since the last merge, so after any merged sync it returned no
    rows, or only the devices a newer snapshot changed, and every other site
    Forward uses read as unused. A map that failed leaves the rest partial: its
    sites are still returned (they only keep sites) but the source says the map
    is not available, so nothing reads the list as complete.
    """
    from dcim.models import Site

    from .logging import SyncLogging
    from .query_fetch import ForwardQueryFetcher

    try:
        client = sync.source.get_client()
        fetcher = ForwardQueryFetcher(sync, client, SyncLogging())
        context = _resolve_context_on_snapshot(fetcher, sync, snapshot_id)
        workloads = fetcher.fetch_workloads(
            context,
            model_strings=["dcim.device"],
            validate_rows=False,
            include_diagnostics=False,
            complete_result=True,
        )
        failed = any(
            getattr(result, "failure_count", 0)
            for result in getattr(fetcher, "model_results", None) or ()
        )
        rows = [
            row
            for workload in workloads or ()
            for row in (getattr(workload, "upsert_rows", None) or ())
            if isinstance(row, dict)
        ]
        slugs = {str(row["site_slug"]) for row in rows if row.get("site_slug")}
        names = {str(row["site"]) for row in rows if row.get("site")}
        by_slug = dict(Site.objects.filter(slug__in=slugs).values_list("slug", "pk"))
        by_name = dict(Site.objects.filter(name__in=names).values_list("name", "pk"))
        sites = {}
        for row in rows:
            name = str(row.get("name") or "").strip()
            if not name:
                continue
            site_pk = by_slug.get(str(row.get("site_slug") or "")) or by_name.get(
                str(row.get("site") or "")
            )
            entry = sites.setdefault(name.casefold(), set())
            if site_pk is not None:
                entry.add(site_pk)
    except JobTimeoutException:
        raise
    except Exception as exc:  # noqa: BLE001 - absence of an answer, reported
        return {}, {"available": False, "error": type(exc).__name__, "rows": 0}
    if failed:
        return sites, {
            "available": False,
            "error": "device_map_failed",
            "rows": len(rows),
        }
    if not rows:
        return {}, {"available": False, "error": "no_device_map_rows", "rows": 0}
    return sites, {"available": True, "error": "", "rows": len(rows)}


def _resolve_context_on_snapshot(fetcher, sync, snapshot_id):
    """The fetcher's context, on the snapshot this reconciliation already chose.

    `resolve_context` resolves the sync's snapshot selector itself; a caller
    that already holds the snapshot (a pinned one, or the one the scope query
    just ran on) must not resolve it again - it costs an API call and could
    land on a newer snapshot than the scope rows it is compared with.
    """
    if not snapshot_id:
        return fetcher.resolve_context()
    pinned = str(snapshot_id)
    sync.resolve_snapshot_id = lambda *_args, **_kwargs: pinned
    try:
        return fetcher.resolve_context()
    finally:
        del sync.resolve_snapshot_id


def _site_mismatch_summary(netbox_device_name_by_pk, forward_sites, limit=15):
    """Devices sitting at a different NetBox site than the device map puts them.

    Primary keys and counts only. A device is compared only when the map places
    its casefolded name at exactly one site; a name placed nowhere or at several
    is counted separately, never guessed between. The pairs show which site the
    devices are stuck at and where Forward would have them.
    """
    from collections import Counter

    from dcim.models import Device

    if not forward_sites:
        return {"available": False}
    site_by_pk = dict(Device.objects.values_list("pk", "site_id"))
    compared = unplaced = ambiguous = 0
    by_netbox_site = Counter()
    by_pair = Counter()
    for device_pk, name in netbox_device_name_by_pk.items():
        site_pks = forward_sites.get(name.casefold()) or set()
        if not site_pks:
            unplaced += 1
            continue
        if len(site_pks) > 1:
            ambiguous += 1
            continue
        compared += 1
        (forward_site,) = site_pks
        netbox_site = site_by_pk.get(device_pk)
        if netbox_site != forward_site:
            by_netbox_site[netbox_site] += 1
            by_pair[(netbox_site, forward_site)] += 1
    return {
        "available": True,
        "compared": compared,
        "mismatched": sum(by_netbox_site.values()),
        "name_not_placed_by_map": unplaced,
        "name_placed_at_several_sites": ambiguous,
        "by_netbox_site_pk": [
            {"site_pk": site_pk, "devices": count}
            for site_pk, count in by_netbox_site.most_common(limit)
        ],
        "by_netbox_and_forward_site_pk": [
            {"netbox_site_pk": a, "forward_site_pk": b, "devices": count}
            for (a, b), count in by_pair.most_common(limit)
        ],
    }


def _duplicated_device_forward_sites(netbox_device_name_by_pk, forward_sites):
    """Forward's site for each device whose casefolded name is duplicated.

    ``({str(device pk): site pk}, [device pk, ...])``: the resolved site per
    device, and the devices whose name the device map places at more than one
    site (never guessed between). A name the map does not place anywhere is
    simply absent from both.
    """
    from collections import defaultdict

    pks_by_lname = defaultdict(list)
    for device_pk, name in netbox_device_name_by_pk.items():
        pks_by_lname[name.casefold()].append(device_pk)
    resolved = {}
    ambiguous = []
    for lname, device_pks in pks_by_lname.items():
        if len(device_pks) < 2:
            continue
        site_pks = forward_sites.get(lname) or set()
        if len(site_pks) == 1:
            (site_pk,) = site_pks
            for device_pk in device_pks:
                resolved[str(device_pk)] = site_pk
        elif len(site_pks) > 1:
            ambiguous.extend(device_pks)
    return resolved, sorted(ambiguous)


def compute_scope_reconciliation(sync, *, snapshot_id=None) -> dict:
    """Compare NetBox devices against the sync's Forward device tag scope.

    Returns counts plus the resolved sets (so callers can prune). Raises the
    underlying client/query exception on failure.
    """
    network_id = sync.get_network_id()
    if not network_id:
        raise ValueError("Sync source has no network configured.")

    include_tags, exclude_tags, include_match = device_tag_scope(sync)
    scope_where = build_device_tag_scope_where(
        include_tags, exclude_tags, include_match
    )

    client = sync.source.get_client()
    snapshot_id = str(snapshot_id or "").strip() or sync.resolve_snapshot_id(client)
    try:
        site_rules = normalize_site_rules(
            (sync.source.parameters or {}).get("site_rules")
        )
    except SiteRuleError as exc:
        raise ValueError(
            f"The site rules saved on the Forward source are not valid: {exc}"
        ) from exc
    select_lines = [
        "select {",
        "  name: device.name,",
        "  completed: device.snapshotInfo.result == DeviceSnapshotResult.completed,",
        "  reason: toString(device.snapshotInfo.result),",
        "  collectionTime: device.snapshotInfo.collectionTime,",
        "  backfillTime: device.snapshotInfo.backfillTime,",
        "  tagNames: device.tagNames,",
        # A Kubernetes pod: listed by Forward, never a NetBox device, so neither missing
        # nor an orphan.
        "  kubernetes_pod: isKubernetesPod(device),",
    ]
    if site_rules:
        # The site is named by the shared helpers and the rules arrive as a declared
        # parameter, never written into the text.
        query = (
            KUBERNETES_POD_NQE
            + "\n"
            + with_site_rules(
                "\n".join(
                    [
                        "foreach device in network.devices",
                        "where device.platform.vendor != Vendor.FORWARD_CUSTOM",
                        *scope_where,
                        # The lowest-ranked rule that matches, or 0: the Scope page
                        # counts what each rule places from this, so a match is defined
                        # once, by NQE.
                        "let rule_rank = siteRuleRank(site_rules, device.tagNames, "
                        'if isPresent(device.locationName) then device.locationName else "")',
                        *select_lines,
                        "  siteRuleRank: if isPresent(rule_rank) then rule_rank else 0,",
                        "  location: siteNameForRulesElse(site_rules, device.tagNames, "
                        'if isPresent(device.locationName) then device.locationName else "", "")',
                        "}",
                    ]
                )
            )
        )
        query_parameters = {"site_rules": query_site_rules(site_rules)}
    else:
        query = "\n".join(
            [
                KUBERNETES_POD_NQE,
                "foreach device in network.devices",
                "where device.platform.vendor != Vendor.FORWARD_CUSTOM",
                *scope_where,
                site_tag_nqe_let(),
                *select_lines,
                f"  location: {site_name_nqe(fallback='\"\"')},",
                "}",
            ]
        )
        query_parameters = None
    rows = run_nqe_query(
        client,
        query=query,
        network_id=network_id,
        snapshot_id=snapshot_id,
        fetch_all=True,
        **({"parameters": query_parameters} if query_parameters else {}),
    )
    endpoint_names, endpoint_matched_tags = _endpoint_scope_names(
        sync,
        client=client,
        network_id=network_id,
        snapshot_id=snapshot_id,
        include_tags=include_tags,
        exclude_tags=exclude_tags,
        include_match=include_match,
    )

    from django.utils.text import slugify as _slugify

    row_by_name = {}
    matched_include_tags_by_name = {}
    include_tag_set = set(include_tags)
    device_tagged_names = set()
    device_completed_names = set()
    forward_site_slugs = set()
    kubernetes_pod_names = set()
    for row in rows:
        name = str(row.get("name") or "").strip()
        if not name:
            continue
        if is_kubernetes_pod_row(row):
            kubernetes_pod_names.add(name)
        device_tagged_names.add(name)
        row_by_name[name] = row
        matched_tags = sorted(
            include_tag_set.intersection(
                str(tag) for tag in (row.get("tagNames") or [])
            )
        )
        if matched_tags:
            matched_include_tags_by_name[name] = matched_tags
        if row.get("completed"):
            device_completed_names.add(name)
        loc = str(row.get("location") or "").strip()
        if loc:
            # A sync names a location's site with the shared NQE `slugify`
            # (`site_tag.site_slug`); Django's form is kept too, as stored
            # reports and earlier sites used it, which only widens what is kept.
            for sl in (site_slug(loc), _slugify(loc)):
                if sl:
                    forward_site_slugs.add(sl)
    backfilled_names = device_tagged_names - device_completed_names
    tagged_names = device_tagged_names | endpoint_names
    completed_names = device_completed_names | endpoint_names
    matched_include_tags_by_name.update(endpoint_matched_tags)

    netbox_names = set()
    netbox_device_name_by_pk = {}
    # ESXi host devices the VMware sync made (tag `forward-vmware`) are that
    # step's own, never in Forward's device rows: not unclaimed, not prunable.
    # Only the source's tenant: the report and every prune built on it name
    # and offer these devices.
    scope = tenant_scope.scope_for(sync)
    for device_id, name in (
        tenant_scope.visible(scope, Device.objects.all())
        .exclude(tags__slug=VMWARE_TAG_SLUG)
        .values_list("pk", "name")
    ):
        name = (name or "").strip()
        if not name:
            continue
        netbox_names.add(name)
        netbox_device_name_by_pk[device_id] = name

    from ..models import ForwardDeviceAbsence
    from ..models import ForwardDeviceTagClaim

    claimed = list(
        ForwardDeviceTagClaim.objects.filter(sync=sync, claim_type="scope")
        .select_related("device")
        .values_list("device_id", "device__name")
    )
    # A device absent from Forward loses its scope claim on the FIRST run that
    # observes the absence: the claim reconciliation releases every claim whose
    # device is not in the current result. So by the second run the claim table
    # no longer remembers that this sync ever managed the device, it drops out of
    # `out_of_scope` entirely, and both the quarantine streak and the prune lose
    # sight of it - the streak cannot pass 1 and the orphan can never be deleted.
    #
    # The absence row is the memory that survives the release, so it is the other
    # half of "this sync previously managed this device". It is created only from
    # a device that held a claim, and it is cleared the moment the device returns
    # to the Forward result, so this widens what counts as previously managed
    # without inventing a claim the sync never made.
    quarantined = list(
        ForwardDeviceAbsence.objects.filter(sync=sync)
        .select_related("device")
        .values_list("device_id", "device__name")
    )
    managed_by_id = dict(claimed)
    for device_id, name in quarantined:
        managed_by_id.setdefault(device_id, name)
    previously_managed = sorted(managed_by_id.items())
    previously_managed_names = {name for _, name in previously_managed}
    present_backfilled = netbox_names & backfilled_names
    # A pod is never synced, so it is not missing; it is counted on its own.
    missing_in_netbox = completed_names - netbox_names - kubernetes_pod_names
    missing_scope_tag_targets = set(matched_include_tags_by_name) - netbox_names
    present_scope_tags_by_name = {
        name: tag_names
        for name, tag_names in matched_include_tags_by_name.items()
        if name in netbox_names
    }

    # A sync may classify only devices it previously claimed. Treating every
    # NetBox device absent from this sync as out of scope creates contradictory
    # negative claims in multi-source deployments.
    #
    # Scope is a question of NAME: is this device in Forward's tag-scope
    # result? 2.9.9 also required the device's site to match a slug derived
    # from Forward's `locationName`, but sites are created from the sync's
    # own device map (its site/site_slug columns, pinned or alias variants
    # included), so that derived slug is not the site the sync would put the
    # device at - on a real estate it matched none of them, and every live
    # device read as out of scope. Which copy of a duplicated name is the
    # stale one is answered separately, from the device map itself, and fed
    # to the site-relabel repair rather than to the tags and prunes.
    out_of_scope_pks = []
    out_of_scope = set()
    for device_id, claimed_name in previously_managed:
        name = netbox_device_name_by_pk.get(device_id)
        if name is None:
            # No longer a NetBox device at all; nothing here to reconcile.
            continue
        if name not in tagged_names:
            out_of_scope_pks.append(device_id)
            out_of_scope.add(name)
    # Primary keys, never names: the panel's red Prune-orphans button deletes
    # this exact set and the page could only ever show 25 of it, so the full
    # list needs a route, and a route needs the ids in the PERSISTED payload
    # (the `_`-prefixed entries below are stripped before the job is stored).
    # Names are customer data in a job payload; keys are not.
    present_backfilled_pks = list(
        tenant_scope.visible(scope, Device.objects.all())
        .filter(name__in=sorted(present_backfilled))
        .values_list("pk", flat=True)
    )

    unmanaged, owned_untagged_names = _unmanaged_device_summary(
        sync,
        tagged_names,
        netbox_device_name_by_pk=netbox_device_name_by_pk,
    )

    # One census query classifies BOTH absent sets. The orphans have carried
    # this split since 2.7.x; the owned-uncovered devices never had it, and
    # "why is this device uncovered" - disabled in Forward, untagged in Forward,
    # or a custom-command source - is the question a customer actually asks
    # when that count grows. The query carries no predicate, so widening the
    # set it classifies costs no extra NQE execution; `forward_api_usage` reads
    # the same after this change as before it.
    # Both prunes delete on `absent`, and an endpoint-derived device that
    # left endpoint scope is missing from `network.devices` while Forward
    # still has it. One extra unfiltered query is the price of `absent`
    # meaning what the prune assumes it means - and it is paid whether or not
    # endpoint sync is on, because turning it off is exactly the moment every
    # endpoint-derived device would otherwise become `absent` and prunable.
    unclaimed_ids = list(unmanaged.get("unclaimed_device_ids") or ())
    unclaimed_names = {
        netbox_device_name_by_pk[device_id]
        for device_id in unclaimed_ids
        if netbox_device_name_by_pk.get(device_id)
    }
    census = _absence_census(
        out_of_scope | owned_untagged_names | unclaimed_names,
        client=client,
        network_id=network_id,
        snapshot_id=snapshot_id,
        endpoint_scope=_endpoint_scope_settings(
            sync, include_tags, exclude_tags, include_match
        ),
        include_tags=include_tags,
    )
    kinds, details = census if census is not None else (None, None)
    absence = _absence_summary(out_of_scope, kinds, details)
    unmanaged["owned_absence"] = _absence_summary(owned_untagged_names, kinds, details)
    # Only `absent` orphans are what `prune_orphan_devices` will actually
    # delete (it gates on cause, same as the uncovered prune two blocks
    # below) - a device Forward still reports under different tags, or
    # classifies as a custom-command source, is a scoping fact, not a
    # removal. Without this the quarantine badge counted every orphan, so
    # "10 in quarantine / 97 prune-eligible" on a fleet with untagged
    # devices among its orphans promised deletions the gate refuses; the
    # button already only ever deletes the absent ones.
    out_of_scope_absent_names = (
        {name for name in out_of_scope if (kinds or {}).get(name) == "absent"}
        if kinds is not None
        else set()
    )
    # Tested against `out_of_scope_pks`, the pks already proven out of
    # scope - not re-derived from `previously_managed` by name alone, which
    # would also catch the LIVE device of a site-relabel pair sharing that
    # name (it is in `previously_managed` too, just not in `out_of_scope`).
    out_of_scope_pk_set = set(out_of_scope_pks)
    out_of_scope_absent_pks = [
        device_id
        for device_id, name in previously_managed
        if device_id in out_of_scope_pk_set and name in out_of_scope_absent_names
    ]
    # The other reason an orphan is never deletable: still in Forward,
    # under different tags or as a custom-command source. The card names
    # this next to the button so "10 held / 97 eligible" cannot be read as
    # "the other 107 will go once the quarantine clears".
    out_of_scope_not_prunable = len(out_of_scope) - len(out_of_scope_absent_names)
    # What the uncovered cleanup would actually act on, and how much of it the
    # quarantine is still holding. Without this the panel shows a count of 105
    # and a button that deletes 3, with nothing on the page explaining the gap.
    owned_absent_names = (
        {name for name in owned_untagged_names if (kinds or {}).get(name) == "absent"}
        if kinds is not None
        else set()
    )
    owned_absent_pks = []
    owned_detail_by_id = {}
    for device_id, name in Device.objects.filter(
        pk__in=list(unmanaged.get("owned_untagged_device_ids") or ())
    ).values_list("pk", "name"):
        name = (name or "").strip()
        if name in owned_absent_names:
            owned_absent_pks.append(device_id)
        detail = (details or {}).get(name)
        if detail:
            owned_detail_by_id[str(device_id)] = detail
    unmanaged["owned_prune_candidates"] = len(owned_absent_pks)
    # The rule behind each uncovered device, by pk - the endpoint-scope rule
    # for an endpoint device Forward still reports, the configuration fact for
    # one it no longer does - so the device page can say what would cover it
    # again.
    unmanaged["owned_detail_by_id"] = owned_detail_by_id
    # Persisted (no leading underscore) so the device page can tell whether one
    # device is in the prune's target set without recomputing the census. Keys
    # only - names are customer data and do not belong in a job payload.
    unmanaged["owned_absent_device_ids"] = sorted(owned_absent_pks)
    unmanaged["owned_quarantine"] = (
        _quarantine_summary(sync, owned_absent_pks)
        if kinds is not None
        else {"available": False}
    )
    # The unmanaged half: devices this sync never claimed. They have no absence
    # history to quarantine on, so nothing deletes them unattended; the operator
    # action `prune_unmanaged_devices` is the only path and acts on the devices
    # Forward does not report at all. Keys only - names stay in the sample.
    unmanaged["unclaimed_absence"] = _absence_summary(unclaimed_names, kinds, details)
    unclaimed_absent_pks = [
        device_id
        for device_id in unclaimed_ids
        if kinds is not None
        and (kinds or {}).get(netbox_device_name_by_pk.get(device_id)) == "absent"
        # Forward's own configuration still lists it (disabled, uncollected or
        # tagged but not collected), so it is not gone.
        and not (details or {}).get(netbox_device_name_by_pk.get(device_id))
    ]
    # Absent from the snapshot is not the same as gone: a device configured in
    # Forward but disabled is absent too. Drop every candidate Forward's device
    # configuration still lists, and drop ALL of them when that cannot be read.
    unmanaged["unclaimed_configuration_checked"] = False
    if unclaimed_absent_pks:
        configured = _forward_configured_names(client, network_id)
        if configured is None:
            unclaimed_absent_pks = []
        else:
            unmanaged["unclaimed_configuration_checked"] = True
            unclaimed_absent_pks = [
                device_id
                for device_id in unclaimed_absent_pks
                if (netbox_device_name_by_pk.get(device_id) or "").strip().casefold()
                not in configured
            ]
    unmanaged["unclaimed_absent_device_ids"] = sorted(unclaimed_absent_pks)

    # Why are the in-scope devices backfilled? Group by the Forward collection
    # error so operators can act (rotate creds for AUTHENTICATION_FAILED, check
    # reachability for CONNECTION_TIMEOUT, finish onboarding for INCOMPLETE_SETUP)
    # without running a manual probe.
    reason_breakdown = {}
    for name in backfilled_names:
        reason = _collection_failure_reason((row_by_name.get(name) or {}).get("reason"))
        reason_breakdown[reason] = reason_breakdown.get(reason, 0) + 1
    reason_breakdown = dict(
        sorted(reason_breakdown.items(), key=lambda kv: (-kv[1], kv[0]))
    )

    present_backfilled_detail = []
    for name in sorted(present_backfilled)[:SAMPLE_LIMIT]:
        row = row_by_name.get(name) or {}
        present_backfilled_detail.append(
            {
                "name": name,
                "reason": _collection_failure_reason(row.get("reason")),
                "stale_days": _stale_days(
                    row.get("backfillTime") or row.get("collectionTime")
                ),
            }
        )

    # Last Forward call of the run, deliberately: which NetBox site each
    # duplicated device name belongs at, from the sync's own device map. Only
    # needed to tell the copies of a duplicated name apart, so an estate
    # without any pays nothing for it.
    # Always asked now: besides telling duplicate copies apart, the same map
    # answers how many devices sit at a site other than the one Forward puts
    # them at (`site_mismatch`), which a customer needed to explain 320 devices
    # at a fallback site.
    forward_sites, forward_site_source = _forward_device_sites(
        sync, snapshot_id=snapshot_id
    )
    forward_site_id_by_device_pk, forward_site_ambiguous_ids = (
        _duplicated_device_forward_sites(netbox_device_name_by_pk, forward_sites)
    )

    # Compute empty orphan sites for the preview (current DB state; prune re-queries
    # after device deletion so sites that become empty then are also removed).
    forward_site_pks = {pk for pks in forward_sites.values() for pk in pks}
    # The same gate as `prune_orphan_sites`, so the preview lists only what the
    # prune would delete.
    sites_known = forward_site_source.get("available") or _no_device_map_by_design(
        sync, forward_site_source
    )
    if sites_known and (forward_site_pks or forward_site_slugs):
        candidates = tenant_scope.visible(
            tenant_scope.scope_for(sync),
            _orphan_site_candidates(forward_site_pks, forward_site_slugs),
        )
        occupied_site_ids = _occupied_site_ids(candidates.values_list("pk", flat=True))
        empty_orphan_sites = list(
            candidates.exclude(pk__in=occupied_site_ids)
            .values_list("name", flat=True)
            .order_by("name")
        )
    else:
        empty_orphan_sites = []

    return {
        "sync_id": sync.pk,
        "sync_name": sync.name,
        "snapshot_selector": sync.get_snapshot_id(),
        "include_tags": sorted(include_tags),
        "exclude_tags": sorted(exclude_tags),
        "include_match": include_match,
        "netbox_device_count": len(netbox_names),
        # Devices, not names: the count `unmanaged.untagged_total` is taken over, so
        # the two can be subtracted. `netbox_device_count` above is distinct names,
        # which is lower when two devices share one.
        "netbox_named_device_total": len(netbox_device_name_by_pk),
        "forward_in_scope_completed": len(device_completed_names),
        "forward_in_scope_endpoints": len(endpoint_names),
        "forward_tagged_backfilled": len(backfilled_names),
        "netbox_present_backfilled": len(present_backfilled),
        "netbox_out_of_scope": len(out_of_scope),
        # The denominator the prune guard measures a shrink against: how many
        # devices this sync had claimed before this result came back.
        "forward_previously_managed": len(previously_managed_names),
        "netbox_empty_orphan_site_count": len(empty_orphan_sites),
        "forward_missing_in_netbox": len(missing_in_netbox),
        "forward_kubernetes_pods_not_synced": len(kubernetes_pod_names),
        "scope_tag_targets_missing_in_netbox": len(missing_scope_tag_targets),
        "backfilled_reason_breakdown": reason_breakdown,
        # Absence is what defines an orphan, so which KIND of absence is the
        # first question to ask before deleting anything.
        "out_of_scope_absence": absence,
        # And the second question is how long the absence has lasted. A device
        # disabled in Forward looks exactly like one that left, so orphans wait
        # out a quarantine before the prune will touch them.
        "out_of_scope_quarantine": (
            _quarantine_summary(sync, out_of_scope_absent_pks)
            if kinds is not None
            else {"available": False}
        ),
        "out_of_scope_not_prunable": out_of_scope_not_prunable,
        # For every NetBox device sharing its (casefolded) name with another:
        # the NetBox site the sync's device map puts that name at now. Keys
        # and values are primary keys only. This is what proves which copy of
        # a site-relabel duplicate is the stale one.
        "forward_site_id_by_device_pk": forward_site_id_by_device_pk,
        # Every site Forward uses: the device map's sites (pks) and the slugs of
        # the devices' Forward locations. The full sets Prune orphans uses, stored
        # so a later reader (the site-move page and jobs) excludes the same sites.
        "forward_site_ids": sorted(forward_site_pks),
        "forward_site_slugs": sorted(forward_site_slugs),
        "forward_site_ambiguous_device_ids": forward_site_ambiguous_ids,
        "forward_site_source": forward_site_source,
        # Counted only from a complete device map: a partial one would call every
        # device it lacks unplaced.
        "site_mismatch": _site_mismatch_summary(
            netbox_device_name_by_pk,
            forward_sites if forward_site_source.get("available") else {},
        ),
        # "Carries neither include tag" covers two opposite situations. Orphans
        # can read zero while hundreds of devices are untagged, because a device
        # this sync never claimed is not an orphan of it.
        "unmanaged": unmanaged,
        # How many devices each site mapping rule places (utilities/site_tag.py).
        "site_rules": summarize_site_rule_matches(site_rules, rows),
        "out_of_scope_sample": sorted(out_of_scope)[:SAMPLE_LIMIT],
        "empty_orphan_site_sample": empty_orphan_sites[:SAMPLE_LIMIT],
        "present_backfilled_sample": sorted(present_backfilled)[:SAMPLE_LIMIT],
        "present_backfilled_detail_sample": present_backfilled_detail,
        "missing_in_netbox_sample": sorted(missing_in_netbox)[:SAMPLE_LIMIT],
        "scope_tag_targets_missing_sample": sorted(missing_scope_tag_targets)[
            :SAMPLE_LIMIT
        ],
        # Internal sets for prune/tag; not meant for JSON serialization.
        "_tagged_names": tagged_names,
        "_device_tagged_names": device_tagged_names,
        "_forward_site_slugs": forward_site_slugs,
        "_forward_site_pks": forward_site_pks,
        "_out_of_scope": out_of_scope,
        "_owned_untagged": owned_untagged_names,
        "_missing_in_netbox": missing_in_netbox,
        # Persisted (no leading underscore): the two full-list views read
        # these. `_out_of_scope_pks` is kept for the prune, which runs inside
        # the same call and wants the unserialized form.
        "out_of_scope_device_ids": sorted(out_of_scope_pks),
        "present_backfilled_device_ids": sorted(present_backfilled_pks),
        "_out_of_scope_pks": out_of_scope_pks,
        # The census verdict per name. A cleanup acts only on "absent"; a device
        # Forward still reports is a scoping question, not a dead device.
        "_absence_kinds": kinds,
        "_absence_details": details,
        "_owned_untagged_pks": list(unmanaged.get("owned_untagged_device_ids") or ()),
        "_present_backfilled": present_backfilled,
        "_matched_include_tags_by_name": present_scope_tags_by_name,
    }


def _unmanaged_device_summary(sync, tagged_names, *, netbox_device_name_by_pk):
    """Split NetBox devices the current result does not cover by ownership.

    "This device carries neither include tag" is one observation covering two
    opposite situations, and an operator cannot act until they are separated:

      `owned_untagged`   - this sync holds a ForwardDeviceIdentity for the
                           device, so it created it, but the device is absent
                           from the current tag-scope result. Either it left
                           scope, or the tag was never applied. Ours either way,
                           and worth investigating.
      `unclaimed`        - no identity from this sync. Not ours to reason about:
                           another source created it, an operator did, or it is
                           a leftover from a configuration that no longer
                           applies - imported SNMP endpoints predate the change
                           that stopped generic endpoints being imported by
                           default, and nothing has ever revisited them.

    Deliberately read-only, local, and free: no Forward call, no deletion, and
    no inference about which of the two an operator should care about. The
    counts and the filters are the product; the judgement stays with them.

    Returns ``(summary, owned_names)``. The summary is JSON-safe and carries
    only counts and truncated samples; the full owned name set is handed back
    separately because it is what the ``forward-uncovered`` tag is maintained
    from, and it must not reach a persisted diagnostic.
    """
    from ..models import ForwardDeviceIdentity

    untagged = [
        (device_id, name)
        for device_id, name in netbox_device_name_by_pk.items()
        if name not in tagged_names
    ]
    if not untagged:
        return {
            "untagged_total": 0,
            "owned_untagged": 0,
            "unclaimed": 0,
            "owned_untagged_sample": [],
            "unclaimed_sample": [],
            "owned_untagged_device_ids": [],
            "unclaimed_device_ids": [],
        }, set()
    owned_ids = set(
        ForwardDeviceIdentity.objects.filter(
            sync=sync,
            device_id__in=[device_id for device_id, _ in untagged],
        ).values_list("device_id", flat=True)
    )
    owned = sorted(name for device_id, name in untagged if device_id in owned_ids)
    unclaimed = sorted(
        name for device_id, name in untagged if device_id not in owned_ids
    )
    # The primary keys, so the page can LIST either half in full. Names stay
    # capped at the sample size because they are customer data in a persisted
    # job payload; keys are not, and NetBox's own device table renders them.
    # The unclaimed half is the one nothing else can list: it is not this
    # sync's data, so no tag is maintained for it, and until these keys were
    # kept an operator whose count was mostly unclaimed could see 25 names of
    # it and nothing more.
    return {
        "untagged_total": len(untagged),
        "owned_untagged": len(owned),
        "unclaimed": len(unclaimed),
        "owned_untagged_sample": owned[:SAMPLE_LIMIT],
        "unclaimed_sample": unclaimed[:SAMPLE_LIMIT],
        "owned_untagged_device_ids": sorted(
            device_id for device_id, _ in untagged if device_id in owned_ids
        ),
        "unclaimed_device_ids": sorted(
            device_id for device_id, _ in untagged if device_id not in owned_ids
        ),
    }, set(owned)


def _classify_out_of_scope_absence(
    out_of_scope,
    *,
    client,
    network_id,
    snapshot_id,
):
    """Say WHICH kind of absence put each orphan out of scope.

    Membership is decided purely by absence from the tag-scope result, and three
    very different situations produce that absence:

      `absent_from_snapshot`  - Forward does not have the device at all. It was
                                removed from the network, or collection stopped
                                returning it.
      `present_untagged`      - Forward has it and may well have collected it,
                                but it no longer matches the include/exclude tag
                                predicate. A Forward-side tag edit looks like
                                this.
      `vendor_excluded`       - Forward has it but classifies it as a custom
                                command source, which every bundled query
                                filters out.

    Without this the panel can only say "absent from the result", and telling
    the three apart needs a live NQE probe the operator cannot run. That matters
    most when it is most dangerous: a query that silently narrowed presents as a
    large `present_untagged` set, and Prune orphans would delete live devices.

    Costs one NQE execution, and only when orphans exist - a converged sync adds
    no calls at all. The query carries no tag predicate and no vendor guard on
    purpose: it must see the devices the scope query filtered OUT.
    """
    return _absence_summary(
        out_of_scope,
        _absence_kinds(
            out_of_scope,
            client=client,
            network_id=network_id,
            snapshot_id=snapshot_id,
        ),
    )


# Why an endpoint-derived device is `untagged` rather than `absent`: Forward
# still reports it under `network.endpoints`, and one of these rules keeps it
# out of the endpoint scope query. Each names the setting or the Forward-side
# fact an operator would change, which is the point of splitting them.
ENDPOINT_ABSENCE_DETAILS = {
    "endpoint_scope_off": "endpoint sync is off on this source",
    "endpoint_no_snmp": "Forward has no SNMP output for it in this snapshot",
    "endpoint_cimc": "a CIMC controller, modelled as inventory rather than a device",
    "endpoint_generic": "a generic SNMP endpoint, and generic endpoints are not imported",
    "endpoint_untagged": "its endpoint tags match none of the include tags",
    "endpoint_in_scope": "in endpoint scope by every rule, yet not in the result",
}


# Why an `absent` device is still "in Forward" when the operator looks: the
# snapshot has no device by this name, but Forward's CONFIGURATION still lists
# it under one of the sync's include tags. The Device Tags page reads the
# configuration, every NQE query reads the snapshot, and the difference is what
# a customer reported as "the tags are in Forward but did not make it into
# NetBox" - 321 devices at once. Each names the Forward-side fact that keeps the
# device out of the snapshot. A device under none of these is simply absent:
# not tagged in the configuration either, so it genuinely left.
ABSENT_DETAILS = {
    "absent_configured_disabled": (
        "configured and tagged in Forward, but collection is disabled"
    ),
    "absent_configured_uncollected": (
        "configured and tagged in Forward, but not in this snapshot"
    ),
    "absent_tag_only": (
        "tagged in Forward's device tags, but not a configured device "
        "(a vsys or vdom child, a controller-managed device, or a stale tag entry)"
    ),
}


def _configured_absence_details(names, *, client, network_id, include_tags):
    """``{name: detail}`` for each absent name Forward still lists under an
    include tag - from the network configuration, which is what the operator
    sees in Forward's UI. Advisory: a failure here (permissions, an older
    Forward) leaves the census verdicts untouched and every name plainly
    ``absent``, exactly as before this existed.
    """
    include_tags = [str(tag).strip() for tag in include_tags or () if str(tag).strip()]
    if not names or not include_tags:
        return {}
    try:
        names_by_tag = get_configured_device_tags(client, network_id)
    except JobTimeoutException:
        raise
    except Exception:
        return {}
    if not isinstance(names_by_tag, dict):
        return {}
    configured_tagged = set()
    for tag in include_tags:
        members = names_by_tag.get(tag)
        if isinstance(members, (set, frozenset, list, tuple)):
            configured_tagged.update(str(name) for name in members)
    tagged_absent = [name for name in names if name in configured_tagged]
    if not tagged_absent:
        return {}
    try:
        collect_by_name = get_classic_device_collection(client, network_id)
    except JobTimeoutException:
        raise
    except Exception:
        collect_by_name = {}
    if not isinstance(collect_by_name, dict):
        collect_by_name = {}
    details = {}
    for name in tagged_absent:
        if name not in collect_by_name:
            details[name] = "absent_tag_only"
        elif collect_by_name[name] is False:
            details[name] = "absent_configured_disabled"
        else:
            details[name] = "absent_configured_uncollected"
    return details


def _forward_configured_names(client, network_id):
    """Casefolded names Forward's CONFIGURATION holds, in any state.

    Two reads, both needed. The classic device list holds network devices in any
    collect state (a disabled device is configured but absent from the snapshot,
    exactly like a removed one). SNMP endpoints are NOT in that list - checked
    against a real network, none of its endpoints were - but every one of them is
    in the device-tag configuration, so a failed endpoint that dropped out of the
    snapshot is still listed there. Returns ``None`` when either read fails:
    callers must treat that as "unknown" and refuse, never as "nothing
    configured"."""
    names = set()
    try:
        collect_by_name = get_classic_device_collection(client, network_id)
        names_by_tag = get_configured_device_tags(client, network_id)
    except JobTimeoutException:
        raise
    except Exception:
        return None
    if not isinstance(collect_by_name, dict) or not isinstance(names_by_tag, dict):
        return None
    names.update(str(name).strip().casefold() for name in collect_by_name)
    for members in names_by_tag.values():
        if isinstance(members, (set, frozenset, list, tuple)):
            names.update(str(name).strip().casefold() for name in members)
    return names


def _endpoint_scope_settings(sync, include_tags, exclude_tags, include_match):
    """The endpoint-scope rules, as the census needs them to explain a miss."""
    parameters = dict(getattr(sync.source, "parameters", {}) or {})
    return {
        "enabled": bool(parameters.get("sync_endpoints")),
        "generic": bool(parameters.get("sync_generic_endpoints")),
        "include_tags": (
            list(include_tags)
            if effective_scope_endpoints_by_include_tags(parameters)
            else []
        ),
        "exclude_tags": list(exclude_tags or ()),
        "include_match": include_match,
    }


def _endpoint_absence_detail(row, scope):
    """Which endpoint-scope rule keeps this Forward endpoint out of the result."""
    if not scope.get("enabled"):
        return "endpoint_scope_off"
    if not row.get("has_snmp"):
        return "endpoint_no_snmp"
    if row.get("cimc"):
        return "endpoint_cimc"
    if not row.get("console") and not scope.get("generic"):
        return "endpoint_generic"
    tags = {str(tag) for tag in (row.get("tags") or [])}
    include_tags = scope.get("include_tags") or []
    if include_tags:
        matched = [tag for tag in include_tags if tag in tags]
        required = len(include_tags) if scope.get("include_match") == "all" else 1
        if len(matched) < required:
            return "endpoint_untagged"
    if any(tag in tags for tag in scope.get("exclude_tags") or []):
        return "endpoint_untagged"
    return "endpoint_in_scope"


def _absence_census(
    names,
    *,
    client,
    network_id,
    snapshot_id,
    endpoint_scope=None,
    include_tags=None,
):
    """Classify each name: ``(kinds, details)``, or ``None`` if the census
    could not run so every caller renders "unavailable" rather than a zero.

    ``kinds`` is three-valued - ``absent``, ``untagged`` or ``vendor_excluded``
    - and is what both prunes gate on; that vocabulary must not widen.
    ``details`` refines ``untagged`` for endpoint-derived devices with the
    endpoint-scope rule that excludes them (see ``ENDPOINT_ABSENCE_DETAILS``),
    because "in Forward but untagged" is one badge covering a console server
    whose tags need adding to the include set and a generic SNMP endpoint that
    is out by design. It refines ``absent`` the same way, with the Forward
    configuration fact that keeps a still-tagged device out of the snapshot
    (see ``ABSENT_DETAILS``) - two REST reads, only when absent names exist
    and only advisory: the verdict stays ``absent`` and the prunes gate on it
    exactly as before.

    One query per Forward table for however many names are asked about. Neither
    carries a tag predicate or a vendor guard, on purpose: the census must see
    the devices the scope query filtered OUT. `absent` means "Forward does not
    have this at all", and it is what both prunes delete on; an SNMP-endpoint
    device that drops out of endpoint scope is missing from ``network.devices``
    while Forward still reports it under ``network.endpoints``, so the endpoint
    table is always probed.
    """
    if not names:
        return {}, {}
    scope = endpoint_scope or {"enabled": False}

    query = "\n".join(
        [
            "foreach device in network.devices",
            "select {",
            "  name: device.name,",
            "  vendor: toString(device.platform.vendor)",
            "}",
        ]
    )
    endpoint_query = "\n".join(
        [
            "foreach endpoint in network.endpoints",
            'let sysDescrOpt = max(foreach o in endpoint.snmpOutputs where o.requestedOid == "1.3.6.1.2.1.1.1" select max(foreach e in o.rawOidEntries select e.rawValue))',
            'let sysObjIdOpt = max(foreach o in endpoint.snmpOutputs where o.requestedOid == "1.3.6.1.2.1.1.2" select max(foreach e in o.rawOidEntries select e.rawValue))',
            'let sysDescr = if isPresent(sysDescrOpt) then toLowerCase(sysDescrOpt) else ""',
            'let sysObjId = if isPresent(sysObjIdOpt) then sysObjIdOpt else ""',
            "let nameLower = toLowerCase(toString(endpoint.name))",
            "let profileLower = toLowerCase(toString(endpoint.profileName))",
            "select {",
            "  name: endpoint.name,",
            "  has_snmp: !isEmpty(endpoint.snmpOutputs),",
            '  cimc: matches(nameLower, "*cimc*") || matches(profileLower, "*cimc*") || matches(sysDescr, "*cisco integrated management controller*"),',
            '  console: matches(sysObjId, "1.3.6.1.4.1.10418.*") || matches(sysObjId, "1.3.6.1.4.1.2925.*") || matches(sysDescr, "*avocent*") || matches(sysDescr, "*cyclades*") || matches(sysDescr, "*alterpath*") || matches(sysObjId, "1.3.6.1.4.1.25049.*") || matches(sysDescr, "*opengear*"),',
            "  tags: endpoint.tagNames",
            "}",
        ]
    )
    try:
        rows = run_nqe_query(
            client,
            query=query,
            network_id=network_id,
            snapshot_id=snapshot_id,
            fetch_all=True,
        )
        # Unfiltered by tag on purpose, exactly like the device half: a name
        # Forward still reports anywhere is not `absent`, whatever scope it has
        # fallen out of.
        endpoint_rows = run_nqe_query(
            client,
            query=endpoint_query,
            network_id=network_id,
            snapshot_id=snapshot_id,
            fetch_all=True,
        )
    except JobTimeoutException:
        # The worker is being torn down; swallowing this would let the job look
        # like it finished. Never a classification failure.
        raise
    except Exception:
        # Advisory only. This must never fail the report that operators use to
        # decide whether a prune is safe - a missing classification is far
        # better than no scope report at all.
        return None

    vendor_by_name = {}
    for row in rows:
        name = str(row.get("name") or "").strip()
        if name:
            vendor_by_name[name] = str(row.get("vendor") or "")

    endpoint_by_name = {}
    for row in endpoint_rows:
        name = str(row.get("name") or "").strip()
        if name:
            endpoint_by_name[name] = row

    # NetBox identifies a device by name case-insensitively, so Forward reporting
    # `CORE-RTR1` makes a NetBox `core-rtr1` present, not absent. Matching exactly
    # alone would let a case-only difference read as "Forward does not have it".
    vendor_by_folded = {
        name.casefold(): vendor for name, vendor in vendor_by_name.items()
    }
    endpoint_folded = {name.casefold() for name in endpoint_by_name}
    kinds = {}
    details = {}
    for name in names:
        vendor = vendor_by_name.get(name)
        if (
            vendor is None
            and name not in endpoint_by_name
            and (
                name.casefold() in vendor_by_folded
                or name.casefold() in endpoint_folded
            )
        ):
            kinds[name] = "untagged"
            continue
        if vendor is None:
            # Forward has no DEVICE by this name. Before calling it absent,
            # check the endpoint table: an endpoint-derived device that left
            # endpoint scope is still reported by Forward, so it is a scoping
            # decision (`untagged`) rather than a removal, and must never be
            # deleted by a prune that acts on absence.
            endpoint = endpoint_by_name.get(name)
            if endpoint is None:
                kinds[name] = "absent"
            else:
                kinds[name] = "untagged"
                details[name] = _endpoint_absence_detail(endpoint, scope)
        elif vendor.endswith("FORWARD_CUSTOM"):
            kinds[name] = "vendor_excluded"
        else:
            kinds[name] = "untagged"
    details.update(
        _configured_absence_details(
            [name for name in names if kinds.get(name) == "absent"],
            client=client,
            network_id=network_id,
            include_tags=include_tags,
        )
    )
    return kinds, details


def _absence_kinds(names, *, client, network_id, snapshot_id, include_endpoints=True):
    """``kinds`` alone; see ``_absence_census``. Kept for callers that gate."""
    census = _absence_census(
        names, client=client, network_id=network_id, snapshot_id=snapshot_id
    )
    return None if census is None else census[0]


def _detail_breakdown(names, details, labels):
    by_detail = {}
    for name in names:
        detail = (details or {}).get(name)
        if detail:
            by_detail.setdefault(detail, []).append(name)
    return [
        {
            "reason": reason,
            "label": labels.get(reason, reason),
            "count": len(members),
            "sample": members[:SAMPLE_LIMIT],
        }
        for reason, members in sorted(by_detail.items())
    ]


def _absence_summary(names, kinds, details=None):
    """The panel's three counts and samples for one absent set, plus the
    endpoint breakdown of ``present_untagged`` and the configuration breakdown
    of ``absent_from_snapshot`` (reason -> count and sample)."""
    if not names:
        return {
            "available": True,
            "absent_from_snapshot": 0,
            "present_untagged": 0,
            "vendor_excluded": 0,
            "absent_from_snapshot_sample": [],
            "present_untagged_sample": [],
            "vendor_excluded_sample": [],
            "endpoint_detail": [],
            "absent_detail": [],
            "absent_still_tagged": 0,
        }
    if kinds is None:
        return {"available": False}
    absent = sorted(name for name in names if kinds.get(name) == "absent")
    untagged = sorted(name for name in names if kinds.get(name) == "untagged")
    vendor_excluded = sorted(
        name for name in names if kinds.get(name) == "vendor_excluded"
    )
    absent_detail = _detail_breakdown(absent, details, ABSENT_DETAILS)
    return {
        "available": True,
        "absent_from_snapshot": len(absent),
        "present_untagged": len(untagged),
        "vendor_excluded": len(vendor_excluded),
        "absent_from_snapshot_sample": absent[:SAMPLE_LIMIT],
        "present_untagged_sample": untagged[:SAMPLE_LIMIT],
        "vendor_excluded_sample": vendor_excluded[:SAMPLE_LIMIT],
        "endpoint_detail": _detail_breakdown(
            untagged, details, ENDPOINT_ABSENCE_DETAILS
        ),
        "absent_detail": absent_detail,
        # How many of the "gone from Forward" devices Forward's own UI still
        # shows under an include tag - the number a customer will quote back.
        "absent_still_tagged": sum(row["count"] for row in absent_detail),
    }


def _endpoint_scope_names(
    sync,
    *,
    client,
    network_id,
    snapshot_id,
    include_tags,
    exclude_tags,
    include_match,
) -> tuple[set[str], dict[str, list[str]]]:
    """Return endpoint-import names protected by reconciliation and prune."""
    source_parameters = dict(getattr(sync.source, "parameters", {}) or {})
    if not source_parameters.get("sync_endpoints"):
        return set(), {}

    endpoint_include_tags = (
        list(include_tags)
        if effective_scope_endpoints_by_include_tags(source_parameters)
        else []
    )
    query = "\n".join(
        [
            "foreach endpoint in network.endpoints",
            "where !isEmpty(endpoint.snmpOutputs)",
            *build_endpoint_tag_scope_where(
                endpoint_include_tags,
                exclude_tags,
                include_match,
            ),
            *build_endpoint_device_eligibility_where(
                sync_generic_endpoints=bool(
                    source_parameters.get("sync_generic_endpoints")
                )
            ),
            "select { name: endpoint.name, tagNames: endpoint.tagNames }",
        ]
    )
    rows = run_nqe_query(
        client,
        query=query,
        network_id=network_id,
        snapshot_id=snapshot_id,
        fetch_all=True,
    )
    names = {
        str(row.get("name") or "").strip()
        for row in rows
        if str(row.get("name") or "").strip()
    }
    include_tag_set = set(include_tags)
    matched = {}
    for row in rows:
        name = str(row.get("name") or "").strip()
        if not name:
            continue
        tag_names = sorted(
            include_tag_set.intersection(
                str(tag) for tag in (row.get("tagNames") or [])
            )
        )
        if tag_names:
            matched[name] = tag_names
    return names, matched


class EmptyForwardScopeError(RuntimeError):
    """Raised when an empty Forward scope would make a mutation unsafe."""


class ScopeCensusUnavailableError(RuntimeError):
    """The census that says why a device is uncovered did not run.

    Raised rather than treated as "no devices are absent": a census failure and
    a genuinely empty absent set look identical from the counts, and only one of
    them makes deleting safe.
    """


class ScopeShrinkGuardError(RuntimeError):
    """Raised when the scope shrank far enough that a prune looks like a fault.

    The zero-device guard only catches a query that returned nothing at all. A
    query that returns most of the fleet - a Forward-side tag edit, a partial
    result, an org query that starts failing - passes it cleanly, and every
    device missing from that result is then deleted as an orphan.
    """


def _require_survivable_scope_shrink(report, *, allow_scope_shrink):
    previously_managed = int(report.get("forward_previously_managed") or 0)
    # Devices, not distinct names: two out-of-scope devices can share a name
    # (a site-relabel pair not yet merged is exactly that shape), and
    # `_out_of_scope` is a name-set - counting it undercounts the real
    # shrink by however many such collisions exist.
    orphan_count = len(report.get("_out_of_scope_pks") or ())
    if allow_scope_shrink or not previously_managed or not orphan_count:
        return
    if orphan_count <= SCOPE_SHRINK_REFUSAL_FLOOR:
        return
    ratio = orphan_count / previously_managed
    if ratio <= SCOPE_SHRINK_REFUSAL_RATIO:
        return
    raise ScopeShrinkGuardError(
        f"Refusing to prune: {orphan_count} of {previously_managed} devices "
        f"this sync previously claimed ({ratio:.0%}) are absent from the "
        "current Forward scope result. Above "
        f"{SCOPE_SHRINK_REFUSAL_RATIO:.0%} this is treated as a scope or "
        "query fault rather than devices leaving scope. Confirm the Forward "
        "query and its include tags still return the whole fleet, then re-run "
        "with the scope-shrink override if the removal is genuinely intended."
    )


def _require_nonempty_forward_scope(report, *, operation):
    if not report.get("_tagged_names"):
        raise EmptyForwardScopeError(
            "The Forward scope query returned 0 devices or endpoints; refusing "
            f"to {operation} because every NetBox device would be treated as "
            "out of scope."
        )


def _exclude_site_relabel_pending_pks(sync, device_pks):
    """Drop any pk still part of an unmerged site-relabel pair.

    Held pairs too, not only mergeable ones: a duplicated name whose copies
    the repair could not tell apart is exactly the case where deleting either
    copy is a guess. Which device to keep is the operator's call, made through
    `merge_site_relabel_duplicates`, not this prune's. `site_relabel_pairs` is
    DB-local (no live Forward call), so this costs a few queries, not a repeat
    of the report's own Forward fetch.
    """
    if not device_pks:
        return list(device_pks)
    report = site_relabel_pairs(sync)
    pending = [*report["pairs"], *report["held"]]
    if not pending:
        return list(device_pks)
    excluded = {
        pk
        for pair in pending
        for pk in (pair.get("members") or (pair["older_pk"], pair["newer_pk"]))
    }
    return [pk for pk in device_pks if pk not in excluded]


def _prunable_device_order(device_ids):
    """Return child-before-parent order and fail-closed cyclic identities."""
    from ..models import ForwardVirtualParentClaim

    candidate_ids = set(device_ids)
    dependencies = {device_id: set() for device_id in candidate_ids}
    dependents = {device_id: set() for device_id in candidate_ids}
    for child_id, parent_id in ForwardVirtualParentClaim.objects.filter(
        device_id__in=candidate_ids,
        parent_device_id__in=candidate_ids,
    ).values_list("device_id", "parent_device_id"):
        if child_id == parent_id:
            dependencies[parent_id].add(child_id)
            continue
        dependencies[parent_id].add(child_id)
        dependents[child_id].add(parent_id)

    ready = [
        device_id
        for device_id, required_ids in dependencies.items()
        if not required_ids
    ]
    heapq.heapify(ready)
    ordered = []
    while ready:
        device_id = heapq.heappop(ready)
        ordered.append(device_id)
        for parent_id in sorted(dependents[device_id]):
            dependencies[parent_id].discard(device_id)
            if not dependencies[parent_id]:
                heapq.heappush(ready, parent_id)
    cyclic_ids = candidate_ids.difference(ordered)
    return ordered, cyclic_ids


def _prune_result(
    *,
    required_runs,
    required_hours,
    pruned_device_count=0,
    pruned_object_count=0,
    out_of_scope_sample=(),
    ownership_blocked_device_count=0,
    protected_device_count=0,
    held_device_count=0,
    overridden_device_count=0,
    restricted_refusals=None,
) -> dict:
    """One shape for every exit from the prune, however early it returns.

    The early returns used to omit keys the later one carried, so a caller that
    read `result["ownership_blocked_device_count"]` worked or raised KeyError
    depending on how far the prune got - a difference nothing in the signature
    hints at.
    """
    return {
        "pruned_device_count": pruned_device_count,
        "pruned_object_count": pruned_object_count,
        "out_of_scope_sample": list(out_of_scope_sample),
        "ownership_blocked_device_count": ownership_blocked_device_count,
        "protected_device_count": protected_device_count,
        "quarantine_required_runs": required_runs,
        "quarantine_required_hours": required_hours,
        "quarantine_held_device_count": held_device_count,
        "quarantine_overridden_device_count": overridden_device_count,
        # Why a specifically-requested device was not deleted, by reason. Empty
        # lists on every unrestricted exit, so the key is always present and
        # always means the same thing.
        "restricted_refusals": dict(
            restricted_refusals or {"not_owned": [], "not_absent": [], "held": []}
        ),
    }


class _PruneRefused(Exception):
    """A device's routing rows could not all be released; ``refused`` says what."""

    def __init__(self, refused):
        super().__init__("a device is protected by rows outside the allowlist")
        self.refused = dict(refused)


def _release_routing_rows_owned_by(device, selected_ids):
    """Delete the routing rows that hang off ``device`` and only off devices
    being pruned in this call, so the device can be deleted.

    The same allowlist and owner rule as the device list's routing cascade
    (`device_cascade_delete.release_routing_rows`): a row that belongs to a
    device that stays is never removed. Returns ``(released, refused)``.
    """
    from .routing_owners import is_releasable_routing_row
    from .routing_owners import owning_device_ids

    selected = set(selected_ids)
    cache = {}

    def releasable(row):
        if not is_releasable_routing_row(row._meta.label_lower):
            return False
        owners = owning_device_ids(row, _cache=cache)
        return bool(owners) and owners <= selected

    return _release_routing_rows_protecting(device, releasable=releasable)


# The tag on everything the Kubernetes step makes (`sync_kubernetes`), named
# rather than imported, as stale_row_cleanup does.
_KUBERNETES_TAG_SLUG = "forward-kubernetes"


def _delete_prunable_devices(
    sync,
    device_pks,
    *,
    release_routing=True,
    protected_by_device=None,
    unmanaged=False,
):
    """Delete devices, releasing ownership first and respecting PROTECT.

    ``protected_by_device``, when given a dict, is filled with ``{device pk:
    {model label: count}}`` for each device a protecting record refused, so a
    caller can say which device is held by what. Callers that do not pass it are
    unaffected.

    One implementation, shared by every prune. A second copy of this loop is
    how a delete path acquires a guard the other one does not have, and the
    deletes here are permanent.

    Returns the ids actually deleted, the total objects removed, a tally of what
    refused by model label, and the ids ownership would not release.
    """
    from .ownership import ownership_write_lock
    from .ownership import _release_prunable_device_ownership_locked

    deleted_total = 0
    pruned_device_ids = []
    protected_tally = {}
    ownership_blocked_ids = set()
    # Backstop for every prune: a VMware ESXi host device, or a device the Kubernetes
    # step tagged, is never deleted here, whatever selected it. Only their own steps
    # remove what they made.
    pending_device_ids = set(device_pks) - set(
        Device.objects.filter(
            pk__in=list(device_pks),
            tags__slug__in=[VMWARE_TAG_SLUG, _KUBERNETES_TAG_SLUG],
        ).values_list("pk", flat=True)
    )
    while pending_device_ids:
        ordered_device_ids, cyclic_device_ids = _prunable_device_order(
            pending_device_ids
        )
        if cyclic_device_ids:
            ownership_blocked_ids.update(cyclic_device_ids)
            protected_tally["forward_netbox.forwardvirtualparentclaim"] = (
                protected_tally.get(
                    "forward_netbox.forwardvirtualparentclaim",
                    0,
                )
                + len(cyclic_device_ids)
            )
        retry_device_ids = set()
        pass_progress = False
        for device_id in ordered_device_ids:
            try:
                with ownership_write_lock():
                    release = _release_prunable_device_ownership_locked(
                        sync,
                        [device_id],
                    )
                    if release["blocked_device_ids"]:
                        retry_device_ids.add(device_id)
                        continue
                    lock_related_writes_for_delete(
                        Device,
                        using=Device.objects.db,
                    )
                    device = Device.objects.filter(pk=device_id).first()
                    if device is not None:
                        # Each device commits on its own, so "the devices being
                        # pruned" means this one and those already deleted. A
                        # co-selected device that is still pending may yet be
                        # refused and stay; its routing is not this delete's to
                        # remove, and a peer of it gets the detach instead.
                        gone = {device_id, *pruned_device_ids}
                        _detach_addresses_foreign_routing_holds(device, gone)
                        refused_rows = {}
                        if release_routing:
                            _, refused_rows = _release_routing_rows_owned_by(
                                device, gone
                            )
                        if refused_rows:
                            # Something outside the routing allowlist also
                            # protects it: undo the release, ownership
                            # included, and report what refused.
                            raise _PruneRefused(refused_rows)
                    # The one tenant check every device prune passes. An unmanaged
                    # device predates the sync, so it has no creation to prove.
                    if device is not None and tenant_scope.delete_refusal(
                        sync, device, require_proof=not unmanaged
                    ):
                        raise _PruneRefused({"held_by_tenant_or_unproven": 1})
                    deleted, _ = Device.objects.filter(pk=device_id).delete()
                    deleted_total += deleted
                    pruned_device_ids.append(device_id)
                    pass_progress = True
            except ProtectedError as exc:
                for obj in exc.protected_objects:
                    label = obj._meta.label_lower
                    protected_tally[label] = protected_tally.get(label, 0) + 1
                    if protected_by_device is not None:
                        held = protected_by_device.setdefault(device_id, {})
                        held[label] = held.get(label, 0) + 1
            except _PruneRefused as exc:
                for label, count in exc.refused.items():
                    protected_tally[label] = protected_tally.get(label, 0) + count
                    if protected_by_device is not None:
                        held = protected_by_device.setdefault(device_id, {})
                        held[label] = held.get(label, 0) + count
        if not retry_device_ids:
            break
        if not pass_progress:
            ownership_blocked_ids.update(retry_device_ids)
            break
        pending_device_ids = retry_device_ids
    return pruned_device_ids, deleted_total, protected_tally, ownership_blocked_ids


def _permitted_device_pks(user, device_pks, action="delete"):
    """``device_pks`` that ``user``'s object permissions allow ``action`` on.

    All of them when no user asked (a management or system call).
    """
    if user is None:
        return list(device_pks)
    allowed = set(
        Device.objects.restrict(user, action)
        .filter(pk__in=list(device_pks))
        .values_list("pk", flat=True)
    )
    return [pk for pk in device_pks if pk in allowed]


def _with_permission_refusals(result, count):
    if count:
        result["permission_refused_device_count"] = count
    return result


def prune_orphan_devices(
    sync,
    *,
    report=None,
    allow_scope_shrink=False,
    include_quarantined=False,
    user=None,
) -> dict:
    """Delete NetBox devices not present in the sync's Forward scope.

    Safety, in order: refuses when the Forward query returned 0 devices; refuses
    when the result shrank far enough that a query fault is likelier than devices
    genuinely leaving scope; and holds back any orphan whose absence has not yet
    persisted through the quarantine. Tagged-but-backfilled devices are
    preserved. Returns counts. Pass ``report`` (from
    ``compute_scope_reconciliation``) to avoid re-running the Forward query.

    ``include_quarantined`` is for the manual button only. A person looking at a
    named list of orphans and choosing to delete them is a different act from a
    scheduled job doing it unattended, and it is the unattended path that caused
    the harm. The automated caller does not pass it.
    """
    if report is None:
        report = compute_scope_reconciliation(sync)
    out_of_scope = report["_out_of_scope"]
    if not report.get("_device_tagged_names", report["_tagged_names"]):
        raise EmptyForwardScopeError(
            "The Forward scope query returned 0 devices; refusing to prune because "
            "every NetBox device would be treated as an orphan."
        )
    _require_survivable_scope_shrink(report, allow_scope_shrink=allow_scope_shrink)
    if not out_of_scope:
        required_runs, required_hours = absence_quarantine_thresholds(sync)
        return _prune_result(
            required_runs=required_runs,
            required_hours=required_hours,
        )

    orphans = sorted(out_of_scope)
    # Delete by the explicit device PKs resolved at scope-compute time
    # (identity-aware) rather than re-matching the non-unique device name at delete
    # time. Reports without exact identity evidence fail closed.
    orphan_pks = list(report.get("_out_of_scope_pks") or [])
    if not orphan_pks and orphans:
        raise ValueError(
            "Orphan prune requires exact device identity evidence from the current "
            "scope reconciliation report."
        )
    # Gate on the CAUSE of the absence, exactly as the uncovered prune does.
    # Out-of-scope membership is decided purely by absence from the current tag
    # result, and that covers three situations with opposite remedies: a device
    # Forward no longer has, one Forward still reports under different tags, and
    # one Forward classifies as a custom-command source. Only the first is a
    # removal. Without this gate a Forward-side tag edit, or a query that
    # narrowed, made live devices prune-eligible - the panel showed 63 gone and
    # 2 still in Forward while offering to delete all 65.
    kinds = report.get("_absence_kinds")
    if kinds is None:
        raise ScopeCensusUnavailableError(
            "The Forward census that classifies each absence did not run, so an "
            "orphan prune cannot tell a removed device from one Forward still "
            "reports. Refresh the scope reconciliation report and retry."
        )
    absent_names = {name for name in out_of_scope if kinds.get(name) == "absent"}
    # Resolve through the pks the report already established rather than
    # re-matching a name NetBox does not hold unique.
    orphan_pks = [
        device_id
        for device_id, name in Device.objects.filter(pk__in=orphan_pks).values_list(
            "pk", "name"
        )
        if (name or "").strip() in absent_names
    ]
    # An unmerged site-relabel pair's older device is now correctly out of
    # scope (Forward no longer reports that name at its stale site) - which
    # is exactly the shape this prune deletes. Excluded here so the operator
    # chooses via the merge action, not a prune that runs before they get to.
    orphan_pks = _exclude_site_relabel_pending_pks(sync, orphan_pks)
    candidate_count = len(orphan_pks)
    orphan_pks = _permitted_device_pks(user, orphan_pks)
    refused_count = candidate_count - len(orphan_pks)
    if not orphan_pks:
        required_runs, required_hours = absence_quarantine_thresholds(sync)
        return _with_permission_refusals(
            _prune_result(
                out_of_scope_sample=orphans[:SAMPLE_LIMIT],
                required_runs=required_runs,
                required_hours=required_hours,
            ),
            refused_count,
        )
    partition = partition_quarantined_orphans(sync, orphan_pks)
    held_device_count = len(partition["held_pks"])
    if not include_quarantined:
        orphan_pks = partition["eligible_pks"]
    quarantine_counts = {
        "required_runs": partition["required_runs"],
        "required_hours": partition["required_hours"],
        "held_device_count": 0 if include_quarantined else held_device_count,
        "overridden_device_count": held_device_count if include_quarantined else 0,
    }
    if not orphan_pks:
        return _with_permission_refusals(
            _prune_result(
                out_of_scope_sample=orphans[:SAMPLE_LIMIT],
                **quarantine_counts,
            ),
            refused_count,
        )
    (
        pruned_device_ids,
        deleted_total,
        protected_tally,
        ownership_blocked_ids,
    ) = _delete_prunable_devices(sync, orphan_pks)
    result = _prune_result(
        pruned_device_count=len(pruned_device_ids),
        pruned_object_count=deleted_total,
        out_of_scope_sample=orphans[:SAMPLE_LIMIT],
        ownership_blocked_device_count=len(ownership_blocked_ids),
        protected_device_count=len(orphan_pks)
        - len(pruned_device_ids)
        - len(ownership_blocked_ids),
        **quarantine_counts,
    )
    if protected_tally:
        result["protected_by_model"] = protected_tally
    return _with_permission_refusals(result, refused_count)


def _require_survivable_uncovered_shrink(sync, absent_pks, *, allow_scope_shrink):
    """Refuse an uncovered cleanup that is too large to be ordinary attrition.

    The orphan guard cannot stand in for this one. It measures orphans against
    what the run previously claimed, and at the customer this was built for the
    orphan count is zero while hundreds of devices are uncovered - so it returns
    early and guards nothing. This measures the set actually being deleted,
    against every device this sync has ever created.

    The same two-part threshold as the orphan guard, and for the same reason: a
    ratio alone fires on a small estate where three of eight is normal, so an
    absolute floor has to clear first.
    """
    from ..models import ForwardDeviceIdentity

    if allow_scope_shrink or not absent_pks:
        return
    owned_total = ForwardDeviceIdentity.objects.filter(sync=sync).count()
    absent_count = len(absent_pks)
    if not owned_total or absent_count <= SCOPE_SHRINK_REFUSAL_FLOOR:
        return
    ratio = absent_count / owned_total
    if ratio <= SCOPE_SHRINK_REFUSAL_RATIO:
        return
    raise ScopeShrinkGuardError(
        f"Refusing to delete uncovered devices: {absent_count} of "
        f"{owned_total} devices this sync created ({ratio:.0%}) are absent "
        "from Forward. Above "
        f"{SCOPE_SHRINK_REFUSAL_RATIO:.0%} a collection or query fault is "
        "likelier than that many devices being decommissioned. Confirm in "
        "Forward that they are genuinely gone, then re-run with the "
        "scope-shrink override."
    )


def prune_uncovered_devices(
    sync,
    *,
    report=None,
    allow_scope_shrink=False,
    include_quarantined=False,
    restrict_to_device_pks=None,
    user=None,
) -> dict:
    """Delete devices this sync created that Forward no longer reports at all.

    What it deletes, exactly: a device is eligible only when all four hold.

      * this sync holds a `ForwardDeviceIdentity` for it - it created the
        device, so removing it undoes its own work rather than someone else's;
      * the current scope result does not cover it;
      * the census says `absent`, meaning Forward did not return the device at
        all. A device Forward still reports, but which carries no include tag,
        is a scoping decision and is never touched here. Nor is one excluded by
        the vendor guard;
      * its absence has outlasted the quarantine.

    What it does not bypass: the empty-scope refusal, the scope-shrink refusal,
    and the quarantine are the same gates the orphan prune passes, for the same
    reasons. It also cannot reach a device this sync never created - the
    unclaimed half of "untagged" is not ours to delete and has no code path
    here at all.

    Why it exists: the orphan prune acts on devices claimed by the run that
    produced the current result. A device created by an earlier run and dropped
    from scope since is not in that set, so at a customer whose orphan count
    reads zero the prune is a no-op while the uncovered count climbs. That was
    the whole of the reported problem: the count was diagnosable and not
    actionable.

    The quarantine is what makes this safe rather than merely gated. Disabling
    a device in Forward removes it from the API exactly as decommissioning does
    - confirmed against a live customer snapshot, from both the NQE result and
    the REST inventory - so `absent` cannot distinguish the two. Absence
    sustained across the configured runs and hours can: a maintenance window
    does not span them.
    """
    if report is None:
        report = compute_scope_reconciliation(sync)

    _require_nonempty_forward_scope(report, operation="prune uncovered devices")
    _require_survivable_scope_shrink(report, allow_scope_shrink=allow_scope_shrink)

    required_runs, required_hours = absence_quarantine_thresholds(sync)
    owned_names = report.get("_owned_untagged") or set()
    if not owned_names:
        return _prune_result(
            required_runs=required_runs,
            required_hours=required_hours,
        )

    kinds = report.get("_absence_kinds")
    if kinds is None:
        # The census could not run, so nothing is known about WHY these devices
        # are uncovered. Refusing beats deleting on an assumption.
        raise ScopeCensusUnavailableError(
            "Refusing to delete uncovered devices: the Forward census that "
            "says whether each device is absent or merely untagged did not "
            "run, so eligibility cannot be established."
        )

    absent_names = {name for name in owned_names if kinds.get(name) == "absent"}
    # Resolve to the pks the report already established, then keep only those
    # whose name is absent. Matching on the name at delete time would re-resolve
    # a value NetBox does not hold unique.
    owned_pks = set(report.get("_owned_untagged_pks") or ())
    absent_pks = [
        device_id
        for device_id, name in Device.objects.filter(pk__in=owned_pks).values_list(
            "pk", "name"
        )
        if (name or "").strip() in absent_names
    ]
    # Devices, not distinct names: `absent_names` can undercount when two
    # owned-untagged devices share a name (an unmerged site-relabel pair).
    _require_survivable_uncovered_shrink(
        sync, absent_pks, allow_scope_shrink=allow_scope_shrink
    )
    # Same reasoning as the orphan prune: an unmerged pair's older device is
    # now correctly absent, and the operator should choose via the merge
    # action, not have this prune act on it first.
    absent_pks = _exclude_site_relabel_pending_pks(sync, absent_pks)
    # A caller may narrow this to named devices - the device page acts on one.
    # It can only ever INTERSECT what the whole-set prune would already delete:
    # every gate above has run over the full picture first, and a pk the
    # unrestricted prune would not touch is refused here with the reason, never
    # widened to. A second deletion path is how a delete acquires a guard the
    # other one lacks, so there is only this one.
    #
    # Classified in two halves, because the reason has to survive every exit -
    # including the one directly below, for a sync with no absent device at
    # all. Ownership and absence are decidable now; "held" needs the quarantine
    # partition, which only exists when something is absent. Classifying after
    # any exit meant a device Forward still reports was refused with NO reason
    # recorded, indistinguishable from a request that was never dispatched.
    restricted_refusals = {"not_owned": [], "not_absent": [], "held": []}
    wanted = (
        {int(pk) for pk in restrict_to_device_pks}
        if restrict_to_device_pks is not None
        else None
    )
    if wanted is not None:
        absent_set = set(absent_pks)
        for pk in sorted(wanted):
            if pk not in owned_pks:
                restricted_refusals["not_owned"].append(pk)
            elif pk not in absent_set:
                restricted_refusals["not_absent"].append(pk)

    if not absent_pks:
        return _prune_result(
            out_of_scope_sample=sorted(absent_names)[:SAMPLE_LIMIT],
            restricted_refusals=restricted_refusals,
            required_runs=required_runs,
            required_hours=required_hours,
        )

    partition = partition_quarantined_orphans(sync, absent_pks)
    held_device_count = len(partition["held_pks"])
    eligible_pks = absent_pks if include_quarantined else partition["eligible_pks"]
    quarantine_counts = {
        "required_runs": partition["required_runs"],
        "required_hours": partition["required_hours"],
        "held_device_count": 0 if include_quarantined else held_device_count,
        "overridden_device_count": held_device_count if include_quarantined else 0,
    }
    if wanted is not None:
        held = set(partition["held_pks"])
        for pk in sorted(wanted):
            if (
                pk in owned_pks
                and pk in set(absent_pks)
                and pk in held
                and not include_quarantined
            ):
                restricted_refusals["held"].append(pk)
        eligible_pks = [pk for pk in eligible_pks if pk in wanted]
    candidate_count = len(eligible_pks)
    eligible_pks = _permitted_device_pks(user, eligible_pks)
    refused_count = candidate_count - len(eligible_pks)
    if not eligible_pks:
        return _with_permission_refusals(
            _prune_result(
                out_of_scope_sample=sorted(absent_names)[:SAMPLE_LIMIT],
                restricted_refusals=restricted_refusals,
                **quarantine_counts,
            ),
            refused_count,
        )

    (
        pruned_device_ids,
        deleted_total,
        protected_tally,
        ownership_blocked_ids,
    ) = _delete_prunable_devices(sync, eligible_pks)

    result = _prune_result(
        pruned_device_count=len(pruned_device_ids),
        pruned_object_count=deleted_total,
        out_of_scope_sample=sorted(absent_names)[:SAMPLE_LIMIT],
        restricted_refusals=restricted_refusals,
        ownership_blocked_device_count=len(ownership_blocked_ids),
        protected_device_count=len(eligible_pks)
        - len(pruned_device_ids)
        - len(ownership_blocked_ids),
        **quarantine_counts,
    )
    # `_delete_prunable_devices` computes this tally for both prunes and the
    # orphan half has reported it since 2.5.5; this half discarded it, so a
    # device another plugin's rows refuse - ten netbox_routing BGP peers on its
    # addresses, in the case that found this - counted as protected and named
    # nothing. The operator needs the model to act on it.
    if protected_tally:
        result["protected_by_model"] = protected_tally
    return _with_permission_refusals(result, refused_count)


def _require_single_forward_network(sync):
    """Refuse when any other sync reads a different Forward network or source.

    Absence is proven against THIS sync's network only. A device that is live in
    another network looks absent here, and nothing binds it to a sync if an
    operator created it, so with more than one network in play "Forward does not
    report it" proves nothing. Fail closed."""
    from ..models import ForwardSync

    mine = (sync.source_id, str(sync.get_network_id() or ""))
    others = {
        (other.source_id, str(other.get_network_id() or ""))
        for other in ForwardSync.objects.exclude(pk=sync.pk).select_related("source")
    }
    if any(pair != mine for pair in others):
        raise ScopeCensusUnavailableError(
            "Refusing to delete unmanaged devices: other syncs read a different "
            "Forward network or source, so a device missing from this sync's "
            "network may be live in another. Remove them in NetBox once you have "
            "confirmed each is gone."
        )


# One run deletes at most this many unmanaged devices. These devices carry no
# ownership claim and no absence history, so the cap bounds what one confirmed
# click can do; the rest stay listed for the next run.
UNMANAGED_PRUNE_MAX_DEVICES = 100


def prune_unmanaged_devices(
    sync,
    *,
    restrict_to_device_pks,
    report=None,
    max_devices=UNMANAGED_PRUNE_MAX_DEVICES,
    release_routing=False,
) -> dict:
    """Delete devices NO sync is bound to that Forward does not report at all.

    The operator action for the leftovers nothing else can reach: devices that
    predate the sync, or whose binding is gone, and that Forward no longer has.
    Absence from Forward is not proof a device is gone (a device disabled in
    Forward vanishes the same way), and there is no absence history to quarantine
    on, so this has no unattended path and acts only on the pks an operator
    names after seeing the list. It can only INTERSECT what is eligible.

    A pk is eligible only when all hold:

      * it is in this sync's `unclaimed` set (not carrying this sync's identity);
      * no sync at all holds a `ForwardDeviceIdentity` for it. A device another
        sync manages belongs to that sync's own prune, never this one;
      * the Forward census says `absent`: Forward returned no device by that
        name. A device Forward still reports without a matching tag is a scoping
        decision and is never touched;
      * it is not part of an unmerged site-relabel pair.

    The empty-scope refusal and the missing-census refusal apply as for the other
    prunes. Deletion goes through `_delete_prunable_devices`, the one shared
    delete loop, which respects PROTECT and ownership.

    ``release_routing`` is the operator's choice to also delete the routing
    records (netbox_routing BGP and OSPF rows) that hold these devices. Off by
    default: nothing claims these devices, so those rows may be a person's, and a
    device they hold is refused and reported per device. On, only the routing
    allowlist is removed, only for rows the device owns, and a device something
    else also holds is left whole and reported.
    """
    from ..models import ForwardChangeDevice
    from ..models import ForwardDeviceAbsence
    from ..models import ForwardDeviceAnalysis
    from ..models import ForwardDeviceIdentity
    from ..models import ForwardDeviceTagClaim
    from ..models import ForwardPreservedDeviceTagAssignment
    from ..models import ForwardVirtualParentClaim

    _require_single_forward_network(sync)
    selector = str((sync.parameters or {}).get("snapshot_id") or "latestProcessed")
    if selector != "latestProcessed":
        raise ScopeCensusUnavailableError(
            "Refusing to delete unmanaged devices: this sync does not read the "
            "latest processed snapshot, and a device added to Forward since then "
            "reads as absent. Point the sync at the latest processed snapshot "
            "first."
        )
    if report is None:
        report = compute_scope_reconciliation(sync)
    _require_nonempty_forward_scope(report, operation="prune unmanaged devices")
    # The same shrink guard the other prunes pass: a partial collection that is
    # green and processed makes every device it missed read as absent.
    _require_survivable_scope_shrink(report, allow_scope_shrink=False)
    kinds = report.get("_absence_kinds")
    if kinds is None:
        raise ScopeCensusUnavailableError(
            "Refusing to delete unmanaged devices: the Forward census that says "
            "whether each device is absent from Forward did not run, so "
            "eligibility cannot be established."
        )

    wanted = sorted({int(pk) for pk in (restrict_to_device_pks or ())})
    refusals = {
        "not_unclaimed": [],
        "not_absent": [],
        "bound_to_a_sync": [],
        "site_relabel_pending": [],
        "over_cap": [],
    }
    empty = {
        "pruned_device_count": 0,
        "pruned_object_count": 0,
        "protected_device_count": 0,
        "ownership_blocked_device_count": 0,
        "refusals": refusals,
        "cap": max_devices,
        # Same keys on every return, so a reader never has to guess.
        "protected_by_device": {},
        "release_routing": bool(release_routing),
    }
    if not wanted:
        return empty

    unmanaged = (report.get("unmanaged") or {}) if isinstance(report, dict) else {}
    unclaimed_ids = set(unmanaged.get("unclaimed_device_ids") or ())
    absent_ids = set(unmanaged.get("unclaimed_absent_device_ids") or ())
    # Bound means ANY record of a sync touching the device, this one included: an
    # identity, a scope-tag claim, an absence row (it is in a quarantine), a
    # virtual-parent claim or a preserved tag assignment. A device this sync only
    # claimed by name is in its orphan quarantine, and deleting it here would skip
    # the quarantine that exists for devices merely disabled in Forward.
    bound_ids = set()
    for model, fields in (
        (ForwardDeviceIdentity, ("device_id",)),
        (ForwardDeviceTagClaim, ("device_id",)),
        (ForwardDeviceAbsence, ("device_id",)),
        # Forward knew the device and an open change or analysis refers to it.
        (ForwardChangeDevice, ("device_id",)),
        (ForwardDeviceAnalysis, ("device_id",)),
        (ForwardPreservedDeviceTagAssignment, ("device_id",)),
        (ForwardVirtualParentClaim, ("device_id", "parent_device_id")),
    ):
        for field in fields:
            bound_ids.update(
                model.objects.filter(**{f"{field}__in": wanted}).values_list(
                    field, flat=True
                )
            )
    eligible = []
    for pk in wanted:
        if pk not in unclaimed_ids:
            refusals["not_unclaimed"].append(pk)
        elif pk not in absent_ids:
            # Not in the stored-for-this-run absent set: Forward reports it, or
            # its own configuration still lists it as disabled or uncollected.
            refusals["not_absent"].append(pk)
        elif pk in bound_ids:
            refusals["bound_to_a_sync"].append(pk)
        else:
            eligible.append(pk)
    kept = _exclude_site_relabel_pending_pks(sync, eligible)
    refusals["site_relabel_pending"] = [pk for pk in eligible if pk not in set(kept)]
    eligible = kept
    if len(eligible) > max_devices:
        refusals["over_cap"] = eligible[max_devices:]
        eligible = eligible[:max_devices]
    if not eligible:
        return empty

    protected_by_device = {}
    (
        pruned_device_ids,
        deleted_total,
        protected_tally,
        ownership_blocked_ids,
    ) = _delete_prunable_devices(
        sync,
        eligible,
        # No sync claims these devices, so their routing rows may be a
        # person's: they are removed only when the operator asked for it. A
        # device they protect is otherwise refused and reported per device.
        release_routing=bool(release_routing),
        protected_by_device=protected_by_device,
        unmanaged=True,
    )
    result = dict(empty)
    result.update(
        pruned_device_count=len(pruned_device_ids),
        pruned_object_count=deleted_total,
        ownership_blocked_device_count=len(ownership_blocked_ids),
        protected_device_count=len(eligible)
        - len(pruned_device_ids)
        - len(ownership_blocked_ids),
    )
    if protected_tally:
        result["protected_by_model"] = protected_tally
    result["protected_by_device"] = {
        pk: dict(held) for pk, held in sorted(protected_by_device.items())
    }
    result["release_routing"] = bool(release_routing)
    return result


def summarize_held_devices(protected_by_device, *, option_was_on=False) -> dict:
    """What the held devices are held by, and which the routing option would free.

    ``protected_by_device`` is ``{device pk: {model label: count}}``. A device is
    "freed by the routing option" when every record holding it is a routing record
    the option removes; one held by anything else needs that record removed
    first. Counts of devices, not rows, because the option acts per device.

    ``option_was_on`` is that the run that held these already had the routing
    option on. A device still held after that is not one the option frees (a
    routing row it shares with a device that stays, say), so none count as freed.
    """
    from .routing_owners import is_releasable_routing_row

    freed = 0
    needs_other = 0
    by_model = {}
    for held in (protected_by_device or {}).values():
        if (
            not option_was_on
            and held
            and all(is_releasable_routing_row(label) for label in held)
        ):
            freed += 1
        else:
            needs_other += 1
        for label, count in held.items():
            by_model[label] = by_model.get(label, 0) + int(count)
    return {
        "held_devices": freed + needs_other,
        "freed_by_routing_option": freed,
        "needs_other_records": needs_other,
        "by_model": dict(sorted(by_model.items())),
    }


def _occupied_site_ids(site_pks=None) -> set:
    """The sites among ``site_pks`` (every site when None) that anything points at.

    The site-move report's own check, so Prune orphans
    keeps exactly the sites that report lists: every foreign key and one-to-one
    (devices, racks, prefixes, VLANs, locations, clusters, …, and the change-policy
    rule's hidden relation), every many-to-many scope (a config context or a
    change-validation policy that names the site would otherwise lose it, and a scope
    left empty applies to everything), every generic relation a person made (a
    journal entry, a contact) and every object custom field. NetBox's PROTECT rules
    would refuse some of these deletes; its CASCADE rules would silently take the
    rest with the site. Rows that only record or index a site (change history, tags,
    the search index) do not keep it. See `site_move_leftovers._references`.
    """
    from dcim.models import Site

    from .site_move_leftovers import referenced_site_pks

    if site_pks is None:
        site_pks = Site.objects.values_list("pk", flat=True)
    return referenced_site_pks(list(site_pks))


def _no_device_map_by_design(sync, source):
    """True for a sync that does not sync devices: its device map has no rows
    because there is none, not because Forward failed to answer. Its sites have
    always been kept by the Forward location slugs alone, and still are."""
    return source.get("error") == "no_device_map_rows" and (
        "dcim.device" not in set(sync.get_model_strings())
    )


def _site_prune_refusal(source):
    """The sentence a prune job stores when it looks at no site."""
    error = str(source.get("error") or "unavailable")
    return (
        "No site was pruned: the sync's device map did not answer in full "
        f"({error}), so the sites Forward still uses are not known. Run Scope "
        "Reconciliation again once the device map answers."
    )


def prune_orphan_sites(sync, *, report=None, user=None) -> dict:
    """Delete truly-empty NetBox sites absent from the sync's Forward location scope.

    Only removes sites that nothing references (no devices, racks, prefixes, VLANs,
    VMs, power panels, locations, clusters, …) — see ``_occupied_site_ids``. A site
    with any remaining object is kept, so the prune neither hits a NetBox PROTECT
    error nor cascade-deletes child objects. Re-queries current DB state so sites
    emptied by the device prune in the same job are also removed. Deletes one site
    at a time and skips any that unexpectedly raise ``ProtectedError`` so a single
    surprise relation cannot abort the whole prune. Safety: refuses when the
    Forward scope returned 0 devices or no location data.
    """
    from django.db.models.deletion import ProtectedError

    from dcim.models import Site

    if report is None:
        report = compute_scope_reconciliation(sync)
    if not report.get("_device_tagged_names", report["_tagged_names"]):
        raise EmptyForwardScopeError(
            "Forward scope returned 0 devices; refusing site prune."
        )
    source = report.get("forward_site_source")
    if (
        isinstance(source, dict)
        and not source.get("available")
        and not _no_device_map_by_design(sync, source)
    ):
        # The sync's device map did not answer in full (a map failed, it raised,
        # or it returned no row while Forward lists devices). The location
        # slugs alone, or part of the map, miss sites Forward still uses, so no
        # site is looked at. A report without the key (made before the map was
        # read) keeps the slug-only behaviour it always had.
        return {
            "pruned_site_count": 0,
            "pruned_site_object_count": 0,
            "skipped": 0,
            "site_prune_refused": _site_prune_refusal(source),
        }
    forward_site_pks = report.get("_forward_site_pks") or set()
    forward_site_slugs = report.get("_forward_site_slugs") or set()
    if not forward_site_pks and not forward_site_slugs:
        return {"pruned_site_count": 0, "pruned_site_object_count": 0, "skipped": 0}
    candidates = _orphan_site_candidates(forward_site_pks, forward_site_slugs)
    if user is not None:
        candidates = candidates.restrict(user, "delete")
    candidates = tenant_scope.visible(tenant_scope.scope_for(sync), candidates)
    occupied_site_ids = _occupied_site_ids(candidates.values_list("pk", flat=True))
    prunable_pks = list(
        candidates.exclude(pk__in=occupied_site_ids).values_list("pk", flat=True)
    )
    if not prunable_pks:
        return {"pruned_site_count": 0, "pruned_site_object_count": 0, "skipped": 0}
    pruned_sites = 0
    pruned_objects = 0
    skipped = 0
    for pk in prunable_pks:
        # A site taken over from the operator is never the sync's to delete.
        if tenant_scope.adopted(Site(pk=pk)):
            skipped += 1
            continue
        try:
            with transaction.atomic():
                deleted, _ = Site.objects.filter(pk=pk).delete()
            pruned_sites += 1
            pruned_objects += deleted
        except ProtectedError:
            # A relation not covered by the occupancy union still pins this site;
            # leave it rather than fail the whole prune.
            skipped += 1
    return {
        "pruned_site_count": pruned_sites,
        "pruned_site_object_count": pruned_objects,
        "skipped": skipped,
    }


def _apply_maintained_device_tag(
    sync,
    device_names,
    *,
    slug,
    name,
    color,
    description,
    claim_type,
    generation,
    snapshot_id,
    mark_domain=True,
    materialize=True,
    live_source_keys=None,
):
    """Reconcile one sync generation's claims for a maintained status tag."""
    from .ownership import reconcile_source_device_tag_claims

    result = reconcile_source_device_tag_claims(
        sync,
        device_names,
        slug=slug,
        name=name,
        color=color,
        description=description,
        claim_type=claim_type,
        generation=generation,
        snapshot_id=snapshot_id,
        mark_domain=mark_domain,
        materialize=materialize,
        live_source_keys=live_source_keys,
    )
    # `_ambiguous_names` carries device names. It is dropped here rather than
    # relied on to go unread: this dict is spread into a job payload, and a
    # customer's device names must not reach a persisted diagnostic.
    return {
        "added": result["assignments_added"],
        "removed": result["assignments_removed"],
        **{key: value for key, value in result.items() if not key.startswith("_")},
    }


def latest_scope_report_job(sync):
    """The newest completed job carrying a scope report, from either producer.

    Two jobs compute one: the Refresh button's `scope reconciliation` job,
    which stores the report at the top level, and the post-sync
    `reconcile device scope tags (auto)` job, which already computes the same
    report for its own tagging and stores it under `scope_reconciliation`.

    Only the first used to be read, so the panel showed whatever Refresh last
    produced and never moved on its own - a customer read the same counts for
    days across several syncs and concluded the sync was creating uncovered
    devices, when nothing had recomputed the page.

    Ordered by `-completed`, not `-created`: a Refresh started before a sync
    but finishing after it is the newer answer.

    Lives here rather than in the view layer so the device-page panel can read
    a stored report without importing views.
    """
    from core.choices import JobStatusChoices
    from core.models import Job
    from django.contrib.contenttypes.models import ContentType
    from django.db.models import Q

    from ..models import ForwardSync

    return (
        Job.objects.filter(
            Q(name__icontains="scope reconciliation")
            | Q(
                name__icontains="reconcile device scope tags",
                data__has_key="scope_reconciliation",
            ),
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=sync.pk,
            status=JobStatusChoices.STATUS_COMPLETED,
        )
        .order_by("-completed", "-pk")
        .first()
    )


def stored_scope_report(job):
    """``(payload, generated_at, error)`` for a stored reconciliation job."""
    if job is None or not isinstance(job.data, dict) or not job.data:
        return {}, None, ""
    if job.data.get("error"):
        return {}, job.completed, str(job.data.get("error"))
    # The tag job nests the report; the Refresh job stores it flat. Unwrap so
    # every caller sees one shape regardless of which job ran last.
    nested = job.data.get("scope_reconciliation")
    if isinstance(nested, dict) and nested:
        return nested, job.completed, ""
    return job.data, job.completed, ""


def latest_scope_report(sync):
    """``(job, payload, generated_at, error)`` for the newest stored report."""
    job = latest_scope_report_job(sync)
    payload, generated_at, error = stored_scope_report(job)
    return job, payload, generated_at, error


def public_scope_report(report) -> dict:
    """The JSON-safe half of a report: every key not prefixed with ``_``.

    The `_`-prefixed entries are working sets (name sets, pk lists) kept for
    the prune and tag paths inside the same call. They are deliberately not
    persisted: some hold device names, which this module does not write to a
    job payload.

    One definition, used by both producers of a stored report, so the panel
    cannot be handed two different shapes depending on which job ran last.
    """
    return json_safe_value(
        {key: value for key, value in report.items() if not key.startswith("_")}
    )


def tag_backfilled_devices(
    sync,
    *,
    report=None,
    snapshot_id=None,
    ingestion_id=None,
) -> dict:
    """Maintain the three maintained device status tags.

    ``forward-backfilled`` marks devices that are tagged-in-scope but were not
    freshly collected in the latest snapshot (kept on purpose).
    ``forward-out-of-scope`` marks NetBox devices that match none of the sync's
    included Forward tags AND were previously claimed by it (the removable
    orphans). ``forward-uncovered`` marks devices this sync created that the
    current result no longer covers, whether or not a claim survives - the
    bucket the panel counts as "created by this sync" under "carry no include
    tag", and the one that grows.

    All three are idempotent — after running, each tag's device set exactly
    matches the current bucket, so operators can filter
    ``/dcim/devices/?tag=forward-backfilled``, ``?tag=forward-out-of-scope`` or
    ``?tag=forward-uncovered``.
    """
    if report is None:
        report = compute_scope_reconciliation(sync, snapshot_id=snapshot_id)
    _require_nonempty_forward_scope(
        report,
        operation="maintain device scope tags",
    )

    with transaction.atomic(), current_post_sync_snapshot(
        sync,
        snapshot_id,
        ingestion_id=ingestion_id,
    ) as generation:
        # The full tag-scope result. It is what makes stale-binding retirement
        # safe: a key absent from THIS set is absent from everything Forward
        # currently reports under these tags, not merely from one tag's slice.
        live_source_keys = report["_tagged_names"]
        backfilled = _apply_maintained_device_tag(
            sync,
            report["_present_backfilled"],
            slug=BACKFILLED_TAG_SLUG,
            name=BACKFILLED_TAG_NAME,
            color=BACKFILLED_TAG_COLOR,
            description=BACKFILLED_TAG_DESCRIPTION,
            claim_type="backfilled",
            generation=generation["generation"],
            snapshot_id=generation["snapshot_id"],
            mark_domain=False,
            materialize=False,
            live_source_keys=live_source_keys,
        )
        out_of_scope = _apply_maintained_device_tag(
            sync,
            report["_out_of_scope"],
            slug=OUT_OF_SCOPE_TAG_SLUG,
            name=OUT_OF_SCOPE_TAG_NAME,
            color=OUT_OF_SCOPE_TAG_COLOR,
            description=OUT_OF_SCOPE_TAG_DESCRIPTION,
            claim_type="out_of_scope",
            generation=generation["generation"],
            snapshot_id=generation["snapshot_id"],
            mark_domain=False,
            materialize=False,
            live_source_keys=live_source_keys,
        )
        # `owned_untagged`, not the whole "carry no include tag" bucket: the
        # unclaimed half is another source's or an operator's, and this sync has
        # no standing to label it. That is enforced rather than trusted - an
        # unclaimed device has no identity row, so it resolves as `missing`.
        uncovered = _apply_maintained_device_tag(
            sync,
            report["_owned_untagged"],
            slug=UNCOVERED_TAG_SLUG,
            name=UNCOVERED_TAG_NAME,
            color=UNCOVERED_TAG_COLOR,
            description=UNCOVERED_TAG_DESCRIPTION,
            claim_type="uncovered",
            generation=generation["generation"],
            snapshot_id=generation["snapshot_id"],
            mark_domain=False,
            materialize=False,
            live_source_keys=live_source_keys,
        )
        source_parameters = getattr(sync.source, "parameters", None) or {}
        managed_scope_cleanup = {
            "claims_added": 0,
            "claims_released": 0,
            "assignments_added": 0,
            "assignments_removed": 0,
            "current": True,
        }
        from ..models import ForwardDeviceTagClaim
        from ..models import ForwardOwnershipReconciliation

        has_scope_ownership = (
            ForwardDeviceTagClaim.objects.filter(
                sync=sync,
                claim_type="scope",
            ).exists()
            or ForwardOwnershipReconciliation.objects.filter(
                sync=sync,
                domain=ForwardOwnershipReconciliation.Domain.SCOPE_TAGS,
            ).exists()
        )
        if source_parameters.get("apply_device_scope_tags") or has_scope_ownership:
            from .ownership import reconcile_sync_scope_tag_claims

            managed_scope_cleanup = reconcile_sync_scope_tag_claims(
                sync,
                (
                    report.get("_matched_include_tags_by_name", {})
                    if source_parameters.get("apply_device_scope_tags")
                    else {}
                ),
                generation=generation["generation"],
                snapshot_id=generation["snapshot_id"],
                live_source_keys=live_source_keys,
            )
        from .ownership import finalize_device_tag_domain

        status_materialized = finalize_device_tag_domain(
            sync,
            ForwardOwnershipReconciliation.Domain.STATUS_TAGS,
            generation["generation"],
            generation["snapshot_id"],
        )
        # Inside the same transaction as the tagging it derives from, so a run
        # that fails partway does not leave a streak claiming an absence the
        # tags never recorded.
        absence_streak = record_device_absence(
            sync,
            report.get("_out_of_scope_pks") or (),
            uncovered_pks=report.get("_owned_untagged_pks") or (),
            snapshot_id=generation["snapshot_id"],
        )
    return {
        "tag_slug": BACKFILLED_TAG_SLUG,
        "tagged": status_materialized["by_claim_type"]
        .get("backfilled", {})
        .get("assignments_added", 0),
        "untagged": status_materialized["by_claim_type"]
        .get("backfilled", {})
        .get("assignments_removed", 0),
        "backfilled_claims_added": backfilled["claims_added"],
        "backfilled_claims_released": backfilled["claims_released"],
        "total_backfilled": backfilled["total"],
        "out_of_scope_tag_slug": OUT_OF_SCOPE_TAG_SLUG,
        "out_of_scope_tagged": status_materialized["by_claim_type"]
        .get("out_of_scope", {})
        .get("assignments_added", 0),
        "out_of_scope_untagged": status_materialized["by_claim_type"]
        .get("out_of_scope", {})
        .get("assignments_removed", 0),
        "out_of_scope_claims_added": out_of_scope["claims_added"],
        "out_of_scope_claims_released": out_of_scope["claims_released"],
        "total_out_of_scope": out_of_scope["total"],
        "uncovered_tag_slug": UNCOVERED_TAG_SLUG,
        "uncovered_tagged": status_materialized["by_claim_type"]
        .get("uncovered", {})
        .get("assignments_added", 0),
        "uncovered_untagged": status_materialized["by_claim_type"]
        .get("uncovered", {})
        .get("assignments_removed", 0),
        "uncovered_claims_added": uncovered["claims_added"],
        "uncovered_claims_released": uncovered["claims_released"],
        "total_uncovered": uncovered["total"],
        # What the uncovered prune would act on before the quarantine is
        # applied. Recorded here so `_job_data_count_trend` can read it from
        # consecutive post-sync jobs, the way it already reads the two totals
        # above.
        "total_owned_prune_candidates": int(
            (report.get("unmanaged") or {}).get("owned_prune_candidates") or 0
        ),
        # The whole report, so the panel has a current one after every sync
        # rather than only after someone presses Refresh. This job already
        # computed it - `tag_backfilled_devices` calls
        # `compute_scope_reconciliation` when handed no report - so storing it
        # costs no additional NQE execution.
        "scope_reconciliation": public_scope_report(report),
        "scope_claims_released": managed_scope_cleanup["claims_released"],
        "out_of_scope_scope_tags_removed": managed_scope_cleanup["assignments_removed"],
        "scope_claims_added": managed_scope_cleanup["claims_added"],
        "scope_tags_added": managed_scope_cleanup["assignments_added"],
        "ownership_current": bool(
            status_materialized["current"] and managed_scope_cleanup["current"]
        ),
        # Names that resolve to more than one NetBox device are held: their
        # existing tag state is neither extended nor withdrawn. This used to
        # refuse the whole job, so the count is what tells an operator that
        # de-duplicating those devices is worth doing - and that ownership
        # completed anyway.
        "ambiguous_device_names": max(
            backfilled["ambiguous_device_names"],
            out_of_scope["ambiguous_device_names"],
            managed_scope_cleanup.get("ambiguous_device_names", 0),
        ),
        "held_ambiguous_devices": (
            backfilled["held_ambiguous_devices"]
            + out_of_scope["held_ambiguous_devices"]
            + managed_scope_cleanup.get("held_ambiguous_devices", 0)
        ),
        "skipped_absent_devices": max(
            backfilled["skipped_absent_devices"],
            out_of_scope["skipped_absent_devices"],
        ),
        "absence_streaks_started": absence_streak["started"],
        "absence_streaks_advanced": absence_streak["advanced"],
        "absence_streaks_cleared": absence_streak["cleared"],
    }


# A pair only qualifies when it can be PROVEN which copy is the one Forward's
# device map places at its current site - never guessed at.
SITE_RELABEL_HOLD_NO_REPORT = "forward_site_unknown_no_scope_report"
SITE_RELABEL_HOLD_REPORT_STALE = "forward_site_unknown_report_predates_pair"
SITE_RELABEL_HOLD_SITE_UNKNOWN = "forward_site_unknown"
SITE_RELABEL_HOLD_SITE_AMBIGUOUS = "forward_places_this_name_at_several_sites"
SITE_RELABEL_HOLD_SITE_NEITHER = "forward_site_matches_neither_device"
SITE_RELABEL_HOLD_IDENTITY_OTHER = "identity_binds_another_device"
SITE_RELABEL_HOLD_MANUAL_OBJECTS = "newer_device_has_protecting_references"
SITE_RELABEL_HOLD_MORE_THAN_TWO = "more_than_two_devices_share_this_name"
_SITE_RELABEL_HOLD_MAP_UNAVAILABLE = "forward_device_map_unavailable"

# What each hold means to an operator, and the one thing to do about it.
SITE_RELABEL_HOLD_REMEDIES = {
    SITE_RELABEL_HOLD_NO_REPORT: (
        "no scope reconciliation has run yet - refresh Scope Reconciliation"
    ),
    SITE_RELABEL_HOLD_REPORT_STALE: (
        "the latest scope reconciliation is older than one of the two devices "
        "- refresh Scope Reconciliation"
    ),
    SITE_RELABEL_HOLD_SITE_UNKNOWN: (
        "the sync's device map gave no NetBox site for this name - refresh "
        "Scope Reconciliation after the next sync; if it persists, check the "
        "device map is enabled and its site exists in NetBox"
    ),
    SITE_RELABEL_HOLD_SITE_AMBIGUOUS: (
        "Forward's device map places this name at more than one site - "
        "resolve the duplicate in Forward"
    ),
    SITE_RELABEL_HOLD_SITE_NEITHER: (
        "Forward places this name at a third site - neither copy is current; "
        "sync, then refresh Scope Reconciliation"
    ),
    SITE_RELABEL_HOLD_IDENTITY_OTHER: (
        "this sync's identity for the name points at a different device - "
        "review that device before merging by hand"
    ),
    SITE_RELABEL_HOLD_MANUAL_OBJECTS: (
        "the copy that would be deleted carries objects another plugin or an "
        "operator added - move or delete them first"
    ),
    SITE_RELABEL_HOLD_MORE_THAN_TWO: (
        "three or more devices share this name - resolve by hand"
    ),
    _SITE_RELABEL_HOLD_MAP_UNAVAILABLE: (
        "the sync's device map did not answer in full when Scope Reconciliation "
        "last ran, so which copy is current is not proven - refresh Scope "
        "Reconciliation once the device map answers"
    ),
}

# A sanity backstop, not a real limit: the customer's whole estate hit ~250
# pairs out of several thousand devices. Anything approaching every duplicated
# name being "safe to merge" is more likely a detection bug than a real
# estate, so this refuses rather than acting on a majority of devices sharing
# a name. The floor keeps this from firing on a small estate (or a fixture)
# where a handful of pairs is legitimately most of the devices that exist -
# same reasoning as `SCOPE_SHRINK_REFUSAL_FLOOR`.
SITE_RELABEL_MAX_PAIR_FRACTION = 0.5
SITE_RELABEL_PAIR_FRACTION_FLOOR = SAMPLE_LIMIT


class SiteRelabelPairFractionGuardError(RuntimeError):
    """Raised when the merge candidate set covers too much of the estate.

    Mirrors `ScopeShrinkGuardError`'s reasoning for the same reason: a
    detection bug that resolves every duplicated name as "safe" looks
    identical, from the counts alone, to a genuinely large one-time backlog -
    until it deletes half the fleet.
    """


def site_relabel_pairs(sync, *, check_protecting=True):
    """Duplicate device pairs left by the (now-fixed) site-relabel bug.

    Before the apply learned to move a device whose site Forward relabeled,
    a relabel created a second device at the new site instead of moving the
    first, stranding the original at its stale site - usually still holding
    its primary IP and this sync's device identity.

    Which copy is current is proven by the sync's own device map, as stored
    by the latest scope reconciliation (`forward_site_id_by_device_pk`): the
    NetBox site the map resolves that name to now. Identity is not the proof
    - on a real estate it bound the STALE copy in 218 of 221 pairs, because
    the original device was the one the sync created. A pair qualifies when:
    exactly two devices share the casefolded name at different sites; the
    device map puts the name at exactly one of those two sites, in a report
    newer than both devices; this sync's identity for the name binds one of
    the two or neither (never a third device); and the newer copy - always
    the one deleted, the older is always kept - carries nothing an operator
    or another plugin added. Everything else is held with a reason.

    Returns ``{"pairs": [...], "held": [...], "report_generated_at": ...}``
    with primary keys only, never a device or site name.

    ``check_protecting=False`` skips the per-pair protecting-reference scan -
    one query per model per pair - for a caller that only needs the count on
    every page load. Such pairs are "ready for review", not "safe to delete":
    the merge always recomputes with the scan on.
    """
    from collections import defaultdict

    from django.db.models import Count
    from django.db.models.functions import Lower

    from ..models import ForwardDeviceIdentity
    from ..ports.branch_merge import describe_protecting_references

    scope = tenant_scope.scope_for(sync)
    duplicated_lnames = list(
        tenant_scope.visible(scope, Device.objects.all())
        .exclude(tags__slug=VMWARE_TAG_SLUG)
        .annotate(_lname=Lower("name"))
        .values("_lname")
        .annotate(_n=Count("id"))
        .filter(_n__gte=2)
        .values_list("_lname", flat=True)
    )
    if not duplicated_lnames:
        return {"pairs": [], "held": [], "report_generated_at": None}

    _job, report, generated_at, _error = latest_scope_report(sync)
    forward_site_by_pk = {}
    ambiguous_pks = set()
    if isinstance(report, dict):
        forward_site_by_pk = {
            str(key): value
            for key, value in (report.get("forward_site_id_by_device_pk") or {}).items()
        }
        ambiguous_pks = set(report.get("forward_site_ambiguous_device_ids") or ())
    has_site_report = isinstance(report, dict) and (
        "forward_site_id_by_device_pk" in report
    )
    # A device map that did not answer in full proves nothing about which copy
    # is current: its rows are only part of Forward's answer.
    source = report.get("forward_site_source") if isinstance(report, dict) else None
    map_unavailable = isinstance(source, dict) and not source.get("available")

    devices_by_lname = defaultdict(list)
    for device in (
        tenant_scope.visible(scope, Device.objects.all())
        .exclude(tags__slug=VMWARE_TAG_SLUG)
        .annotate(_lname=Lower("name"))
        .filter(_lname__in=duplicated_lnames)
        .order_by("created", "pk")
    ):
        devices_by_lname[device._lname].append(device)

    identity_device_by_lname = dict(
        ForwardDeviceIdentity.objects.filter(sync=sync)
        .annotate(_lkey=Lower("source_device_key"))
        .filter(_lkey__in=list(devices_by_lname))
        .values_list("_lkey", "device_id")
    )

    pairs = []
    held = []

    def hold(reason, devices, **extra):
        # `members` (not a `_pks` suffix, which the export turns into a count):
        # every device in the group, so the prunes can leave all of them alone.
        entry = {
            "reason": reason,
            "older_pk": devices[0].pk,
            "newer_pk": devices[-1].pk,
            "members": [device.pk for device in devices],
        }
        entry.update(extra)
        held.append(entry)

    for lname, devices in devices_by_lname.items():
        if len(devices) != 2:
            hold(SITE_RELABEL_HOLD_MORE_THAN_TWO, devices)
            continue
        # `order_by("created", "pk")` already put these oldest-first.
        older, newer = devices
        if older.site_id == newer.site_id:
            continue
        if not has_site_report:
            hold(SITE_RELABEL_HOLD_NO_REPORT, devices)
            continue
        if map_unavailable:
            hold(_SITE_RELABEL_HOLD_MAP_UNAVAILABLE, devices)
            continue
        if generated_at is None or any(
            device.created and device.created > generated_at for device in devices
        ):
            hold(SITE_RELABEL_HOLD_REPORT_STALE, devices)
            continue
        if older.pk in ambiguous_pks or newer.pk in ambiguous_pks:
            hold(SITE_RELABEL_HOLD_SITE_AMBIGUOUS, devices)
            continue
        forward_site_id = forward_site_by_pk.get(str(older.pk))
        if forward_site_id is None:
            hold(SITE_RELABEL_HOLD_SITE_UNKNOWN, devices)
            continue
        if forward_site_id not in (older.site_id, newer.site_id):
            hold(
                SITE_RELABEL_HOLD_SITE_NEITHER, devices, forward_site_id=forward_site_id
            )
            continue
        bound_pk = identity_device_by_lname.get(lname)
        if bound_pk is not None and bound_pk not in (older.pk, newer.pk):
            hold(
                SITE_RELABEL_HOLD_IDENTITY_OTHER,
                devices,
                forward_site_id=forward_site_id,
            )
            continue
        # These three carry Forward's own provenance, not an operator's.
        # Their `on_delete` still reports as protecting (it is, for a PLAIN
        # delete), but `_delete_prunable_devices` releases them explicitly
        # before deleting, the same way every other prune in this module
        # does, so they are not a reason to hold here.
        blocking = [
            (label, count)
            for label, count in (
                describe_protecting_references(Device, newer.pk)
                if check_protecting
                else ()
            )
            if label
            not in (
                "forward_netbox.ForwardDeviceIdentity",
                "forward_netbox.ForwardDeviceTagClaim",
                "forward_netbox.ForwardVirtualParentClaim",
            )
        ]
        if blocking:
            hold(
                SITE_RELABEL_HOLD_MANUAL_OBJECTS,
                devices,
                forward_site_id=forward_site_id,
                blocking_models=[label for label, _count in blocking],
            )
            continue
        pairs.append(
            {
                "older_pk": older.pk,
                "newer_pk": newer.pk,
                "older_site_id": older.site_id,
                "newer_site_id": newer.site_id,
                "forward_site_id": forward_site_id,
                # The older device is always the one kept. It moves only when
                # it is the stale copy; when it is already at Forward's site
                # the newer copy is simply the duplicate.
                "action": (
                    "delete_newer" if forward_site_id == older.site_id else "move_older"
                ),
                "identity_bound": (
                    "older"
                    if bound_pk == older.pk
                    else "newer" if bound_pk == newer.pk else "none"
                ),
            }
        )
    return {"pairs": pairs, "held": held, "report_generated_at": generated_at}


def site_relabel_held_by_reason(report) -> list:
    """``[{reason, count, remedy}]`` for a `site_relabel_pairs` result."""
    from collections import Counter

    counts = Counter(entry["reason"] for entry in report.get("held") or ())
    return [
        {
            "reason": reason,
            "count": count,
            "remedy": SITE_RELABEL_HOLD_REMEDIES.get(reason, ""),
        }
        for reason, count in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))
    ]


SITE_RELABEL_ROUTING_RELEASE_ROUNDS = 6


def _objects_protecting_device(device, using=None):
    """Objects whose PROTECT/RESTRICT reference stops this device being deleted.

    Reads Django's own deletion plan, so it sees references reached through the
    device's interfaces and other cascades, which a direct look at the device's
    foreign keys misses.
    """
    from django.db import DEFAULT_DB_ALIAS
    from django.db.models.deletion import Collector
    from django.db.models.deletion import RestrictedError

    # The alias the delete will write to: a netbox-branching branch has its own,
    # and reading the blockers from the main database while deleting on the
    # branch's would find the same rows again every round.
    collector = Collector(using=using or DEFAULT_DB_ALIAS)
    try:
        collector.collect([device])
    except ProtectedError as exc:
        return list(exc.protected_objects)
    except RestrictedError as exc:
        return list(exc.restricted_objects)
    return []


def _site_relabel_releasable(row):
    return row._meta.label_lower in SITE_RELABEL_RELEASABLE_ROUTING_MODELS


def _delete_releasable_object(obj, released, *, depth=0, releasable=None):
    """Delete ``obj``, recursively releasing allowlisted rows that protect it.

    Rows on the allowlist can themselves protect each other -
    `netbox_peering_manager.PeeringSession` PROTECTs the `BGPPeer` it is built
    from, one-to-one, and that protection is invisible to
    `_objects_protecting_device`'s device-level check: Django's Collector
    finds PeeringSession only when something tries to delete the BGPPeer it
    points at, not when it inspects the device. Deleting an allowlisted
    BGPPeer with a live session therefore raised a bare `ProtectedError` that
    the per-pair loop in `merge_site_relabel_duplicates` caught as a crash -
    reported to an operator as the literal text "ProtectedError", naming
    neither the model nor that routing rows were even involved.

    Returns ``None`` on success, or a ``{label: count}`` refusal when
    something outside the allowlist protects ``obj``, or recursion runs past
    `SITE_RELABEL_ROUTING_RELEASE_ROUNDS` levels deep.
    """
    releasable = releasable or _site_relabel_releasable
    if depth >= SITE_RELABEL_ROUTING_RELEASE_ROUNDS:
        return {obj._meta.label_lower: 1}
    try:
        obj.delete()
    except ProtectedError as exc:
        refused = {}
        for blocker in exc.protected_objects:
            blabel = blocker._meta.label_lower
            if releasable(blocker):
                sub_refused = _delete_releasable_object(
                    blocker, released, depth=depth + 1, releasable=releasable
                )
                if sub_refused:
                    return sub_refused
            else:
                refused[blabel] = refused.get(blabel, 0) + 1
        if refused:
            return refused
        # Every blocker was on the allowlist and is now gone; retry.
        return _delete_releasable_object(
            obj, released, depth=depth + 1, releasable=releasable
        )
    label = obj._meta.label_lower
    released[label] = released.get(label, 0) + 1
    return None


def _own_addresses_held_by(obj, own_interfaces, interface_type):
    """The addresses ``obj`` refers to that sit on one of ``own_interfaces``."""
    from ipam.models import IPAddress

    for field in obj._meta.concrete_fields:
        if not (field.many_to_one and field.related_model is IPAddress):
            continue
        address = getattr(obj, field.name, None)
        if (
            address is not None
            and address.assigned_object_type_id == interface_type.pk
            and address.assigned_object_id in own_interfaces
        ):
            yield address


def _detach_addresses_foreign_routing_holds(device, selected_ids, using=None):
    """Unassign this device's addresses that another device's routing row uses.

    A BGP peer on a surviving device names a neighbour address that sits on an
    interface of the device being deleted, and netbox-routing PROTECTs that
    address, so the delete is refused. The peer is not this delete's to remove.
    The address is kept and only taken off the dead device's interface: the
    peer keeps its neighbour, which is how this plugin already models a BGP
    neighbour address it cannot place on an interface. Nothing is deleted here.

    Returns the number of addresses detached. Only `netbox_routing` rows whose
    owner is not among ``selected_ids`` trigger it, and only addresses assigned
    to one of ``device``'s own interfaces are touched.
    """
    from dcim.models import Interface
    from django.contrib.contenttypes.models import ContentType

    from .routing_owners import owning_device_ids

    interface_type = ContentType.objects.get_for_model(Interface)
    own_interfaces = set(
        Interface.objects.filter(device_id=device.pk).values_list("pk", flat=True)
    )
    detached = 0
    cache = {}
    for obj in _objects_protecting_device(device, using=using):
        if not obj._meta.label_lower.startswith("netbox_routing."):
            continue
        owners = owning_device_ids(obj, _cache=cache)
        if owners and owners <= set(selected_ids):
            continue
        for address in _own_addresses_held_by(obj, own_interfaces, interface_type):
            # The dead device may still name it primary; clear that first or
            # NetBox refuses to move it. The device is deleted next.
            for attr in ("primary_ip4", "primary_ip6", "oob_ip"):
                if getattr(device, f"{attr}_id", None) == address.pk:
                    device.snapshot()
                    setattr(device, attr, None)
                    device.save(update_fields=[attr])
            address.snapshot()
            address.assigned_object_type = None
            address.assigned_object_id = None
            address.save()
            detached += 1
    return detached


def _release_routing_rows_protecting(device, releasable=None, using=None):
    """Delete the allowlisted routing rows that block ``device``'s delete.

    Returns ``(released_by_model, refused_by_model)``. Refused is non-empty when
    something outside the allowlist also protects the device (or one of its
    own allowlisted rows); the caller runs this inside the pair's own
    transaction, so a refusal here rolls back whatever this function already
    deleted along with everything else in the pair.
    """
    is_releasable = releasable or _site_relabel_releasable
    released = {}
    for _round in range(SITE_RELABEL_ROUTING_RELEASE_ROUNDS):
        blockers = _objects_protecting_device(device, using=using)
        if not blockers:
            return released, {}
        refused = {}
        releasable_objects = []
        for obj in blockers:
            label = obj._meta.label_lower
            if is_releasable(obj):
                releasable_objects.append(obj)
            elif not label.startswith("forward_netbox."):
                refused[label] = refused.get(label, 0) + 1
        if refused:
            return released, refused
        if not releasable_objects:
            # Only this plugin's own ownership records remain; the device
            # delete that follows releases those itself.
            return released, {}
        for obj in releasable_objects:
            refusal = _delete_releasable_object(obj, released, releasable=is_releasable)
            if refusal:
                return released, refusal
    return released, {"unresolved_after_rounds": 1}


def merge_site_relabel_duplicates(sync, *, pairs=None, user=None):
    """Repair existing site-relabel duplicate pairs: keep the older device.

    For each pair: delete the newer device (its cascade takes the interfaces
    and IPs the sync attached to it), move the older device to the site
    Forward's device map places the name at when it is not already there,
    and bind this sync's `ForwardDeviceIdentity` for that name to the older
    device's pk - so the next sync recognizes it immediately instead of
    re-detecting a relabel.

    The pair list is recomputed here rather than trusted from the caller
    (`pairs=None`), the same discipline every other prune action in this
    module follows: what gets deleted is exactly what the code just proved
    safe, not what a button click was told a moment earlier. ``pairs`` exists
    only for callers (tests, `restrict_to_device_pks`-style narrowing) that
    have already computed - and want to re-verify against - a specific set.

    Each pair runs in its own transaction; one pair's failure does not stop
    the rest. Returns counts and, for any pair that failed, its pks and the
    reason - never a device or site name.
    """
    from django.db import transaction
    from django.db.models.functions import Lower
    from types import SimpleNamespace

    from ..models import ForwardDeviceIdentity
    from .interface_vlan_audit import clear_cross_site_untagged_vlans

    report = site_relabel_pairs(sync)
    computed_pairs = {(p["older_pk"], p["newer_pk"]): p for p in report["pairs"]}
    if pairs is None:
        candidate_pairs = list(computed_pairs.values())
    else:
        candidate_pairs = [
            computed_pairs[(p["older_pk"], p["newer_pk"])]
            for p in pairs
            if (p["older_pk"], p["newer_pk"]) in computed_pairs
        ]

    if candidate_pairs:
        touched = len(candidate_pairs) * 2
        if touched > SITE_RELABEL_PAIR_FRACTION_FLOOR:
            total_devices = tenant_scope.visible(
                tenant_scope.scope_for(sync), Device.objects.all()
            ).count()
            if (
                total_devices
                and touched > total_devices * SITE_RELABEL_MAX_PAIR_FRACTION
            ):
                raise SiteRelabelPairFractionGuardError(
                    f"{len(candidate_pairs)} candidate pairs would touch "
                    f"{touched} of {total_devices} devices - refusing "
                    "rather than acting on more than half the estate at "
                    "once."
                )

    from .routing_owners import owning_device_ids

    merged = []
    failed = []
    runner_shim = SimpleNamespace(sync=sync, logger=None)
    for pair in candidate_pairs:
        # The newer copy is deleted and the older one moved, each only as far
        # as the asking user's object permissions go.
        if not (
            _permitted_device_pks(user, [pair["newer_pk"]])
            and _permitted_device_pks(user, [pair["older_pk"]], "change")
        ):
            failed.append(
                {
                    "older_pk": pair["older_pk"],
                    "newer_pk": pair["newer_pk"],
                    "reason": "not_permitted",
                }
            )
            continue
        try:
            with transaction.atomic():
                older = Device.objects.select_for_update().get(pk=pair["older_pk"])
                newer = Device.objects.select_for_update().get(pk=pair["newer_pk"])
                if older.site_id == newer.site_id:
                    # Already converged (a previous partial run, or a
                    # concurrent sync already moved it) - nothing to do.
                    continue
                if any(
                    tenant_scope.delete_refusal(sync, row, require_proof=False)
                    for row in (older, newer)
                ):
                    failed.append(
                        {
                            "older_pk": older.pk,
                            "newer_pk": newer.pk,
                            "reason": "held_by_another_owner",
                        }
                    )
                    continue
                target_site_id = pair["forward_site_id"]
                if target_site_id not in (older.site_id, newer.site_id):
                    # Something moved one of them since the pairs were
                    # computed; the proof no longer holds.
                    failed.append(
                        {
                            "older_pk": older.pk,
                            "newer_pk": newer.pk,
                            "reason": "devices_moved_since_detection",
                        }
                    )
                    continue
                # The identity key is Forward's spelling of the name, which can
                # differ from either device's in case; keep it.
                identity_key = (
                    ForwardDeviceIdentity.objects.filter(sync=sync)
                    .annotate(_lkey=Lower("source_device_key"))
                    .filter(_lkey=older.name.lower())
                    .values_list("source_device_key", flat=True)
                    .first()
                ) or older.name
                released_routing, refused_routing = _release_routing_rows_protecting(
                    newer,
                    releasable=lambda row: (
                        _site_relabel_releasable(row)
                        and not tenant_scope.devices_held(sync, owning_device_ids(row))
                    ),
                )
                if refused_routing:
                    failed.append(
                        {
                            "older_pk": older.pk,
                            "newer_pk": newer.pk,
                            "reason": "newer_device_delete_refused",
                            "blocking_models": sorted(refused_routing),
                        }
                    )
                    transaction.set_rollback(True)
                    continue
                deleted_ids, _total, protected_tally, blocked_ids = (
                    _delete_prunable_devices(sync, [newer.pk])
                )
                if newer.pk not in deleted_ids:
                    failed.append(
                        {
                            "older_pk": older.pk,
                            "newer_pk": newer.pk,
                            "reason": "newer_device_delete_refused",
                            "blocking_models": sorted(protected_tally) or None,
                        }
                    )
                    transaction.set_rollback(True)
                    continue
                if older.site_id != target_site_id:
                    older.site_id = target_site_id
                    older.full_clean()
                    older.save()
                # `(sync, device)` is unique: clear any identity the older
                # device holds under a different key before binding this one.
                ForwardDeviceIdentity.objects.filter(sync=sync, device=older).exclude(
                    source_device_key=identity_key
                ).delete()
                ForwardDeviceIdentity.objects.update_or_create(
                    sync=sync,
                    source_device_key=identity_key,
                    defaults={"device": older},
                )
                clear_cross_site_untagged_vlans(runner_shim, [older.pk])
                merged.append(
                    {
                        "older_pk": older.pk,
                        "newer_pk": newer.pk,
                        "action": pair["action"],
                        "routing_rows_released": released_routing or None,
                    }
                )
        except JobTimeoutException:
            raise
        except Exception as exc:  # noqa: BLE001 - one pair's failure isolates
            failed.append(
                {
                    "older_pk": pair["older_pk"],
                    "newer_pk": pair["newer_pk"],
                    "reason": type(exc).__name__,
                }
            )
    return {
        "merged_count": len(merged),
        "merged_pairs": merged,
        "failed_count": len(failed),
        "failed_pairs": failed,
        "held_count": len(report["held"]),
    }


def _orphan_site_candidates(forward_site_pks, forward_site_slugs):
    """Sites Forward does not use: neither a device-map site nor a location slug,
    and no NetBox device stands at them.

    The site-move removal's rule (`site_move_leftovers.unused_sites`), so the two
    agree; the site-move report still lists a site holding a device. Prune orphans and its preview used to take the device map's sites alone
    whenever it had any, so a live site Forward knew only by a device's location
    could be pruned; it is kept now.
    """
    from .site_move_leftovers import unused_sites

    return unused_sites(forward_site_pks, forward_site_slugs)


def site_move_scope_report(sync):
    """The sites Forward still uses, read from the newest stored scope report.

    Reads only: no Forward call. The stored `forward_site_ids` and
    `forward_site_slugs` are the full sets Prune orphans uses. A sync with no
    stored report, one stored before the report carried those lists, or one whose
    device map could not be read (`forward_site_source.available` False) names no
    sites, so nothing is a candidate rather than guessing which sites are unused;
    `_refresh_needed` then tells the page to ask for a new Scope Reconciliation.
    (`forward_site_id_by_device_pk` is not that set: it holds only devices whose
    name is duplicated.) The site-move module takes this as an argument instead
    of importing this module.
    """
    _job, payload, generated_at, _error = latest_scope_report(sync)
    payload = payload if isinstance(payload, dict) else {}
    has_lists = "forward_site_ids" in payload or "forward_site_slugs" in payload
    source = payload.get("forward_site_source")
    if isinstance(source, dict) and source.get("available") is False:
        # The device map could not be read: the location slugs alone miss every
        # site a rule or a failed collection puts devices at, so name no site.
        has_lists = False
        payload = {}
    site_pks = set()
    for pk in payload.get("forward_site_ids") or ():
        try:
            site_pks.add(int(pk))
        except (TypeError, ValueError):
            continue
    slugs = {str(slug) for slug in payload.get("forward_site_slugs") or () if slug}
    return {
        "_forward_site_pks": site_pks,
        "_forward_site_slugs": slugs,
        "_generated_at": generated_at,
        "_refresh_needed": not has_lists,
    }
