# What a site move leaves behind, and the jobs that preview and remove it.
#
# After site mapping rules move devices to new sites, the old sites keep objects the
# sync does not move: VLANs (a VLAN is identified by its site and number, so a device
# on a new site gets a new VLAN), prefixes, locations and change-policy rules. This
# module reports them, says which VLANs the sync can prove are its own and nothing
# uses, and removes exactly those, only after the operator has seen the list.
#
# Boundaries the specification fixes:
#   - the report and the support-bundle section only read;
#   - a VLAN is removable only when a run of this sync created it, the complete
#     current Forward result lacks its site and number, and nothing uses it;
#   - the confirmation deletes the VLANs it was asked to remove that still pass every
#     test at that moment (rechecked under a row lock), and records each delete under
#     the person who confirmed, within that person's object permissions;
#   - nothing else is deleted or edited, and no link is cut to make a VLAN
#     removable. A sync run never starts the removal.
#
# "Uses" and "points at" are one check (`_references`), shared by the VLAN test, the
# site report and Prune orphans: every foreign key, one-to-one and many-to-many naming
# the object (hidden ones included), every generic foreign key, and every object custom
# field. Rows that only record or index an object are not uses (see `_RECORDS`).
import uuid
from datetime import datetime

from core.models import Job
from core.models import ObjectChange
from core.models import ObjectType
from dcim.models import Device
from dcim.models import Site
from django.apps import apps
from django.contrib.contenttypes.fields import GenericForeignKey
from django.contrib.contenttypes.fields import GenericRelation
from django.contrib.contenttypes.models import ContentType
from django.db import DEFAULT_DB_ALIAS
from django.db import transaction
from django.db.models import Q
from django.db.models.deletion import ProtectedError
from django.urls import NoReverseMatch
from django.urls import reverse
from django.utils import timezone
from django.utils.text import capfirst
from extras.models import CustomField
from ipam.models import VLAN
from netbox.context_managers import event_tracking
from netbox_branching.utilities import deactivate_branch
from rq.timeouts import JobTimeoutException
from utilities.request import NetBoxFakeRequest

from . import tenant_scope


# Rows that point at an object without using it. Deleting the object loses nothing a
# person made and nothing still waiting to happen:
#   - tags describe an object;
#   - NetBox's search index holds one cached value per indexed field of every
#     object, written after each commit and removed with the object;
#   - a notification records that an event was sent; the subscription or event rule
#     that sent it is what a person made (a subscription keeps the object).
# Change history (ObjectChange and its subclasses) is a record too.
# A bookmark, a subscription, a journal entry, an image, a contact assignment, an
# L2VPN termination and any model not named here are uses.
_RECORDS = {
    ("taggit", "taggeditem"),
    ("extras", "taggeditem"),
    ("extras", "cachedvalue"),
    ("extras", "notification"),
}
_NOT_USES = _RECORDS  # the name the first build used

# The branching plugin's change diff records how a branch changed an object. A merge
# writes one for every object it creates, and it stays after the merge: that is a
# record. A diff in a branch that is still open means a change waiting to be applied,
# and deleting the VLAN underneath it would make that merge conflict or fail.
# Field names (object_type, object_id, branch) and the statuses merged/archived were
# checked against the netbox_branching 1.2.4 wheel source (models/changes.py,
# choices.py, Branch.merge()); "merging" is not finished, so a branch mid-merge keeps
# its VLANs.
_CHANGE_DIFF = ("netbox_branching", "changediff")
_FINISHED_BRANCH_STATUSES = ("merged", "archived")

# A NetBox job bound to an object: one that has finished is a record of a run; one
# still pending, scheduled or running is something waiting to happen to the object.
_JOB = ("core", "job")
_WAITING_JOB_STATUSES = ("pending", "scheduled", "running")

_OBJECT_CUSTOM_FIELD_TYPES = ("object", "multiobject")

# Rows per `__in` lookup, so a list of thousands of VLANs stays within query limits.
_CHUNK = 1000


def _key(model):
    return (model._meta.app_label, model._meta.model_name)


def _records_not_uses(model):
    """True for a model whose rows only record or index an object (see `_RECORDS`)."""
    if issubclass(model, ObjectChange):
        return True
    return _key(model) in _RECORDS


def _uses_only(model, queryset):
    """The rows of ``queryset`` that are uses, or None when no row of ``model`` is."""
    if _records_not_uses(model):
        return None
    if _key(model) == _CHANGE_DIFF:
        return queryset.exclude(branch__status__in=_FINISHED_BRANCH_STATUSES)
    if _key(model) == _JOB:
        return queryset.filter(status__in=_WAITING_JOB_STATUSES)
    return queryset


def _label(model):
    if _key(model) == _CHANGE_DIFF:
        return "a pending branch change"
    return capfirst(str(model._meta.verbose_name))


def _chunks(values):
    values = list(values)
    for start in range(0, len(values), _CHUNK):
        yield values[start : start + _CHUNK]


def _as_pk(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _reverse_relations(model):
    """``(related model, field name)`` for every relation naming ``model``.

    Foreign keys, one-to-ones and many-to-manys, hidden ones (related_name="+")
    included: `include_hidden` lists them, so no plugin model is imported here (this
    module stays out of the plugin's import cycle). A many-to-many's through table is
    left to the many-to-many itself, and a generic relation to the generic scan.
    """
    relations = []
    for field in model._meta.get_fields(include_hidden=True):
        if not (field.auto_created and not field.concrete and field.is_relation):
            continue
        if isinstance(getattr(field, "field", None), GenericRelation):
            continue
        related = field.related_model
        if related._meta.auto_created:
            continue
        relations.append((related, field.field.name))
    return relations


def _site_relations():
    """The foreign keys (and one-to-ones) that name a site, hidden ones included."""
    return [
        (related, related._meta.get_field(name).attname)
        for related, name in _reverse_relations(Site)
        if not related._meta.get_field(name).many_to_many
    ]


def _references(model, pks):
    """What points at the rows ``pks`` of ``model``, records left out.

    Returns ``{pk: {related model: set of its row pks}}``, models in the order they
    were found: relations first, then generic foreign keys, then object custom
    fields. A row is counted once per model however many ways it points at the
    object (a prefix names its site both as its scope and as its cached site).
    """
    pks = [pk for pk in dict.fromkeys(pks) if pk is not None]
    wanted = set(pks)
    found = {}

    def add(target, related, row):
        target = _as_pk(target)
        if target in wanted:
            found.setdefault(target, {}).setdefault(related, set()).add(row)

    if not pks:
        return found
    for related, name in _reverse_relations(model):
        if _records_not_uses(related):
            continue
        for chunk in _chunks(pks):
            rows = _uses_only(
                related, related._base_manager.filter(**{f"{name}__in": chunk})
            )
            for row, target in rows.values_list("pk", name):
                add(target, related, row)
    object_type = ObjectType.objects.get_for_model(model)
    for related in apps.get_models():
        # A proxy reads its concrete model's table, which is scanned on its own.
        if related._meta.proxy or _records_not_uses(related):
            continue
        for private in related._meta.private_fields:
            if not isinstance(private, GenericForeignKey):
                continue
            for chunk in _chunks(pks):
                rows = _uses_only(
                    related,
                    related._base_manager.filter(
                        **{
                            private.ct_field: object_type,
                            f"{private.fk_field}__in": chunk,
                        }
                    ),
                )
                for row, target in rows.values_list("pk", private.fk_field):
                    add(target, related, row)
    fields = CustomField.objects.filter(
        related_object_type=object_type, type__in=_OBJECT_CUSTOM_FIELD_TYPES
    )
    for field in fields:
        for holder_type in field.object_types.all():
            holder = holder_type.model_class()
            if holder is None:
                continue
            # NetBox writes the key, empty, onto every row of a model the field is
            # assigned to, so the rows are narrowed to those naming a wanted pk.
            key = f"custom_field_data__{field.name}"
            for chunk in _chunks(pks):
                if field.type == "object":
                    naming = Q(**{f"{key}__in": chunk})
                else:
                    naming = Q()
                    for pk in chunk:
                        naming |= Q(**{f"{key}__contains": [pk]})
                rows = holder._base_manager.filter(naming).values_list("pk", key)
                for row, value in rows:
                    for target in value if isinstance(value, list) else [value]:
                        add(target, holder, row)
    return found


def referenced_site_pks(site_pks):
    """The sites among ``site_pks`` that something still points at.

    The report's own check: Prune orphans keeps exactly
    the sites the report lists.
    """
    return set(_references(Site, site_pks))


_NOT_COMPLETE_REASON = "the Forward result is not complete, so nothing can be removed"
_NOT_ALLOWED_REASON = "you are not allowed to delete this VLAN"
_SITE_NAMED_REASON = "its site is not one the newest stored Forward report leaves out"
_SITE_HAS_DEVICE_REASON = "its site holds a device, so the site is still in use"
_SYNC_ACTIVE_REASON = "a sync run or merge of this sync started, so it was not reached"
_SYNC_WROTE_REASON = (
    "a sync run or merge of this sync ran after the removal started, so the Forward "
    "result and sites it read may be out of date; it was not reached"
)


def _unnamed_sites(forward_site_pks, forward_site_slugs):
    """Sites Forward does not use: neither a device-map site nor a location slug.

    The sites the report lists, with everything still pointing at them, a device
    included.
    """
    return Site.objects.exclude(pk__in=set(forward_site_pks or ())).exclude(
        slug__in=set(forward_site_slugs or ())
    )


def unused_sites(forward_site_pks, forward_site_slugs):
    """Sites Forward does not use and no NetBox device stands at.

    The one rule for what may be removed: the site-move preview's removable list,
    the removal and Prune orphans (`scope_reconciliation._orphan_site_candidates`
    calls this). A site that holds any NetBox device is never one, whatever the
    Forward result says: a device whose collection failed is missing from the
    device map, and a device the sync does not manage is still a reason the site
    is in use. The report still lists such a site (`_unnamed_sites`).
    """
    return _unnamed_sites(forward_site_pks, forward_site_slugs).exclude(
        pk__in=Device.objects.filter(site__isnull=False).values("site_id")
    )


def _report_sites(report):
    """Sites the latest stored Forward report does not use; none when it names none
    (`scope_reconciliation.site_move_scope_report` names none when that report has
    no site lists or its device map could not be read)."""
    forward_site_pks = report.get("_forward_site_pks") or set()
    forward_site_slugs = report.get("_forward_site_slugs") or set()
    if not forward_site_pks and not forward_site_slugs:
        return Site.objects.none()
    return _unnamed_sites(forward_site_pks, forward_site_slugs)


def _report_site_pks(report):
    """The sites the report, the preview and the removal look at."""
    return set(_report_sites(report).values_list("pk", flat=True))


def _site_candidates(report):
    """The report's sites whose VLANs may be removed: those holding no device."""
    return _report_sites(report).exclude(
        pk__in=Device.objects.filter(site__isnull=False).values("site_id")
    )


def candidate_site_pks(report):
    return set(_site_candidates(report).values_list("pk", flat=True))


def _kind_key(model):
    return f"{model._meta.app_label}.{model._meta.model_name}"


def _list_link(model, site_pks):
    """The model's list filtered to the sites, or the first site's page when the
    model has no list of its own (a change-policy rule is edited under its policy)."""
    from utilities.views import get_viewname

    try:
        base = reverse(get_viewname(model, action="list"))
    except NoReverseMatch:
        return _site_link(site_pks)
    return base + "?" + "&".join(f"site_id={pk}" for pk in sorted(site_pks))


def _site_link(site_pks):
    return Site.objects.get(pk=sorted(site_pks)[0]).get_absolute_url()


def build_report(sync, *, report):
    """What still points at each site the current Forward result no longer uses.

    Reads only. ``report`` names the sites Forward still uses, as Prune orphans
    reads it (callers get one from `scope_reconciliation.site_move_scope_report`);
    it is handed in so this module does not import the reconciliation module and
    join its import cycle.

    A kind found through a relation links to its list filtered by site; one found
    only through a generic relation or a custom field links to the site's page,
    because its list has no site filter.
    """
    candidates = list(_report_sites(report))
    found = _references(Site, [site.pk for site in candidates])
    by_relation = {related for related, _name in _reverse_relations(Site)}

    def link(model, site_pks):
        if model in by_relation:
            return _list_link(model, site_pks)
        return _site_link(site_pks)

    sites = []
    totals = {}
    for site in candidates:
        kinds = {}
        for model, rows in (found.get(site.pk) or {}).items():
            kinds[_kind_key(model)] = {
                "label": capfirst(str(model._meta.verbose_name_plural)),
                "count": len(rows),
                "link": link(model, [site.pk]),
            }
            totals.setdefault(model, {})[site.pk] = len(rows)
        if kinds:
            sites.append(
                {"pk": site.pk, "slug": site.slug, "name": site.name, "kinds": kinds}
            )
    kinds = {}
    for model, by_site in totals.items():
        kinds[_kind_key(model)] = {
            "label": capfirst(str(model._meta.verbose_name_plural)),
            "count": sum(by_site.values()),
            "link": link(model, list(by_site)),
        }
    return {
        "sites": sites,
        "kinds": kinds,
        "as_of": report.get("_generated_at"),
        "refresh_needed": bool(report.get("_refresh_needed")),
    }


def bundle_section(sync, *, report):
    """The support-bundle section: the report's figures under the report's labels.

    Counts and labels only. Site names and slugs stay out of the bundle.
    """
    built = build_report(sync, report=report)
    return {
        "site_count": len(built["sites"]),
        "refresh_needed": built["refresh_needed"],
        "kinds": {
            kind: {"label": entry["label"], "count": entry["count"]}
            for kind, entry in built["kinds"].items()
        },
        **_bundle_runs(sync),
    }


# The page's own words for each figure of the last runs, so a reader of the bundle
# finds them on the page (`forwardsync_site_move.html`).
_RUN_LABELS = {
    "preview": "Preview job",
    "made": "made",
    "removable": "VLANs this preview lists",
    "kept": "Kept, with the reason",
    "site": "Site",
    "running_preview": "is queued or running",
    "removal": "Last removal",
    "deleted": "Deleted",
    "removal_kept": "kept",
    "refused": "Refused",
    "stopped": "Stopped by the job timeout",
    "used": "Used by removal job",
}


def _count_by(entries, key):
    counts = {}
    for entry in entries:
        value = str(entry.get(key))
        counts[value] = counts.get(value, 0) + 1
    return dict(sorted(counts.items()))


def _job_times(job):
    return {
        "created": _iso(job.created),
        "completed": _iso(getattr(job, "completed", None)),
    }


def _preview_run(job):
    data = job.data if isinstance(job.data, dict) else {}
    removable = list(data.get("removable") or [])
    kept = list(data.get("kept") or [])
    return {
        "label": _RUN_LABELS["preview"],
        "job_id": job.pk,
        "status": job.status,
        **_job_times(job),
        "made": {"label": _RUN_LABELS["made"], "value": data.get("generated_at")},
        "complete": bool(data.get("complete")),
        "reason": data.get("reason") or "",
        "removable": {
            "label": _RUN_LABELS["removable"],
            "count": len(removable),
            "by_site_id": _count_by(removable, "site_id"),
            "split_label": _RUN_LABELS["site"],
        },
        "kept": {
            "label": _RUN_LABELS["kept"],
            "count": len(kept),
            "by_reason": _count_by(kept, "reason"),
            "by_site_id": _count_by(kept, "site_id"),
        },
    }


def _removal_run(job):
    data = job.data if isinstance(job.data, dict) else {}
    run = {
        "label": _RUN_LABELS["removal"],
        "job_id": job.pk,
        "status": job.status,
        **_job_times(job),
        "preview_job": data.get("preview_job"),
        "finished_at": data.get("finished_at"),
        "in_progress": bool(data.get("in_progress")),
    }
    if data.get("refused"):
        run["refused"] = {"label": _RUN_LABELS["refused"], "value": data["refused"]}
    if data.get("deleted") is not None:
        kept = list(data.get("kept") or [])
        run["deleted"] = {
            "label": _RUN_LABELS["deleted"],
            "count": len(data.get("deleted") or []),
        }
        run["kept"] = {
            "label": _RUN_LABELS["removal_kept"],
            "count": len(kept),
            "by_reason": _count_by(kept, "reason"),
        }
    if data.get("stopped"):
        run["stopped"] = {"label": _RUN_LABELS["stopped"], "value": data["stopped"]}
    return run


def _bundle_runs(sync):
    """The last preview and removal runs, as the page shows them: the newest
    completed preview, a preview still queued or running, and the newest removal.

    Ids, statuses, counts, splits by site id and by reason, and when each was made.
    No site or VLAN names. The preview's lists are counted as stored; the page also
    hides VLANs the viewer may not see.
    """
    preview = latest_preview(sync)
    queued = latest_job(sync, PREVIEW_JOB_SUFFIX)
    removal = latest_job(sync, _REMOVAL_JOB_SUFFIX)
    running = None
    if queued is not None and queued.status in ("pending", "running"):
        running = {
            "label": _RUN_LABELS["running_preview"],
            "job_id": queued.pk,
            "status": queued.status,
            **_job_times(queued),
        }
    last_preview = None
    if preview is not None:
        last_preview = _preview_run(preview)
        used_by = preview_used_by(sync, preview)
        if used_by is not None:
            last_preview["used_by_removal"] = {
                "label": _RUN_LABELS["used"],
                "value": used_by.pk,
            }
    return {
        "last_preview": last_preview,
        "running_preview": running,
        "last_removal": _removal_run(removal) if removal is not None else None,
    }


class BundleMatch:
    """Whether the bundle carries every figure of the report; names what it lacks."""

    def __init__(self, missing):
        self.missing = missing

    def __bool__(self):
        return not self.missing

    def __eq__(self, other):
        if isinstance(other, bool):
            return bool(self) is other
        return NotImplemented

    __hash__ = None

    def __repr__(self):
        return f"BundleMatch(ok={bool(self)}, missing={self.missing!r})"


def bundle_matches_report(report, bundle):
    missing = []
    carried = bundle.get("kinds") or {}
    for kind, entry in report["kinds"].items():
        found = carried.get(kind)
        if (
            found is None
            or found.get("label") != entry["label"]
            or found.get("count") != entry["count"]
        ):
            missing.append(entry["label"])
    return BundleMatch(missing)


def vlan_created_by_run(vlan, run):
    """True when NetBox's change log has a create record for ``vlan`` under ``run``.

    Reads main, not an active branch: the record a merge writes lives there. No
    record (a fast baseline load writes none, and old records age out) is False.
    """
    if not run.change_request_id:
        return False
    return (
        ObjectChange.objects.using(DEFAULT_DB_ALIAS)
        .filter(
            changed_object_type=ObjectType.objects.get_for_model(VLAN),
            changed_object_id=vlan.pk,
            action="create",
            request_id=run.change_request_id,
        )
        .exists()
    )


def _creation_requests(pks):
    """``{vlan pk: {request ids of its create records}}``, read from main."""
    vlan_type = ObjectType.objects.get_for_model(VLAN)
    requests = {}
    for chunk in _chunks(pks):
        rows = (
            ObjectChange.objects.using(DEFAULT_DB_ALIAS)
            .filter(
                changed_object_type=vlan_type,
                changed_object_id__in=chunk,
                action="create",
            )
            .values_list("changed_object_id", "request_id")
        )
        for vlan_pk, request_id in rows:
            requests.setdefault(vlan_pk, set()).add(str(request_id))
    return requests


def _first_use(references):
    """The label of the first thing that uses an object, or None."""
    for model in references or {}:
        return _label(model)
    return None


def _vlan_use(vlan):
    """The first thing that uses ``vlan`` as a label, or None."""
    return _first_use(_references(VLAN, [vlan.pk]).get(vlan.pk))


def _survey(sync, audit, client, logger, fetch_rows):
    """What the tests need: whether the result is complete, which VLANs it lacks, and
    the change requests of this sync's own runs. Reads only."""
    if "ipam.vlan" not in sync.get_model_strings():
        return {"complete": False, "reason": "ipam.vlan is not synced by this sync"}
    fetch_rows = fetch_rows or audit.default_fetch_rows
    if client is None and fetch_rows is audit.default_fetch_rows:
        client = sync.source.get_client()
    if logger is None:
        from .logging import SyncLogging

        logger = SyncLogging()
    try:
        rows = audit.measured_rows(sync, client, logger, "ipam.vlan", fetch_rows)
    except audit.unavailable as unavailable:
        return {
            "complete": False,
            "reason": f"{_NOT_COMPLETE_REASON} ({unavailable.reason})",
        }
    return {
        "complete": True,
        "reason": "",
        "absent": set(audit.audit_model_rows("ipam.vlan", rows)["stale_pks"]),
        "own_requests": {
            str(request_id)
            for request_id in sync.forwardingestion_set.exclude(
                change_request_id=None
            ).values_list("change_request_id", flat=True)
        },
    }


def removable_vlans(
    sync,
    *,
    audit,
    user=None,
    site_pks=None,
    keep_device_sites=False,
    client=None,
    logger=None,
    fetch_rows=None,
):
    """Which VLANs the sync can prove are its own and nothing uses, and why not.

    A result that is not complete (the fetch failed, or came back empty while VLANs
    exist) removes nothing. Every VLAN left out is listed with its own reason.

    ``user``, when given, is the person the list is for: only VLANs they may see are
    listed, and only VLANs they may delete are removable. ``site_pks``, when given,
    limits the list to VLANs on those sites. ``keep_device_sites=True`` keeps every
    VLAN whose site holds a NetBox device, with that reason.

    `audit` is the set of audit helpers (`scope_ipam_audit.site_move_audit()`): it is
    handed in so this module does not import the audit module and join its cycle.
    """
    survey = _survey(sync, audit, client, logger, fetch_rows)
    if not survey["complete"]:
        return {
            "removable": [],
            "kept": [],
            "complete": False,
            "reason": survey["reason"],
        }
    vlans = VLAN.objects.select_related("site").order_by("pk")
    if user is not None:
        vlans = vlans.restrict(user, "view")
    if site_pks is not None:
        vlans = vlans.filter(site_id__in=site_pks)
    vlans = list(vlans)
    pks = [vlan.pk for vlan in vlans]
    created = _creation_requests(pks)
    # Only VLANs that pass the cheaper tests need the use check.
    in_question = [
        pk
        for pk in pks
        if pk in survey["absent"] and created.get(pk, set()) & survey["own_requests"]
    ]
    uses = _references(VLAN, in_question)
    deletable = None
    if user is not None:
        deletable = set()
        for chunk in _chunks(pks):
            deletable.update(
                VLAN.objects.restrict(user, "delete")
                .filter(pk__in=chunk)
                .values_list("pk", flat=True)
            )
    device_sites = set()
    if keep_device_sites:
        site_ids = {vlan.site_id for vlan in vlans if vlan.site_id is not None}
        for chunk in _chunks(site_ids):
            device_sites.update(
                Device.objects.filter(site_id__in=chunk).values_list(
                    "site_id", flat=True
                )
            )
    removable, kept = [], []
    for vlan in vlans:
        entry = {
            "pk": vlan.pk,
            "vid": vlan.vid,
            "site_id": vlan.site_id,
            "site_name": vlan.site.name if vlan.site_id else "",
        }
        reason = (
            _SITE_HAS_DEVICE_REASON if vlan.site_id in device_sites else ""
        ) or _why_kept(
            vlan,
            survey["absent"],
            survey["own_requests"],
            created_by=created.get(vlan.pk, set()),
            used_by=_first_use(uses.get(vlan.pk)),
        )
        if not reason and deletable is not None and vlan.pk not in deletable:
            reason = _NOT_ALLOWED_REASON
        if reason:
            kept.append({**entry, "reason": reason})
        else:
            removable.append(entry)
    return {"removable": removable, "kept": kept, "complete": True, "reason": ""}


_UNCHECKED = object()


def _why_kept(vlan, absent, own_requests, *, created_by=None, used_by=_UNCHECKED):
    if vlan.pk not in absent:
        return "still in the Forward result, or it cannot be matched to it"
    if created_by is None:
        created_by = _creation_requests([vlan.pk]).get(vlan.pk, set())
    if not created_by:
        return "no creation record, so the sync cannot prove it made this VLAN"
    if not created_by & own_requests:
        return "created by a person or another system, not by a run of this sync"
    if used_by is _UNCHECKED:
        used_by = _vlan_use(vlan)
    if used_by:
        return f"in use by {used_by}"
    return ""


def _may_see_and_delete(user, pk):
    return (
        VLAN.objects.restrict(user, "view").filter(pk=pk).exists()
        and VLAN.objects.restrict(user, "delete").filter(pk=pk).exists()
    )


def confirm_removal(
    sync,
    user,
    previewed_pks,
    *,
    audit,
    site_pks=None,
    busy=None,
    wrote_since=None,
    request_id=None,
    restrict=False,
    progress=None,
    client=None,
    logger=None,
    fetch_rows=None,
):
    """Delete the VLANs that pass every test at the moment of confirming, under
    ``user``.

    ``previewed_pks`` names the VLANs the person asked to remove; it is not trusted
    as proof of anything. Each is tested again inside its own transaction, with the
    row locked, so one that began to be used since the preview (or since the list
    was read a moment ago) is kept with its reason. Each delete is recorded in
    NetBox's change log under the person who confirmed.

    ``restrict=True`` deletes only a VLAN ``user``'s object permissions let them
    both see and delete; the removal job always passes it (`removal_for_job`). A
    VLAN whose delete fails for any other reason is kept with that reason, so the
    result always says what was deleted. ``site_pks``, when given, are the only sites whose VLANs may go; ``busy``, when
    given, is asked before each VLAN and stops the removal while it answers True;
    ``wrote_since``, when given, is asked before each VLAN too and stops the removal
    for good once it answers True: the sync has written since the removal started,
    so what it read at the start no longer holds;
    ``request_id`` ties the change records to the job that ran the removal;
    ``progress``, when given, is called with the result so far (the same dict this
    returns) after each VLAN, so a caller can keep the record if the removal stops.
    """
    survey = _survey(sync, audit, client, logger, fetch_rows)
    request = NetBoxFakeRequest(
        {
            "META": {},
            "POST": {},
            "GET": {},
            "FILES": {},
            "user": user,
            "path": "",
            "id": request_id or uuid.uuid4(),
        }
    )
    result = {"deleted": [], "kept": []}
    wrote = {"since": False}

    def written():
        if not wrote["since"] and wrote_since is not None and wrote_since():
            wrote["since"] = True
        return wrote["since"]

    with tenant_scope.active(sync):
        for pk in previewed_pks:
            _confirm_one(
                pk, survey, request, user, site_pks, busy, restrict, result, written
            )
            if progress is not None:
                progress(result)
    return result


def _confirm_one(
    pk, survey, request, user, site_pks, busy, restrict, result, written=None
):
    """Test one listed VLAN again and delete it, or record in ``result`` why not."""
    kept = result["kept"]
    if not survey["complete"]:
        kept.append({"pk": pk, "reason": survey["reason"]})
        return
    if busy is not None and busy():
        kept.append({"pk": pk, "reason": _SYNC_ACTIVE_REASON})
        return
    if written is not None and written():
        kept.append({"pk": pk, "reason": _SYNC_WROTE_REASON})
        return
    try:
        with event_tracking(request), transaction.atomic():
            vlan = VLAN.objects.select_for_update().get(pk=pk)
            reason = ""
            if site_pks is not None and vlan.site_id not in site_pks:
                reason = _SITE_NAMED_REASON
            if (
                not reason
                and vlan.site_id is not None
                and Device.objects.filter(site_id=vlan.site_id).exists()
            ):
                reason = _SITE_HAS_DEVICE_REASON
            if not reason and tenant_scope.held_from_current(vlan):
                reason = "held by another owner"

            reason = reason or _why_kept(vlan, survey["absent"], survey["own_requests"])
            if not reason and restrict and not _may_see_and_delete(user, pk):
                reason = _NOT_ALLOWED_REASON
            if reason:
                kept.append({"pk": pk, "reason": reason})
                return
            vlan.delete()
    except VLAN.DoesNotExist:
        kept.append({"pk": pk, "reason": "no longer exists"})
        return
    except ProtectedError:
        kept.append({"pk": pk, "reason": "something began using it"})
        return
    except JobTimeoutException:
        # The interrupted delete rolled back with its transaction; the caller keeps
        # the record of what was deleted before it.
        raise
    except Exception as exc:  # noqa: BLE001 - keep the record of what was deleted
        kept.append({"pk": pk, "reason": f"the delete failed ({type(exc).__name__})"})
        return
    result["deleted"].append(pk)


# --- the two jobs --------------------------------------------
#
# The preview and the removal run as button jobs (`jobs.SiteMovePreviewJob`,
# `jobs.SiteMoveRemoveVlansJob`). The job module hands in what this module may not
# import itself (the audit helpers, the stored scope report, the test of whether the
# sync is writing), and stores what these return.

PREVIEW_JOB_SUFFIX = "site move VLAN preview"
# Byte-identical to jobs.SiteMoveRemoveVlansJob's name (test_button_jobs checks the
# runner names against BUTTON_JOB_SPECS); read only here, by `_bundle_runs`.
_REMOVAL_JOB_SUFFIX = "site move VLAN removal"

REFUSED_NO_PREVIEW = "no_completed_preview_named"
REFUSED_PREVIEW_STALE = "preview_older_than_the_latest_run"
_REFUSED_SCOPE_REPORT_STALE = "scope_report_older_than_the_latest_run"
REFUSED_SYNC_ACTIVE = "a_sync_run_or_merge_is_active"
_REFUSED_NO_USER = "no_user_to_act_as"


class RemovalRefused(Exception):
    """The removal (or its preview) did nothing; ``reason`` says why."""

    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


def _iso(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


def preview_for_job(sync, *, user, audit, scope_report, **survey_options):
    """What the preview job stores: each VLAN on a candidate site, with its verdict.

    Reads main. Ids, numbers, site ids and reasons only; no site or VLAN names.
    """
    if user is None:
        raise RemovalRefused(_REFUSED_NO_USER)
    # Stamped before anything is read, so a merge that finishes while the preview
    # runs makes it stale.
    generated_at = timezone.now().isoformat()
    with deactivate_branch():
        sites = _report_site_pks(scope_report)
        result = removable_vlans(
            sync,
            audit=audit,
            user=user,
            site_pks=sites,
            keep_device_sites=True,
            **survey_options,
        )
    return {
        "generated_at": generated_at,
        "scope_report_as_of": _iso(scope_report.get("_generated_at")),
        "complete": result["complete"],
        "reason": result["reason"],
        "removable": [
            {"pk": entry["pk"], "vid": entry["vid"], "site_id": entry["site_id"]}
            for entry in result["removable"]
        ],
        "kept": [
            {
                "pk": entry["pk"],
                "vid": entry["vid"],
                "site_id": entry["site_id"],
                "reason": entry["reason"],
            }
            for entry in result["kept"]
        ],
    }


def _preview_jobs(sync):
    return Job.objects.filter(
        object_type=ContentType.objects.get_for_model(type(sync)),
        object_id=sync.pk,
        name__endswith=PREVIEW_JOB_SUFFIX,
    )


def latest_preview(sync):
    """The sync's newest completed preview job, or None."""
    return _preview_jobs(sync).filter(status="completed").order_by("-created").first()


def latest_job(sync, suffix):
    """The sync's newest job of any status whose name ends with ``suffix``."""
    return (
        Job.objects.filter(
            object_type=ContentType.objects.get_for_model(type(sync)),
            object_id=sync.pk,
            name__endswith=suffix,
        )
        .order_by("-created")
        .first()
    )


def preview_used_by(sync, preview_job):
    """The newest removal job of this sync that acted on ``preview_job``, or None.

    Acted on: it got past its refusals and recorded what it deleted and kept, even
    when the job timeout stopped it or it is still running. A refused removal
    stores no preview and did not use it. The page then stops offering to delete
    what the preview listed: those VLANs were checked and dealt with by that job,
    and what is left needs a new preview.
    """
    if preview_job is None:
        return None
    pk = preview_job.pk
    return (
        Job.objects.filter(
            object_type=ContentType.objects.get_for_model(type(sync)),
            object_id=sync.pk,
            name__endswith=_REMOVAL_JOB_SUFFIX,
            data__has_key="deleted",
        )
        .filter(Q(data__preview_job=pk) | Q(data__preview_job=str(pk)))
        .order_by("-created")
        .first()
    )


def reviewed_preview(sync, preview_job_pk):
    """The completed preview job of this sync the person named, or a refusal.

    Refused when none is named, when the named job is not a completed preview of
    this sync carrying its list, and when a run of this sync finished merging after
    the preview was made: its list describes a state NetBox has left.
    """
    if not preview_job_pk:
        raise RemovalRefused(REFUSED_NO_PREVIEW)
    job = _preview_jobs(sync).filter(pk=preview_job_pk, status="completed").first()
    data = job.data if job is not None and isinstance(job.data, dict) else {}
    if "removable" not in data or not data.get("generated_at"):
        raise RemovalRefused(REFUSED_NO_PREVIEW)
    generated_at = datetime.fromisoformat(data["generated_at"])
    latest = _latest_merge(sync)
    if latest is not None and generated_at < latest:
        raise RemovalRefused(REFUSED_PREVIEW_STALE)
    return job


def _latest_merge(sync):
    return (
        sync.forwardingestion_set.filter(merge_finalized_at__isnull=False)
        .order_by("-merge_finalized_at")
        .values_list("merge_finalized_at", flat=True)
        .first()
    )


def _current_scope_report(sync, scope_report):
    """Refused when a run of this sync finished merging after the stored scope
    report was made: the sites it names may have changed since. A report with no
    time names no sites, so nothing is deleted under it anyway."""
    as_of = scope_report.get("_generated_at")
    if isinstance(as_of, str):
        try:
            as_of = datetime.fromisoformat(as_of)
        except ValueError:
            as_of = None
    if not isinstance(as_of, datetime):
        return
    latest = _latest_merge(sync)
    if latest is not None and as_of < latest:
        raise RemovalRefused(_REFUSED_SCOPE_REPORT_STALE)


def removal_for_job(
    sync,
    *,
    user,
    audit,
    scope_report,
    preview_job_pk,
    busy,
    request_id,
    progress=None,
    wrote_since=None,
    **survey_options,
):
    """What the removal job stores: what it deleted and what it kept, and why.

    Refused, deleting nothing, while ``busy()`` answers True, without a reviewed
    preview, and when the stored scope report is older than the latest merge. Deletes only VLANs that preview listed as removable, on a site the
    newest stored Forward report still leaves out, each tested again. In main.
    """
    if user is None:
        raise RemovalRefused(_REFUSED_NO_USER)
    with deactivate_branch():
        if busy():
            raise RemovalRefused(REFUSED_SYNC_ACTIVE)
        preview = reviewed_preview(sync, preview_job_pk)
        _current_scope_report(sync, scope_report)
        pks = [
            pk
            for pk in (_as_pk(entry.get("pk")) for entry in preview.data["removable"])
            if pk is not None
        ]
        result = confirm_removal(
            sync,
            user,
            pks,
            audit=audit,
            # The report's sites; a VLAN whose site holds a device is kept by
            # the check each VLAN gets under its lock, with that reason.
            site_pks=_report_site_pks(scope_report),
            busy=busy,
            wrote_since=wrote_since,
            request_id=request_id,
            restrict=True,
            progress=progress,
            **survey_options,
        )
    result["preview_job"] = preview.pk
    result["finished_at"] = timezone.now().isoformat()
    return result


def presented_preview(job, user=None):
    """A preview job's list for the page, with each site's name read now.

    For ``user``, a VLAN that still exists but that they may not see is left out:
    the preview was made under the permissions of whoever pressed it.
    """
    if job is None or not isinstance(job.data, dict):
        return None
    data = dict(job.data)
    entries = list(data.get("removable") or []) + list(data.get("kept") or [])
    if user is not None:
        pks = {_as_pk(entry.get("pk")) for entry in entries}
        hidden = set()
        for chunk in _chunks(pk for pk in pks if pk is not None):
            existing = set(
                VLAN.objects.filter(pk__in=chunk).values_list("pk", flat=True)
            )
            visible = set(
                VLAN.objects.restrict(user, "view")
                .filter(pk__in=chunk)
                .values_list("pk", flat=True)
            )
            hidden |= existing - visible
        for key in ("removable", "kept"):
            data[key] = [
                entry
                for entry in data.get(key) or []
                if _as_pk(entry.get("pk")) not in hidden
            ]
        entries = list(data.get("removable") or []) + list(data.get("kept") or [])
    site_ids = {entry.get("site_id") for entry in entries if entry.get("site_id")}
    names = dict(Site.objects.filter(pk__in=site_ids).values_list("pk", "name"))
    for key in ("removable", "kept"):
        data[key] = [
            {**entry, "site_name": names.get(entry.get("site_id"), "")}
            for entry in data.get(key) or []
        ]
    data["job"] = job
    return data
