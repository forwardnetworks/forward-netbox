# Read-only audit of network-global IPAM that the sync's Forward fetch no longer
# reports. Device-tag scope prune is device-derived: it only removes rows tied to
# an out-of-scope device. Network-global objects (prefixes, VLANs, VRFs) carry no
# device, so they are imported/updated but never scope-deleted (see the Operations
# Guide). This module surfaces NetBox prefixes/VLANs/VRFs whose identity is absent
# from the complete current result of every enabled map, so an operator can review
# and remove them by hand. A model whose complete result cannot be had is "not
# measured": nothing in it is called stale.
#
# It NEVER deletes anything. Identity matching reuses the apply engine's own key
# helpers (lookup_key_from_object / lookup_key_from_values) and the same read-only
# FK resolution apply uses, so a "stale" verdict matches what the sync would
# consider the same object. An object whose identity is indeterminate (no non-null
# lookup key) is reported as `unmatchable` and never flagged stale, so the audit
# cannot produce a false delete candidate.
from types import SimpleNamespace

from django.db import connections
from django.db import transaction

from . import tenant_scope
from ..ports.bulk_apply import lookup_key_from_object
from ..ports.bulk_apply import lookup_key_from_values
from .query_fetch import ForwardQueryFetcher

# Identity mirrors forward_netbox.utilities.apply_engine_bulk specs for these
# models (bulk_orm_apply_simple_models). These are NetBox natural-key lookup sets;
# keep them in sync with that spec.
GLOBAL_IPAM_IDENTITY = {
    "ipam.vrf": {"lookup_sets": (("rd",), ("name",)), "nullable": ()},
    "ipam.vlan": {"lookup_sets": (("site", "vid"),), "nullable": ()},
    "ipam.prefix": {"lookup_sets": (("prefix", "vrf"),), "nullable": ("vrf",)},
}
GLOBAL_IPAM_AUDIT_MODELS = ("ipam.prefix", "ipam.vlan", "ipam.vrf")


def _model_class(model_string):
    from ipam.models import Prefix
    from ipam.models import VLAN
    from ipam.models import VRF

    return {"ipam.vrf": VRF, "ipam.vlan": VLAN, "ipam.prefix": Prefix}[model_string]


def _resolve_forward_fks(model_string, rows):
    """Read-only FK resolution mirroring apply's normalization. Returns lookup
    dicts; never creates objects (apply would create missing VRFs/Sites — the
    audit must not)."""
    if model_string == "ipam.prefix":
        from ipam.models import VRF

        names = {row.get("vrf") for row in rows if row.get("vrf")}
        return {
            "vrf_by_name": {
                vrf.name: vrf for vrf in VRF.objects.filter(name__in=names) if vrf.name
            }
        }
    if model_string == "ipam.vlan":
        from dcim.models import Site
        from django.db.models import Q

        values = set()
        for row in rows:
            for value in (row.get("site_slug"), row.get("site")):
                if value:
                    values.add(value)
        sites = Site.objects.filter(Q(slug__in=values) | Q(name__in=values))
        site_by_key = {}
        for site in sites:
            if site.slug:
                site_by_key[site.slug] = site
            if site.name:
                site_by_key[site.name] = site
        return {"site_by_key": site_by_key}
    return {}


def _normalize_forward_row(model_string, row, fks):
    if model_string == "ipam.vrf":
        return {"rd": row.get("rd") or None, "name": row.get("name")}
    if model_string == "ipam.vlan":
        try:
            vid = int(row.get("vid"))
        except (TypeError, ValueError):
            return None
        site = None
        if row.get("site"):
            site = fks["site_by_key"].get(row.get("site_slug")) or fks[
                "site_by_key"
            ].get(row.get("site"))
        return {"site": site, "vid": vid}
    if model_string == "ipam.prefix":
        vrf = fks["vrf_by_name"].get(row.get("vrf")) if row.get("vrf") else None
        return {"prefix": row.get("prefix"), "vrf": vrf}
    return None


def _forward_key_sets(model_string, rows):
    identity = GLOBAL_IPAM_IDENTITY[model_string]
    lookup_sets = identity["lookup_sets"]
    nullable = identity["nullable"]
    fks = _resolve_forward_fks(model_string, rows)
    keys_by_set = {lookup_set: set() for lookup_set in lookup_sets}
    for row in rows:
        values = _normalize_forward_row(model_string, row, fks)
        if values is None:
            continue
        for lookup_set in lookup_sets:
            key = lookup_key_from_values(
                values,
                lookup_set,
                model_string=model_string,
                nullable_fields=nullable,
            )
            if key is not None:
                keys_by_set[lookup_set].add(key)
    return lookup_sets, nullable, keys_by_set


def audit_model_rows(model_string, rows, *, sample_limit=20):
    """Compare every NetBox object of ``model_string`` against the Forward
    ``rows`` and report which NetBox objects are absent from the Forward set."""
    if model_string not in GLOBAL_IPAM_IDENTITY:
        raise ValueError(f"Unsupported audit model: {model_string}")
    lookup_sets, nullable, keys_by_set = _forward_key_sets(model_string, rows)
    model = _model_class(model_string)

    netbox_count = 0
    unmatchable_count = 0
    stale = []
    for obj in tenant_scope.visible(
        tenant_scope.current(), model.objects.all()
    ).iterator():
        netbox_count += 1
        obj_keys = [
            lookup_key_from_object(
                obj,
                lookup_set,
                model_string=model_string,
                nullable_fields=nullable,
            )
            for lookup_set in lookup_sets
        ]
        non_null = [key for key in obj_keys if key is not None]
        if not non_null:
            # Indeterminate identity — never flag as stale (avoid false deletes).
            unmatchable_count += 1
            continue
        matched = any(
            key is not None and key in keys_by_set[lookup_set]
            for lookup_set, key in zip(lookup_sets, obj_keys)
        )
        if not matched:
            stale.append(obj)

    return {
        "model": model_string,
        "measured": True,
        "forward_rows": len(rows),
        "netbox_count": netbox_count,
        "unmatchable_count": unmatchable_count,
        "stale_count": len(stale),
        "stale_sample": [str(obj) for obj in stale[:sample_limit]],
        # PKs of the stale objects — drives the delete-eligible tag (read by
        # tag_delete_eligible_ipam). `unmatchable` objects are never included,
        # so a tagged object always has a determinate identity absent from Forward.
        "stale_pks": [obj.pk for obj in stale],
    }


# Why a model is not measured.
_EMPTY_FORWARD_RESULT_REASON = "empty_forward_fetch"
_FAILED_FORWARD_RESULT_REASON = "forward_fetch_failed"


class ForwardResultUnavailable(Exception):
    """The complete current Forward result of a model could not be had."""

    def __init__(self, reason, detail=""):
        super().__init__(reason)
        self.reason = reason
        self.detail = detail


def _default_fetch_rows(sync, client, logger, model_string):
    fetcher = ForwardQueryFetcher(sync, client, logger)
    context = fetcher.resolve_context()
    workloads = fetcher.fetch_workloads(
        context,
        model_strings=[model_string],
        validate_rows=False,
        include_diagnostics=False,
        complete_result=True,
    )
    # One map that did not answer leaves the others' rows partial.
    failures = [result for result in fetcher.model_results if result.failure_count]
    if failures:
        raise ForwardResultUnavailable(
            _FAILED_FORWARD_RESULT_REASON, failures[0].failure_reason
        )
    rows = []
    for workload in workloads:
        rows.extend(workload.upsert_rows or [])
    return rows


def _measured_rows(sync, client, logger, model_string, fetch_rows):
    """The rows to compare ``model_string`` against, or raise
    ``ForwardResultUnavailable``. No answer is not an empty answer."""
    rows = fetch_rows(sync, client, logger, model_string)
    if not rows and _model_class(model_string).objects.exists():
        raise ForwardResultUnavailable(_EMPTY_FORWARD_RESULT_REASON)
    return rows


def _unavailable_entry(model_string, unavailable):
    entry = {"model": model_string, "reason": unavailable.reason}
    if unavailable.detail:
        entry["detail"] = unavailable.detail
    return entry


def _not_measured_result(model_string, unavailable):
    return {
        **_unavailable_entry(model_string, unavailable),
        "measured": False,
        "forward_rows": None,
        "netbox_count": _model_class(model_string).objects.count(),
        "unmatchable_count": None,
        "stale_count": None,
        "stale_sample": [],
        "stale_pks": [],
    }


def audit_global_ipam_scope(
    sync, client, logger, *, models=None, sample_limit=20, fetch_rows=None
):
    """Audit each enabled network-global IPAM model for NetBox objects the
    complete current Forward result does not report. Read-only.

    ``fetch_rows(sync, client, logger, model_string) -> list[dict]`` is injectable
    for tests; the default fetches via ``ForwardQueryFetcher``.
    """
    with tenant_scope.active(sync):
        enabled = set(sync.get_model_strings())
        requested = models or GLOBAL_IPAM_AUDIT_MODELS
        selected = [model for model in requested if model in enabled]
        fetch_rows = fetch_rows or _default_fetch_rows

        results = []
        for model_string in selected:
            try:
                rows = _measured_rows(sync, client, logger, model_string, fetch_rows)
            except ForwardResultUnavailable as unavailable:
                results.append(_not_measured_result(model_string, unavailable))
                continue
            results.append(
                audit_model_rows(model_string, rows, sample_limit=sample_limit)
            )
        return {
            "models_audited": selected,
            "results": results,
            # Counts measured models only; `not_measured` says what it leaves out.
            "total_stale": sum(
                result["stale_count"] for result in results if result["measured"]
            ),
            "not_measured": [
                result["model"] for result in results if not result["measured"]
            ],
        }


# A self-healing NetBox tag marking network-global IPAM (prefixes/VLANs/VRFs)
# whose identity is absent from the sync's complete Forward result. This NEVER
# deletes; it stamps review candidates so an operator can filter by the tag in
# NetBox (e.g. /ipam/prefixes/?tag=forward-delete-eligible) and bulk-delete what
# they confirm. The tag set is reconciled to exactly the stale set on every run:
# an object that reappears in a later result is untagged automatically.
# NetBox does not refuse every delete of an object in use: PROTECT covers a VRF
# with prefixes, IP ranges or addresses and a VLAN with prefixes, but deleting a
# VLAN clears it from interfaces and nothing protects a prefix. The tag is a
# review aid, not an authorization to delete.
DELETE_ELIGIBLE_TAG_SLUG = "forward-delete-eligible"
DELETE_ELIGIBLE_TAG_NAME = "Forward: delete-eligible"
DELETE_ELIGIBLE_TAG_COLOR = "f44336"  # red — matches the "removable" signal
DELETE_ELIGIBLE_TAG_DESCRIPTION = (
    "Global IPAM no in-scope device reports to Forward. Tags from 3.0.19 or "
    "earlier may be wrong: run Tag delete-eligible IPAM again. Review before "
    "deleting."
)


def _apply_maintained_ipam_tag(model, want_pks, *, slug, name, color, description):
    """Make ``model``'s tag set exactly ``want_pks`` for the delete-eligible tag.

    Adds the tag to objects in ``want_pks`` that lack it and removes it from
    objects that carry it but are no longer stale. Idempotent. Returns
    ``{added, removed, total}``.
    """
    from extras.models import Tag

    tag, _ = Tag.objects.get_or_create(
        slug=slug,
        defaults={"name": name, "color": color, "description": description},
    )
    want_ids = set(want_pks)
    # Only the running sync's tenant is tagged or untagged.
    in_tenant = tenant_scope.visible(tenant_scope.current(), model.objects.all())
    currently_tagged_ids = set(
        in_tenant.filter(tags__slug=slug).values_list("pk", flat=True)
    )
    added = 0
    removed = 0
    for obj in in_tenant.filter(pk__in=want_ids - currently_tagged_ids):
        obj.tags.add(tag)
        added += 1
    for obj in in_tenant.filter(pk__in=currently_tagged_ids - want_ids):
        obj.tags.remove(tag)
        removed += 1
    return {"added": added, "removed": removed, "total": len(want_ids)}


# What anyone about to delete a stale object has to know, wherever it is said.
OUT_OF_SCOPE_CAUTION = (
    "Stale means no device in this sync's scope reports the object, so an "
    "object found only on devices the device-tag filters leave out is stale too."
)
DELETE_CAUTION = (
    "Check each object before you delete it: NetBox does not refuse every delete "
    "of an object in use. Deleting a VLAN removes it from the interfaces that use "
    "it, a VRF that NetBox lets you delete is cleared from interfaces too, and "
    "nothing stops the delete of a prefix."
)


def delete_eligible_remediation(payload):
    """What the operator should do after a tag run; empty when nothing is left."""
    parts = []
    if payload["total_eligible"]:
        parts.append(
            f"{payload['total_eligible']} NetBox global IPAM object(s) are "
            f"tagged `{payload['tag_slug']}`. Review them in NetBox (filter "
            f"e.g. /ipam/prefixes/?tag={payload['tag_slug']}) and delete "
            "confirmed-stale objects manually; nothing is deleted "
            f"automatically. {OUT_OF_SCOPE_CAUTION} {DELETE_CAUTION}"
        )
    if payload["skipped"]:
        models = ", ".join(entry["model"] for entry in payload["skipped"])
        parts.append(
            f"{models} not measured, so tags there were left unchanged and may "
            "be out of date. Do not delete anything in those models because of "
            "the tag. See `reason` under `skipped`, fix the cause and run the "
            "tag action again."
        )
    return " ".join(parts)


def _refresh_delete_eligible_description():
    """A tag made by an earlier release keeps its old text unless it is rewritten."""
    from extras.models import Tag

    tag = Tag.objects.filter(slug=DELETE_ELIGIBLE_TAG_SLUG).first()
    if tag and tag.description != DELETE_ELIGIBLE_TAG_DESCRIPTION:
        tag.description = DELETE_ELIGIBLE_TAG_DESCRIPTION
        tag.save()


def rewrite_delete_eligible_description_after_upgrade(using):
    """The same rewrite for `migrate`, which must not fail because of it.

    It is one UPDATE that selects nothing and touches only `slug` and
    `description`, so a tag table behind this code does not stop it. It does
    nothing when that table is missing, and records no change log entry.
    """
    from extras.models import Tag

    if Tag._meta.db_table not in connections[using].introspection.table_names():
        return
    Tag.objects.using(using).filter(slug=DELETE_ELIGIBLE_TAG_SLUG).exclude(
        description=DELETE_ELIGIBLE_TAG_DESCRIPTION
    ).update(description=DELETE_ELIGIBLE_TAG_DESCRIPTION)


def tag_delete_eligible_ipam(
    sync, client, logger, *, models=None, sample_limit=20, fetch_rows=None
):
    """Maintain the ``forward-delete-eligible`` tag across network-global IPAM.

    For each enabled, selected model the complete current Forward result is compared
    against NetBox (reusing the read-only audit identity matching) and the tag is
    reconciled to exactly the stale set. Never deletes.

    A model that is not measured (a map failed or was refused, or no rows came
    back while NetBox holds objects) keeps its tags exactly as they are and is
    reported under ``skipped``.
    """
    with tenant_scope.active(sync):
        enabled = set(sync.get_model_strings())
        requested = models or GLOBAL_IPAM_AUDIT_MODELS
        selected = [model for model in requested if model in enabled]
        fetch_rows = fetch_rows or _default_fetch_rows

        results = []
        skipped = []
        # Outside the transaction below, so a run that fails does not undo it.
        _refresh_delete_eligible_description()
        with transaction.atomic():
            for model_string in selected:
                try:
                    rows = _measured_rows(
                        sync, client, logger, model_string, fetch_rows
                    )
                except ForwardResultUnavailable as unavailable:
                    skipped.append(_unavailable_entry(model_string, unavailable))
                    continue
                audit = audit_model_rows(model_string, rows, sample_limit=sample_limit)
                tag_result = _apply_maintained_ipam_tag(
                    _model_class(model_string),
                    audit["stale_pks"],
                    slug=DELETE_ELIGIBLE_TAG_SLUG,
                    name=DELETE_ELIGIBLE_TAG_NAME,
                    color=DELETE_ELIGIBLE_TAG_COLOR,
                    description=DELETE_ELIGIBLE_TAG_DESCRIPTION,
                )
                results.append(
                    {
                        "model": model_string,
                        "forward_rows": audit["forward_rows"],
                        "netbox_count": audit["netbox_count"],
                        "tagged": tag_result["added"],
                        "untagged": tag_result["removed"],
                        "total_eligible": tag_result["total"],
                        "stale_sample": audit["stale_sample"],
                    }
                )
        return {
            "tag_slug": DELETE_ELIGIBLE_TAG_SLUG,
            "models_tagged": [result["model"] for result in results],
            "skipped": skipped,
            "results": results,
            "total_eligible": sum(result["total_eligible"] for result in results),
        }


def site_move_audit():
    """The audit helpers the site-move leftovers module is handed.

    That module takes them as an argument instead of importing this one, so it stays
    out of this module's import cycle. Each name is read here, at call time.
    """
    return SimpleNamespace(
        measured_rows=_measured_rows,
        audit_model_rows=audit_model_rows,
        unavailable=ForwardResultUnavailable,
        default_fetch_rows=_default_fetch_rows,
    )
