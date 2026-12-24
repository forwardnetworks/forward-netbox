# netbox-routing policy objects: prefix lists, community lists, route maps.
#
# Forward has no structured routing-policy model - nothing on `Device`,
# `BgpNeighbor` or the RIB path carries prefix lists, community lists or route
# maps - so the three bundled maps parse `device.files.config` and emit one row
# per entry. This module turns those rows into netbox-routing objects.
#
# Two facts about the destination shape everything here:
#
# - **netbox-routing names policy objects globally** (`PrefixList.name`,
#   `CommunityList.name` and `RouteMap.name` are each unique, case-insensitively)
#   and gives them no device. A prefix list is device-local configuration, and
#   on a real fleet a third of the names are defined differently on different
#   devices - mostly disjointly. So the three maps build a CATALOGUE in NQE:
#   per configured name, every device's definition is grouped by content, the
#   definition shared by the most devices owns the bare name, and each other
#   definition is stored as `<name>@<lowest device holding it>`. Rows arrive
#   here already carrying the stored `name`, the configured `list_name` /
#   `map_name`, the representative `device` and `device_count`. Shared policy
#   appears once under its real name and nothing is dropped. The route-map M2M
#   links (`match_prefix_list`, `match_community_list`) are written through
#   the engine's `m2m_values` primitive, resolved to the variant the entry's
#   device holds (see "catalogue links" below); the JSON `match`/`set` blobs
#   carry the referenced names verbatim regardless.
# - **Entries are validated by the plugin's own `clean()`**, which the merge
#   runs. `PrefixListEntry.clean()` in 0.4.3 rejects the normal `ge X le Y`
#   pair (it raises when `ge < le`) and any bound not longer than the prefix.
#   Rather than let the merge reject those rows on every run, the adapter
#   predicts the rejection, stores the entry without bounds and records the
#   verbatim modifiers in `description` plus one rolled-up warning.
import re
from ipaddress import ip_network

from ..exceptions import ForwardQueryError
from ..ports.routing_writer import preview_leaf_outcome
from ..ports.row_store import forget_lookup_object
from ..ports.tenancy import tenant_scope
from .sync_reporting import BGP_PEER_POLICY_UNRESOLVED_REASON
from .sync_reporting import EXPANDED_COMMUNITY_LIST_REASON
from .sync_reporting import NON_NUMERIC_COMMUNITY_REASON
from .sync_reporting import POLICY_NAME_TOO_LONG_REASON
from .sync_reporting import ROUTE_MAP_LINK_FALLBACK_REASON
from .sync_reporting import ROUTE_MAP_LINK_UNRESOLVED_REASON
from .sync_reporting import SEQUENCE_OUT_OF_RANGE_REASON
from .sync_reporting import UNREPRESENTABLE_PREFIX_BOUNDS_REASON
from .writer_constants import COMMUNITY_LIST_MODEL
from .writer_constants import PREFIX_LIST_MODEL
from .writer_constants import ROUTE_MAP_MODEL

ROUTING_POLICY_MODELS = (PREFIX_LIST_MODEL, COMMUNITY_LIST_MODEL, ROUTE_MAP_MODEL)

# `Community.community` in netbox-routing 0.4.3 admits only numeric forms
# (`65000:100`, `1.2.3.4:100`, `65000:1:2`); well-known names and regexes are
# not communities there.
_COMMUNITY_VALUE = re.compile(r"^[\d.]+(?::[\d.]+(?::[\d.]+)?)?$")

ROUTING_POLICY_ROLLUP_REASONS = frozenset(
    {
        UNREPRESENTABLE_PREFIX_BOUNDS_REASON,
        EXPANDED_COMMUNITY_LIST_REASON,
        NON_NUMERIC_COMMUNITY_REASON,
        POLICY_NAME_TOO_LONG_REASON,
        SEQUENCE_OUT_OF_RANGE_REASON,
        ROUTE_MAP_LINK_FALLBACK_REASON,
        ROUTE_MAP_LINK_UNRESOLVED_REASON,
        BGP_PEER_POLICY_UNRESOLVED_REASON,
    }
)

_NAME_MAX_LENGTH = 100
_DESCRIPTION_MAX_LENGTH = 200
# netbox-routing stores sequences in a PositiveSmallIntegerField; NX-OS's
# customary `deny 65535` tail cannot be stored and is skipped with a reason.
_SEQUENCE_MAX = 32767


def _sequence_or_skip(runner, row, model_string, label):
    sequence = _int_or_none(row.get("sequence"))
    if sequence is None:
        return None
    if sequence > _SEQUENCE_MAX:
        runner._record_aggregated_skip_warning(
            model_string=model_string,
            reason=SEQUENCE_OUT_OF_RANGE_REASON,
            warning_message=(
                f"Skipping `{label}` seq {sequence}: netbox-routing stores sequences "
                f"up to {_SEQUENCE_MAX}."
            ),
            sample=f"{label} seq {sequence}",
        )
        return False
    return sequence


def normalized_prefix(value):
    """The prefix as `CustomPrefix` will store it, so lookups match.

    `CustomPrefix.prefix` is unique on the network value, and IPv6 text from
    a device config (`2A04:9140::/36`) differs from the stored form
    (`2a04:9140::/36`) - an exact lookup missed and the create then failed
    on the unique constraint. Host bits are cleared for the same reason.
    """
    try:
        return str(ip_network(str(value).strip(), strict=False))
    except ValueError:
        return str(value or "").strip()


def policy_object_name(row):
    """The stored name, decided by the query's catalogue grouping."""
    return str(row.get("name") or "").strip()


def policy_description(row, configured_name):
    """What the catalogue knows about this object, for its description."""
    count = _int_or_none(row.get("device_count")) or 1
    device = str(row.get("device") or "").strip()
    if "@" in policy_object_name(row):
        head = f"{configured_name}: variant"
    else:
        head = f"{configured_name}"
    return _description(
        f"{head} defined identically on {count} device(s), e.g. {device} (Forward)"
    )


def _policy_name_or_skip(runner, row, model_string, policy_name):
    name = policy_object_name(row)
    if not name:
        raise ForwardQueryError(
            "Policy row did not include its catalogue `name`.",
            model_string=model_string,
            context={"device": row.get("device"), "configured_name": policy_name},
            data=row,
        )
    if len(name) > _NAME_MAX_LENGTH:
        runner._record_aggregated_skip_warning(
            model_string=model_string,
            reason=POLICY_NAME_TOO_LONG_REASON,
            warning_message=(
                f"Skipping {model_string} row because `{name}` exceeds "
                f"{_NAME_MAX_LENGTH} characters."
            ),
            sample=name,
        )
        return None
    return name


def _description(text):
    return str(text or "")[:_DESCRIPTION_MAX_LENGTH]


def _int_or_none(value):
    if value in (None, ""):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _policy_parent_coalesce(runner, model, name):
    """The lookup that finds this parent even when its stored spelling differs.

    netbox-routing's name uniqueness is case-insensitive and the catalogue's
    chosen spelling can change between runs (the lexically smallest spelling
    the fleet uses). An exact lookup then misses, the create collides with the
    differently-cased row, and the row fails on every run. So a miss is
    retried case-insensitively and a unique hit is renamed in place through
    its pk; an ambiguous hit falls through to the exact lookup and its clear
    validation error.
    """
    if runner._get_unique_or_raise(model, {"name": name}) is not None:
        return [("name",)], {}
    candidates = list(model.objects.filter(name__iexact=name)[:2])
    if len(candidates) == 1:
        return [("id",)], {"id": candidates[0].pk}
    return [("name",)], {}


def _ensure_policy_parent(runner, model_string, model, name, values):
    coalesce_sets, extra = _policy_parent_coalesce(runner, model, name)
    obj, _ = runner._upsert_values_from_defaults(
        model_string,
        model,
        values={**values, **extra},
        coalesce_sets=coalesce_sets,
    )
    return obj


# --- catalogue links ---------------------------------------------------------
#
# A route map's `match ip address prefix-list X` names the X on that device,
# which the catalogue stored either as `X` (the definition most devices share)
# or as `X@<device>`. The list maps carry, on every row of a non-owner
# variant, the devices holding that variant, and every row says whether its
# name has variants at all; the route-map map carries each entry's
# representative device. Resolution is then a dictionary walk with no
# per-entry query, and every fallback is counted.

LINK_PARENT_MODELS = {
    "prefixlist": ("netbox_routing.prefixlist", "PrefixList"),
    "communitylist": ("netbox_routing.communitylist", "CommunityList"),
    "routemap": ("netbox_routing.routemap", "RouteMap"),
}
_LINK_KIND_BY_ENTRY_MODEL = {
    PREFIX_LIST_MODEL: "prefixlist",
    COMMUNITY_LIST_MODEL: "communitylist",
    ROUTE_MAP_MODEL: "routemap",
}


def new_link_index():
    return {
        kind: {"seen": set(), "holders": {}, "objects": {}, "missing": set()}
        for kind in LINK_PARENT_MODELS
    }


def _link_index(runner):
    """The run's link index.

    A sync builds one runner per plan item, and the list rows are applied by
    earlier items than the route-map rows, so the index has to outlive the
    runner: the executor owns it and hands it to each runner it builds
    (`plan_item_apply`). A runner without one - a test, a preview - gets a
    private index, which is the "list rows not fetched" case by construction.
    """
    index = getattr(runner, "_routing_policy_link_index", None)
    if index is None:
        index = new_link_index()
        setattr(runner, "_routing_policy_link_index", index)
    return index


def record_policy_variant_holders(runner, model_string, row):
    """What this list row says about its name's variants, for link resolution."""
    kind = _LINK_KIND_BY_ENTRY_MODEL.get(model_string)
    configured = str(row.get("list_name") or row.get("map_name") or "").strip().lower()
    if kind is None or not configured:
        return
    index = _link_index(runner)[kind]
    index["seen"].add(configured)
    holders = row.get("holder_devices") or ()
    if "@" in policy_object_name(row) and holders:
        by_device = index["holders"].setdefault(configured, {})
        object_name = policy_object_name(row)
        for device in holders:
            device = str(device or "").strip()
            if device:
                by_device[device] = object_name


def _link_object(runner, kind, name):
    """The stored list named `name`, case-insensitively, or None (cached)."""
    key = str(name or "").strip().lower()
    if not key:
        return None
    index = _link_index(runner)[kind]
    if key in index["objects"]:
        return index["objects"][key]
    if key in index["missing"]:
        return None
    model_string, model_name = LINK_PARENT_MODELS[kind]
    Model = runner._optional_model("netbox_routing", model_name, model_string)
    obj = None
    if Model is not None and hasattr(Model, "objects"):
        obj = Model.objects.filter(name__iexact=key).first()
    if obj is None:
        index["missing"].add(key)
    else:
        index["objects"][key] = obj
    return obj


def prime_policy_link_objects(runner, kind, names):
    """Fetch every candidate list object for `names` in one pass per chunk."""
    from django.db.models.functions import Lower

    from ..ports.row_store import chunks as _chunks
    from .writer_shared_constants import DEPENDENCY_LOOKUP_PAIR_CHUNK_SIZE

    index = _link_index(runner)[kind]
    wanted = set()
    for name in names:
        key = str(name or "").strip().lower()
        if not key:
            continue
        wanted.add(key)
        wanted.update(
            object_name.lower()
            for object_name in index["holders"].get(key, {}).values()
        )
    wanted -= set(index["objects"]) | index["missing"]
    if not wanted:
        return 0
    model_string, model_name = LINK_PARENT_MODELS[kind]
    Model = runner._optional_model("netbox_routing", model_name, model_string)
    if Model is None or not hasattr(Model, "objects"):
        return 0
    found = set()
    for chunk in _chunks(sorted(wanted), DEPENDENCY_LOOKUP_PAIR_CHUNK_SIZE):
        for obj in Model.objects.annotate(_lname=Lower("name")).filter(
            _lname__in=chunk
        ):
            index["objects"][obj.name.lower()] = obj
            found.add(obj.name.lower())
    index["missing"].update(wanted - found)
    return len(wanted)


def _linked_variant_of(existing, field, key):
    """The object already linked on `existing` that spells `key`, if any."""
    if existing is None or not hasattr(existing, field):
        return None
    for obj in getattr(existing, field).all():
        if str(obj.name or "").split("@", 1)[0].strip().lower() == key:
            return obj
    return None


def resolve_policy_link(runner, kind, name, device, *, existing=None, field=None):
    """The list object `name` means on `device`, and how sure that is.

    Returns ``(obj, outcome)`` with outcome ``exact`` (the variant this device
    holds; the shared definition when the name has no variants or this
    device holds the shared one; or the link the entry already carries for
    this name when the list's rows were not fetched in this run - a preview
    and a diff run see no index, and must not read a converged link as
    drift), ``fallback`` (the shared definition, chosen because the list's
    rows were not fetched in this run and the entry carried no link yet), or
    ``unresolved`` (no stored list under any spelling).
    """
    key = str(name or "").strip().lower()
    index = _link_index(runner)[kind]
    device = str(device or "").strip()
    variant = index["holders"].get(key, {}).get(device)
    if variant is not None:
        obj = _link_object(runner, kind, variant)
        if obj is not None:
            return obj, "exact"
    if key in index["seen"]:
        obj = _link_object(runner, kind, name)
        return (obj, "exact") if obj is not None else (None, "unresolved")
    retained = _linked_variant_of(existing, field, key)
    if retained is not None:
        return retained, "exact"
    obj = _link_object(runner, kind, name)
    if obj is None:
        return None, "unresolved"
    return obj, "fallback"


def route_map_link_names(parsed):
    """The list names a parsed route-map entry matches, by link kind."""
    match = (parsed or {}).get("match") or {}
    prefix_lists = []
    community_lists = []
    for key, values in match.items():
        if not isinstance(values, list):
            continue
        if key.endswith("_prefix_list"):
            prefix_lists.extend(str(value) for value in values)
        elif key == "community":
            community_lists.extend(str(value) for value in values)
    return {
        "match_prefix_list": list(dict.fromkeys(prefix_lists)),
        "match_community_list": list(dict.fromkeys(community_lists)),
    }


_LINK_FIELD_KINDS = {
    "match_prefix_list": "prefixlist",
    "match_community_list": "communitylist",
}


def resolve_route_map_links(runner, parsed, row, *, existing=None):
    """`m2m_values` for a route-map entry, with every fallback recorded once."""
    warn = getattr(runner, "_record_aggregated_skip_warning", None)
    entry_label = f"{policy_object_name(row)}:{row.get('sequence')}"
    links = {}
    for field, names in route_map_link_names(parsed).items():
        kind = _LINK_FIELD_KINDS[field]
        pks = []
        for name in names:
            obj, outcome = resolve_policy_link(
                runner,
                kind,
                name,
                row.get("device"),
                existing=existing,
                field=field,
            )
            if obj is not None:
                pks.append(obj.pk)
            if outcome == "exact" or warn is None:
                continue
            reason = (
                ROUTE_MAP_LINK_FALLBACK_REASON
                if outcome == "fallback"
                else ROUTE_MAP_LINK_UNRESOLVED_REASON
            )
            warn(
                model_string=ROUTE_MAP_MODEL,
                reason=reason,
                warning_message=(
                    f"Route-map entry `{entry_label}` matches list `{name}`: "
                    + (
                        "linked to its shared definition; the variant this "
                        "device holds was not fetched in this run."
                        if outcome == "fallback"
                        else "no imported list by that name."
                    )
                ),
                sample=f"{entry_label} {name}",
            )
        links[field] = pks
    return links


# --- prefix lists -----------------------------------------------------------


def prefix_length_bounds(prefix, *, ge=None, le=None, eq=None):
    """What `PrefixListEntry.clean()` will accept for this prefix.

    Returns `(ge, le, representable)`. `eq N` is `ge N le N`, which the
    plugin accepts (its check is strictly `ge < le`). A pair with `ge < le`
    - the normal IOS form - or a bound not longer than the prefix is rejected
    by the plugin, so `representable` is False and the caller stores neither.
    """
    ge = _int_or_none(ge)
    le = _int_or_none(le)
    eq = _int_or_none(eq)
    if eq is not None:
        ge, le = eq, eq
    if ge is None and le is None:
        return None, None, True
    try:
        network = ip_network(str(prefix), strict=False)
    except ValueError:
        return None, None, False
    boundary = 32 if network.version == 4 else 128
    for bound in (ge, le):
        if bound is not None and (bound > boundary or network.prefixlen >= bound):
            return None, None, False
    if ge is not None and le is not None and ge < le:
        return None, None, False
    return ge, le, True


def prefix_list_modifiers_text(*, ge=None, le=None, eq=None):
    parts = []
    if _int_or_none(ge) is not None:
        parts.append(f"ge {int(ge)}")
    if _int_or_none(le) is not None:
        parts.append(f"le {int(le)}")
    if _int_or_none(eq) is not None:
        parts.append(f"eq {int(eq)}")
    return " ".join(parts)


def ensure_custom_prefix(runner, prefix):
    CustomPrefix = runner._optional_model(
        "netbox_routing", "CustomPrefix", PREFIX_LIST_MODEL
    )
    values = runner._model_field_values(CustomPrefix, {"prefix": str(prefix)})
    obj, _ = runner._upsert_values_from_defaults(
        "netbox_routing.customprefix",
        CustomPrefix,
        values=values,
        coalesce_sets=[("prefix",)],
    )
    return obj


def ensure_prefix_list(runner, row):
    PrefixList = runner._optional_model(
        "netbox_routing", "PrefixList", PREFIX_LIST_MODEL
    )
    name = _policy_name_or_skip(runner, row, PREFIX_LIST_MODEL, row.get("list_name"))
    if name is None:
        return None
    family = 6 if str(row.get("family") or "4") == "6" else 4
    values = runner._model_field_values(
        PrefixList,
        {
            "name": name,
            "family": family,
            "description": policy_description(row, row.get("list_name")),
        },
    )
    return _ensure_policy_parent(
        runner, "netbox_routing.prefixlist", PrefixList, name, values
    )


def ensure_prefix_list_entry(runner, row, *, preview=False):
    record_policy_variant_holders(runner, PREFIX_LIST_MODEL, row)
    PrefixListEntry = runner._optional_model(
        "netbox_routing", "PrefixListEntry", PREFIX_LIST_MODEL
    )
    sequence = _sequence_or_skip(
        runner, row, PREFIX_LIST_MODEL, policy_object_name(row)
    )
    prefix = normalized_prefix(row.get("prefix"))
    if sequence is None or not prefix or not row.get("list_name"):
        raise ForwardQueryError(
            "Prefix-list row did not include `list_name`, `sequence` and `prefix`.",
            model_string=PREFIX_LIST_MODEL,
            context={"device": row.get("device"), "list_name": row.get("list_name")},
            data=row,
        )
    if sequence is False:
        return False
    prefix_list = ensure_prefix_list(runner, row)
    if prefix_list is None:
        return False
    custom_prefix = ensure_custom_prefix(runner, prefix)
    ge, le, representable = prefix_length_bounds(
        prefix, ge=row.get("ge"), le=row.get("le"), eq=row.get("eq")
    )
    modifiers = prefix_list_modifiers_text(
        ge=row.get("ge"), le=row.get("le"), eq=row.get("eq")
    )
    description = ""
    if not representable:
        description = _description(f"{prefix} {modifiers}".strip())
        runner._record_aggregated_skip_warning(
            model_string=PREFIX_LIST_MODEL,
            reason=UNREPRESENTABLE_PREFIX_BOUNDS_REASON,
            warning_message=(
                f"Stored `{prefix_list.name}` seq {sequence} without bounds: "
                f"`{prefix} {modifiers}` is rejected by netbox-routing validation."
            ),
            sample=f"{prefix_list.name} seq {sequence}",
        )
    values = runner._model_field_values(
        PrefixListEntry,
        {
            "prefix_list": prefix_list,
            "sequence": sequence,
            "action": str(row.get("action") or "permit").lower(),
            "assigned_prefix_type": runner._content_type_for(custom_prefix.__class__),
            "assigned_prefix_id": custom_prefix.pk,
            "ge": ge,
            "le": le,
            "description": description,
        },
    )
    entry, _ = runner._upsert_values_from_defaults(
        PREFIX_LIST_MODEL,
        PrefixListEntry,
        values=values,
        coalesce_sets=[("prefix_list", "sequence")],
    )
    return entry


def apply_netbox_routing_prefixlistentry(runner, row, *, preview=False):
    entry = ensure_prefix_list_entry(runner, row, preview=preview)
    if preview:
        if entry is False:
            return False
        return preview_leaf_outcome(runner, entry)
    return entry


def _delete_parent_if_empty(runner, parent, related_name):
    if parent is None or getattr(parent, "pk", None) is None:
        return
    if getattr(parent, related_name).exists():
        return
    if tenant_scope.get().delete_refusal(runner.sync, parent):
        return
    from django.db.models.deletion import ProtectedError

    try:
        forget_lookup_object(runner, parent)
        parent.delete()
    except ProtectedError:
        # An operator linked the list to a peer policy by hand; the empty
        # list stays, which is the same answer the BGP scope tree gives.
        return


def _resolve_policy_parent(runner, model, row, policy_name):
    """The parent a delete acts on, found the way the write path finds it.

    The write path retries a miss case-insensitively (`_policy_parent_coalesce`)
    because the catalogue's chosen spelling can change between runs; this
    lookup was exact-only, so a parent stored under the older spelling was
    never found and its entries' deletes silently did nothing, every run.
    """
    # `_get_unique_or_raise` raises only on ambiguity; a miss is None.
    name = policy_object_name(row)
    if not name:
        return None
    parent = runner._get_unique_or_raise(model, {"name": name})
    if parent is not None:
        return parent
    candidates = list(model.objects.filter(name__iexact=name)[:2])
    return candidates[0] if len(candidates) == 1 else None


def delete_netbox_routing_prefixlistentry(runner, row):
    PrefixList = runner._optional_model(
        "netbox_routing", "PrefixList", PREFIX_LIST_MODEL
    )
    PrefixListEntry = runner._optional_model(
        "netbox_routing", "PrefixListEntry", PREFIX_LIST_MODEL
    )
    prefix_list = _resolve_policy_parent(runner, PrefixList, row, row.get("list_name"))
    if prefix_list is None:
        return False
    sequence = _int_or_none(row.get("sequence"))
    if sequence is None:
        return False
    deleted = runner._delete_by_coalesce(
        PrefixListEntry, [{"prefix_list": prefix_list, "sequence": sequence}]
    )
    _delete_parent_if_empty(runner, prefix_list, "prefix_list_entries")
    return deleted


# --- community lists --------------------------------------------------------


def community_value(value):
    """The numeric community netbox-routing will store, or None."""
    text = str(value or "").strip().strip('"')
    if not text or not _COMMUNITY_VALUE.match(text):
        return None
    return text


def ensure_community(runner, value):
    Community = runner._optional_model(
        "netbox_routing", "Community", COMMUNITY_LIST_MODEL
    )
    values = runner._model_field_values(Community, {"community": value})
    community, _ = runner._upsert_values_from_defaults(
        "netbox_routing.community",
        Community,
        values=values,
        coalesce_sets=[("community",)],
    )
    return community


def ensure_community_list(runner, row):
    CommunityList = runner._optional_model(
        "netbox_routing", "CommunityList", COMMUNITY_LIST_MODEL
    )
    name = _policy_name_or_skip(runner, row, COMMUNITY_LIST_MODEL, row.get("list_name"))
    if name is None:
        return None
    values = runner._model_field_values(
        CommunityList,
        {
            "name": name,
            "description": policy_description(row, row.get("list_name")),
        },
    )
    return _ensure_policy_parent(
        runner, "netbox_routing.communitylist", CommunityList, name, values
    )


def ensure_community_list_entry(runner, row, *, preview=False):
    record_policy_variant_holders(runner, COMMUNITY_LIST_MODEL, row)
    CommunityListEntry = runner._optional_model(
        "netbox_routing", "CommunityListEntry", COMMUNITY_LIST_MODEL
    )
    if not row.get("list_name"):
        raise ForwardQueryError(
            "Community-list row did not include `list_name`.",
            model_string=COMMUNITY_LIST_MODEL,
            context={"device": row.get("device")},
            data=row,
        )
    label = policy_object_name(row)
    if str(row.get("form") or "").lower() == "expanded":
        runner._record_aggregated_skip_warning(
            model_string=COMMUNITY_LIST_MODEL,
            reason=EXPANDED_COMMUNITY_LIST_REASON,
            warning_message=f"Skipping expanded community list `{label}`.",
            sample=label,
        )
        return False
    value = community_value(row.get("community"))
    if value is None:
        runner._record_aggregated_skip_warning(
            model_string=COMMUNITY_LIST_MODEL,
            reason=NON_NUMERIC_COMMUNITY_REASON,
            warning_message=(
                f"Skipping `{label}` entry `{row.get('community')}`: not a numeric community."
            ),
            sample=f"{label} {row.get('community')}",
        )
        return False
    community_list = ensure_community_list(runner, row)
    if community_list is None:
        return False
    community = ensure_community(runner, value)
    values = runner._model_field_values(
        CommunityListEntry,
        {
            "community_list": community_list,
            "community": community,
            "action": str(row.get("action") or "permit").lower(),
        },
    )
    entry, _ = runner._upsert_values_from_defaults(
        COMMUNITY_LIST_MODEL,
        CommunityListEntry,
        values=values,
        coalesce_sets=[("community_list", "community")],
    )
    return entry


def apply_netbox_routing_communitylistentry(runner, row, *, preview=False):
    entry = ensure_community_list_entry(runner, row, preview=preview)
    if preview:
        if entry is False:
            return False
        return preview_leaf_outcome(runner, entry)
    return entry


def delete_netbox_routing_communitylistentry(runner, row):
    CommunityList = runner._optional_model(
        "netbox_routing", "CommunityList", COMMUNITY_LIST_MODEL
    )
    CommunityListEntry = runner._optional_model(
        "netbox_routing", "CommunityListEntry", COMMUNITY_LIST_MODEL
    )
    Community = runner._optional_model(
        "netbox_routing", "Community", COMMUNITY_LIST_MODEL
    )
    community_list = _resolve_policy_parent(
        runner, CommunityList, row, row.get("list_name")
    )
    if community_list is None:
        return False
    value = community_value(row.get("community"))
    if value is None:
        return False
    community = runner._get_unique_or_raise(Community, {"community": value})
    if community is None:
        return False
    deleted = runner._delete_by_coalesce(
        CommunityListEntry,
        [{"community_list": community_list, "community": community}],
    )
    _delete_parent_if_empty(runner, community_list, "communitylistentries")
    return deleted


# --- route maps -------------------------------------------------------------

# Sub-verbs that extend the clause key rather than name a value:
# `set as-path prepend 65000` keys on `as_path_prepend`, but `match as-path
# LOCAL_ONLY` keys on `as_path` with the list name as its value.
_SUB_VERBS = {
    "ip": {"address", "next-hop", "route-source", "precedence"},
    "ipv6": {"address", "next-hop", "route-source"},
    "as-path": {"prepend", "tag"},
    "extcommunity": {"rt", "soo", "vpn-distinguisher"},
}
_LIST_KINDS = frozenset({"prefix-list", "access-list"})
# Trailing flags that qualify a clause rather than name a value.
_TRAILING_FLAGS = frozenset({"exact-match", "additive", "delete"})


def _clause_key(tokens):
    """`match ip address prefix-list X` -> ("ip_address_prefix_list", ["X"], [])."""
    head = tokens[0].lower()
    rest = list(tokens[1:])
    key = [head]
    if rest and rest[0].lower() in _SUB_VERBS.get(head, ()):
        key.append(rest.pop(0).lower())
        if head in ("ip", "ipv6") and rest and rest[0].lower() in _LIST_KINDS:
            key.append(rest.pop(0).lower())
    flags = [token.lower() for token in rest if token.lower() in _TRAILING_FLAGS]
    values = [token for token in rest if token.lower() not in _TRAILING_FLAGS]
    return "_".join(part.replace("-", "_") for part in key), values, flags


def parse_route_map_clauses(clauses):
    """The stanza's child lines as the entry's fields.

    `match` and `set` become JSON mappings keyed by the clause head with the
    remaining tokens as a list (values that are lists of names, like
    `match ip address prefix-list A B`, stay lists; a qualifier such as
    `exact-match` or `additive` becomes `<key>_<flag>: true`). `continue N`
    is `flow_control`; `description` is the description. Anything else is
    kept verbatim under `other` so nothing is silently dropped.
    """
    match = {}
    set_ = {}
    other = []
    flow_control = None
    description = ""
    for raw in clauses or ():
        text = str(raw or "").strip()
        if not text:
            continue
        tokens = text.split()
        verb = tokens[0].lower()
        if verb == "match" and len(tokens) > 1:
            key, values, flags = _clause_key(tokens[1:])
            match.setdefault(key, []).extend(values)
            for flag in flags:
                match[f"{key}_{flag.replace('-', '_')}"] = True
        elif verb == "set" and len(tokens) > 1:
            key, values, flags = _clause_key(tokens[1:])
            set_.setdefault(key, []).extend(values)
            for flag in flags:
                set_[f"{key}_{flag.replace('-', '_')}"] = True
        elif verb == "continue":
            flow_control = _int_or_none(tokens[1]) if len(tokens) > 1 else None
            if flow_control is None:
                other.append(text)
        elif verb == "description":
            description = " ".join(tokens[1:])
        else:
            other.append(text)
    if other:
        match["other"] = other
    return {
        "match": match or None,
        "set": set_ or None,
        "flow_control": flow_control,
        "description": _description(description),
    }


def ensure_route_map(runner, row):
    RouteMap = runner._optional_model("netbox_routing", "RouteMap", ROUTE_MAP_MODEL)
    name = _policy_name_or_skip(runner, row, ROUTE_MAP_MODEL, row.get("map_name"))
    if name is None:
        return None
    values = runner._model_field_values(
        RouteMap,
        {
            "name": name,
            "description": policy_description(row, row.get("map_name")),
        },
    )
    record_policy_variant_holders(runner, ROUTE_MAP_MODEL, row)
    return _ensure_policy_parent(
        runner, "netbox_routing.routemap", RouteMap, name, values
    )


def ensure_route_map_entry(runner, row, *, preview=False):
    RouteMapEntry = runner._optional_model(
        "netbox_routing", "RouteMapEntry", ROUTE_MAP_MODEL
    )
    sequence = _sequence_or_skip(runner, row, ROUTE_MAP_MODEL, policy_object_name(row))
    if sequence is None or not row.get("map_name"):
        raise ForwardQueryError(
            "Route-map row did not include `map_name` and `sequence`.",
            model_string=ROUTE_MAP_MODEL,
            context={"device": row.get("device"), "map_name": row.get("map_name")},
            data=row,
        )
    if sequence is False:
        return False
    route_map = ensure_route_map(runner, row)
    if route_map is None:
        return False
    parsed = parse_route_map_clauses(row.get("clauses"))
    values = runner._model_field_values(
        RouteMapEntry,
        {
            "route_map": route_map,
            "sequence": sequence,
            "action": str(row.get("action") or "permit").lower(),
            "flow_control": parsed["flow_control"],
            "match": parsed["match"],
            "set": parsed["set"],
            "description": parsed["description"],
        },
    )
    # The upsert looks the entry up by the same key right after, from the
    # runner's lookup cache, so this costs no extra query on the apply path.
    existing = runner._get_unique_or_raise(
        RouteMapEntry, {"route_map": route_map, "sequence": sequence}
    )
    entry, _ = runner._upsert_values_from_defaults(
        ROUTE_MAP_MODEL,
        RouteMapEntry,
        values=values,
        coalesce_sets=[("route_map", "sequence")],
        m2m_values=resolve_route_map_links(runner, parsed, row, existing=existing),
    )
    return entry


def apply_netbox_routing_routemapentry(runner, row, *, preview=False):
    entry = ensure_route_map_entry(runner, row, preview=preview)
    if preview:
        if entry is False:
            return False
        return preview_leaf_outcome(runner, entry)
    return entry


def delete_netbox_routing_routemapentry(runner, row):
    RouteMap = runner._optional_model("netbox_routing", "RouteMap", ROUTE_MAP_MODEL)
    RouteMapEntry = runner._optional_model(
        "netbox_routing", "RouteMapEntry", ROUTE_MAP_MODEL
    )
    route_map = _resolve_policy_parent(runner, RouteMap, row, row.get("map_name"))
    if route_map is None:
        return False
    sequence = _int_or_none(row.get("sequence"))
    if sequence is None:
        return False
    deleted = runner._delete_by_coalesce(
        RouteMapEntry, [{"route_map": route_map, "sequence": sequence}]
    )
    _delete_parent_if_empty(runner, route_map, "route_map_entries")
    return deleted


__all__ = (
    "COMMUNITY_LIST_MODEL",
    "EXPANDED_COMMUNITY_LIST_REASON",
    "NON_NUMERIC_COMMUNITY_REASON",
    "POLICY_NAME_TOO_LONG_REASON",
    "PREFIX_LIST_MODEL",
    "ROUTE_MAP_MODEL",
    "ROUTING_POLICY_MODELS",
    "ROUTING_POLICY_ROLLUP_REASONS",
    "SEQUENCE_OUT_OF_RANGE_REASON",
    "normalized_prefix",
    "UNREPRESENTABLE_PREFIX_BOUNDS_REASON",
    "apply_netbox_routing_communitylistentry",
    "apply_netbox_routing_prefixlistentry",
    "apply_netbox_routing_routemapentry",
    "community_value",
    "delete_netbox_routing_communitylistentry",
    "delete_netbox_routing_prefixlistentry",
    "delete_netbox_routing_routemapentry",
    "ensure_community",
    "ensure_community_list",
    "ensure_community_list_entry",
    "ensure_custom_prefix",
    "ensure_prefix_list",
    "ensure_prefix_list_entry",
    "ensure_route_map",
    "ensure_route_map_entry",
    "parse_route_map_clauses",
    "policy_description",
    "policy_object_name",
    "prefix_length_bounds",
    "prefix_list_modifiers_text",
)
