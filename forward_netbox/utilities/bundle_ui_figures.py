# The numbers a customer reads off the Scope Reconciliation page, in the page's
# own words, so a figure they quote can be found in their support bundle by the
# label they used. The raw report is in the bundle too, but under field names
# nobody reads aloud: a customer's "278 uncovered" was the page's sum of uncovered and
# not-managed devices (`unmanaged.untagged_total`), and searching the bundle for the
# number or the word found neither.
#
# Counts and device primary keys only. Names stay out, as everywhere else in the
# bundle; keys are not customer data (NetBox's own device table renders them).

PAGE = "Scope Reconciliation"

# The most keys one list may carry: enough to name every device of a large
# estate's unclaimed or orphan set, small enough to keep the file readable.
PK_LIST_LIMIT = 5000

# (the page's label, how to read it from the stored report). A dotted path walks
# the report; a tuple adds the parts shown beside the total on the page.
FIGURES = (
    ("NetBox devices", "netbox_device_count", ()),
    ("In scope (collected)", "forward_in_scope_completed", ()),
    ("In scope (SNMP endpoints)", "forward_in_scope_endpoints", ()),
    (
        "Tagged but backfilled",
        "forward_tagged_backfilled",
        (("view tagged", "netbox_present_backfilled"),),
    ),
    ("Out of scope (orphans)", "netbox_out_of_scope", ()),
    ("Empty orphan sites", "netbox_empty_orphan_site_count", ()),
    ("In scope, missing from NetBox", "forward_missing_in_netbox", ()),
    ("Kubernetes pods (not synced)", "forward_kubernetes_pods_not_synced", ()),
    # The page shows the split, not the sum. The total is kept here, under a
    # label that cannot be read as the uncovered count, with its parts.
    ("Uncovered: created by this sync", "unmanaged.owned_untagged", ()),
    ("Not managed by this sync", "unmanaged.unclaimed", ()),
    (
        "No include tag (all)",
        "unmanaged.untagged_total",
        (
            ("Uncovered: created by this sync", "unmanaged.owned_untagged"),
            ("Not managed by this sync", "unmanaged.unclaimed"),
        ),
    ),
)


def _walk(report, path):
    value = report
    for part in path.split("."):
        if not isinstance(value, dict):
            return None
        value = value.get(part)
    return value


def scope_figures(report):
    """The page's figures, each with the parts it shows beside the total."""
    report = report if isinstance(report, dict) else {}
    # The tag names are the operator's own words (often people's names), so the
    # row carries how many there are, as `scope_configuration` does.
    rows = [
        {
            "page": PAGE,
            "label": "Include tags",
            "value": len(report.get("include_tags") or ()),
            "note": "count only; the names are not exported",
        }
    ]
    for label, path, parts in FIGURES:
        value = _walk(report, path)
        if value is None:
            continue
        row = {"page": PAGE, "label": label, "value": value}
        if parts:
            row["parts"] = [
                {"label": part_label, "value": _walk(report, part_path)}
                for part_label, part_path in parts
                if _walk(report, part_path) is not None
            ]
        rows.append(row)
    rows.extend(_site_rule_figures(report))
    return rows


def _site_rule_figures(report):
    """The Site Mapping Rules card's figures: counts and each rule's position and
    kind, never the pattern or the site name (the operator's own words)."""
    summary = report.get("site_rules")
    if not isinstance(summary, dict) or not summary.get("available"):
        return []
    rules = summary.get("rules") or []
    rows = [
        {
            "page": PAGE,
            "card": "Site Mapping Rules",
            "label": "Site rules",
            "value": len(rules),
            "note": "count only; the patterns and site names are not exported",
        },
        {
            "page": PAGE,
            "card": "Site Mapping Rules",
            "label": "Placed by a NetBox_Site_ tag",
            "value": summary.get("pinned_by_tag"),
        },
        {
            "page": PAGE,
            "card": "Site Mapping Rules",
            "label": "Left at their Forward location",
            "value": summary.get("by_location"),
        },
    ]
    for rule in rules:
        rows.append(
            {
                "page": PAGE,
                "card": "Site Mapping Rules",
                "label": f"Site rule {rule.get('rank')} ({rule.get('kind')})",
                "value": rule.get("devices"),
            }
        )
    return rows


def _is_pk_list(value):
    return isinstance(value, list) and all(
        isinstance(item, int) and not isinstance(item, bool) for item in value
    )


def device_pk_lists(report):
    """Every ``*_device_ids`` list in the report, keyed by its dotted path less
    that suffix (``unmanaged.unclaimed``), with ``count``, ``truncated``, ``pks``.

    The export filter turns a key ending ``_device_ids`` or ``_pks`` into a
    count, which says how many devices sit in a set but never which, and "which"
    is what a reader needs to look the set up. Keys are not customer data (the
    filter's own docstring says a bundle carries them), so these are kept under
    keys that filter leaves alone. A list past ``PK_LIST_LIMIT`` is cut and says so.
    """
    found = {}

    def visit(node, prefix):
        if not isinstance(node, dict):
            return
        for key, value in node.items():
            path = f"{prefix}{key}"
            if key.endswith("_device_ids") and _is_pk_list(value):
                found[path[: -len("_device_ids")]] = {
                    "count": len(value),
                    "truncated": len(value) > PK_LIST_LIMIT,
                    "pks": sorted(value)[:PK_LIST_LIMIT],
                }
            elif isinstance(value, dict):
                visit(value, path + ".")

    visit(report, "")
    return found


def _in_sync_badge(row):
    if not row.get("comparison_available"):
        if row.get("comparison_unavailable_reason") == "full_only_by_design":
            return "By design"
        error = row.get("comparison_error")
        return f"Not measured ({error})" if error else "Not measured"
    return "Yes" if row.get("in_sync") else "No"


def drift_table(report):
    """The Drift report's per-model table, one dict per row keyed by the page's
    column headings, with the small lines under Pending removals and the words
    the In sync badge shows. Reads the same computed report the page renders."""
    rows = []
    for row in (report or {}).get("models") or ():
        removals = {"value": row.get("pending_removes")}
        if row.get("already_removed"):
            removals["declared, not staged"] = row["already_removed"]
        if row.get("outside_scope_in_netbox"):
            removals["outside scope"] = row["outside_scope_in_netbox"]
        rows.append(
            {
                "Model": row.get("label") or row.get("model"),
                "Forward rows": row.get("forward_rows"),
                "Upsert/change candidates": row.get("pending_changes"),
                "Pending removals": removals,
                "Estimated apply work": row.get("estimated_apply_work"),
                "Drift": (
                    row.get("drift") or 0
                    if row.get("comparison_available")
                    else "Not measured"
                ),
                "In sync": _in_sync_badge(row),
                "What it means": " ".join(
                    part for part in (row.get("meaning"), row.get("action")) if part
                ),
            }
        )
    return rows


# The VMware card on the ingestion page, in its own words: the counts the opt-in VMware
# sync stored for the run, under the labels the page shows, so a figure an operator
# reads off the card can be found in the bundle. Counts only; no virtual machine, host
# or cluster name is stored.
_VMWARE_FIGURE_LABELS = (
    ("Result", "result"),
    ("vCenters (clusters) in Forward", "clusters"),
    ("ESXi hosts matched by host name", "hosts"),
    ("ESXi rows with no matching host name", "unmatched_esx_rows"),
    ("ESXi hosts not placed in a cluster", "unassigned_hosts"),
    ("ESXi hosts held: rows disagree on the site", "hosts_conflicting"),
    ("Virtual machines in Forward", "vms"),
    ("Unnamed VM rows skipped", "unnamed_vm_rows"),
    ("Virtual machines not created: no single vCenter", "vms_without_cluster"),
    ("VM NICs without a MAC (no interface)", "vm_nics_without_mac"),
    ("Clusters to create", "clusters_to_write"),
    ("ESXi hosts to create or update", "hosts_to_write"),
    ("Virtual machines to create or move", "vms_to_write"),
    ("VM interfaces to create or update", "interfaces_to_write"),
    ("Clusters held: made by a person or another sync", "clusters_held"),
    ("ESXi hosts held: a device with the name exists", "hosts_held"),
    ("Virtual machines held: made by a person or another sync", "vms_held"),
    ("VM interfaces held: made by a person or another sync", "interfaces_held"),
    (
        "Addresses held (another object's, or unassigned and not the sync's)",
        "addresses_held",
    ),
    ("VMware rows from devices Forward did not fully collect", "uncollected_rows"),
    ("Removals allowed: result measured", "removals_measured"),
    ("Removals refused: empty result or past the removal limit", "removals_refused"),
    (
        "Removals held: their vCenter is not in this run",
        "removals_held_no_vcenter",
    ),
    (
        "Moves held: their vCenter is not in this run",
        "moves_held_no_vcenter",
    ),
    ("Clusters to remove", "clusters_to_remove"),
    ("ESXi hosts to remove", "hosts_to_remove"),
    ("Virtual machines to remove", "vms_to_remove"),
    ("VM interfaces to remove", "interfaces_to_remove"),
)


def vmware_figures(summary):
    """``{label: value}`` for the VMware card, in the card's order.

    Empty when the run stored no VMware summary (the switch was off). A failed
    run stores only its result, so only that row is shown.
    """
    if not isinstance(summary, dict) or not summary:
        return {}
    return {
        label: summary[key] for label, key in _VMWARE_FIGURE_LABELS if key in summary
    }


_KUBERNETES_FIGURE_LABELS = (
    ("Result", "result"),
    ("Kubernetes clusters recognised", "clusters"),
    ("Nodes recognised", "nodes_recognised"),
    ("Nodes with links to two control planes (unmatched)", "nodes_unmatched"),
    ("Nodes Forward did not fully collect", "nodes_uncollected"),
    ("Nodes this sync placed that no recognised node names", "nodes_not_seen"),
    ("Held: made by a person or another sync", "held"),
    (
        "Load-balancer addresses on a node's own address (not created)",
        "load_balancer_on_node_address",
    ),
    ("Node file reads that failed or did not parse", "file_failures"),
    ("Unmeasured this run", "unmeasured"),
    ("Kubernetes rows to write", "rows"),
    ("Prefixes and addresses to remove", "removals"),
    ("Removals held", "removals_held"),
    ("Published queries older than shipped", "published_queries_older"),
)


def kubernetes_figures(summary):
    """``{label: value}`` for the Kubernetes card, in the card's order.

    Empty when the run stored no Kubernetes summary (the switch was off).
    """
    if not isinstance(summary, dict) or not summary:
        return {}
    figures = {}
    for label, key in _KUBERNETES_FIGURE_LABELS:
        if key not in summary:
            continue
        value = summary[key]
        if isinstance(value, (list, tuple)):
            value = ", ".join(str(item).replace("_", " ") for item in value) or "none"
        figures[label] = value
    return figures
