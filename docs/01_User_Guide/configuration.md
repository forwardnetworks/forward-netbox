# Configuration

The plugin is configured through three primary objects:

- `Forward Source`
- `Forward NQE Map`
- `Forward Sync`

Optional plugin-wide flags live in NetBox `configuration.py`:

```python
PLUGINS_CONFIG = {
    "forward_netbox": {
        "enable_bgp_sync": True,
    }
}
```

`enable_bgp_sync` defaults to `True`. Set it to `False` only when the optional routing and peering models should be hidden from the sync UI.
Optional plugin capability reporting is shared across routing, peering, and
Cisco ACI. The architecture audit, sync health page, and support bundle all
surface the same installed/available/version status so operators can see why a
plugin surface is unavailable without opening the database. Optional maps are
still disabled by default unless the target plugin ContentTypes are installed.

## Forward Sources

Create a `Forward Source` for each Forward deployment or tenant you want to sync from.

### Source Fields

- `Type`
  - `Forward SaaS` forces the base URL to `https://fwd.app` and keeps certificate verification enabled.
  - `Custom Forward deployment` lets you enter a custom base URL and control certificate verification.
- `Username`
  - Forward username used for basic authentication.
- `Password`
  - Forward password used for basic authentication.
  - Leave this blank only when editing an existing source to preserve the stored password.
  - New Forward accounts must have an active password before `Network` can be discovered.
- `Network`
  - Required default Forward network for syncs that use this source.
  - The field is populated dynamically from the authenticated tenant when valid credentials are supplied.
- `Timeout`
  - Forward API timeout in seconds.
  - Defaults to `1200` (20 minutes), aligned to Forward's default NQE
    compute timeout for the public API path.
- `Retries`
  - Forward API retry count for transient disconnects, timeouts, and transient
    HTTP responses (`408`, `429`, `502`, `503`, `504`).
  - Defaults to `2`; valid source parameters are clamped to `0..5`.
  - Retries do not mask NQE row validation failures or non-transient HTTP error
    responses.
- `NQE Page Size`
- Rows requested per NQE page.
  - Defaults to `10000`; valid range is `1..10000`.
  - This controls request paging (`queryOptions.offset/limit`) only. It does not change query semantics.
- `Query Fetch Concurrency`
  - Maximum concurrent NQE map fetch jobs during workload fetch.
  - Defaults to `10`; valid range is `1..16`.
  - Increase gradually only when NetBox worker and database telemetry show headroom.
- `Query Diagnostics`
  - Runs additional diagnostics queries for importability summaries during
    explicit validation and dependency previews.
  - Defaults to enabled.
  - Normal ingestion runs only the enabled import maps and required scope
    resolution queries, regardless of this setting.
- `Async NQE`
  - Uses Forward's async NQE execution API when the source is pointed at Forward 26.6 or newer.
  - Status polling backs off from `0.1` seconds to the operator-configurable
    `nqe_async_poll_interval_seconds` ceiling, which defaults to `5.0` seconds.
    Fast-query latency therefore keeps the short initial checks while
    long-running queries stop polling once per second.
  - `nqe_async_max_polls` defaults to `1200`, an approximately 100-minute
    poll-count envelope at the default ceiling. An enabled per-workload
    wall-clock fetch budget remains authoritative.
  - Server-side diff calls have an independent
    `diff_fetch_timeout_seconds` budget, defaulting to `60`. A budget breach
    aborts the client request and, when full fallback is allowed, runs the
    immutable full query instead. The type-only fallback classifier is retained
    in ingestion diagnostics and support bundles.
  - `diff_timeout_circuit_breaker_threshold` defaults to `1`. After that many
    timeouts for the same immutable map contract in one run, later consumers
    skip the diff and use full execution instead of repeatedly spending the
    timeout budget.
  - The disabled-by-default Tier 3 contributor prerequisite uses chunked,
    merge-gated local state. `contributor_cache_max_rows` defaults to
    `1500000`; `contributor_cache_max_compressed_bytes` defaults to
    `314572800` (300 MiB) per pending generation. Exceeding either guard
    refuses cache staging without truncation and keeps the map on full
    execution.
  - Async mode only runs when the sync has a network, a processed snapshot, and a JSON response format.
- `Verify`
  - Only shown for custom deployments.
  - Leave enabled unless the custom deployment uses a self-signed certificate.
- Outbound proxy
  - Forward API calls use NetBox's native outbound proxy routing.
  - Set `HTTP_PROXIES` or `PROXY_ROUTERS` in NetBox `configuration.py`; do not configure a separate Forward plugin proxy.

### Source Behavior

- A source must have valid Forward credentials.
- If credentials are incomplete, the network list remains empty until username/password are provided.
- SaaS sources always use `https://fwd.app`.
- Syncs always use the source `Network`.
- The source detail page masks the stored password.

### Large-Ingestion Tuning Baseline

For large first-time imports, start with a conservative, NetBox-native baseline:

- `timeout`: `1200`
- `nqe_page_size`: `10000`
- `query_fetch_concurrency`: default `10`, bounded by the plugin maximum. Typical tuning range `6` to `12`; increase only when workers and Postgres have headroom.
- `api_requests_per_minute`: Forward SaaS sources default to `1800` requests/minute to stay below the SaaS hard-block threshold of `2000` requests/minute per user. Exceeding the SaaS threshold can return HTTP `429 Too Many Requests` and block the user account for 5 minutes. Custom/on-prem sources default to `0` because no SaaS account-level limit can be inferred for those deployments; configure an explicit local limit when required.
- `nqe_fetch_all_max_pages`: default `5000` (hard stop for runaway paginated NQE fetches where Forward keeps returning full pages)
- `nqe_identical_full_page_streak_limit`: default `25` (fails fast when fetch-all receives repeated identical full pages with no observed pagination progress)
- `query_diagnostics_enabled`: `true` for richer explicit validation/preview diagnostics, `false` to omit those optional NQEs
- `max_changes_per_staging_item`: keep near measured worker/database capacity (typically `10000`)

Recommended workflow:

1. Run the first baseline through the single native Branching branch and review its complete diff.
2. Use repository `query_path` or direct `query_id` for maps that need Forward API diff execution on later runs.
3. Avoid inline raw `query` for long-term diff-based operations because raw text maps fall back to full model fetch.
4. Size worker timeouts for the complete stage and merge; `max_changes_per_staging_item` bounds deterministic staging/progress units inside the one branch.

Capacity notes:

- Raising `query_fetch_concurrency` helps query fetch only; it does not remove Branching merge serialization.
- Lower `api_requests_per_minute` before increasing concurrency when the same Forward user is also used by other test jobs or integrations. The cap is a SaaS protection guardrail, not a capacity SLA.
- Lowering `max_changes_per_staging_item` creates more bounded staging items;
  indivisible identity buckets stay together and emit an explicit warning when
  they exceed the configured budget.
- Keep one source of truth for row shaping in NQE; avoid Python-side normalization for performance tuning.

## Forward NQE Maps

`Forward NQE Maps` define how a specific NetBox model is populated.

### NQE Map Fields

- `Name`
  - Operator-facing label for the query.
- `NetBox Model`
  - The NetBox object type the map populates.
- `Query ID`
  - Published Forward query identity used for execution.
  - Folder moves do not change this binding.
- `Query Repository` and `Query Path`
  - Current query location metadata.
  - A legacy path-only map is resolved once and rebound to its query ID.
- `Query`
  - Optional raw NQE text.
  - Use this or `Query ID`, not both.
- `Commit ID`
  - Optional published query revision to pin when `Query ID` is used.
- `Enabled`
  - Disabled maps are skipped.
- `Weight`
  - Lower values run first when multiple selected maps target different models.

### Execution Modes

Each map must define one execution reference:

- published `query_id` with optional repository/path metadata
- raw `query`

Use `query_id` for committed Forward queries. It is the durable identity within
the selected Forward org and remains valid when the query moves between folders.
Repository and path fields record the current location for display and source
inspection only. Use raw `query` when you want the exact NQE text stored directly
in NetBox.

`query_path` and direct `query_id` values are map properties, not source
configuration. The `Forward Source` supplies credentials and org context for
selector lookup and runtime path resolution.

When editing an NQE map in the UI, choose `Direct Query ID` or `Raw Query Text`
under `Query Definition Mode`. `Repository Query Path` remains available to
recover a legacy path-only binding.

The UI uses `Forward Source for Query Lookup` to populate published-query
selectors. Pick the repository and optional folder filter, then select the
query. The saved map uses the returned query ID. The `Commit ID` selector can
pin a specific committed revision. For a bundled built-in map whose commit is
blank, sync preflight does not execute the mutable query head: it searches the
query's immutable history for the exact shipped full-query source and runtime
parameter declaration. If no compatible immutable revision exists, preflight
fails closed before any NQE workload request. Pin custom published queries
explicitly; their source contract cannot be inferred from a bundled query.

For raw queries, paste the NQE in `Query`. The form clears `query_id` and
`commit_id` before saving so each map has exactly one execution mode.

### Identity Contract Validation

The plugin enforces a strict identity contract:

- Save-time map validation:
  - identity keys default from the selected NetBox model.
  - advanced `coalesce_fields` values, when present from existing data or API input, must be valid for the selected model.
  - Raw `query` maps must include required output fields and coalesce fields.
- Sync-time validation:
  - Full execution requires an immutable, source-verified revision whose exact
    declared parameter names match the supplied runtime parameter names.
  - Diff execution requires a separate source-verified, parameterless revision;
    a parameter-declaring diff revision is reported and falls back to the safe
    full revision unless the sync requires diff-only execution.
  - Contract incompatibilities are reported during workload preflight, before
    any mapped NQE query or diff request is scheduled.
  - Rows must include required identity fields.
  - Rows must satisfy at least one configured coalesce field set.
  - Ambiguous coalesce matches fail the sync to prevent duplicate or inconsistent object resolution.

`coalesce_fields` are intentionally not exposed as a normal form field. They remain visible on map detail/API responses for troubleshooting, but day-to-day custom maps should rely on the model defaults unless a maintainer intentionally changes the advanced identity contract.

### Built-In Maps

Built-in maps are seeded automatically after migration. They are stored as the shipped source text from this repository and can be used directly or copied into custom maps.

Several built-in queries import the shared [`netbox_utilities.nqe`](https://github.com/forwardnetworks/forward-netbox/blob/main/forward_netbox/queries/netbox_utilities.nqe) module. The plugin flattens those local imports at execution time for bundled built-ins and when publishing built-ins into the Forward Org Repository, so saved `query_id`/`commit_id` execution does not depend on local module import resolution.

Manufacturer-bearing built-in maps canonicalize vendor names and slugs in NQE. If your NetBox already uses different curated manufacturer rows with the default maps, copy the query set and adjust `manufacturer_name_overrides` in `netbox_utilities` before syncing.

The plugin seeds two query families for device type matching:

- Default maps that do not require a Forward data file.
- Disabled alias-aware variants for `Forward Device Models` and `Forward Devices`.

The alias-aware variants require a Forward JSON data file named `netbox_device_type_aliases.json` with NQE name `netbox_device_type_aliases`. That file can carry both Device Type Library aliases and manufacturer override rows, so alias-aware customizations stay data-driven instead of embedded in query code. Upload and attach the data file, then run or reprocess a Forward snapshot before enabling the alias-aware maps for plugin syncs. The plugin executes Forward NQE execution API queries against the selected snapshot and cannot force Forward's latest-data-file mode. Leave the default non-data-file maps enabled unless the selected snapshot exposes the data file value. See [Device Type Alias Data File](../02_Reference/device-type-alias-data-file.md).

The plugin also seeds a default `Forward Device Feature Tags` map and a disabled `Forward Device Feature Tags with Rules` variant. The default map is operator-driven: it emits the Forward device tags you select in **Sync Device Tags** on the Source, applying each as a NetBox device tag on the matching device (for example, select `Mgmt_Vl211` to carry Forward's management tags into NetBox). Select one or more tags; with none selected the map emits nothing. This selector is independent of the include/exclude **Device Tags** scope filters — scope decides which devices sync, Sync Device Tags decides which Forward tags ride along onto the devices that do. The rules-aware variant requires a Forward JSON data file named `netbox_feature_tag_rules.json` with NQE name `netbox_feature_tag_rules`; use it when operators need to rename tags, change colors, or apply multiple tags from the same structured feature. See [Feature Tag Rules Data File](../02_Reference/feature-tag-rules-data-file.md).

Optional routing sync is enabled by default through `PLUGINS_CONFIG["forward_netbox"]["enable_bgp_sync"] = True`. When the supported optional NetBox plugins are installed, the sync form exposes the `netbox_routing.bgppeer`, `netbox_routing.bgpaddressfamily`, `netbox_routing.bgppeeraddressfamily`, `netbox_routing.ospfinstance`, `netbox_routing.ospfarea`, `netbox_routing.ospfinterface`, `netbox_routing.prefixlistentry`, `netbox_routing.communitylistentry`, `netbox_routing.routemapentry`, `netbox_routing.staticroute`, and `netbox_peering_manager.peeringsession` maps. The three policy maps (prefix lists, community lists, route maps) and the static route map are opt-in and config-derived (static routes read the configured `ip route` / `ipv6 route` lines, one shared `StaticRoute` per VRF, prefix and next hop with every configuring device attached). The policy maps: they parse `device.files.config`, store each policy under its configured name when every device defines it the same way and as `<name>@<device>` for each divergent definition (because `netbox-routing` names these objects globally), and require *Publish Bundled Queries* once after upgrading on org-backed deployments. The `netbox-routing` maps are the primary native BGP/OSPF targets; the `netbox-peering-manager` map creates an overlay session linked to the BGP peer. Set the flag to `False` only when routing synchronization is not required. The routing queries use explicit local identity when Forward provides it, then apply conservative native-query inference from reciprocal Forward peer evidence. During planning, routing diagnostics report BGP neighbors skipped because no explicit or safely inferred local AS exists, unsupported BGP address families, and OSPF rows skipped because no unique process-level local router ID can be inferred safely.

The optional-plugin framework is shared with Cisco ACI as well. The generic
capability report treats `netbox-routing`, `netbox-peering-manager`, and
`netbox-cisco-aci` as first-class optional integrations, and the same
reporting path appears in the architecture audit, sync health view, and support
bundle exports.

For large routing datasets, publish the routing NQE into the Forward NQE library and bind each enabled NetBox map to the repository query path. The first run still performs a full baseline. Later `latestProcessed` runs can use Forward NQE diffs only when all enabled maps for that model are backed by a repository path or direct query ID; inline query text falls back to full execution.

Optional Cisco ACI sync requires the `netbox-cisco-aci` plugin. When that
plugin is installed and migrated, the map list exposes disabled `Forward ACI
Fabrics`, `Forward ACI Pods`, `Forward ACI APIC Pods`, `Forward ACI Nodes`,
`Forward ACI Tenants`, `Forward ACI APIC Nodes`, `Forward ACI APIC CIMC
Inventory`, `Forward ACI VRFs`, `Forward ACI Bridge Domains`, `Forward ACI
Filters`, `Forward ACI APIC Filters`, `Forward ACI L3Outs`, `Forward ACI
Application Profiles`, `Forward ACI Endpoint Groups`, `Forward ACI Contracts`,
`Forward ACI Contract Subjects`, `Forward ACI Filter Entries`, `Forward ACI
Subject Filters`, and `Forward ACI Static Port Bindings` maps. The
`APIC` siblings read APIC-side output (`CISCO_APIC_SWITCH` /
`CISCO_APIC_CONTROLLER_DETAIL`, `moquery -c vzFilter`) for fabrics where
Forward does not collect the leaf-side `CISCO_ACI_FABRIC_NODES` or
`CISCO_ACI_ZONING_FILTER` commands; enable whichever pair your collection
provides, and the sync warns at plan time when an enabled ACI map has no
source command on any completed device in the snapshot. Enable them only when you want Forward to create or
update the plugin's ACI inventory and policy objects. The ACI maps use Forward
saved-query/raw-query execution and the canonical `forward_netbox_shard_keys`
query parameter; they do not issue per-tenant/per-node Forward API calls. The
fabric/pod/node, tenant/VRF, bridge-domain, filter, L3Out, and APIC CIMC
inventory maps parse selected command output in NQE and emit normalized fields
instead of raw command responses. The APIC CIMC inventory map targets native
`dcim.inventoryitem` rows and requires the APIC custom command
`moquery -c eqptCh -a all` to be collected by Forward. Every tenant-policy map
reads one APIC `moquery` custom command, and the minimum set to collect on the
controllers is:

| Custom command | Feeds |
| --- | --- |
| `moquery -c fvCtx` | `Forward ACI Tenants`, `Forward ACI VRFs` |
| `moquery -c fvBD` and `moquery -c fvRsCtx` | `Forward ACI Bridge Domains` (the second carries the bridge domain's VRF, which the plugin requires) |
| `moquery -c l3extRsEctx` | `Forward ACI L3Outs` |
| `moquery -c vzFilter` | `Forward ACI APIC Filters` |
| `moquery -c fvAEPg` and `moquery -c fvRsBd` | `Forward ACI Application Profiles`, `Forward ACI Endpoint Groups` |
| `moquery -c vzBrCP` | `Forward ACI Contracts` |
| `moquery -c vzSubj` | `Forward ACI Contract Subjects` |
| `moquery -c vzEntry` | `Forward ACI Filter Entries` |
| `moquery -c vzRsSubjFiltAtt` | `Forward ACI Subject Filters` (and the direction of each contract subject) |
| `moquery -c fvRsPathAtt` | `Forward ACI Static Port Bindings` |
| `moquery -c eqptCh -a all` | `Forward ACI APIC CIMC Inventory` |

Nothing else is read; `moquery -c l3extInstP` in particular is the external
EPG, not the L3Out, and feeds no map. The separate `Forward ACI Command
Inventory` discovery map reports bounded APIC/ACI command family presence
without exposing raw payloads. Exact custom-command checks stay in the map that
needs them, so missing input fails cleanly there instead of being hidden behind
a broad APIC dump. Static port bindings are written for leaf ports
(`topology/pod-N/paths-N/pathep-[ethX/Y]`, and FEX ports the leaf carries as
interfaces); a binding to a vPC or port-channel interface policy group names no
single interface and is recorded and skipped with the count.

Large datasets should prefer saved queries plus `latestProcessed`. That keeps the first run as a full baseline, then lets later runs use Forward `nqe-diffs` directly. The current built-ins also collapse NetBox identities in NQE where the source emits many raw rows for one object, such as prefix, IP, MAC, and VLAN records.

The current built-in map set is:

- `Forward Locations`
- `Forward Device Vendors`
- `Forward Device Types`
- `Forward Platforms`
- `Forward Device Models`
- `Forward Devices`
- `Forward Virtual Chassis` (disabled custom-map contract template)
- `Forward Device Feature Tags`
- `Forward Interfaces`
- `Forward Inferred Interface Cables`
- `Forward MAC Addresses`
- `Forward VLANs`
- `Forward VRFs`
- `Forward IPv4 Prefixes`
- `Forward IPv6 Prefixes`
- `Forward IPv4 IP Addresses`
- `Forward IPv6 IP Addresses`
- `Forward HSRP Groups` (optional `ipam.fhrpgroup`)
- `Forward Inventory Items`
- `Forward ACI Fabrics` (optional `netbox_cisco_aci.acifabric`)
- `Forward ACI Pods` (optional `netbox_cisco_aci.acipod`)
- `Forward ACI APIC Pods` (optional `netbox_cisco_aci.acipod`)
- `Forward ACI Nodes` (optional `netbox_cisco_aci.acinode`)
- `Forward ACI APIC Nodes` (optional `netbox_cisco_aci.acinode`)
- `Forward ACI APIC CIMC Inventory` (native `dcim.inventoryitem`)
- `Forward ACI Tenants` (optional `netbox_cisco_aci.acitenant`)
- `Forward ACI VRFs` (optional `netbox_cisco_aci.acivrf`)
- `Forward ACI Bridge Domains` (optional `netbox_cisco_aci.acibridgedomain`)
- `Forward ACI Filters` (optional `netbox_cisco_aci.acifilter`)
- `Forward ACI APIC Filters` (optional `netbox_cisco_aci.acifilter`)
- `Forward ACI L3Outs` (optional `netbox_cisco_aci.acil3out`)
- `Forward ACI Application Profiles` (optional `netbox_cisco_aci.aciappprofile`)
- `Forward ACI Endpoint Groups` (optional `netbox_cisco_aci.aciendpointgroup`)
- `Forward ACI Contracts` (optional `netbox_cisco_aci.acicontract`)
- `Forward ACI Contract Subjects` (optional `netbox_cisco_aci.acisubject`)
- `Forward ACI Filter Entries` (optional `netbox_cisco_aci.acifilterentry`)
- `Forward ACI Subject Filters` (optional `netbox_cisco_aci.acisubjectfilter`)
- `Forward ACI Static Port Bindings` (optional `netbox_cisco_aci.acistaticportbinding`)

`Forward HSRP Groups` is optional and disabled unless `ipam.fhrpgroup` is selected
for a sync. It imports Forward native HSRP and VRRP group state into NetBox
native FHRP objects with one paged NQE result set. It does not perform
per-device, per-interface, or per-group Forward API calls. IPv4 VRRP rows map to
NetBox `vrrp2`, IPv6 VRRP rows map to NetBox `vrrp3`, and VIP IP addresses use
the native `vrrp` role. Existing NetBox IP addresses that are assigned to
another object are treated as conflicts and skipped instead of being reassigned.

The supported optional map set also includes `Forward Modules`, `Forward BGP Peers`, `Forward BGP Address Families`, `Forward BGP Peer Address Families`, `Forward OSPF Instances`, `Forward OSPF Areas`, `Forward OSPF Interfaces`, `Forward Peering Sessions`, and the Forward ACI maps whose target ContentTypes and required Forward data contracts are available.

See the [Built-In NQE Reference](../02_Reference/built-in-nqe-maps.md) for the exact shipped query text and expected output fields.
See the [Model Mapping Matrix](../02_Reference/model-mapping-matrix.md) for the current exact vs best-fit mapping semantics per NetBox model.

The repository query files are also linked directly under [`forward_netbox/queries`](https://github.com/forwardnetworks/forward-netbox/tree/main/forward_netbox/queries).

### Org Repository Workflow

If you want Forward to own the modular source instead of storing raw NQE inside NetBox:

For the enabled built-in maps on one sync, the shortest path is **Publish
Bundled Queries** on the sync detail or Health page. That action overwrites the
matching bundled queries in `/forward_netbox_validation/`, commits changed
source, and binds the enabled maps to live Org Repository paths. Run it once
after an upgrade that changes bundled queries or when converting older direct-ID
bindings. An existing `commit_id` remains pinned; a blank commit follows
repository head.

For an explicit map selection or a different repository folder, use the native
NQE Map bulk edit workflow:

1. In NetBox, open `Plugins > Forward > NQE Maps`.
2. Select the maps to publish and bind. To publish every visible built-in map,
   use the table header checkbox, then click the native `Edit Selected` bulk
   action.
3. In the bulk edit form, set `Query Bulk Operation` to `Publish bundled
   queries to Org Repository and bind selected maps`.
4. Set `Forward Source for Query Lookup` and select the destination
   `Repository Folder`.
5. Leave `Overwrite existing repository queries` disabled to publish only
   missing files. Enable it when you want the bundled source from this plugin
   release to replace existing files at the same paths.
6. Set a `Commit message`, then apply the edit.
7. Validate against a known snapshot before enabling the map in production syncs.

This publishes the selected maps' bundled NQE source as executable flattened
queries into the selected Forward source's Org Repository, commits those
changes, and binds the selected NetBox maps to the resulting repository paths.
The selected Forward source credentials must have Forward Network Operator or
equivalent NQE-library write permission. Read-only or query-only credentials can
still bind existing repository queries, but cannot publish or commit new Org
Repository content.

If you prefer to manage the query files in Forward directly:

1. Upload the query set, including `netbox_utilities`, into an Org Repository folder.
2. Commit the folder in Forward.
3. In NetBox, open `Plugins > Forward > NQE Maps`.
4. Select the maps to bind. To bind every visible map, use the table header
   checkbox, then click the native `Edit Selected` bulk action.
5. In the bulk edit form, set `Query Bulk Operation` to `Use repository query
   paths (query IDs resolve at sync time)`.
6. Set `Forward Source for Query Lookup`, confirm `Query Repository`, and select
   the `Repository Folder`.
7. Under `Map Query Choices`, choose the repository query path for each selected
   NetBox map that should be bound. The folder limits the choices, and each
   selector is filtered to the selected map's NetBox model.
8. Apply the edit.
9. Validate against a known snapshot before enabling the map in production syncs.

The native bulk edit workflow applies only to the maps selected in the table.
For each selected map, the operator chooses the published query. The folder
limits the selector choices only. The plugin verifies that the selection targets
the same NetBox model, then saves its query ID and current location metadata.
Optional `commit_id` is stored only when `Pin current commit` is selected.

The same native bulk edit form can move selected maps back to bundled raw query
text. Select the maps, choose `Restore bundled raw query text`, and apply the
edit. The plugin restores the shipped NQE source and clears `query_id`,
`query_path`, `query_repository`, and `commit_id` for maps it can identify
unambiguously. Custom or ambiguous maps are skipped and reported instead of
being guessed.

Query IDs are org-specific. When configuring another Forward org, publish or
select that org's queries once so each map receives the correct IDs. Subsequent
folder moves do not require rebinding.

Use `invoke validation-org-query-audit` when you want to verify that the
bundled query set is still published in the validation org repository folder
and that the committed source still matches the repo copy.

For a single map, the equivalent API shape is:

```bash
curl -X PATCH \
  -H "Authorization: Bearer $NETBOX_TOKEN" \
  -H "Content-Type: application/json" \
  https://netbox.example.com/api/plugins/forward/nqe-map/123/ \
  --data '{"query_repository":"org","query_path":"/forward_netbox_validation/forward_ip_addresses","query_id":"OQ_example","query":"","commit_id":""}'
```

Use `Bearer $NETBOX_TOKEN` for NetBox API authentication.

### Read-only query-ID binding

An operator who can read the Forward NQE repository but cannot publish to it
can use **Resolve to Query ID** on the sync detail or Health page. The action
looks up each enabled path-bound map by exact path, unique filename, and then
bundled query intent. It persists a query ID only for an unambiguous match;
ambiguous and unresolved maps remain unchanged. It does not add, edit, commit,
or otherwise change any Forward query.

The equivalent management path is:

```bash
python manage.py forward_resolve_query_ids --sync-id 123
# or
invoke resolve-query-ids --sync-id 123
```

The command reports aggregate resolved/unchanged counts without printing map,
source, repository, or tenant identifiers. **Publish Bundled Queries** remains
the workflow for changing Forward query source. Before that workflow makes any
repository request or write, it checks the source login's current Forward roles
and stops with an actionable permission message unless the login has Network
Operator, organization administrator, or equivalent write access.

Persisting a query ID restores the durable identity required by the Forward
diff API, but query identity is not the only diff requirement. A compatible
merged baseline must exist, the sync must select `latestProcessed`, and the map
must have no effective runtime parameters. The shipped parameterized maps still
use full Forward execution plus the plugin's durable local row-delta state
because Forward's NQE diff endpoint has no runtime-parameter payload.

### Initial Baseline Strategy

Validation and dependency planning normally stage every dependency-ordered
workload into one native NetBox Branching branch. `Auto merge` controls whether
that branch merges immediately or pauses for review. A merge with any failed
row remains open and retryable; it never becomes a baseline and never starts
post-sync ownership reconciliation. The only exception is the explicit,
disabled-by-default fast first baseline documented below.

For large datasets, prefer published `query_id` maps over bundled raw `query` maps.

- Keep the query source in Forward by committing the modular query set into the Org Repository.
- Bulk bind `Forward NQE Maps` to the published query IDs.
- Leave the sync `Snapshot` at `latestProcessed`.
- Run one clean, fully merged baseline ingestion first.
- Later `latestProcessed` runs can use Forward `nqe-diffs` for eligible,
  unparameterized query-ID maps. Maps that declare
  runtime parameters use full asynchronous NQE execution because Forward's diff
  endpoint does not accept a `parameters` payload. After the first successful
  2.6 ingestion, the plugin compares those full results with its compressed,
  per-sync durable workload state and stages only changed upserts and deletes.

This keeps NQE as the source of truth and lets Forward own row-diff computation
where its API contract supports it. The plugin never probes the diff endpoint
with an unsupported parameter payload. `Require diff` therefore blocks a
parameterized map before branch provisioning; use `Allow full fallback` when
those maps are enabled.

All full-query execution uses Forward's asynchronous NQE API. Workload maps run
concurrently up to `query_fetch_concurrency`, and logs report each completion
with its elapsed time. A normal ingestion starts one logical NQE execution per
enabled map; async status polling and result pagination continue that execution
instead of starting another. Required tag/endpoint scope resolution is counted
separately. The API usage summary reports unique and repeated hashed execution
signatures without exposing query or customer data. Two enabled maps for the
same model may not resolve to the same query, commit, and parameters; the sync
rejects that configuration before execution instead of issuing duplicate NQE
calls. Forward's optimizer may compile a declarative device-first query to
`parallel_foreach`; the bundled source does not contain that internal operator.
For very large inventories, the first 2.6 baseline remains the slow path because
NetBox must still materialize every staged object change. A forced steady-state
run still fetches parameterized full results, but unchanged rows do not reach a
branch. Automatic unchanged-snapshot producers terminate before NQE execution.

`Max changes per staging item` is a deterministic workload budget in the single-branch
workflow. Workload partitioning bounds staging units and progress updates,
but all units still land in the same branch and merge once.

### Runtime Sizing For Large Syncs

The Forward source `Timeout` controls individual Forward API/NQE calls. In
current Forward builds, the public NQE API path has a default query-compute
timeout of 20 minutes; the web response wrapper can wait longer, but it does not
make a single query compute indefinitely. Forward NetBox queues every plugin
job with a two-hour minimum timeout and preserves any larger
`RQ_DEFAULT_TIMEOUT` value. For large baselines, size both:

- Set NetBox `RQ_DEFAULT_TIMEOUT` above 7200 seconds when the Forward source
  `Timeout` or projected full stage/merge runtime is longer than two hours.
- Use Sync Health to compare the configured NetBox default with the effective
  Forward job timeout; a short generic NetBox default cannot reduce Forward
  jobs below the enforced minimum.
- Keep `Max changes per staging item` at or below measured worker/database capacity so
  oversized workload warnings remain meaningful.
- Ensure NetBox workers and Postgres have enough capacity for the selected
  concurrency and the number of simultaneous syncs.

Use these profiles as starting points, then tune from Sync Health and support
bundle evidence rather than from row count alone:

| Profile | Typical use | Backend guidance | Starting knobs | Watch first |
| --- | --- | --- | --- | --- |
| Small | Low-change validation or narrow model syncs | `Branching` | `query_fetch_concurrency=2-4`, default page size, ordinary worker timeout | Query/map validation failures |
| Medium | Reviewable baselines or steady-state diffs | One branch with repository-backed `query_path` or `query_id` maps | `query_fetch_concurrency=4-8`, `nqe_page_size=5000-10000`, worker timeout above source timeout | Diff eligibility, fallback rate, staging duration |
| Large | High-volume baseline | One branch; use `Auto merge` only when review policy allows | `query_fetch_concurrency=6-12`, `nqe_page_size=10000`, long worker timeout, dedicated worker capacity | Branch size, merge duration, Postgres headroom |
| Very large | Baseline requires dedicated capacity | One branch in an isolated maintenance window | `query_fetch_concurrency=8-16`, `nqe_page_size=10000`, long worker timeout, Postgres tuned for bulk merge | Validation issues, WAL/locks, branch schema size, merge issues |

Treat these as capacity profiles, not correctness modes. NQE remains the source
of truth and every profile uses the same validation, staging, and merge path.

For local Docker performance runs, use the built-in runtime optimizer before
running smoke or scale tests:

```bash
invoke forward_netbox.optimize-runtime --worker-replicas 0 --query-fetch-concurrency 16 --nqe-page-size 10000 --apply-postgres
```

What this does:

- auto-scales `netbox-worker` replicas from host CPU count (or use an explicit
  value with `--worker-replicas`)
- applies practical Postgres `ALTER SYSTEM` defaults for larger ingestion runs
  (`shared_buffers`, `effective_cache_size`, `work_mem`, WAL/checkpoint
  settings, parallel worker settings)
- optionally updates one Forward source's `query_fetch_concurrency` and
  `nqe_page_size` when `--source-name <name>` is supplied

Recommended rollout for large baselines:

1. Run `--plan-only` first and confirm the workload and delete-wave estimates are operationally acceptable.
2. Start with `query_fetch_concurrency=6` if your DB is shared, then raise
   toward `16` only when DB and worker telemetry show headroom.
3. Keep `Max changes per staging item` near measured capacity (commonly 10k).
4. Use Sync Health `Large Run Tuning` before reruns and schedule large baselines
   in a maintenance window with measured worker and database capacity.

Live smoke syncs created through `invoke smoke-sync` also enable the safe
bulk-ORM set by default. Pass `--enable-bulk-orm=False` when you intentionally
need adapter-only comparison evidence.

Filtered syncs that prune out-of-scope rows can create large delete waves. The
Branching plan preview includes a `delete_dependency_plan` section with delete
row counts, delete shard counts, dependency-ordered model execution, and warning
codes for delete waves, near-budget delete shards, and dependency-anchor models
that may hit reference blockers. Review this summary before merging destructive
branches, especially after changing device tag filters.

Device tag filters run in local mode by default so existing custom query maps do
not need to accept extra NQE parameters. For bundled site and prefix maps,
newer releases also pass the selected include/exclude tags into the shipped
tag-aware NQE parameters. This prevents sites and prefixes from being collected
from devices outside the selected Forward tag scope. Custom org queries that
declare the same parameters receive the same source-side scope; custom queries
that do not declare them continue to rely on local row filtering.

The device-scope tag (e.g. `Prod_Core`) is a Forward-side selector and is not
written to NetBox by default. Enable `Apply Device Scope Tags`
(`apply_device_scope_tags`) on the source to tag each synced device in NetBox
with its scope include tag(s). This lets you filter the NetBox device list by
scope and visually identify out-of-scope leftovers (which only the
`forward_device_scope_reconciliation_audit` command surfaces otherwise). The tag
is added only when missing, so steady-state re-syncs do not churn. With multiple
include tags in `any` mode, each device receives only the include tags it
actually carries. A successfully applied device also loses a stale
`forward-out-of-scope` tag. Running **Reconcile device scope tags** removes the
configured include-tag assignments from devices currently classified out of
scope, which prevents contradictory include/out-of-scope labels. This cleanup
runs only when `apply_device_scope_tags` is enabled and preserves every tag
outside that source's configured include-tag set. After a successful sync, the
plugin automatically reconciles the backfilled, out-of-scope, and include-tag
claims. Out-of-scope status is limited to devices previously claimed by that
sync, so unrelated NetBox inventory is never classified by absence.

Scope include tags must normalize to a non-empty NetBox slug and must not use
the reserved status slugs `forward-backfilled` or `forward-out-of-scope`.
Source validation and runtime reconciliation reject those collisions, and the
upgrade migration stops before adopting an invalid tag as plugin-managed state.
The automatic job runs only after a completed merge and is pinned to that
ingestion's generation and snapshot. Each sync records durable claims in the
main schema; the visible assignment is the union of every current claim, so
multiple sources may safely share a managed include tag. The last assignment is
removed only after every relevant sync has reconciled its own latest baseline.
An empty or failed Forward scope records failed reconciliation evidence and
removes nothing. Obsolete overlay jobs mutate nothing and request catch-up for
the newest merged ingestion.

Version 2.6 does not expose an automatic-prune setting. Instead, a complete
device workload automatically removes only exact plugin-owned device identities
that disappeared from that sync's authoritative target and have no current
scope claim, preserved tag assignment, peer-sync identity, or virtual-parent
relationship. The delete and its related interfaces/inventory items are staged
in the native branch; merge releases the identity and applies the delete in one
transaction. Incomplete scope, incomparable peer state, or any ownership
protection suppresses deletion. Use **Prune orphans** after reviewing Scope
Reconciliation for historical or operator-owned rows that do not satisfy this
narrow ownership proof.

`Import SNMP Endpoints as Devices` (`sync_endpoints`) imports recognized
Avocent/Opengear console servers. `Import Generic SNMP Endpoints as Devices`
(`sync_generic_endpoints`) additionally imports all eligible MIB-2 endpoints;
it defaults off because these devices typically have sparse identity and no
Forward modeled-device relationships. `Scope SNMP Endpoints by Include Tags`
controls whether endpoint rows must carry the source include tags. Exclude tags
always apply. CIMC management endpoints are excluded from standalone device
import so parent-server inventory remains authoritative.

`Sync VMware Hosts, Clusters and Virtual Machines` (`sync_vmware`) defaults off.
When on, each sync run reads three NQE maps together (`Forward VMware Clusters`,
`Forward VMware Virtual Machines`, `Forward VMware VM Interfaces`) plus the
bundled ESXi hosts query, and stages the result in the sync branch like any
other model:

- **Clusters** (`virtualization.cluster`): one per vCenter, of cluster type
  `VMware vCenter` (created if missing).
- **Virtual machines** (`virtualization.virtualmachine`): one per name Forward
  reports, merged across its NICs, in its vCenter's cluster. NetBox needs a
  cluster (or a site) for it. When its ESXi rows are named with a vCenter
  prefix (below), that vCenter is its cluster, however many vCenters the result
  holds; with no prefix on its own rows, it takes its host's vCenter when that
  host is prefixed on another row. Otherwise Forward does not say which vCenter it belongs to, and it is
  created only when the result holds exactly one vCenter; with none or two or
  more, it is counted and not created. A virtual machine row without a name is
  counted and skipped.
- **VM interfaces** (`virtualization.vminterface`): one per virtual machine and
  MAC, named `nic-<mac>` (the MAC without separators, lowercase), because Forward
  gives no interface name. The MAC is set as the interface's primary MAC, and
  the addresses Forward reports are assigned to it as host addresses in the
  global table, the way the other adapters assign interface addresses, but an
  address another object already holds is never moved: it is counted as held.
- **ESXi hosts** (`dcim.device`): one device per physical host, named by its
  longest host name that extends the one its rows use
  (`system.hostNames`, for example `esx1.netlab` from `esx1` and
  `esx1.netlab`). Forward reports one row per host and virtual
  switch, named `<host>_<switch>` or `<vcenter>_<host>_<switch>`, where
  `<vcenter>` is exactly the name of a vCenter row and `<host>` one of the
  host names; names are never split on `_`, and a row that fits no reading, or
  two readings naming different vCenters, is counted as unmatched and never
  guessed. The device sync's per-switch devices are left as they are. The host
  is placed at the site the device sync derives for its switch rows, site
  rules included, with device type `VMware ESXi Host` and role `Hypervisor`. It
  joins the vCenter its rows' prefix names; a host with no prefixed row joins
  the vCenter's cluster only when there is exactly one vCenter, and a host
  prefixed by two vCenters joins none. While any ESXi row is unmatched, no host
  is removed. A virtual machine names its host when all its rows sit on that
  host. A device with the host's name that a person or another path created is
  held and counted, never written; a host whose rows disagree on the site is
  held and counted. Hosts ride on the `virtualization.cluster` model: turning
  that model off for the sync turns the hosts off too.

Forward holds no CPU, memory, disk, platform or power state, so those fields are
never written and never guessed from a name; a new virtual machine takes
NetBox's default status.

Ownership is two tags: `forward-vmware` and the sync's own
`forward-vmware-sync-<sync id>`. A sync tags what it creates with both, and
updates or removes only objects carrying both, so two syncs with VMware on never
change each other's objects. A cluster, host, virtual machine or interface with
the same name that a person or another sync made is left alone and counted as
held; add both tags to hand it to a sync.

Removals happen only for the sync's own objects that Forward no longer reports,
and only from a measured result: every VMware query answered, and every VMware
row came from a device Forward collected completely in that snapshot. One
vCenter, ESXi or VM row from a device that was not collected completely stops
every VMware removal in that run. An empty result removes nothing, and a removal
of at least 20 objects that is more than 30% of what the sync owns of that kind
is refused, as for the plugin's other removals. Nothing is removed while the
switch is off or after it is turned off. A virtual machine Forward still reports
but cannot place in a cluster is not removed. When a vCenter's row is missing
from a run, nothing in its cluster is removed (its virtual machines, their
interfaces, its hosts, the cluster itself) and the card counts what was held:
a vCenter out of collection, renamed or replaced looks the same, so a run never
removes a cluster; remove an old one by hand. Nothing in that cluster is
moved to another vCenter either, even when it is the one vCenter left; the
card counts those as moves held. A held host is left as it is (site and role
included); a held virtual machine stays in its cluster but still gets the
interfaces and addresses Forward reports for it. While any vCenter is missing,
a host or virtual machine in no cluster is also kept from removal, since it may
belong to the missing vCenter; that is a removal hold only, so such a host can
still join the one vCenter left. The brake on interfaces counts only interfaces the run could
remove or still sees: not those of a held vCenter or of a virtual machine that
is gone. A vCenter that is present but reports no virtual machines is a real
result: the empty-result check is per kind of object, so with several
vCenters one vCenter's virtual machines can be removed while another still
reports some, subject to the same brake (which applies only from 20 objects).
An interface of a virtual machine Forward no longer reports goes with the
virtual machine, or stays with it when the virtual machine is kept; the card
counts interfaces removed with their virtual machine.

A cluster, host, virtual machine or interface is kept when anything a person
added points at it: a tag, a journal entry, a contact, an image, a disk, a
service, an FHRP, tunnel or L2VPN termination, a cable, an interface, a config
context scoped to it, or any other relation. A virtual machine is kept when one
of its interfaces holds such an object, and so is an interface when an address
or MAC the sync made on it has one (a journal entry, a tag, a service using the
address, another address's NAT inside, a device's primary IP). An interface
holding its virtual machine's primary IP is not removed on its own. An address
or MAC a person made on a removed interface is unassigned and kept. An existing
unassigned address the sync did not make is never assigned to a virtual
machine; it is counted as held. This is checked when the run stages the
delete in its branch, not again at merge: with auto-merge off, review the
deletes in the branch before merging.

The plugin's scope reconciliation, device prunes and identity audit leave
devices tagged `forward-vmware` alone, and the device sync holds a Forward
device row (an SNMP endpoint, for example) whose name matches a VMware host
instead of writing or removing the host.

A VMware appliance that is not a vCenter (an NSX manager, for example) counts
as a second vCenter. Then no host or virtual machine without a vCenter prefix
on its rows joins a cluster, nothing is placed wrongly, and an empty cluster is
made for the appliance. Hosts and virtual machines whose rows carry the prefix
keep their vCenter.

The ingestion page shows a **VMware** card with the run's counts (virtual
machines in Forward, unnamed rows skipped, virtual machines not created for want
of a single vCenter, objects held because a person or another sync made them,
addresses held (another object's, or unassigned and not the sync's), rows from
devices not fully collected, refused removals, removals and moves held
because their vCenter is not in the run, creates and removals); the support
bundle carries the same figures under the same labels (`latest_ingestion.vmware`). This was checked on
recorded row shapes from one lab, not against a live vCenter.

Forward has no model for OpenShift yet, so it is not synced and there is no
setting for it. Kubernetes is covered by its own section.

### Kubernetes nodes and clusters

**Pods are never devices.** Forward's Kubernetes collector reports every pod as
a device (vendor UNKNOWN, device type OTHER, exactly two interfaces,
`node_port` and `containers_port`). Every shipped device-keyed query returns a
`kubernetes_pod` column, and the plugin skips a flagged row on every apply path
and counts it as "Kubernetes pod": a pod device, its interfaces, addresses and
MACs, a node's pod-link interface (named `<namespace>_<pod>` and linked to the
pod's `node_port`) and anything on it. The catalogue queries (sites,
manufacturers, roles, platforms, device types, DLM catalogues, VLANs, VRFs,
prefixes, OSPF areas) leave pods and pod links out, so a container image never
becomes a device type. A flagged row is still fetched, so row counts, the
row-shrink guard and every removal path see it as present: pod devices an
earlier sync made are kept, never removed by a sync. Scope Reconciliation
counts the pods Forward lists as **Kubernetes pods (not synced)**, not as
missing. This holds with the setting below on or off. A published query copy
older than the shipped one has no `kubernetes_pod` column, so its rows are
applied as before; run **Publish Bundled Queries** after upgrading.

`Sync Kubernetes Nodes and Clusters` (`sync_kubernetes`) defaults off. When on,
each ordinary sync run:

- runs the bundled `forward_kubernetes_nodes.nqe` once, unsharded (not a map).
  A node is a device with pod links to returned pod devices; Forward names a
  node `<cp>_<node>` and a pod `<cp>_<namespace>_<pod>`, where `<cp>` is the
  control-plane source's name. A node whose links name two control planes is
  left unmatched;
- puts each recognised node device in a cluster named `<cp>` of type
  `Kubernetes`, with the role `Kubernetes control plane` or `Kubernetes worker`
  from its Node labels. No role is guessed when the labels cannot be read;
- reads three files Forward generates for each node through the device files
  API, pinned to the run's snapshot: `k8s_cni_config.gen`,
  `k8s_cni_node_overlay.gen` and `k8s_cni_services_table.gen`. From them it
  writes a VRF `k8s-<cp>`, each node's pod block as a prefix in it, and each
  service's cluster and load-balancer IPs as addresses in it. A load-balancer
  IP equal to a node's own address is counted, not created.

These files are Forward's generated internal tables. They are not a documented
or stable schema, and the plugin does not treat them as an API: anything that
cannot be read or parsed is counted, the enrichment that depends on it is
unmeasured, and nothing is removed because of it. A failed read never fails
the run. Reading them is a stopgap until Forward has a Kubernetes NQE model;
the plugin will move to that model when it exists. This was checked against
the Skyforge Kubernetes lab collection (a k3s cluster) and recorded row shapes,
not a production cluster.

Ownership is two tags, as for VMware: `forward-kubernetes` and the sync's own
`forward-kubernetes-sync-<sync id>`. Only objects carrying both are updated or
removed. A cluster, VRF, prefix or address a person or another sync made under
the same name is held and counted. A node device a person placed in a cluster
is held. On a node carrying both tags the Kubernetes step owns `cluster` and
`role`; the device sync leaves the role alone there.

Removals: only this sync's own prefixes and addresses, only from a cluster
recognised this run with every node collected and every file read, behind the
same brakes as the other removal paths (an empty result removes nothing; at
least 20 removals that are more than 30% of a cluster's prefixes or addresses
the sync owns are refused; each cluster is braked on its own, and what
passes is braked again over everything the sync owns in measured clusters).
An object a person attached something to (a journal entry, a tag, a service) is
held. A run never removes a cluster, a VRF, the cluster type or a node's
cluster, and a node no recognised node names this run keeps its cluster and
role. A node device the step placed carries `forward-kubernetes`, so no sync,
Prune orphans or stale-row cleanup removes it, even after the node leaves the
cluster: delete a decommissioned node by hand.

The ingestion page shows a **Kubernetes** card with the run's counts and
sentences (nodes recognised and not seen, held objects, load-balancer addresses
on a node address, file failures, unmeasured parts, removals held, and whether
published queries are older than the shipped ones); the support bundle carries
the same figures under the same labels (`latest_ingestion.kubernetes`). No
Kubernetes services, pods or virtual machines are created, and no service
range is derived.

### Golden-config checks with NetBox Validity

`netbox-validity` is a supported optional integration, and the only one this
plugin CONSUMES rather than writes into: config backup commits configurations
to a git data source and Validity reads that data source. Nothing is written
into Validity's own models.

Install it like the other optional integrations, and **install the package
before adding it to `PLUGINS`** - NetBox refuses to start with a plugin listed
that is not installed:

```bash
pip install netbox-validity==3.5.2   # then add "validity" to PLUGINS
python manage.py migrate
```

Three settings connect the two sides, all of them NetBox objects this plugin
deliberately does not write:

1. On the git data source, set the `device_config_path` custom field to
   `configs/{{device.name}}.cfg` - that is where config backup writes by
   default. If you set **Config Backup Folder** on the source (below), use that
   folder instead; the Health tab prints the exact value.
2. Bind devices to the data source the way Validity expects: set the
   `data_source` custom field on the devices' **tenant**, or mark one data
   source `default`.
3. Let the data source sync. Config backup triggers a sync after each push, so
   ordinarily this is automatic.

Get any of these wrong and both products report success while Validity shows
nothing: the backup commits, the repository holds the configurations, and no
device resolves a file. The sync **Health** tab checks all three and says which
one is missing.

Because the fast apply engines validate the exact set of installed plugins,
adding ANY plugin they do not know about disables them - COPY/SQL, set-based
merge, and the fast baseline all fail closed, turning a first sync from minutes
into hours with no error. `netbox-validity` 3.5.2 is validated against all
three. A different version, or another plugin entirely, is not.

`Config Backup Data Source` (`config_backup_data_source`) backs up each synced
device's running configuration into the git repository behind the selected
NetBox data source after every successful sync. The configurations are the ones
Forward collected for the snapshot the sync ran against, so every commit is
traceable to a named snapshot; the commit message records it. The push uses the
data source's own URL, credentials, and branch - the plugin stores only the
data source reference, never a credential - and the data source is synced
afterward so DataFiles (and consumers such as Validity's golden-config checks)
are current immediately. Files are written as `<folder>/<device-name>.cfg` using
the NetBox device name, where the folder is **Config Backup Folder**
(`config_backup_path_prefix`, default `configs`, relative to the repository
root, nested paths such as `net/configs` allowed). Changing the folder does not
move or remove files already written under the old one; they stay and are no
longer updated, and the backup job reports it when a `configs/` folder is still
present. Only devices this sync manages are written; a run in
which no configuration changed makes no commit, and a run against an
already-backed-up snapshot skips the fetch entirely. Forward strips collected
credentials, but configuration text retains hashed secrets (for example
`enable secret`), so treat the repository as access-controlled material.

Most platforms have a collected configuration command in Forward, and its text
is written verbatim. Cisco NX-OS switches in ACI mode, Cisco APIC controllers
and F5 hypervisors have none: Forward holds only a parsed configuration for
them, and the backup renders that to text (nested lines are indented, and on
NX-OS the result matches the collected text line for line). A device with
neither is skipped, so a gap between files and managed devices is devices
Forward collected no configuration for - the Config Backup card on Health
counts them. Endpoints (SNMP-profiled devices such as CIMC controllers and
console servers) are written only when Forward collected a configuration-style
CLI command from them; SNMP-only endpoints hold no configuration text and emit
nothing.

Each sync records one resolved snapshot, validation run, ingestion, native
Branching branch, and its stage/merge jobs. Dependency-ordered plan items are
progress units inside that branch, not independent branches. If staging fails,
inspect the ingestion issues and branch before rerunning. If merge applies only
part of the branch, the plugin leaves it `Ready to merge`, withholds baseline
advancement and ownership finalization, and lets the operator retry the same
branch after resolving the reported failures.

The plugin logs a non-blocking warning when the effective Forward job timeout
is shorter than the Forward source timeout or a projected Branching run
approaches that effective timeout. Sync Health and support bundles report both
`RQ_DEFAULT_TIMEOUT` and the effective Forward job timeout.

For command-line validation, run the smoke sync with `--plan-only` first:

```bash
invoke forward_netbox.smoke-sync --plan-only --max-changes-per-staging-item 10000
```

If the plan is acceptable, run the same sync. The complete plan is staged in
one native Branching branch. Only a clean merge becomes the incremental diff
baseline, so later eligible `latestProcessed` runs can use Forward
`nqe-diffs`. `max_changes_per_staging_item` partitions deterministic staging
units inside that branch; it never creates additional branches or permits a
partial merge to become a baseline.

```bash
invoke forward_netbox.smoke-sync --max-changes-per-staging-item 10000
```

For local performance proof runs, add `--enable-bulk-orm`. This only changes
the apply engine for the parity-tested model set: `dcim.site`,
`dcim.manufacturer`, `dcim.devicerole`, `dcim.platform`, `dcim.devicetype`,
`ipam.vrf`, and `ipam.vlan`.
Branching review semantics and the default adapter path are unchanged.

To review the complete branch before merging, disable `Auto merge` in the UI or run:

```bash
invoke forward_netbox.smoke-sync --no-auto-merge --max-changes-per-staging-item 10000
```

This stages the one branch and leaves the sync at `Ready to merge`. Review the
complete branch diff, then queue that ingestion's merge.

If the planner reports that an indivisible workload unit exceeds the staging-item budget, reduce
that source model with a narrower NQE map or raise the documented worker and
database capacity for the one-branch run. Version 2.6 does not offer a
direct-write bypass.

## Forward Syncs

Create a `Forward Sync` to bind a source, a NetBox model selection, and the ingestion workflow.

### Sync Fields

- `Source`
  - The Forward source the sync runs against.
- `Snapshot`
  - Select a specific snapshot from the source network, or leave the default `latestProcessed` option.
  - The selected snapshot is what NQE runs against.
  - `latestProcessed` resolves at runtime to the network's latest processed snapshot.
  - `latestCollected` resolves at runtime to the most recent processed snapshot that still has a freshly-collected in-scope device. It scans the most recent processed snapshots newest-first (up to 10) and skips any whose in-scope devices were all backfilled because collection was canceled. Use this when the network's newest snapshot can be a collection-canceled backfill and you do not want to sync stale backfilled data. If the sync has a device tag scope on the source, the scan only considers devices in that scope. If none of the scanned snapshots has a collected in-scope device, the run fails with a clear error instead of silently syncing nothing.
- Model toggles
  - Enable or disable individual NetBox models for the sync.
  - The checked models define what this sync runs.
- `Max changes per staging item`
  - Defaults to `10000`.
  - Acts as the workload split and warning budget inside the one sync branch.
  - Keep this aligned with measured worker and database capacity.
- `Use safe bulk ORM models`
  - Enabled by default when the sync has no explicit `enable_bulk_orm` override.
  - Uses the plugin's current parity-tested bulk ORM safe set for eligible models.
  - The single-branch path auto-enables the same safe set when unset; set this explicitly to `false` to force adapter-only behavior.
  - Models with dependency, relationship, IPAM hierarchy, or plugin-specific contracts remain on the adapter path even when this is enabled.
  - Current safe set: `dcim.site`, `dcim.manufacturer`, `dcim.devicerole`, `dcim.platform`, `dcim.devicetype`, `dcim.macaddress`, `dcim.virtualchassis`, `ipam.vlan`, `ipam.vrf`, and the two highest-volume models `dcim.interface` and `ipam.ipaddress` (promoted to the safe set with adapter-vs-bulk parity tests and compare-before-write).
- `Use fast first-baseline load`
  - Disabled by default and valid only with bulk ORM plus `Auto merge`.
  - Before running, use `python manage.py forward_fast_baseline_preflight --sync <id> --fail-on-ineligible`; this performs the live read-only workload and locked environment proof without creating inventory.
  - Exact runtime, full workload, row-shape allowlist, empty target/side tables, no prior baseline state, no competing branch, and no unproved runtime hooks are mandatory. The only admitted delete rows are normalization-stamped out-of-scope CVE tombstones proven to be physical no-ops on the empty target.
  - A successful load omits Branching review/audit/rollback evidence. Recovery is database restore/reseed; see the operations guide and evidence reference.
- `Abort unless the fast baseline is eligible`
  - Optional companion to the fast baseline. The normal sync fetches the workload once, performs the same locked proof, and either loads it directly or aborts before provisioning a branch or writing a target row.
  - Use this to avoid paying for a separate full preflight fetch plus a second load fetch. An ineligible sync provisions no branch and writes no target row, but normal sync failure bookkeeping records one failed ingestion with the rejection reason. Leave it disabled to retain the default behavior of falling back to the ordinary branch path after a pre-DML rejection.
- `Auto merge`
  - Enabled by default.
  - When enabled, the one native Branching branch merges automatically after staging.
  - When disabled, the branch pauses for review and the operator queues its merge.
  - A clean merge is the only path that marks the ingestion as an incremental diff baseline.
- `Unchanged snapshot no-op`
  - Scheduled, webhook, and catch-up runs automatically skip query execution
    when the resolved snapshot equals the last successful baseline ingestion.
  - Manual UI/API runs explicitly force execution, so operators can repair
    objects edited directly in NetBox against the same snapshot.
  - This behavior is mandatory in 2.6; the retired
    `skip_unchanged_snapshot` toggle is removed during migration.
- `Diff fallback mode`
  - `Allow full fallback` (default) keeps runs moving when a diff-eligible map cannot run as a diff and must temporarily fall back to full query execution.
  - `Require diff` enforces diff-only execution once a baseline exists.
  - Use `Require diff` for steady-state speed and strictness when all enabled maps are correctly bound to diff-capable query IDs/paths and you want fast failure instead of full-query fallback.
- `Schedule at` / `Recurs every`
  - Optional scheduled execution controls.

### Sync Execution Behavior

- Syncs always use the `Network` selected on the source.
- Syncs run NQE against the selected `Snapshot`.
- The default snapshot selector is `latestProcessed`, which resolves to the latest processed snapshot in the source network at runtime.
- `latestCollected` is an alternative selector that skips snapshots whose in-scope devices were all backfilled (collection canceled) and resolves to the most recent snapshot that actually collected an in-scope device. Because the resolved snapshot can change between runs, `latestCollected` always runs a full fetch rather than a Forward `nqe-diff`.
- Both dynamic selectors get end-of-run catch-up: if a newer snapshot (newest processed for `latestProcessed`, or newest with a collected in-scope device for `latestCollected`) appears while a run is in progress, the plugin queues a follow-up sync automatically instead of waiting for the next scheduled interval.
- All built-in queries only ingest devices whose snapshot collection `result` is `completed`; backfilled (collection-canceled) devices are intentionally excluded. When a `latestProcessed` run finds that every in-scope device in the snapshot is backfilled, the run logs a warning and applies zero changes — switch the sync to `latestCollected`, pin a known-good snapshot, or re-run collection in Forward.
- Every ordinary and post-baseline sync uses one native NetBox Branching branch.
- Only an explicitly opted-in, fully eligible first baseline may load directly
  into an empty main schema in one atomic transaction. Any pre-DML rejection
  returns to the ordinary branch path; any post-DML failure rolls back and never
  switches engines.
- `Auto merge` controls whether that branch merges automatically or pauses for review.
- The custom merge is idempotent. Any failed row records an ingestion issue,
  leaves the branch ready for inspection and retry, and prevents baseline and
  ownership-finalization state from advancing.
- `Diff fallback mode` controls what happens when a model would otherwise fall back from diff to full query execution:
  - `Allow full fallback` continues with full query execution.
  - `Require diff` fails that model/run path instead of broadening query scope.
- Each ingestion records both the selected snapshot mode and the resolved snapshot ID used for the run.
- Snapshot metrics returned by Forward are stored on the ingestion for later review.
- `NQE Maps` are managed globally under `Plugins > Forward > NQE Maps`.
- For each enabled NetBox model:
  - enabled custom maps for that model take precedence
  - otherwise enabled built-in maps for that model are used

### Recommended Starting Point

For the first validation:

1. Create a `Forward Source`.
2. Set the source `Network`.
3. Leave `Snapshot` at `latestProcessed` for the first validation.
4. Keep the default model selection enabled.
5. Run an adhoc ingestion from the sync detail page.

For large datasets, treat that first run as the baseline establishment step: merge it before expecting later `latestProcessed` ingestions to switch to the incremental `nqe-diffs` path.

## Device and module types already in NetBox

If your device types and module types come from the NetBox device-type library, the
sync uses them rather than creating look-alikes. When Forward's model name differs
from an existing type only by case, punctuation, a vendor name written in front, or a
part number, and exactly one existing type fits, that type is used. A matched type is
never changed by the sync, and its own row is skipped. If more than one type could
fit, or none does, the sync creates a type as before. Types the sync already created
keep matching exactly and are not merged. The Counts explained table on the Health page lists them and
the type each could be moved to; moving the devices is done in NetBox with its bulk edit (see Operations).
This does not change how the sync creates components. A hardware-notice row for a
model that matched an existing type is matched on its own, so if that cannot be done
unambiguously the notice is skipped. A device-type row that is skipped because its type
exists still counts in the model's row total, so the row-count checks see the whole
result.
