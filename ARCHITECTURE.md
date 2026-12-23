# Forward NetBox Architecture

`forward_netbox` synchronizes Forward inventory into NetBox through shipped or
published NQE maps. Incremental and reviewable syncs validate and stage one
native NetBox Branching branch, then merge that branch with the plugin's custom
bulk merge. An explicitly enabled, exact-version-pinned first baseline may use
the fail-closed direct bulk path described below; it does not change the
ongoing Branching workflow.

The supported runtime is NetBox `4.8.0`-`4.8.99` (tested on `4.8.0-beta1`) with
`netbox-branching` `1.3.x` (tested on `1.3.0b1`); see [COMPATIBILITY.md](COMPATIBILITY.md).

## Runtime Flow

1. `ForwardSource` stores the Forward connection and network selection.
2. `ForwardSync` selects the snapshot policy, enabled maps, validation policy,
   and auto-merge behavior.
3. Scheduled, webhook, and catch-up runs no-op before query execution when the
   resolved snapshot already has an eligible baseline. The producer terminates
   without redispatching ownership overlays, so the complete job graph issues
   no NQE calls. Manual UI/API runs carry an explicit force flag for
   same-snapshot repair; an active sync must finish before that force request is
   accepted.
4. The query fetch layer resolves one snapshot, executes each selected NQE map
   once through Forward's asynchronous execution API, and validates its
   NetBox-shaped rows. Workload jobs use bounded concurrent workers and report
   completion in actual completion order. Normal ingestion does not run a
   separate sample preflight or optional diagnostic NQEs. Duplicate map
   definitions that resolve to the same query, commit, and parameters fail
   before any workload future is scheduled.
5. `ForwardValidationRun` records pre-branch policy and drift evidence.
   Blocking validation stops the run before branch provisioning.
6. `ForwardSingleBranchExecutor` creates one `ForwardIngestion` and exactly one
   native Branching branch for the sync. The only exception is an opted-in
   first baseline whose empty-state, runtime, hook, model, and workload
   contracts all pass again under PostgreSQL locks. That path creates the
   ingestion but applies the validated workload directly to main atomically.
7. Dependency-ordered plan items are applied in that branch through the apply
   engine. `apply_engine_bulk.py` owns parity-tested batched mutations and the
   corresponding branch ObjectChanges; model-family adapters own exceptional
   rows and contracts that require row-level side effects.
8. Manual runs stop with the branch ready for review. Auto-merge runs invoke the
   custom bulk merge once for the complete branch.
9. A successful merge marks the ingestion baseline-ready and may remove the
   merged branch. An incomplete merge does neither.
10. Required post-merge overlays are recorded as pending before they are queued.
   Each overlay re-fetches its exact merged snapshot and reconciles ownership
   only if the ingestion is still the latest completed generation.
11. Drift, health, audit, ingestion issues, and support bundles report merge and
    ownership finalization independently so a staged or partially finalized run
    cannot appear converged.

NQE owns normalization and model-shaped row contracts. Python owns execution,
NetBox object resolution, branch application, merge, and explicit post-merge
ownership materialization. New code must not create a second normalization
contract beside the NQE maps.

NQE source stays declarative. Device-parallel execution is an optimizer result
visible as `parallel_foreach` in Forward's Query Debug plan, not syntax written
into the bundled query. Query-debug validation therefore inspects the compiled
plan for every published map. Queries whose semantics require multiple device
scans, a global group, an endpoint-first source, or a location-first source are
recorded as non-device-parallel rather than rewritten into a different result
contract.

Forward's NQE diff endpoint accepts query identity and options, but not runtime
query parameters. The API client exposes that exact parameterless contract.
If any map for one model has effective runtime parameters, every map for that
model runs through the full asynchronous query endpoint so one authoritative
model workload cannot mix full and diff evidence. `Require diff` fails the
whole model during planning before any API request. Unparameterized,
query-ID-backed models may use server-side diffs when a compatible baseline
exists. Duplicate execution checks use the final context and scope parameters,
not only each map's stored defaults.

Full parameterized workloads are compared locally against
`ForwardWorkloadState`, a compressed, checksummed identity and row-hash baseline
owned by the sync. The pending generation is written with the ingestion and
becomes current only in successful post-merge bookkeeping; previews, staged
branches, and failed merges cannot advance it. Upserts, one-cycle derived-delete
tombstones, and source-supplied delete tombstones make an unchanged forced run
produce no branch work. Parameter or identity-contract changes seed a new
baseline without treating the old scope as deletable. Deletes are suppressed
for identities asserted by another sync's current state, and fail closed while
any completed peer lacks comparable state. Model semantics remain explicit:
the standalone DLM SoftwareVersion workload enriches the authoritative union of
versions referenced by DeviceSoftware and Vulnerability workloads. Versions
outside that union are deleted only when no DeviceSoftware, Vulnerability,
SoftwareImageFile, or ValidatedSoftware relation protects them. The full
Vulnerability workload similarly defines the CVE catalog; a CVE outside that
set is deleted only when it has no Vulnerability. Its affected-software relation
is derived data: deleting a Vulnerability removes only the SoftwareVersion no
longer represented by another Vulnerability for that CVE, and deleting the CVE
clears any remaining derived relation as part of the guarded delete.

A complete device workload also reconciles exact `ForwardDeviceIdentity` rows.
An identity absent from the authoritative target produces a branch-native
device delete only when no current scope claim, preserved tag assignment, peer
identity, or virtual-parent relationship protects it. Related interfaces and
inventory items are collected in the same branch. Merge releases the matching
identity immediately before the device delete in the same transaction, so a
failed delete preserves both ownership evidence and inventory for retry. The
merge then locks every reverse-relation table for that Device before Collector
discovery, preventing a concurrent relation writer from bypassing on-delete
semantics between discovery and deletion. Migration-owned PostgreSQL triggers
on Device GenericRelation tables reject inserts or target changes for a missing
Device after the barrier releases; the post-migrate hook installs the same
guard when the optional routing relation appears later. Reviewed orphan prune
uses the identical ownership-lock then relationship-barrier sequence before its
direct Device delete, with one outer transaction per Device so relationship
write interruption is bounded to a single deletion. Current virtual-parent
claims provide a deterministic child-before-parent order for reviewed sets;
cycles fail closed. If ownership changes after ordering, prune recomputes only
the temporarily blocked identities after a pass that made progress.

Before branch planning, full device and interface workloads provide exact
dependency coverage for cable and OSPF-interface rows. Rows whose parents are
absent are excluded with aggregate diagnostics. Cable candidates are reduced to
a deterministic one-cable-per-interface graph, preserving an existing exact
cable first. This is NetBox representability planning, not an alternate source
normalization contract.

## Execution Model

There is one branch per ordinary sync. `branch_budget.py` still orders
dependency phases and can partition work into bounded progress units, but those
units all target the same branch; they are not independent branch shards. The
disabled-by-default fast baseline is a first-load exception only: it uses the
same dependency plan without provisioning a branch, then returns all later runs
to this one-branch model.

### First-baseline direct-load exception

`fast_baseline.py` owns selection, locking, preflight, the transaction,
attestation, and durable finalization. `fast_baseline_models.py` owns pinned
set-based specs for the large admitted families. Selection requires explicit
opt-in and auto-merge, bulk ORM, full workloads, no primary-IP
overlay, the exact supported NetBox/Branching/plugin/application tuple, an
allowlisted model set, proven row contracts, empty target and owned side tables,
no prior Forward ingestion/workload/contributor/identity evidence, no competing
branch, and no unproved custom fields, validators, protection rules, or event
rules. Doubt before DML returns to the normal branch path; any fault after DML
rolls back the entire target and ingestion transaction without switching
engines.

Delete admission is one narrow exception: dependency normalization may stamp
the authoritative full CVE catalog rows excluded because no in-scope
Vulnerability references them. On an empty destination those rows are proven
physical no-ops, so direct load omits the database delete but promotes their
durable workload-state tombstones for later drift/prune behavior. Source
deletes, mixed provenance, count mismatches, overlaps, and every other derived
delete still reject before DML.

Relationship models (`dcim.module`, `extras.taggeditem`, `ipam.fhrpgroup`,
`ipam.vlan`, and the admitted `netbox_routing` BGP/OSPF models) deliberately use
the existing normal adapters inside the direct transaction. Their contract
proves required parent coverage and syntax while retaining the adapters'
coalesce, generic-relation, shared-VIP, and side-object behavior. Module-native
inventory rows are omitted from InventoryItem only when module sync owns them.

The direct baseline preserves target and owned side-table state, ingestion
statistics/issues/model results, workload and contributor baseline promotion,
device identities, ownership and catch-up inputs, and baseline-ready lifecycle.
It intentionally does not create a Branch, BranchEvent, per-row source or
destination ObjectChange, ChangeDiff, AppliedChange, or branch rollback point.
The ingestion persists the engine, runtime tuple, model-spec versions,
per-model engine, omitted evidence, and aggregate logical counts. The ingestion
UI/API and support/log exports surface that durable attestation. Recovery after
a successful direct baseline is database restore/reseed.

`ForwardSingleBranchExecutor` is the only executor. Migration `0037` removes
retired execution parameters from existing syncs, and runtime validation rejects
those keys if they are submitted again. Runtime truth comes from `ForwardSync`,
`ForwardIngestion`, its branch and jobs, validation rows, issues, model results,
device identities, and ownership reconciliation rows.

RQ delivers `JobTimeoutException` asynchronously in the worker process. Every
broad exception boundary reachable from a Forward job must therefore re-raise
that exception before fallback, row isolation, exception translation, or
best-effort logging. The job boundary may persist timeout and recovery state,
but it must then re-raise so RQ also records the deadline failure. The static
harness test in `scripts/tests/test_job_timeout_boundaries.py` enforces this
contract for job, model, and worker utility modules.

Forward jobs retain a 7,200-second minimum deadline. Merge jobs additionally
derive their RQ deadline from the branch's persisted unmerged change count and
the conservative runtime estimate used by capacity guidance. Large baselines
therefore receive their required deadline at dispatch; correctness does not
depend on an operator noticing a warning and increasing a global timeout.

## Merge Contract

The custom merge in `utilities/merge.py` and `utilities/bulk_merge.py` collapses
branch ObjectChanges, orders dependencies, applies supported batches, and uses
savepoint-isolated per-object fallback when needed. It records merge failures as
`ForwardIngestionIssue` rows and persists applied/failed counts.

The complete merge is deliberately strict:

- Any failed change raises `ForwardPartialMergeError`.
- The branch returns to `ready` for inspection and retry.
- The sync returns to `ready_to_merge`; it is not marked completed.
- The ingestion is not baseline-ready.
- The branch is not removed and post-merge ownership overlays are not accepted
  as complete.
- Retry reuses the remaining unmerged changes and the persisted counters.

The merge is not represented as transaction-atomic across every branch row.
Some rows can be present in main after an incomplete attempt. Correctness comes
from refusing completion/baseline advancement, retaining evidence, and making
retry idempotent for already-applied changes. Code that marks an incomplete
merge as merged or baseline-ready violates the release contract.

Merged-branch cleanup locks the ingestion and branch, requires persisted merge
completion, and removes Branching-owned `AppliedChange` and `ChangeDiff` rows
with database set operations before normal Branching schema teardown. All of
those operations share one transaction: teardown failure preserves the branch,
its evidence, and the ingestion link for supported recovery. NetBox core
`ObjectChange` audit rows are retained.

NetBox component replication stays branch-native. Device and module staging
creates or ensures module bays while the branch is active. During merge, a
module-bay create already materialized in main by its parent device is treated
as satisfied, not as a failed side-channel import. The regression suite proves
that a newly merged device has its expected module bays and no merge issue.

## Ownership Control Plane

Durable merge attestation, baseline advancement, device-identity finalization,
and ownership-pending registration share one locked finalization transaction.
Ownership materialization then runs as generation-guarded jobs with separate
evidence. Ownership rows live only in the main schema; migrations `0034` and
`0035` set `fake_on_branch = True` so branch schemas never acquire independent
claim sequences or reconciliation state.

The main-schema control plane consists of:

- `ForwardManagedDeviceTag`: tags whose assignments are controlled by claims.
- `ForwardPreservedDeviceTagAssignment`: operator assignments present before a
  managed tag was adopted, retained only while the assignment still exists.
- `ForwardDeviceTagClaim`: per-sync device/tag assertions for scope,
  backfilled, and out-of-scope tags.
- `ForwardDeviceIdentity`: exact per-sync Forward device identity to NetBox row
  mapping used by reconciliation and reviewed prune.
- `ForwardManagedVirtualContext`: virtual contexts actually created and owned
  by the plugin.
- `ForwardVirtualParentClaim`: per-sync virtual-device parent assertions.
- `ForwardOwnershipReconciliation`: pending, completed, or failed evidence for
  each sync and ownership domain.

Every claim and reconciliation is stamped with the `ForwardIngestion` primary
key as its generation and also records the snapshot ID. The ingestion ID
disambiguates repeated syncs of the same snapshot. Overlay workers acquire the
global ownership advisory lock, lock the source and sync, and verify the latest
completed ingestion before mutation. A stale worker mutates nothing and queues
catch-up against the current generation.

Snapshot catch-up is claimed only after every required ownership domain for the
generation is complete. The ingestion moves from pending to checking under the
ownership lock, performs the Forward snapshot lookup outside that transaction,
then records current, queued, not-applicable, or failed. This keeps the sync
completed while overlays still require its pinned generation and prevents two
finishing workers from queuing duplicate catch-up runs.

Materialized managed tags and virtual parents are computed from the union of
current per-sync claims. One sync cannot remove a tag or relationship still
claimed by another. Conflicting parent claims remain durable evidence, preserve
the current field value, and fail ownership finalization. Sync/source deletion
releases its claims and rematerializes the surviving union. Pre-existing
operator virtual contexts are never adopted as plugin-owned.

Scope-tag ownership resolves existing tags by exact name as well as normalized
slug, preserving operator-defined slugs and assignments. Conflicting name/slug
identities fail closed. Positive claims are generated only for devices present
in NetBox; Forward backfilled rows absent from NetBox remain visible as missing
scope targets and cannot block ownership for the current inventory.

The upgrade migration registers recognizable managed tags but does not invent
historical per-sync claims or virtual-context ownership. Each relevant sync
must complete a current baseline and its exact overlays before ownership can be
reported complete.

## Auxiliary Read Model

`ForwardDeviceAnalysis` is a non-authoritative, per-sync cache for Forward
reachability, connectivity-degree, and CVE signals. It never creates or mutates
NetBox inventory and therefore does not belong in the Branching apply path. A
NetBox-native `DeviceAnalysisRefreshJob` fetches one resolved snapshot and
updates the cache transactionally under the same latest-ingestion generation
guard used by post-sync work. A stale refresh writes nothing and requests
catch-up. Analysis failure is visible on the job but does not alter merge or
ownership completion because the cache is an advisory read surface.

## Recovery And Evidence

Recovery uses persisted facts rather than an inferred run ledger:

1. Inspect the ingestion, branch status, jobs, merge issues, and change counts.
2. Retry a `ready` branch after resolving row failures; do not replace it with
   an unlinked branch.
3. Treat pending or failed ownership domains as incomplete even when the branch
   merge succeeded.
4. Run `python manage.py forward_ownership_audit --fail-on-inconsistent` to
   detect stale reconciliation, missing/unclaimed managed assignments, parent
   conflicts, orphan plugin-owned virtual contexts, and branch schemas pending
   migrations.
5. Use the sanitized support bundle for ingestion, drift, and ownership evidence
   without exporting raw customer rows or credentials.

## Production Boundaries

- Persisted plugin state and job entrypoints: `forward_netbox/models.py` and
  `forward_netbox/jobs.py`
- Forward API, proxy, pagination, and NQE execution:
  `forward_netbox/utilities/forward_api.py`
- Query registry and shipped maps: `forward_netbox/utilities/query_registry.py`,
  `query_binding.py`, and `forward_netbox/queries/`
- Snapshot/query fetch and row-shape handoff:
  `forward_netbox/utilities/query_fetch.py` and
  `forward_netbox/utilities/workload_normalization.py`
- Parameterized full-query delta state and successful-generation promotion:
  `forward_netbox/utilities/workload_state.py`, `ForwardWorkloadState`, and
  `merge_flow.py`
- Validation and configuration normalization:
  `forward_netbox/utilities/validation.py` and `model_validation.py`
- Single-branch planning and execution: `branch_budget.py`,
  `single_branch_executor.py`, `executor_base.py`, `plan_item_apply.py`, and
  `branch_lifecycle.py` (the branch change log only)
- NetBox model adapters and primitives: `sync.py`, `sync_runner_adapters.py`,
  `sync_inventory_module.py`, `sync_primitives.py`, and adjacent adapter modules
  (the writers reach the use-case functions they call back into through
  `ports/writer_services.py`, and the reason codes and routing-policy model names they
  share with the use cases live in the domain module `writer_constants.py`, re-exported
  by `ports/writer_constants.py`; the plain constants the use cases take from the writers
  live in `writer_shared_constants.py`, re-exported by `ports/writer_shared_constants.py`,
  and the apply-engine model tables in `apply_engine_tables.py`, re-exported by
  `ports/apply_engine_tables.py`;
  the use cases call the writers through one port per writer family: `sync_core_models.py`
  (site, manufacturer, platform, device role, device type) through
  `ports/core_model_writer.py`, `sync_cable.py` through `ports/cable_writer.py`,
  `sync_device.py` through `ports/device_writer.py`, `sync_interface.py` through
  `ports/interface_writer.py`, `sync_ipam.py` through `ports/ipam_writer.py` and
  `sync_routing_impl.py` (BGP, OSPF and peering rows, through the `sync_routing.py`
  facade and directly) through `ports/routing_writer.py`; the bulk ORM writers, lookup-key
  builders and branch change emitter of `apply_engine_bulk.py` through
  `ports/bulk_apply.py`; the lookup, upsert and shared row helpers of `sync_primitives.py`
  through `ports/row_store.py`; the health page's copy-SQL runtime check in
  `apply_engine_decision.py` through `ports/copy_sql_runtime.py`; the engine decision and its
  summary in `apply_engine.py` through `ports/apply_engine_selection.py`; the DLM rows in
  `sync_dlm.py` through `ports/dlm_writer.py` and the inventory-item and module rows in
  `sync_inventory_module.py` through `ports/inventory_module_writer.py`; the guard-trigger
  SQL in `device_guard_triggers.py` through `ports/device_guard_triggers.py` and the
  sync-created type census in `sync_created_types.py` through `ports/created_types.py`; the
  optional-plugin registry in `plugin_integrations/` through `ports/plugin_integrations.py`)
- Custom merge and ingestion lifecycle: `bulk_merge.py`, `merge.py`,
  `merge_flow.py` (the merge flow of one ingestion, reached by the job module through
  `ports/merge_driving.py`), and `ingestion_merge.py` (signal suppression, the job-schedule
  transaction and merged-branch cleanup)
- Post-merge generation guard and ownership control plane: `post_sync.py`,
  `ownership.py`, `scope_reconciliation.py`, and `vsys_parent.py`
- Snapshot-guarded auxiliary analysis read model: `device_analysis.py`,
  `ForwardDeviceAnalysis`, and `DeviceAnalysisRefreshJob`
- Drift, health, and support evidence: `drift_report.py`, `health.py`, log export,
  views, API endpoints, and templates
- Sensitive-content guard: `sensitive_content.py` and
  `scripts/check_sensitive_content.py`
- Primary adapters' domain imports: the management commands and `jobs.py` take the plugin's models,
  choices, exceptions, diagnostics helpers and the validation-org query helper from the
  re-export ports `ports/models.py`, `ports/choices.py`, `ports/exceptions.py`,
  `ports/diagnostics.py` and `ports/validation_org_query.py`, never from the domain modules. The REST API and GraphQL modules
  likewise take them, the change-control choice sets and `branch_blocker` from
  `ports/models.py`, `ports/choices.py`, `ports/exceptions.py`,
  `ports/change_control_choices.py` and `ports/branch_link.py`. The filter sets, tables,
  signal handlers and template extensions take theirs from the same ports.
  The REST API names no filter set: `filter_set_wiring.py` (composition root) gives its
  view sets their `filterset_class` from `ready()`, and the webhook asks the job-dispatch
  port (`ports/job_dispatch.py`) whether a sync has an active job.
  `web_filter_set_wiring.py` does the same for the web views (`ready()` binds their filter
  sets last, after the job dispatch and web-job ports), and the buttons that queue jobs reach
  them through `ports/web_jobs.py`. `utilities/dependency_preview.py` holds the dependency
  preview the web layer and the job both use; the Kubernetes steps reach the device-file read
  and the ownership rules through `ports/device_files.py` and `ports/kubernetes_ownership.py`.
  Because `ready()` now imports `views.py` (with `forms` and `tables`), an import error there
  also stops workers and `migrate`, not only the web pages.

## Non-Negotiable Constraints

- Keep exactly one native Branching branch per sync.
- Keep the runtime matrix in [COMPATIBILITY.md](COMPATIBILITY.md) as the only
  declared one: NetBox `4.8.x` with `netbox-branching` `1.3.x` for 26.12.
- Never bypass pre-branch validation or mark an incomplete merge baseline-ready.
- Require an invoking user or persisted sync owner for every inventory-writing
  job; never substitute an arbitrary superuser for ObjectChange attribution.
- Keep post-merge ownership writes generation-guarded, serialized, and in the
  main schema.
- Preserve union/last-claim semantics across syncs and sources.
- Keep module bays in the branch-native inventory path.
- Do not add a second execution path or a second runtime state model.
- Keep normalization in NQE and object mutation in tested NetBox apply paths.
- Preserve `JobTimeoutException` identity through every worker exception
  boundary; never convert a worker deadline into an ingestion issue or ordinary
  fallback result.
- Never commit credentials, customer identifiers, network IDs, snapshot IDs,
  private communications, or raw support data.
- Create releases from a normal annotated version tag on validated `main` after
  live verification of repository controls. Keep version tags immutable and
  publish through the protected PyPI Trusted Publishing environment.
- Pair query, adapter, merge, ownership, and UI behavior changes with focused
  tests and operator/reference documentation.

The 2.6 architecture is complete only when the repository gates, independent
review, and customer-equivalent acceptance evidence in the release plan all
pass on the same final tree. Any new correctness, ownership, provenance, or
maintainability finding blocks release and is resolved in 2.6 rather than
assigned to a later version.
