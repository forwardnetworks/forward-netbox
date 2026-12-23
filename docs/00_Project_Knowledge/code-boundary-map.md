# Code Boundary Map

This map assigns production behavior to the modules that implement it in 2.6.

## Forward API Boundary

- Owner: `forward_netbox/utilities/forward_api.py`
- Responsibilities: authentication, NetBox proxy configuration, network and
  snapshot lookup, NQE pagination/diffs, async query polling, and error parsing.
- Required tests: proxy behavior, pagination, timeout/error conversion, snapshot
  selection, and redaction.

## Query Registry Boundary

- Owner: `forward_netbox/utilities/query_registry.py`, `query_binding.py`, and
  `forward_netbox/queries/`
- Responsibilities: shipped query discovery, imports, query IDs and repository
  paths, commit bindings, model registration, and query drift classification.
- Required tests: registry loading, import flattening, binding modes, drift
  classification, query contracts, and sensitive-content checks.

## Query Fetch Boundary

- Owner: `forward_netbox/utilities/query_fetch.py` and its focused fetch helpers
- Responsibilities: exact snapshot context, full/diff execution,
  bounded fetch concurrency, completion-order telemetry, parameterless diff
  enforcement, fallback, row-shape handoff, and model results.
- Required tests: one execution per map, full/diff parity, deterministic
  fallback, schema validation, and persisted fetch evidence.

## Workload Normalization Boundary

- Owner: `forward_netbox/utilities/workload_normalization.py`
- Responsibilities: use authoritative full device/interface workloads to
  exclude unrepresentable cable and OSPF-interface dependencies before branch
  planning, preserve exact existing cables, and select a deterministic
  one-cable-per-interface candidate graph.
- Required tests: scope completeness, missing parent coverage, existing cable
  preservation, deterministic candidate conflicts, routing interface aliases,
  and no filtering from partial/diff parent evidence.

## Durable Workload State Boundary

- Owner: `forward_netbox/utilities/workload_state.py`
- Persisted state: `ForwardWorkloadState` in `models.py`
- Responsibilities: canonical row identity, compressed checksummed full-query
  state, local upsert/delete derivation, successful-generation promotion,
  delete tombstones, enrichment-only model policy, and cross-sync/reference
  delete protection.
- Required tests: deterministic identity, payload corruption, parameter and
  contract reset, explicit and derived tombstones, peer/unseeded-peer delete
  protection, no-op promotion, successful merge promotion, and failed/staged
  non-promotion.

## Validation Boundary

- Owner: `forward_netbox/utilities/validation.py` and `model_validation.py`
- Responsibilities: source/sync configuration, migration-time retired-state removal,
  validation-run persistence, drift policy, and
  blocked-before-branch decisions.
- Required tests: invalid configuration, retired-key rejection, migration
  normalization, policy
  blocking, standalone preview/validation, and UI/API visibility.

## Branch Planning Boundary

- Owner: `forward_netbox/utilities/branch_budget.py`
- Responsibilities: dependency ordering, bounded progress units, change-density
  estimates, and fetch-contract reporting for a single target branch.
- Required tests: deterministic ordering/partitioning, delete-before-upsert
  requirements, budget telemetry, and fallback reporting.
- Constraint: a plan item is not a branch shard; every item in one sync targets
  the same branch.

## Branch Execution Boundary

- Owner: `forward_netbox/utilities/single_branch_executor.py`
- Staging primitive: `forward_netbox/utilities/plan_item_apply.py`; the branch
  change-log reads it measures with stay in
  `forward_netbox/utilities/branch_lifecycle.py`, reached through
  `forward_netbox/ports/unit_of_work.py`.
- NetBox writers' calls back into the use cases: through
  `forward_netbox/ports/writer_services.py` (wired in `writer_wiring.py`); the
  constants they share with `sync_reporting.py` and `sync_routing_policy.py` live in
  `forward_netbox/utilities/writer_constants.py` (domain), re-exported by
  `forward_netbox/ports/writer_constants.py`.
- Plain constants the use cases take from the NetBox writers (dependency-parent
  tables, routing comment keys, the VRF-absent sentinel and others):
  `forward_netbox/utilities/writer_shared_constants.py` (domain), re-exported to the
  writers by `forward_netbox/ports/writer_shared_constants.py`; the apply-engine model
  tables (bulk-ORM and COPY/SQL model sets, adapter blockers, classifications):
  `forward_netbox/utilities/apply_engine_tables.py` (domain), re-exported to the engine
  decision by `forward_netbox/ports/apply_engine_tables.py`.
- Use cases' calls into the NetBox writers, one port per writer family (wired in
  `writer_wiring.py`): the core models (`sync_core_models.py`: site, manufacturer,
  platform, device role, device type) through `forward_netbox/ports/core_model_writer.py`;
  the cables (`sync_cable.py`) through `forward_netbox/ports/cable_writer.py`; the
  device and virtual-chassis rows (`sync_device.py`) through
  `forward_netbox/ports/device_writer.py`; the interface, MAC-address and tagged-item rows
  (`sync_interface.py`) through `forward_netbox/ports/interface_writer.py`; the
  FHRP-group, IP-address, prefix, VLAN and VRF rows (`sync_ipam.py`) through
  `forward_netbox/ports/ipam_writer.py`; the BGP, OSPF and peering rows
  (`sync_routing_impl.py`, also re-exported by the `sync_routing.py` facade) through
  `forward_netbox/ports/routing_writer.py`; the bulk ORM writers, lookup-key builders and
  branch change emitter (`apply_engine_bulk.py`) through
  `forward_netbox/ports/bulk_apply.py`; the lookup, upsert and shared row helpers
  (`sync_primitives.py`) through `forward_netbox/ports/row_store.py`; the health page's
  copy-SQL runtime check (`apply_engine_decision.py`) through
  `forward_netbox/ports/copy_sql_runtime.py`; the engine decision and its summary
  (`apply_engine.py`) through `forward_netbox/ports/apply_engine_selection.py`; the DLM rows
  (`sync_dlm.py`) through `forward_netbox/ports/dlm_writer.py`; the inventory-item and
  module rows (`sync_inventory_module.py`) through
  `forward_netbox/ports/inventory_module_writer.py`; the guard-trigger SQL
  (`device_guard_triggers.py`) through `forward_netbox/ports/device_guard_triggers.py`;
  the sync-created type census (`sync_created_types.py`) through
  `forward_netbox/ports/created_types.py`; and the optional-plugin registry
  (`plugin_integrations/`) through `forward_netbox/ports/plugin_integrations.py`.
- Responsibilities: provision exactly one branch and one ingestion, stage all
  dependency phases, preserve manual review, and hand auto-merge to the custom
  merge path.
- Required tests: validated workload before provisioning, one-branch identity, phased
  staging, branch-native bulk ObjectChanges, module-bay creation, manual review,
  and auto-merge.
- Construction and ingestion bookkeeping:
  `forward_netbox/utilities/executor_base.py`.

## Fast First-Baseline Boundary

- Selection, preflight, locks, transaction, and attestation:
  `forward_netbox/utilities/fast_baseline.py`.
- Versioned set-based model specifications:
  `forward_netbox/utilities/fast_baseline_models.py`.
- Direct plan-item primitive: `run_item_direct_to_main()` in
  `forward_netbox/utilities/plan_item_apply.py`.
- Responsibilities: explicit disabled-by-default selection, exact runtime/model/
  row-shape admission, empty-destination and hook proof, transaction-time
  mutable recheck, atomic target plus durable-state finalization, and auditable
  declaration of omitted branch evidence.
- Required tests: every eligibility guard, no-mutation preflight, atomic fault
  rollback, target/side/state paired equivalence, attestation visibility, and
  ordinary-branch fallback before DML.
- Constraint: this is only a first-full-baseline exception. It admits only the
  versioned CVE normalization tombstones proven to be physical no-ops on an
  empty target; all other deletes and all incremental work reject. It never
  changes engines after target DML.

## Merge Boundary

- Owner: `forward_netbox/utilities/merge.py`, `bulk_merge.py`, `merge_flow.py`
  (the merge flow of one ingestion), and `ingestion_merge.py` (signal
  suppression, the job-schedule transaction, merged-branch cleanup)
- Responsibilities: collapse and dependency-order ObjectChanges, batch apply,
  per-object savepoint fallback, issue capture, progress, strict partial-merge
  failure, retry counters, branch lifecycle, baseline advancement, and cleanup.
- Required tests: create/update/delete order, idempotent retry, partial failures
  retain a ready branch, no baseline on incomplete merge, branch cleanup only on
  success, and parent-created module bays satisfy duplicate side-effect changes.

## NetBox Adapter Boundary

- Owner: `forward_netbox/utilities/apply_engine.py`, `apply_engine_bulk.py`,
  `bulk_delete.py`, `sync.py`, `sync_runner_adapters.py`, `sync_primitives.py`,
  and model-family modules such as `sync_inventory_module.py`
- Responsibilities: apply-engine selection, batched mutation and matching
  branch ObjectChange/ChangeDiff evidence, Collector-safe batch deletion,
  row-level lookups and coalesce identity, dependency failures, model-specific
  fields, and exceptional module/module-bay or destructive side effects.
- Required tests: each model contract, ambiguity handling, field bounds,
  dependency skips, delete safety, bulk/adapter parity, and branch visibility.

## Ownership Boundary

- Owner: `forward_netbox/utilities/ownership.py` and `post_sync.py`
- Domain producers: `scope_reconciliation.py`, `vsys_parent.py`, and post-sync
  jobs in `forward_netbox/jobs.py`
- Persisted state: `ForwardManagedDeviceTag`, `ForwardDeviceTagClaim`,
  `ForwardManagedVirtualContext`, `ForwardVirtualParentClaim`,
  `ForwardOwnershipReconciliation`, and `ForwardDeviceAbsence` in `models.py`
- `ForwardDeviceAbsence` is the one row in this boundary that uses `CASCADE`
  rather than `PROTECT`. It records how long a device has been missing from the
  Forward result so the orphan prune can distinguish a maintenance window from a
  decommissioning; bookkeeping about a device must not be able to pin it.
- Responsibilities: persist pending work before queueing, guard exact ingestion
  generations, serialize cross-source writes, replace per-sync claims,
  materialize the union of current claims, preserve conflicts as evidence, and
  release ownership on sync/source deletion.
- Required tests: non-branchable migrations, same-snapshot generation ordering,
  stale-worker no-op/catch-up, concurrent last-claim release, shared claims,
  parent conflict failure, pre-existing VDC preservation, deletion cleanup, and
  audit failure modes.

## Plugin State Boundary

- Owner: `forward_netbox/models.py`
- Responsibilities: sources, syncs, ingestions, validation, model results,
  issues, ownership rows, analysis rows, and thin job/merge entrypoints.
- Required tests: lifecycle transitions, deletion guards, model constraints,
  permissions, serialization, and migrations.

## Job Boundary

- Owner: `forward_netbox/jobs.py`, `utilities/job_queue.py`, and
  `sync_orchestration.py`
- Responsibilities: sync/merge job entrypoints, state/failure capture,
  transaction-safe Redis dispatch, post-merge pending registration and overlay
  queueing, stale-overlay catch-up, and scheduled work.
- Required tests: duplicate queue guards, merge error states, pending-before-
  enqueue ordering, stale overlay replacement, failed reconciliation evidence,
  and no overlay completion after incomplete merge.

## UI/API Boundary

- Owner: `forward_netbox/views.py`, `forms.py`, `api/`, templates, tables, and
  filtersets
- Responsibilities: native NetBox workflows, permissions, branch/ingestion
  actions, drift and health views, issue visibility, and sanitized support
  bundles.
- Required tests: forms, API actions, permissions, support payloads, health and
  drift rendering, ownership-incomplete presentation, and UI harness coverage
  for changed workflows.

## Health Diagnostics Boundary

- Owner: `forward_netbox/utilities/health.py`, `drift_report.py`, supporting
  summary modules, log export, and `forward_ownership_audit`
- Responsibilities: read-only runtime/configuration evidence, query bindings,
  latest validation and ingestion state, merge counts/issues, ownership
  finalization, branch migration readiness, and actionable recovery guidance.
- Required tests: no implicit live Forward calls on render, aggregate-only
  ownership evidence, support-bundle redaction, audit exit status, and drift
  refusal while merge or ownership work is incomplete.

## Model Hooks And Ports Boundary

- Owner: `forward_netbox/model_hooks.py`, `defaults.py`, `delete_guards.py`,
  `hook_wiring.py` and `forward_netbox/ports/`
- Responsibilities: the models call the work the framework asks of them (the
  branch-gate check on delete, ownership release, secret encryption, model
  checks) through the hook in `model_hooks.py`, which `hook_wiring.py` fills in
  `ready()`; the use cases reach background jobs through `ports/job_dispatch.py`.
  The change-control use cases reach the Forward workspace and prediction
  adapters through `ports/forward_workspace.py`, and those adapters reach the
  journal, the capability cache and the change models through
  `ports/change_control.py` and `ports/change_models.py`; both registries are
  filled from `change_control_wiring.py` in `ready()`.
  The web views, forms, filtersets, the change API and the branch gate read the
  domain's names through re-export ports (`ports/models.py`, `choices.py`,
  `exceptions.py`, `diagnostics.py`, `validated_runtime.py`, `change_values.py`,
  `web_values.py`; the decision record). The change page, the change API, the delete
  signal and the branch page reach the workspace and prediction steps and the
  branch gate through `ports/change_workflow.py`, filled from
  `change_workflow_wiring.py` in `ready()`; the values they read live in
  `change_control/workflow_values.py`.
  The settings forms read the Forward client's plain values through `ports/defaults.py`
  and `get_snapshots` through `ports/forward_api.py`, and the ingestion page reads the
  protecting-references check through `ports/branch_merge.py`.
  The domain imports no use-case or adapter module.
  The management commands and `jobs.py` take the domain's models, choices, exceptions, diagnostics helpers and the
  validation-org query helper from re-export ports (`ports/models.py`,
  `ports/choices.py`, `ports/exceptions.py`, `ports/diagnostics.py`,
  `ports/validation_org_query.py`), not from
  the domain modules. The REST API (`api/`) and GraphQL modules do the same, and take
  the change-control choice sets and `branch_blocker` from `ports/change_control_choices.py`
  and `ports/branch_link.py`.
  `filtersets.py`, `tables.py`, `signals.py` and `template_content.py` take theirs
  from the same ports.
  The REST API's 18 view sets get their filter sets from `filter_set_wiring.py`, which
  `ready()` runs (before that their `filterset_class` is `None`), and the webhook asks
  `ports/job_dispatch.py` whether a sync has an active job: `api/` imports neither
  `filtersets.py` nor `jobs.py`.
  `web_filter_set_wiring.py` does the same for the web views (`ready()` binds their filter
  sets last, after the job dispatch and web-job ports), and the buttons that queue jobs reach
  them through `ports/web_jobs.py`. `utilities/dependency_preview.py` holds the dependency
  preview the web layer and the job both use; the Kubernetes steps reach the device-file read
  and the ownership rules through `ports/device_files.py` and `ports/kubernetes_ownership.py`.
  Because `ready()` now imports `views.py` (with `forms` and `tables`), an import error there
  also stops workers and `migrate`, not only the web pages.
- Required tests: an empty hook or port refuses and never imports its
  implementation, each hooked model method keeps its name and arguments, and a
  test that replaces a moved function still changes what runs.
