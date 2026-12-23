# Remove the last boundary edges, import cycles and unused names

## Goal

The architecture analyzer pinned for the release grades the plugin A+: no boundary violation, no import cycle, no rule error and no unused export. Behaviour does not change.

## Constraints

- No behaviour change: the same pages, buttons, jobs, filters, support-bundle fields and sync results.
- The web pages, the Kubernetes step and the writers reach their operations only after start-up has registered them, as every other port already does; an empty registration refuses.
- A test that read a moved name at its old place is re-pointed, with no assertion dropped; a sealed one goes through its own reviewed amend.
- Builds and tests run on seth-pc while the shared CI is paused (2026-12-16).

## Touched Surfaces

- `forward_netbox/views.py`, `forward_netbox/jobs.py`, `forward_netbox/__init__.py`, `forward_netbox/forms.py`.
- New: `forward_netbox/utilities/dependency_preview.py`, `person_objects.py`, `absence_quarantine.py`, `routing_owners.py`, `row_identity.py`, `row_devices.py`, `stale_row_models.py`; `forward_netbox/web_jobs_wiring.py`, `forward_netbox/web_filter_set_wiring.py`; `forward_netbox/ports/web_jobs.py`, `device_files.py`, `kubernetes_ownership.py`, `kubernetes_pod_rows.py`.
- The sync modules whose back edges or unused names change (`workload_state`, `query_fetch_execution`, `scope_reconciliation`, `device_cascade_delete`, `stale_row_cleanup`, `primary_ip`, `context_ip_copies`, `sync_reporting`, `sync_facade`, `sync_device`, `sync_routing_impl`, `apply_engine`, `apply_engine_bulk`, the Kubernetes and VMware apply modules, and the modules that lose unused names).
- Tests: two new scenario files, unsealed Django tests re-pointed, and the restated checks the record names.

## Approach

Recorded as the decision record. The dependency preview leaves the views; the four job buttons and the list filters are wired by the composition root; the Kubernetes step reads node roles, device files and pod-row filtering through ports; the sync ring's seven back edges become imports of leaf modules; the shared person-objects check moves out of the VMware module; 31 unused names are deleted; each new file gets a layer. Sequence: decision record and scenarios, red tests on the base, the code, the re-recorded baseline, the restatements.

## Validation

- The analyzer on the code head: A+ (100), and the ratchet's re-recorded baseline is empty.
- `scripts/tests` and the full Django suite on seth-pc show no failure that the base does not show; the new scenario tests fail on the base and pass on the head.
- `scripts/check_harness.py` and pre-commit pass.

## Rollback

Revert the commits. Nothing is stored or migrated.

## Decision Log

- Ports for the web jobs and the device-file read are new rather than added to the job-dispatch and Forward-client ports, whose operation lists are fixed by earlier sealed scenarios.
- The web filter sets get their own composition-root module rather than extending the REST one, which a sealed scenario holds to an exact list.
- This plan replaces the 2026-12-09 draft note on the remaining web-UI edges: every edge it listed is decided here.
