# Remove the use-case and model imports of the job, view and signal modules

## Goal

No use-case module imports the job module or the view module, and the model module imports no signal module. Behaviour does not change.

## Constraints

- No behaviour change: the same jobs are queued with the same arguments, the same pages and support-bundle sections are built, and a sync or ingestion is protected from deletion in the same cases.
- Job entry points stay reachable by their dotted paths, so queued jobs and migrations still resolve.
- A test that replaces a moved name is re-pointed in a separate commit, with no assertion changed.
- The checklist's broad exception handlers re-raise the job timeout before swallowing an error, because the module now sits where the timeout-boundary check requires it.

## Touched Surfaces

- `forward_netbox/ports/` (new): a job-dispatch port holding the operations the use cases call, and a registry `ready()` fills from `jobs.py`.
- `forward_netbox/change_control/queueing.py`, `forward_netbox/utilities/stuck_recovery.py`, `forward_netbox/utilities/sync_facade.py`: call the port.
- `forward_netbox/utilities/operator_payloads.py` (new): the platform-restore, unmanaged-delete, ingestion-issue and cleanup-checklist helpers `views.py` held, with the constants and helpers they share. `views.py`, `bundle_diagnostics.py` and `explained_findings.py` import them from there.
- `forward_netbox/delete_guards.py` (new): the two delete guards and the lock they take, moved from `signals.py`; `models.py` imports them, and `signals.py` reaches them through `forward_netbox/ports/delete_guards.py`.
- Four Django test files re-pointed to the moved names; `scripts/tests/test_job_dispatch_port.py` and a Django test that start-up registered the port.

## Approach

Each moved function keeps its body; only its imports change from package-relative to the new location. The guards find the sync's ingestion model, and an ingestion's baseline model, through the instance's own relations, so the domain module imports no project module. The port's implementation looks each job function up in `jobs.py` when it is called, so a test that replaces one there still changes what the use cases run.

## Validation

- `python -m unittest discover -s scripts/tests -p "test_*.py"` and `python scripts/check_harness.py --base <base>`.
- `invoke test-isolated`: the full Django suite, with the jobs, validation, stuck-recovery, unmanaged-delete, platform-restore and cleanup-checklist tests run on their own as well.

## Rollback

Revert the slice's commits. Nothing is stored or migrated; the dotted job paths do not change.

## Decision Log

- A port for the two job classes `sync_facade.py` also imported was added after the first pass found those imports; the job-dispatch decision did not name them.
- The guards reach their models through the instance's relations rather than importing the model module, so the domain guard module adds no module to the import cycle.
- One behaviour difference is approved and recorded: the checklist's three broad handlers now re-raise the job timeout. They were reachable only from a request and the support-bundle build in views, where no job timeout is raised, so no run changes; the timeout-boundary check requires it of any module in `utilities/`.
- The proof of no other difference is a comparison of every moved definition with its pre-slice text as a syntax tree (private test), plus the full Django run; the two delete guards differ by an explicit, listed way of finding their models.
