# Object permissions on NetBox 4.8 (issue #53)

## Goal

Non-superusers get exactly what their object permissions allow: change jobs can
be queued, sync buttons work without unrelated rights on the sync, the API and
pages show and act on permitted objects only, and jobs are readable only by
those who may view the object they belong to.

## Constraints

- No migration: `JobsMixin` adds a generic relation only.
- Management and system callers of the prune functions (no user) are unchanged.
- Edits stay local; another branch adds tenancy to the same files.

## Touched Surfaces

`models.py`, `views.py`, `api/views.py`, `api/serializers.py`, `jobs.py`,
`utilities/job_queue.py`, `utilities/scope_reconciliation.py`,
`template_content.py`, the operations guide, `tests/test_object_permissions_48.py`.

## Approach

Actions on a sync require `run_forwardsync` on the sync (as core's data source
sync requires its sync permission) plus the model permission. POST API actions
are restricted by `run`, not `add`; `force_allow` by `change`. Delete jobs
intersect their candidates with the job user's device permissions. Jobs bound to
an object use the `object` access class.

## Validation

`tests/test_object_permissions_48.py` as non-superusers, the full Django suite on
NetBox v4.8.0-beta1, `makemigrations --check`, `scripts/check_harness.py`.

## Rollback

Revert the commits. Jobs created meanwhile keep their access class.

## Decision Log

- Access class is defaulted in `enqueue_forward_job` from whether the job has an
  object, instead of editing every runner's `Meta`.
- `run_forwardsync` rather than `view_forwardsync` for the pages, to match the API.
