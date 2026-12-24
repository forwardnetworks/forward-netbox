# Background jobs follow NetBox 4.8 plugin patterns

## Goal

Sync and merge run through `JobRunner`, a job queued by a running job is its child, and
a completed job links to the page that shows its result.

## Constraints

- Job-time permission and tenant checks, the invoking user, the refusal of a job without
  a user, job names and job history are unchanged.
- `jobs.sync_forwardsync` and `jobs.merge_forwardingestion` stay the RQ entry points:
  jobs already queued or scheduled name them.
- `Job.parent`, `Job.source` and result URLs exist only on NetBox 4.8.

## Touched Surfaces

`forward_netbox/jobs.py`, `utilities/job_queue.py`, `layouts.py`, `__init__.py`, and
`tests/test_job_runner_patterns.py`.

## Approach

- `ForwardSyncJob` and `ForwardMergeJob` own their lifecycle: `handle` does not add
  termination or rescheduling around them.
- A context variable names the running job; `enqueue_forward_job` records it as parent,
  except for a scheduled or recurring occurrence.
- Result URLs are registered only for jobs whose stored result has a page, and only once
  completed and not skipped.
- `allocate_pks`: the only raw inserts are in the COPY/SQL and set-based merge engines,
  which are limited to NetBox 4.7 and so never run where allocators exist. A test fails if
  either is opened to 4.8 without asking for keys.

For a 4.7 backport: the three fields and the URL registration are guarded and simply do
nothing; nothing needs `allocate_pks` there.

## Validation

`invoke test-isolated` over the job-related test modules on NetBox v4.8.0-beta1,
the architecture analysis, `scripts/check_harness.py`, pre-commit on the changed files.

## Rollback

Revert the commits. No migration and no stored state.

## Decision Log

- Moving the entry points to `ForwardSyncJob.handle` was rejected: queued jobs would break.
- `JobRunner.handle` for sync and merge was rejected: it would terminate and reschedule
  jobs that already do both.
- Changing the gated SQL engines now was rejected: the change could not be run.

## Evidence (2026-12-22, NetBox v4.8.0-beta1)

- 17 job-related test modules: 425 tests, OK, 1 skipped. Run before the result-URL code
  moved into `layouts.py`.
- New test file and search batching tests on the final tree: 29 tests, OK.
- Architecture analysis: A+, 100. Harness check passed.
- `scripts/tests`: frozen paths and job-timeout boundaries, 11 tests, OK. The slice
  history tests did not finish within the time limit and were not run.
- The full Django suite was not run.
