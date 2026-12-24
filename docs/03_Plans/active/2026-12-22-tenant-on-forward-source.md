# A tenant on every Forward source

## Goal

Every Forward source belongs to one NetBox tenant, nothing runs without one, and a
deployment that used no tenants upgrades and keeps working. This is the foundation for
keeping each sync inside its tenant; on its own it isolates nothing.

## Constraints

- A single tenant behaves as before; only the required field is new.
- The migration is forward only for data: the reverse leaves the tenant on the rows.
- A downgrade after `forward_tenant_backfill` is unsupported; restore from a backup.
- This must not ship without the scoped lookups and scoped delete paths that follow it.

## Touched Surfaces

- Models and migrations 0070 to 0072: `ForwardSource.tenant`, `ForwardSync.tenant` with a
  deferred composite foreign key, the backfill record and `ForwardAdoptedRow`.
- `utilities/tenancy.py`, `utilities/change_log_proof.py`, `ports/tenancy.py`.
- Run refusals, the source form and serializer, the query helper lookups, scope tag names.
- `forward_tenant_backfill`, and `--tenant` on `forward_smoke_sync`.
- Every test and fixture that builds a source.
- `scripts/tenant_differential.py` and its reviewed difference file.

- Restricted surfaces: migration 0073 (names unique per tenant), `--tenant` on by-name
  commands, the scope report, support bundle, filter choices, routing release, and
  `docs/02_Reference/tenant-permissions.md`.

## Approach

The source holds the tenant and a sync copies it, held equal by the database. A change of a
source's tenant goes through `ForwardSource.save()`, which restamps what the change log
proves the source created, and what it adopted, in one transaction. A second tenant is
refused until the backfill is recorded complete for every source.

## Validation

- `invoke test-isolated --test-label "--parallel 4 forward_netbox.tests"` on NetBox 4.8.
- `python scripts/tenant_differential.py --base <before> --head <after>`.
- The architecture grade is unchanged.

- Two-tenant tests: `test_tenant_permission_paths`, `test_tenant_two_tenant_paths`,
  `test_tenant_review_fixes`; their guards were switched off once and each test failed.

## Rollback

Before the backfill has run, revert the release and restore the database backup. After
it, only the backup restore is supported.

## Decision Log

- The tenant rules live in one module rather than at each caller, so lookups and delete
  paths ask the same question.
- Backfill and reassignment stamp with `queryset.update`: a change-log entry from anyone
  but the sync would destroy the proof that the sync created the row.
- A VMware object carrying its sync's owner tag counts as that sync's when the change
  log is gone: in the backfill and reassignment, and, with one owning tenant, when a
  removal cascades to it. Otherwise an older install could never remove a VM.

## Review fixes (2026-12-22)

A review of the integrated head found, and this change fixes:

- A delete the merge withholds for another owner is recorded as skipped, so it no
  longer blocks the merge.
- The merge judges journal entries, FHRP group assignments and contact assignments
  with the row they belong to, when that row is deleted in the same merge.
- The smoke sync and UI seed commands find sources and syncs by tenant and name.
- Branch rows of a run are logged under the ingestion's request id.
- Rows without their own object permissions are counted through their parent, and
  the preserved-tag count covers only the sync's devices.
- The leftover report reads every source's VMware owner tag, and a run reads it once.

A held delete is not fed back into the refused-delete identities, so a later
diff-based run may not stage it again.
