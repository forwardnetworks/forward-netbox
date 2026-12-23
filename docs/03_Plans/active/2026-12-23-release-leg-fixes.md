# Release leg fixes for 26.12.0

## Goal

The release legs that failed on NetBox 4.8.0-beta1 pass, with no check loosened.

## Constraints

- No check is loosened, skipped or re-baselined.
- A second tenant stays refused until the tenant backfill has run.

## Touched Surfaces

`development/Dockerfile`, `requirements-release.txt`, `poetry.lock`, `tasks.py`,
`scripts/validate_installed_routes.py`, `scripts/ui/journeys/13-support-bundle.mjs`,
`forward_netbox/utilities/validation_org_query.py` and its test.

## Approach

Move the two pins with advisories. Keep the upgrade gate's constraints file on NetBox 4.7. Let the
installed-route smoke source join the existing tenant. Wait for the sync page before reading it. Quote
the values the validation org query audit passes to a shell; issue #65 tracks the rest.

## Validation

`invoke package artifact-upgrade-test ui-test` passed with this diff applied on 6fe0fed5, several
commits earlier than the one that carries it; the full suite runs on the carrying commit.

## Rollback

Revert the commit; nothing here changes stored data.

## Decision Log

- In the validation org query audit, quoting replaces hand-written double quotes, which broke on shell characters and printed part of a
  value in the error.

## The validation query audit's unsaved source

`build_validation_org_query_source` left the password unencrypted on a source that is never saved, so
the audit run from credentials failed connection validation. It now encrypts it, with a test that
failed without the change. UI, syncs and saved sources are not affected. The full suites ran on the
commit before this one; this change is covered by its own test and the audit leg.
