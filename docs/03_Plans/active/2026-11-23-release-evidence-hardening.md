# Release evidence hardening

## Goal

Make the release gate unable to pass without checking what it claims, after 3.0.18 shipped
a broken tag dropdown behind a green gate. Every number in a release authorization is parsed
from the leg that produced it; skips and zero-test runs fail the cut; the tagged tree is bound
to the gated tree; git errors are errors, not "no changes"; and the customer-name scan fails
closed.

## Constraints

- Nothing loosens: each change adds a failure condition and removes none.
- Edits to the gate files (`check_release_authorization.py`, `sensitive_content.py`,
  `check_sensitive_content.py`, `verify_release_provenance.py`) are reviewed on their own,
  and the scanner digests pinned in `verify_release_provenance.py` move in the same commit.
- No customer names, network ids, snapshot ids or hostnames in the repository.

## Touched Surfaces

- `scripts/release.py`, `scripts/release_evidence.py`, `scripts/release_inventory.py`,
  `scripts/release-legs.json`, `scripts/not_verified.py`, `scripts/check_release_authorization.py`,
  `scripts/check_harness.py`, `scripts/pre_push_gate.py`, `scripts/sensitive_content.py`,
  `scripts/check_sensitive_content.py`, `scripts/verify_release_provenance.py`, `tasks.py`.
- Release documents: `release-playbook.md`, `validation-matrix.md`.

## Approach

Per-leg begin and end markers in the gate output; a parser that reads each leg's own text;
a declared, ordered leg list that a test compares with `tasks.py`; a phrase-level check that
every "Not verified" item is covered by a journey or test, or owned by a named release owner;
`ls-remote` and git reads that fail on error; a pre-push gate that refuses unless HEAD is the
pushed commit and the tree is clean; and release documents checked for removed machinery and
for the tested runtime version.

## Validation

- `python -m unittest discover -s scripts/tests`; each new check was disabled once to confirm
  its test fails.
- Not verified: a release cut end to end with the new evidence rendering.

## Rollback

Revert the commits; each check is independent. The scanner digests revert with the scanner.

## Decision Log

- Phrase matching, not loose word matching, decides whether a "Not verified" item is covered:
  loose matching let any item look covered.
- The authorization checker accepts "0 failed" and the phrase "required journeys"; both were
  being read as contradictions or promises.

## Accepted risks

- a release cut end to end with the new evidence rendering: accepted by Craig Johnson
