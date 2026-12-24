# Accept the promoted release paragraph in the README runtime check

## Goal

`release.py --anchor` rewrites "release candidate" to "release" in the README
introduction. The runtime claim check only matched the candidate wording, so no
release could be promoted.

## Constraints

- The paragraph is still required and still checked for the tested runtime.

## Touched Surfaces

- `scripts/check_harness.py`
- `scripts/tests/test_readme_runtime_claim.py`

## Approach

Match the introduction with or without the word "candidate".

## Validation

The new test fails without the change and passes with it.

## Rollback

Revert the commit.

## Decision Log

- A gate change, reviewed on its own, ahead of the anchor commit.
