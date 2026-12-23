# Release route: authorize, tag and merge

## Goal

One private command takes a release from gate to tag and merge, and a person or the forge-ci pipeline can drive it.

## Constraints

- Nothing of the private tooling in a public repository: its name and its paths are scanned before any push.
- The signing key stays outside the repositories and is never printed.
- The private release driver script under `scripts/` is a gate file; its change is reviewed separately.

## Touched Surfaces

the private release driver and its order helper under `scripts/`, their tests, `scripts/check_release_attestation.py` (called, not changed), the release runbook.

## Approach

Wire `authorize`, `tag` and `merge` to the existing adapters and checks one step at a time, each with a fake remote and a fake signer in tests; add the remote name to the command's configuration; add the pre-push scan.

## Validation

the private spec verification (the private tool), `python -m unittest discover -s scripts/tests`, the private gates script under `scripts/`.

## Rollback

The old public release flow stays available; remove the wiring to fall back to it.

## Decision Log

- Rejected: wiring the steps inside the public `scripts/release.py`, which is a public file and must not carry the private flow.
