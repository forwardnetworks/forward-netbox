# Release evidence hardening: the gate files

Publish commit: gate

## Goal

The files that decide whether a release passes change in one commit that is reviewed on its
own, apart from the other half of the release evidence hardening.

## Constraints

- Each change adds a failure condition and removes none, with one stated exception: the removed-leg check now passes on the change that first introduces the gate surface (see the Decision Log).
- A gate file changes only with its tests, documentation and plan notes.
- No customer names, network ids, snapshot ids or hostnames in the repository.

## Touched Surfaces

- The release authorization, harness, sensitive-content, pre-push, provenance, evidence,
  inventory, attestation and gate-surface checks under `scripts/`, with `scripts/release-legs.json`.
- Their tests under `scripts/tests/`, and the release playbook and validation matrix.

## Approach

As the release evidence hardening plan describes. This note covers the gate half of that work;
the other half is the release driver, the frozen-paths check and the task changes.

## Validation

- `python -m unittest discover -s scripts/tests -p "test_*.py"` from the repository root.
- `python scripts/check_harness.py --base <base>` for the per-commit plan, gate-isolation and removed-leg checks.
- `scripts/tests/test_harness_gate_surface_first_use.py` for the first-introduction exception and its limits.

## Rollback

Revert the gate commit. Nothing is stored or migrated.

## Decision Log

- Publishing the gate files together with the other changes was rejected: a gate edit is
  reviewed on its own.
- One check is loosened. The removed-leg check compares with `scripts/release-legs.json` on the base and refused when the base lacked it, so the change that first adds that file could never pass. It now passes only when the base has neither `scripts/release-legs.json` nor `scripts/gate_surface.py`. A base with either one, or one that cannot be read, is compared or refused as before, and gate isolation still applies. Known limit: a stale base from before the introduction also passes the removal comparison, so the base is fetched before the check is trusted.
