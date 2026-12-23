# The domain gets the job-timeout class from a registry and imports its shape enums by name

## Goal

`models.py` stops importing `rq`, and `utilities/diagnostics.py` stops importing `importlib`, so the tree has no import-policy error. Behaviour does not change.

## Constraints

- The two model methods keep their handlers' text, so the job-timeout boundary check still sees a prior handler named `JobTimeoutException`.
- The class caught is rq's own, registered from the composition root in `ready()`.
- No file changes layer; the domain policy for the new module equals the other domain policies.
- The slice 2b own-diff comparisons are pinned to the commit that merged slice 2b (a sealed-test amendment, its own commit, read by an independent agent).

## Touched Surfaces

- `forward_netbox/job_timeouts.py` (new, domain).
- `forward_netbox/models.py` (one import swapped, one statement added in each of two methods), `forward_netbox/utilities/diagnostics.py` (`_shape_module`), `forward_netbox/__init__.py` (`_register_job_timeouts` in `ready()`).
- a private test and the private decision record (the amendment).
- `project.json`, `ADR-rules.toml`, `baseline.json` (regenerated), `guards.json` (`gate_lines` 35 to 36 for this decision's gate), `plan-records.json`.

## Approach

A registry the domain owns, filled in `ready()`, as the model hooks already are; the two methods read it before their `try`. The two shape enums are imported with ordinary import statements chosen by name.

## Validation

- `python -m unittest <private test module> <private test module> scripts.tests.test_job_timeout_boundaries <private test module>` and the rest of `scripts/tests`.
- `invoke test-isolated`, which includes `forward_netbox.tests.test_job_timeout_registry`, `test_diagnostics_readback` and the tag-scope preview tests.
- The architecture ratchet against the base: import policy 2 to 0, two dynamic imports gone, nothing else changed.

## Rollback

Revert the commits. Nothing is stored or migrated.

## Decision Log

- Not an import-only change that has `ready()` rebind a global in `models.py`: the coordinator chose the spec amendment instead.

Gate count: `adr gates --dry-run` counts 36 ADRs with a gate after this decision (35 on the base); `guards.json` `gate_lines` is raised to 36 to record it. This loosens nothing.
