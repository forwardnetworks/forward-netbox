# Use cases read the plugin version from Django's app registry

## Goal

The fast-baseline runtime tuple and the health runtime summary stop importing the package root to read the plugin version, so the package root leaves the large import cycle. Behaviour does not change.

## Constraints

- `views.py`, `forms.py` and `jobs.py` are not edited; `jobs.py` keeps its import of `views.py` (a later change, which edits `views.py`).
- No file changes layer, no gate file changes, and the timeout baseline is untouched.
- The version returned is the plugin config class's `version`, read through the app registry's instance.

## Touched Surfaces

- `forward_netbox/utilities/fast_baseline.py` and `forward_netbox/utilities/health_summary_blocks.py`: one import removed, one attribute read changed (and `health_summary_blocks.py` imports `django.apps.apps`).
- `forward_netbox/tests/test_optional_plugin_versions.py`: its expected tuple reads `NetboxForwardConfig.version` instead of the removed `fast_baseline.forward_config` (same value).
- `baseline.json` (the cycle entry, regenerated), `cycle-inventory.json` (regenerated), `guards.json` (`gate_lines` 33 to 34 for the new decision's gate), `plan-records.json`.

## Approach

Replace `forward_config.version` and `NetboxForwardConfig.version` with `apps.get_app_config("forward_netbox").version`, which is the same class attribute read through Django's registry.

## Validation

- `python -m unittest <private test module>` and the rest of `scripts/tests`.
- `invoke test-isolated`, which includes `forward_netbox.tests.test_plugin_version_lookup`, `test_fast_baseline`, `test_fast_paths_subset_runtime`, `test_fast_paths_report_when_disabled`, `test_optional_plugin_versions`, `test_validated_runtime_is_declared_once`, `test_job_queue` and `test_log_export`.
- The architecture ratchet against the base branch: on the adapter-groups base the cycle piece of 11 that holds the package root shrinks to {`__init__.py`, `jobs.py`, `views.py`}; nothing else in the baseline changes.

## Rollback

Revert the commits. Nothing is stored or migrated.

## Decision Log

- Not adding a dependency-preview port for `jobs.py` now: the composition root would have to import `views.py`, which imports the package root, so it would make a new cycle; that needs `views.py` edited first.

Gate count: `adr gates --dry-run` counts 36 ADRs with a gate after this decision on the adapter-groups base (35 recorded there); `guards.json` `gate_lines` is raised from 35 to 36 to record it. This loosens nothing. Slices D and G also set 36 from the same base; whichever merges later sets the count the dry run then gives.
