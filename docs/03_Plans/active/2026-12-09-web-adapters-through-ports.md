# The web and change-control adapters read the domain through ports

## Goal

The 18 boundary violations "adapters must not import from domain dir" whose importer is `views.py`, `forms.py` or `change_control/branch_gate.py` leave the baseline (revised from 22: the four of `filtersets.py`, `api/change_serializers.py` and `api/change_views.py` are slice 6's): each import goes through a re-export port. Behaviour does not change.

## Constraints

- A re-export binds the same object; each import keeps its names, local names and place.
- `ports/validated_runtime.py` is held to exactly three names by slice 5's S26; it does not change.
- No file changes layer; the two new ports are layered `ports`.

## Touched Surfaces

- `forward_netbox/views.py`, `forms.py`, `filtersets.py`, `api/change_serializers.py`, `api/change_views.py`, `change_control/branch_gate.py` (import sources only).
- `forward_netbox/ports/change_values.py`, `ports/web_values.py` (new), `ports/diagnostics.py` (four names added).
- `project.json` (two entries), `baseline.json` (regenerated), `cycle-inventory.json` (regenerated), `plan-records.json`; `guards.json` unchanged (the combined gate count is set in its own change).

## Approach

A script rewrites each listed import's module to its port and adds the names to the ports; the import formatter then sorts the imports.

## Validation

- `python -m unittest <private test module>` and the rest of `scripts/tests`.
- `<private test module>` (port names are the domain's objects) and the full Django suite.
- The ratchet against the base: exactly the 18 edges leave; nothing else changes.

## Rollback

Revert the commits. Nothing is stored or migrated.

## Decision Log

- The three runtime-check names `views.py` reads that `ports/validated_runtime.py` lacks go to `ports/web_values.py`, so slice 5's sealed S26 is not touched.
