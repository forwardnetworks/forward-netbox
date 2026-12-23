# The change-control use cases split their import cycle

## Goal

The six-module change-control cycle (actions, events, queueing, state_machine, status, validation) leaves the baseline: the journal write moves to `change_control/journal.py` and the validation gates to `change_control/validation_gates.py`. Behaviour does not change.

## Constraints

- Moved code keeps its base text; the old modules keep binding the names their callers and tests read (`actions._journal`, `validation.policies_for`, `score_results`, `run_is_current`, `validation_blockers`).
- No caller outside the four changed modules changes; slice G's wiring and ports are untouched.
- No dead export is decided here (the change-control dead exports are a later pass).

## Touched Surfaces

- `forward_netbox/change_control/actions.py`, `validation.py`, `queueing.py`, `state_machine.py` (moved definitions out, import sources).
- `forward_netbox/change_control/journal.py`, `validation_gates.py` (new, usecases).
- `project.json` (two entries), `baseline.json` and `cycle-inventory.json` (regenerated), `plan-records.json`; `guards.json` unchanged (the combined gate count is set in its own change).

## Approach

Cut the definitions into the new modules, bind them back under the old names, point the three closing imports at the new modules, sort imports, regenerate the records.

## Validation

- `python -m unittest discover -s scripts/tests -p test_family_c6_change_control_cycle.py` and the rest of `scripts/tests`.
- `<private test module>` and the full Django suite (including `test_change_control_close` and `test_change_control_validation`, which replace `actions._journal` and `validation.policies_for`).
- The ratchet against the base: the cycle and one dead export leave; nothing is added.

## Rollback

Revert the commits. Nothing is stored or migrated.

## Decision Log

- `validation.py` re-binds `run_is_current`, so the name its importers could read stays and the moved definition is not a new dead export; the dead-export record loses `validation.py:run_is_current` as a result. Carried to the change-control dead-export pass by name: `run_is_current` (now `validation_gates.py`, bound back in `validation.py`) is read by nothing outside `validation_gates.py`; decide it there.
