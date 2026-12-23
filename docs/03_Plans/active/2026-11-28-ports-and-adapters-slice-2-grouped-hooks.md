# The rest of the model methods reach their code through grouped hooks

## Goal

The model module imports no use-case or adapter module. Behaviour does not change.

## Constraints

- Every model method keeps its name, arguments, decorators and place, so no caller, template or test changes.
- Each method does the same work in the same order and returns the same value.
- A hook group is filled in `ready()`; a group that is empty or lacks an operation refuses and never imports the implementation itself.
- A test that replaces a use-case function still takes effect: the implementation looks each function up in its module when it is called.
- Migrations and the frozen import paths do not change.

## Touched Surfaces

- `forward_netbox/model_hooks.py`: one group for each of nine use-case modules, with its operations, and the group registry.
- `forward_netbox/hook_wiring.py` (composition root): one implementation per group.
- `forward_netbox/__init__.py`: `ready()` registers every group.
- `forward_netbox/models.py`: the remaining calls into those nine modules go through the groups.

## Approach

Each direct call in a model method becomes the same call on its group, with the same arguments. The nine imports of use-case and adapter modules are removed, the Forward client class and the sync logger included.

## Validation

- `python -m unittest discover -s scripts/tests -p "test_*.py"` and `python scripts/check_harness.py --base <base>`.
- The whole model module is compared as a syntax tree with its text before the change, after replacing each direct call by its group call; the groups were converted one commit at a time, each compared this way for the groups done so far.
- `scripts/tests/test_model_hooks_groups.py`: an empty, incomplete or unknown group refuses, each group method calls the same name in its module, and start-up registers every group.
- Nine test patches moved from the model module to the module the hook calls, each to be broken once to show it takes effect.
- `invoke test-isolated`: the full Django suite, which is the real proof for these methods.

## Rollback

Revert the commits. Nothing is stored or migrated.

## Decision Log

- The methods stay on the models and are not moved to use cases: they are named by hundreds of callers, many tests and several templates, and a template cannot call a use case.
- One group per outer module, not one flat hook, so each group says which module it stands for.
