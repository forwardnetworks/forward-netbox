# Give the models a hook for the work the framework asks of them

## Goal

The model module no longer imports the use-case code its delete, save and clean methods call, and no longer imports the three constants it names. Behaviour does not change.

## Constraints

- The framework still calls the same model methods with the same names and arguments, and each does the same work in the same order.
- Migrations and the frozen import paths do not change; `utilities.crypto` stays where it is.
- The hook is filled in `ready()` before anything saves, cleans or deletes a plugin model; an empty hook refuses and never imports the implementation itself.
- A test that patches a moved name keeps taking effect: the implementation looks each function up in its module when it is called.

## Touched Surfaces

- `forward_netbox/model_hooks.py` (new, domain): the hook's operations and its registry.
- `forward_netbox/defaults.py` (new, domain): `DEFAULT_MAX_CHANGES_PER_STAGING_ITEM`, `LATEST_PROCESSED_SNAPSHOT`, `DEFAULT_MAX_ROW_SHRINK_PERCENT`; the modules that held them import them from here, and the adapter through `forward_netbox/ports/defaults.py`.
- `forward_netbox/hook_wiring.py` (new, composition root): the implementation, wired in `forward_netbox/__init__.py`'s `ready()`.
- `forward_netbox/models.py`: the delete, save and clean methods of the change, source, sync, query-map and ownership querysets call the hook.

## Approach

Each model method keeps its name, signature and place in the class, and calls `model_hooks.get().<operation>` where it called the use case directly. Function-local imports of the use cases are removed. The implementation forwards every argument unchanged: the ownership release keeps `keep_device_tags`, and the operator lock keeps its wait time, read when the lock is taken.

## Validation

- `python -m unittest discover -s scripts/tests -p "test_*.py"` and `python scripts/check_harness.py --base <base>`.
- `invoke test-isolated`: the full Django suite, which is the real proof for delete, save and clean; the syntax-tree comparison does not cover the lock's wait argument or the guard import, which were read by hand and are exercised by the ownership-lock and delete tests.
- Each changed method was compared with its text before the change after replacing each direct call by its hook call.

## Rollback

Revert the commits. Nothing is stored or migrated.

## Decision Log

- The implementation is wired in the composition root, not in a use-case module: the branch-gate check is an adapter, which a use-case module may not import.
- The remaining thin delegating methods (summaries, enqueue and run, Forward client, merge) are not moved here; each later part names its methods and callers and searches the templates first.
