# Change control reaches Forward, and its Forward adapters reach back, through ports

## Goal

The change-control use cases no longer import the Forward workspace and prediction modules, and those two modules no longer import use cases, the change-control choices or the models directly. Behaviour does not change.

## Constraints

- No file changes layer, and no function with a broad exception handler leaves its file: the architecture ratchet and the job-timeout check key on both.
- `views.py`, `api/change_views.py` and `signals.py` are not edited and keep importing the same names from the two modules.
- Importing the workspace or prediction module still does not load the models: the models port is imported inside the functions that imported the models before.
- A test that patches a name on the workspace or prediction module, or patches `ForwardWorkspaceApi`, `actions._journal` or `predict.discard_prediction`, still takes effect: the wiring looks each function up when it is called.
- An empty registry refuses; it never imports the adapter or use case itself.

## Touched Surfaces

- `forward_netbox/ports/forward_workspace.py` (new, ports): what the use cases ask of the Forward workspace and prediction modules.
- `forward_netbox/ports/change_control.py` and `forward_netbox/ports/change_models.py` (new, ports): what the two modules need from the rest of the plugin.
- `forward_netbox/change_control/workspace_values.py` (new, domain): `WorkspaceOutcome`, `refuse`, `workspace_device_names`, `source_network`, `SCOPABLE_STATES`.
- `forward_netbox/change_control_wiring.py` (new, composition root), registered in `forward_netbox/__init__.py`'s `ready()`.
- `forward_netbox/change_control/{workspace,predict,runner,scope,validation,actions}.py`: imports only.
- `project.json` (five new layer entries), `ADR-rules.toml` (the domain policy for the new domain module), `baseline.json` and `cycle-inventory.json` (regenerated), `docs/00_Project_Knowledge/code-boundary-map.md`.

## Approach

Each changed function keeps its text; only the module it imports a name from changes, and `runner._api` builds the Forward API through `open_workspace_api`. The shared values move to the domain with their text and stay bound under their old names in the workspace module. `capabilities.py` keeps its import of the workspace module in this change, which on the original base the ratchet refused in the same change (the cycle would have shrunk and grown at once); on the adapter-groups base that reason no longer holds, but it stays so this change is unchanged, and a follow-up removes it.

## Validation

- `python -m unittest <private test module>` and the rest of `scripts/tests`, and `python scripts/check_harness.py --base <base>`.
- `invoke test-isolated`, which includes `forward_netbox.tests.test_change_control_ports` and every change-control test module.
- The architecture ratchet against the base branch: 13 boundary violations gone, none new; on the adapter-groups base the change-control cycle piece shrinks from 9 modules to 6 and no new module is on a cycle.

## Rollback

Revert the commits. Nothing is stored or migrated.

## Decision Log

- Not moving the workflow functions out of the two adapter files: the views import them by those paths, so a move would add edges from the views, and their broad handlers are recorded where they are.
- Not relayering `predict.py` to use cases, although it makes no Forward call of its own: the ratchet refuses a file that changes layer.
- The Forward client calls inside `ForwardWorkspaceApi` and `criteria.py` are left to the Forward client port.

Gate count: `adr gates --dry-run` counts 36 ADRs with a gate after this decision on the adapter-groups base (35 recorded there); `guards.json` `gate_lines` is raised from 35 to 36 to record it. This records the new gate and loosens nothing.
