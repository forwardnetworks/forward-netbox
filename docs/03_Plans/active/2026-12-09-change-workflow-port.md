# The change page, the change API and the branch page reach the change workflow through a port

## Goal

`views.py`, `api/change_views.py`, `signals.py` and `template_content.py` stop importing the change-control workspace, prediction and branch-gate modules, and `change_control/capabilities.py` stops importing the workspace module: they read `ports/change_workflow.py` (new) and the two ports that already fit. The seven boundary violations leave the baseline. Behaviour does not change for any call that succeeds; the differences are stated in the ADR's Consequences (an empty registry now refuses, and `probe_capabilities`' own handler also catches a refusal of an empty workspace registry).

## Constraints

- No file changes layer, and no function with a broad exception handler leaves its file: the architecture ratchet and the job-timeout check key on both. The three new modules have no broad handler.
- Each port function is `get().<name>(*args, **kwargs)`; the wiring looks each function up in its module when it is called, so a test that replaces `workspace.create_workspace`, `predict.save_proposal` or `branch_gate.merge_gate` still takes effect.
- The six values move to the domain with their text and stay bound under their old names in `predict.py` and `workspace.py`.
- Slice G's two port Protocols and its change-control port keep their members (its S01 and S07 read them live), so the new operations go in a new port.
- Slice G's test is edited in the two places the ADR's decision 6 names, and only there; a second reader reads that edit as a restated gate.
- Slice 6's files are not edited beyond the import lines of `views.py` and `api/change_views.py` that name the three adapters.

## Touched Surfaces

- `forward_netbox/change_control/workflow_values.py` (new, domain), `forward_netbox/ports/change_workflow.py` (new, ports), `forward_netbox/change_workflow_wiring.py` (new, composition root), `forward_netbox/__init__.py` (`ready()` registers it).
- `forward_netbox/views.py`, `api/change_views.py`, `signals.py`, `template_content.py`, `change_control/capabilities.py`, `change_control/predict.py`, `change_control/workspace.py`: imports, the one call in `capabilities.py`, and the six moved definitions.
- `<private test module>` (S08's allowed set gains two ports, S18's reading point).
- `project.json` (three layer entries), `ADR-rules.toml` (one policy block), `baseline.json` (seven entries removed), `plan-records.json`; `guards.json`, `cycle-inventory.json` and the timeout baseline unchanged; `docs/00_Project_Knowledge/code-boundary-map.md`.

## Order

Docs, code (OWN_HEAD is `fece87c8`, which also holds slice G's test edit, entry for entry as ADR decision 6 lists them), red (every final test byte, this family's code taken out; S01, S02, S04, S06, S07, S08, S09, S17 and S19 fail there), restore (no test file changes), then acceptance of the ADR and spec by an agent after a second agent has read them. `spec red` runs after the acceptance and names the red commit.

## Approach

Move the six definitions with their text; add the port, the wiring and the registration; change the 33 import sources and the one call; edit the two assertions of slice G's test; remove the seven baseline entries and add the three layer entries and the policy block.

## Validation

- `python -m unittest discover -s scripts/tests -p test_family_pw_change_workflow_port.py` and the rest of `scripts/tests`, and `python scripts/check_harness.py --base <base>`.
- `<private test module>` and the full Django suite, which includes every change-control test module.
- `analyze` and the ratchet against the base: seven boundary violations leave (83 to 76), nothing is added, cycles stay at 4 and dead exports at 28.

## Rollback

Revert the commits. Nothing is stored or migrated.

## Decision Log

- A new port, not new operations on `ports/forward_workspace.py` or `ports/change_control.py`: slice G pins both to their members, and these operations are the web layer's workflow, not the use cases' Forward calls.
- The values move to the domain and are re-exported, as the other domain values are, instead of being reached through an operation: a page builds `PredictOutcome` and reads its class attributes.
- `refresh_snapshots`, `workspace_device_names` and `open_workspace_api` use the ports that already have them; no operation is added to those.
- Not relayering `predict.py` or `workspace.py` to use cases: the ratchet refuses a file that changes layer.
