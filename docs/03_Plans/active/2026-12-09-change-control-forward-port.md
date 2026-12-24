# The change-control modules import the Forward client through its port

## Goal

`change_control/criteria.py` and `change_control/workspace.py` stop importing the Forward client's facade (`utilities/forward_api.py`): the port `ports/forward_api.py` gains `resolve_nqe_query_reference`, and both modules import the port. The two boundary violations leave the baseline. Behaviour does not change for any call that succeeds; two differences are stated in the ADR's Consequences: a replacement of `resolve_nqe_query_reference` made after import now reaches `bind_criterion` (the port looks it up at call time), and an empty port registry would now give `bind_criterion` a `BindResult` error (its `except Exception` catches the refusal), which does not happen after start-up. How `workspace.py` uses the client object it is handed (`_sdk_client`, `_call_sdk`) is out of scope and unchanged.

## Constraints

- The port's new function has the shape of every other: `get().<name>(*args, **kwargs)` at call time, so a replacement on the facade still reaches the callers.
- Every statement in the two modules other than an import keeps its base text; each import keeps its local name and place.
- Slice 4's sealed test (a private test) is edited only in the two places the new operation needs (the `FUNCTIONS` tuple and S15's membership assertion) and goes through `spec amend` with a second reader; this slice does not confirm it.
- Slice 4's spec text is not edited.

## Touched Surfaces

- `forward_netbox/ports/forward_api.py` (one Protocol method, one function).
- `forward_netbox/change_control/criteria.py`, `workspace.py` (import sources only).
- a private test (the amendment above).
- `baseline.json` (two entries removed), `plan-records.json`; `project.json`, `guards.json` and `cycle-inventory.json` unchanged.

## Order

The commits were written docs, code, red, restore before the spec was accepted (acceptance waits for a second agent). That is acceptable: the red commit `07f6afe4` (the final test bytes, the code taken out; it supersedes `a8e03b7d` and `04d970e4`) is in history with the tests failing there, and `spec red` records it against the accepted spec afterwards (analyzer requires acceptance first, so the acceptance is a commit on top and the seal script runs after it).

## Approach

Add the operation to the port beside its neighbours, change the six import sources, amend slice 4's pins, drop the two baseline lines.

## Validation

- `python -m unittest discover -s scripts/tests -p test_family_fc_change_control_forward_port.py` and the rest of `scripts/tests`.
- `<private test module>` and the full Django suite.
- `analyze` and the ratchet against the base: two boundary violations leave; nothing is added.

## Rollback

Revert the commits. Nothing is stored or migrated.

## Decision Log

- Route through `ports/forward_api.py` (this plan) rather than `ports/change_control.py`: one path to the client, the one slice 4's decision 5 named.
