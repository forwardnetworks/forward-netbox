# The settings forms and the ingestion page read the Forward client's values and the protecting-references check through ports

## Goal

`forms.py` stops importing `utilities/forward_api.py` and `views.py` stops importing `utilities/bulk_merge.py`: they read `ports/defaults.py`, `ports/forward_api.py` and `ports/branch_merge.py`, which already hold every name. The two boundary violations leave the baseline (76 to 74). Behaviour does not change for any call that succeeds; the one visible difference is stated in the ADR's Context.

## Constraints

- No port, wiring module, layer entry or other file changes: the only files that differ from the base under `forward_netbox/` and `` are `forms.py`, `views.py`, `baseline.json` and `plan-records.json`.
- Each import keeps its names, local name and place (module level stays module level).
- Slice 6's and F's files are not touched; `forms.py` imports F's names only through F's two existing ports.

## Touched Surfaces

- `forward_netbox/forms.py` (21 import statements), `forward_netbox/views.py` (one import statement).
- `baseline.json` (two entries removed), `plan-records.json`; `docs/00_Project_Knowledge/code-boundary-map.md` (one sentence).

## Order

Docs, code (OWN_HEAD), red (every final test byte, this family's code taken out; S01, S02, S10 and S11 fail there by reading), restore (no test file changes), then acceptance of the ADR and spec by an agent after a second agent has read them. `spec red` runs after the acceptance and names the red commit.

## Approach

A script rewrites each listed import's module and the import formatter's order is kept by hand (case-insensitive by module then name); the two baseline entries are removed and the result is compared with a read-only `analyze`.

## Validation

- `python -m unittest discover -s scripts/tests -p test_family_w2a_web_ui_ports.py` and the rest of `scripts/tests`.
- `<private test module>` and the full Django suite (forms and the ingestion page are covered by the existing view and form tests).
- `analyze` and the ratchet against the base: two boundary violations leave (76 to 74), nothing is added, cycles stay at 4 and dead exports at 28.

## Rollback

Revert the commits. Nothing is stored or migrated.

## Decision Log

- No new port and no port change: F's `ports/defaults.py` and `ports/forward_api.py` and slice 5's `ports/branch_merge.py` already hold the names, so no other slice's reviewer is needed for a port.
- The two edges are split from the other five edges of `views.py` and `jobs.py` because those need design decisions (see the architecture note).
