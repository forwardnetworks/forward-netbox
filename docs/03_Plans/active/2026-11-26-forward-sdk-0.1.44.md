# Pin forward-sdk 0.1.44

## Goal

The plugin installs and runs with forward-sdk 0.1.44, and the pin cannot land half done.

## Constraints

- The pin is exact and appears in four places that must agree.
- forward-sdk 0.1.44 is licensed FCL-1.0-ALv2, as 0.1.42 was (0.1.41 and earlier are MIT). The plugin stays MIT; the release owner accepted the licence for this version only.
- The lock is regenerated with the project's poetry, not edited by hand.

## Touched Surfaces

- `pyproject.toml`, `constraints.txt`, `poetry.lock`, `scripts/validate_sbom.py`: the pin.
- `scripts/forward_sdk_pin.py` (its table of published hashes), `scripts/tests/test_forward_sdk_pin_rules.py` and `scripts/tests/test_forward_sdk_stream_failure.py` (a stream failure is reported as a timeout or a connection failure, as before).

## Approach

A check reads the four sites and requires exactly 0.1.44, with the lock carrying the wheel and sdist hashes PyPI publishes. It also reads the plugin source and refuses an import from `forward_sdk.nqe.cells` or a `Hooks` subclass that annotates `on_request` or `on_response` with an httpx type, the two things 0.1.42 and later would break. The plugin's `UsageTrackingHooks` (unannotated) and its read of `error_info` are unaffected.

## Validation

- `python -m unittest discover -s scripts/tests -p "test_*.py"` and `python scripts/forward_sdk_pin.py 0.1.44`.
- `invoke test-isolated` on the usage-hooks, client-errors, client-factory and API-client tests, in an image built with the new pin.

## Rollback

Revert the four pin sites; nothing is stored or migrated.

## Decision Log

- 0.1.43 and 0.1.44 change how stream failures are raised: a failed body read is now a `ForwardTransportError` with the httpx error as its cause, which the plugin already translates by that cause. The plugin uses none of the four calls whose retries changed (`runFdbGarbageCollection`, `getHostCentricBlastRadiusReport`, `explainCommittedNqeQuery`, `explainNqeQueryAtPath`); its other writes (snapshot collection, change-set commit, workspace creation) are not among them.
- A check that refused any `Hooks` subclass or any use of `error_info` was rejected: the plugin does both, compatibly.
