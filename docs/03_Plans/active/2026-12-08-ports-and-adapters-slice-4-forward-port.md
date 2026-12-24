# Reach the Forward client through a port

## Goal

The use-case modules, the API views and three management commands no longer import the Forward client's facade (`utilities/forward_api.py`). They import the same names from a port, `forward_netbox/ports/forward_api.py`, which hands each call to the facade registered at start-up. The Forward constants they name live in `forward_netbox/defaults.py`. Behaviour does not change.

## Constraints

- Every caller keeps the names it imported, at the same place (top level or inside the same function), so a test that patches a name where the caller imported it keeps taking effect without being re-pointed.
- The port looks each function up on the facade when it is called, so a test that patches `utilities.forward_api.<name>` still reaches the callers that import inside a function.
- `utilities/forward_api.py` and every name it exports are unchanged; `forward_client_config.py` and `forward_api_impl.py` keep every name they bound, with the same values and types.
- An empty port refuses and never imports the facade itself; `ready()` fills it.
- `forms.py`, `models.py`, `views.py` and `change_control/` are not touched: their imports move in their own changes.

## Touched Surfaces

- `forward_netbox/ports/forward_api.py` (new, ports layer): the operations, the registry and one function per operation.
- `forward_netbox/__init__.py`: `ready()` registers the facade module.
- `forward_netbox/defaults.py` and `forward_netbox/ports/defaults.py`: 22 Forward constants, values unchanged.
- `forward_netbox/utilities/forward_client_config.py`, `forward_api_impl.py`: import the constants instead of defining them.
- 23 modules under `forward_netbox/utilities/`, `forward_netbox/api/views.py`, `forward_module_readiness`, `forward_pushdown_profile`, `forward_seed_ui_harness`: the import path changes; `network_maps` calls `forward_client(...)`.

## Approach

A mechanical path change in each caller, compared as a syntax tree with the commit before the change. The constants move with their values and types compared against the commit before. The port's functions take `*args, **kwargs` and pass them on unchanged.

## Validation

- `python -m unittest <private test module>` (structure, differential and port behaviour).
- `invoke test-isolated --test-label <private test module>` and the full Django suite, `invoke scenario-test`: run on the CI runners.
- Approved differences: a Forward failure's recorded raise site gains the port's frame (the outermost plugin frame can drop when the list was full); a patch of `utilities.forward_api.<name>` now also reaches top-level importers; a call before `ready()` refuses.

## Rollback

Revert the commits. Nothing is stored or migrated.

## Decision Log

- The facade module itself is registered rather than a new wrapper class, so no client code is written or moved and call-time lookup keeps the existing test patches working.
- The port offers only the names its callers import; the modules left for other changes add the names they need when they switch.

## Part 2: the client's own modules and one command

### Goal

`forward_api_impl.py`, `forward_client_config.py` and the APIC CIMC readiness command take the exceptions and the sync model from the existing ports (`ports/exceptions.py`, `ports/models.py`) instead of the domain modules, and `forward_client_config.py` decrypts the stored password through a new credential port, `forward_netbox/ports/credentials.py`, filled at start-up with the crypto module. Behaviour does not change.

### Touched Surfaces

- `forward_netbox/ports/credentials.py` (new, ports layer): one operation, `decrypt_secret`, a registry that refuses with a `RuntimeError` when empty, and a function that looks the implementation up when called.
- `forward_netbox/__init__.py`: `ready()` registers the crypto module in its own helper, before the Forward client port.
- `forward_netbox/utilities/forward_api_impl.py`, `forward_client_config.py` and `forward_apic_cimc_readiness_audit`: import lines only.
- `utilities/crypto.py` keeps its text and its frozen paths; migrations still import it directly.

### Validation

- `python -m unittest <private test module>`.
- `invoke test-isolated --test-label <private test module>` and `forward_netbox.tests.test_decrypt_client_password`, the full Django suite and `invoke scenario-test`: on the CI runners.
- Approved differences: an exception that leaves `decrypt_secret` unwrapped gains the port's frame; a patch of `crypto.decrypt_secret` now also reaches the client; a decryption before `ready()` refuses.

### Decision Log

- A separate credential port rather than reusing the model hooks: an adapter may not import the domain's hook module.
- `forward_client_errors.py` waited for part 3: two tests load it from its file with a stand-in package, so their loaders change with it.

## Part 3: the error translation

`forward_client_errors.py` takes its exceptions from `ports/exceptions.py` and the license-tier rules from a new `ports/license_tier.py` that re-exports the domain's two functions. The two tests that load the module from its file register the stand-in ports package and both port files. Part 2's record check is pinned to its own gate-file commit. Part 3's record check reads its base at ceffd52c, the merge of the writer-ports branch, which changed both records after 57930955. Boundary violations go from 109 to 107. Validation: `python -m unittest <private test module> <private test module> scripts.tests.test_forward_sdk_stream_failure`; `forward_netbox.tests.test_forward_client_errors` and `forward_netbox.tests.test_license_tier` on the CI runners. No approved difference.
