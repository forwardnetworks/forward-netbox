# Release attestation of the evidence commit

Publish commit: gate

## Goal

A release carries a signed statement about the commit it was gated at, and the release script and the workflow check the tagged commit against it before anything is published. The check builds nothing, so it gives the same answer on the release machine and on the runner, and a refusal happens before a tag exists.

## Constraints

- The signing key stays outside every repository; the public key is a repository variable that the release only reads. Setting that variable is a separate, approved step.
- The workflow check stays after the build and cannot be skipped; publishing needs the build job.
- Gate files are changed here in one reviewed change and nowhere else in the same commit.
- No wheel or sdist hash is signed: a local build and a runner build are not byte-identical, so the artifact guarantee remains the existing identical-artifact publish check.

## Touched Surfaces

- `scripts/release.py`: `stage_authorize` signs; `stage_publish` and `stage_finish_unattended` refuse early; the pre-tag check refuses before the tag.
- `scripts/release_epoch.py` (new), `scripts/release_attestation.py` (new), `scripts/check_release_attestation.py`, `scripts/build_reproducible_distribution.py` (the command line now requires `--epoch`), `tasks.py` (`package` passes the epoch).
- `.github/workflows/release.yml`: the build uses the attested epoch; the attestation check follows the build.
- `scripts/gate_surface.py`: the new and newly relevant files join the gate surface.
- Tests: `scripts/tests/test_release_epoch_checks.py` (signing, verification, key variable, tag, command lines) and `scripts/tests/test_release_attestation_inputs.py` (what the release signs and refuses); the order of the release steps (the early check before the push, the signing inputs before the checkout, and the tag only through the attestation check) is checked from the driver's source in `scripts/tests/test_release_epoch_checks.py`.

## Approach

`stage_authorize` signs the evidence base (its hash, commit time as the build epoch, tree digest, the recorded evidence and the gate-tool version) after refusing when the evidence is missing, the gate-tool version is unset, or the evidence base is not the tree the gate covered. Before the tag, and in the workflow, the tagged commit is checked against that statement: signature, parent, epoch, packaged paths and tree digest. The public key is read from the repository variable with a read-only call. `stage_publish` and `stage_finish_unattended` run the same input check against HEAD first (the evidence, the gate-tool version and the tree digest), so those three refusals happen before anything is pushed. A missing signing key or repository variable is only seen later, after the production merge.

## Validation

- `python -m unittest discover -s scripts/tests -p "test_*.py"` from the repository root with the project virtual environment first on `PATH`.
- `python scripts/check_harness.py --base <base>` for the per-commit plan and gate-isolation checks.
- Real git repositories and real keys in the tests; a build tool that fails the test if called on the verification path. Each check named above was disabled once to confirm a test fails; the early refusals inside the publish and unattended-finish steps are covered by an order check on the driver's source, not by running those steps.

## Rollback

Revert this change. An attestation block left in a plan is then inert: nothing reads it, so there is nothing to re-sign. No repository variable is created or changed by this work. Until the public-key variable exists, a release stops after the production merge and before the tag, so the first release after this change needs that variable set first.

## Decision Log

- Signing hashes of locally built artifacts was rejected: the release machine and the runner compress differently, so the hashes would never match.
- Signing at gate time was rejected: release pull requests are squash-merged, so the evidence base is only known after the production merge.
- The public key is read from the repository variable, not the operator's environment, so a locally exported key cannot pass a check the workflow will refuse.
