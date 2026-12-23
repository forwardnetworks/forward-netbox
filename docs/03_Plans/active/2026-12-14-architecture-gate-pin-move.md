# Implementation Plan: moving the architecture analyzer's pin

## Goal

The architecture ratchet accepts a change that only moves the analyzer pin when three things
hold. The new baseline is what the new build derives from the base tree. The old build is clean
at the base. Both builds match their published records. Every other change is judged as before,
by the base branch's scripts, from a `pull_request_target` workflow that runs nothing from the
change.

## Constraints

- This loosens a gate on purpose. It needs two
  readers, neither of them the author.
- Tests come first, written from the accepted spec (29 scenarios), and are committed failing. The
  red record is made on a CI VM.
- Builds and tests run only on the CI VMs. The fixtures use fake analyzer builds, a local package
  registry and a local copy of the analyzer's repository. Only S24 and S26 reach the network:
  they read the forge.
- The gate job has `contents: read` and one more credential: read-only on the analyzer's
  repository, made by the platform's credential owner and recorded where such credentials are.

## Touched Surfaces

- The ratchet script:
  - the pin-move path (decisions 2 to 5);
  - the agreement of the pin records (decision 1);
  - the `analyze` and rule-file checks (decision 6);
  - `--root`.
- The CI job script, new here (PR #12 extends it): a job that resolves the pinned build, and the `ratchet` gate job.
- The guards script: accepts the sha256 and URL keys, and leaves a pin move to the ratchet.
- `.forgejo/workflows/ratchet.yml`: the `pull_request_target` workflow.
- The guards record: names the current build by sha256 and URL.
- One new test file, with one test per scenario; a scenario with several givens runs each as
  a subtest in a fresh fixture.

## Approach

1. Red: write the new test file and commit it failing. S08, S09, S12 and S28 held before any
   code, so they become guards.
2. Implement the ratchet, the CI job script, the guard keys and the workflow. Record the current
   build's registry checksum and package URL.
3. Verify the spec on a CI VM. S15, S24 and S26 must also pass on a real run after merge.

## Validation

- The red and guard records, and the spec verification, on a CI VM.
- The new test file on a CI VM, at the red commit (every test fails on an assertion except
  the four guards) and at the head (everything passes except the live-only S24 and S26).
- After merge: the first pull request shows the ratchet running from the base
  (`pull_request_target`), and main's protection names its exact context.

## Rollback

Revert the merge. The pin itself does not move in this change.

## Decision Log

- The CI job script is created here with only the pin and the ratchet gate, rather than waiting
  for PR #12, because PR #12 needs the pin move first. PR #12 rebases onto this change.
- The gate job runs no spec verification or test of the change, because those execute the
  change's code (decision 7).
- `.forgejo/` becomes a private path for the public-word scan: workflow files call the private
  gates and name internal hosts.
- Second-reader changes (round 1):
  - Decision 1, "only a build the analyzer project published", is now enforced. The URL must name the package `forge-ci-tools`, a version named after the record's commit, and the analyzer file. The registry must also record forge-ci's publisher as the uploader. Another package of the same registry is refused, and so is a build that anyone with package-push uploaded (S16 variants).
  - The ancestry is read before any build is fetched or run, so a build off the analyzer's main never runs (S18 variant).
  - Every analyzer build runs with the job's credentials removed from its environment. A fake build records any credential it can see, and every fixture run checks that it saw none.
  - The git credentials reach git only through `GIT_CONFIG_*` in the environment of the one command that needs them, never on a command line, and are masked.
  - S24 and S26 run in the gate job as a probe step from the base's copy of the test, on the job's own tokens. S26 reads main's required contexts from the branch endpoint, which any reader can see, so no admin credential is needed.
  - Bootstrap: main has no ratchet workflow yet, so no gate judges this change. Its merge rests on the two readers and the CI VM runs named in the merge record.
