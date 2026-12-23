# A wrapper that runs a command in a scratch folder and removes it

Publish commit: gate

## Goal

A command run through `scripts/scratch_run.py` leaves no temporary folder behind, however it ends.

## Constraints

- Only `TMPDIR` changes in the command's environment; its exit status is returned unchanged.
- A folder a command makes outside its scratch folder, with an explicit directory, is never removed.
- An interrupted run (SIGINT, SIGTERM, SIGHUP) stops the command, removes the folder and returns a non-zero status.

## Touched Surfaces

- `scripts/scratch_run.py` (new) and a private test (new). The wrapper decides whether `invoke harness-test` passes, so it joins the files that decide a release (`scripts/gate_surface.py`) and changes only with its tests and plan.

## Approach

The wrapper makes a folder, starts the command with `TMPDIR` set to it, waits, and removes the folder in a `finally`. A stop signal is forwarded to the command, which is killed if it does not end within fifteen seconds.

## Validation

- `python -m unittest <private test module>`.
- The whole suite through the wrapper: `python scripts/scratch_run.py -- python -m unittest discover -s scripts/tests -p "test_*.py"` leaves no folder in the outer temporary folder (the same suite without it left 1,434 in one run).
- Each part of the wrapper (the removal, `TMPDIR`, the exit status, the missing-command status, the signal forwarding) was disabled once and a test failed.

## Rollback

Delete the wrapper and revert the task that calls it. Nothing is stored.

## Decision Log

- Tests that leak are not edited one by one: the temporary folder is a process setting, so one wrapper covers every test, including ones added later.
