# Run the script tests in a scratch folder

Publish commit: gate

## Goal

`invoke harness-test` leaves no temporary folders behind.

## Constraints

- The suite, its selection and its pass or fail result are unchanged.
- This is a change to `tasks.py` and is reviewed on its own.

## Touched Surfaces

- `tasks.py`: `harness-test` runs the same `unittest discover` command through `scripts/scratch_run.py`.

## Approach

The command is prefixed by `python scripts/scratch_run.py --`. Nothing else in the task changes.

## Validation

- `python -m unittest discover -s scripts/tests -p "test_*.py"` and `python scripts/check_harness.py --base <base>`.
- The suite through the wrapper left no folder in the outer temporary folder and passed (1,120 tests).

## Rollback

Revert the one change in `tasks.py`.

## Decision Log

- The task stays a single command line so a failing suite still fails the task with the same output.
