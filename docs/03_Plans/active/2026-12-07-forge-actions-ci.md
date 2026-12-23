# Forge Actions CI for the private repository

## Goal

Every pull request and every push to main on the private forge runs the checks that can run in a container without a Docker daemon.

## Constraints

- Shell steps only; egress is the forge and the Python package index.
- No job takes a secret. Every job runs on pull requests, which could read it.
- The CI pool runs at most three pods at once.
- The pinned tool binary is checked by exact hash. The hash moved to the published bytes of the same version and commit, because rebuilds are not byte-identical.
- A missing prerequisite fails the job. A leg that cannot run is listed, never reported as passed.
- The workflow directory is never published.

## Touched Surfaces

The workflow directory of the private forge, one CI shell script under `scripts/`, and the list of paths left out of the published tree.

## Approach

First leave the workflow directory out of the published tree. This widens what the public scan skips, so it needs its own review. Then add the workflow and the script it calls: static checks, script tests, decision-record gates, the Django suite and the retry-scale run. Docker, browser and hosted-hook legs are listed as not yet enabled.

The customer-name scan is a release step, run where the name list is held, and is not run in CI. With it, CI also leaves out: the part of the private gate script that checks the private records (it requires the list), and these script tests, each named in the CI script and printed as not run: one of the scanner's command line, and 62 of publishing, which load the list before they reach what they check. This narrows what the script-test job covers. The decision-record gates job verifies every accepted spec except those binding one of those tests; each of those is printed as not run, and the `private` job verifies them on a push to main, with the exit status. A list entry that names no test fails the job. No gate script is changed to pass without the list.

A `private` job runs only on a push to main. It is the one job given the name list, as one step's environment, written to a mode-600 pattern file in the checkout and removed on exit. It runs the private gate script whole and every script test with no exclusion.

The Django suite runs with four parallel processes and fails on any skip that is not in the CI script's short list. The list names two skips besides the opt-in scale tests: the live Kubernetes scenarios (no cluster here) and the set-based MAC merge class, which the engine declines on NetBox 4.6.6 and later until it writes the widened search index.

## Validation

`bash -n` and `shellcheck` on the script and `yamllint` on the workflow. The first pool run passed the static and retry-scale jobs and failed the script tests: no passwd entry for the pod user (ssh-keygen), no name list (publishing tests), and one plan file naming the harness on a published path.

## Rollback

Delete the workflow and the script, and remove the added path from the publish list.

## Decision Log

- Rejected: dynamic file names in the workflow to avoid the public scan, because that evades the check instead of declaring the path private.
- Rejected: giving the name list to pull-request jobs.
- Rejected: leaving the CI variable set so the scanner skips its pattern-file requirement, because it would then pass on built-in patterns alone.
- Rejected: a placeholder pattern list, because the customer scan would then pass without scanning for any name.
- Chosen (2026-12-14): verify the specs that bind list-needing tests in the `private` job rather than leave the pull-request gates job red on every run; a red that is always red hides a new failure.
