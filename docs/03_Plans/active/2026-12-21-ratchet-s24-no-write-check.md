# Ratchet S24 asserts that no write happened

## Goal

The ratchet's S24 check passes on this forge while still failing if the gate job's token can write.

## Constraints

- The check must not accept a write: a 2xx answer, or a probe branch that exists, still fails.
- A change to a gate test is read by two independent agent readers.

## Touched Surfaces

a private test, test S24 only.

## Approach

This forge answers HTTP 500, not 401, 403 or 404, to a branch create made with an Actions job token (found on forward-netbox-private#35, issue #30). No probe branch was created. For the push probe only, a 500 is accepted when the job token, which reads this repo (its main branch answers 200), gets 404 for the probe branch. All other probes and statuses are unchanged.

## Validation

The ratchet run on the PR that carries this change; the test with a fake 500 and an existing branch must fail (red proof by the reader).

## Rollback

Revert the commit.

## Decision Log

Alternative: add 500 to the accepted statuses. Rejected: it would also accept a 500 after a write that succeeded.
