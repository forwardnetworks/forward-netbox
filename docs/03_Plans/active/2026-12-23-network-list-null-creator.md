# Network list with a null creator

## Goal

A Forward network whose creator's account was deleted no longer stops the network list: source
validation, the network dropdown and change-control workspaces work for such an account.

## Constraints

forward-sdk stays at 26.12.0. Its `Network` model requires `creator` and `creatorId`, which Forward
sends as null or leaves out. Authentication, proxy, TLS, retry and error translation stay the SDK's.

## Touched Surfaces

`forward_netbox/utilities/forward_api_impl.py`, `forward_netbox/change_control/workspace.py`,
`forward_netbox/tests/test_forward_api.py`, `forward_netbox/tests/test_network_listing_null_creator.py`.

## Approach

`ForwardClient.network_rows()` reads the list with the SDK's `call("getNetworks")`, which returns
the JSON as sent. Both callers use it. A response that is not a list of objects is an error.

`networks.create_workspace` also parses a `Network`. It is left as it is: the new workspace's
creator is the calling user.

## Validation

The two test modules on NetBox 4.7.4 and 4.8.0-beta1; the new module fails without the change.

## Rollback

Revert the commit. No data or migration is involved.

## Decision Log

- Rejected: moving the SDK pin, which needs a new forward-sdk release first.
- Rejected: patching the SDK's model at import time, which changes it for every user of the process.
