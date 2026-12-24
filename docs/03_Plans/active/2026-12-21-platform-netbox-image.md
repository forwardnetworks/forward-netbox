# Platform NetBox image

## Goal
One baked NetBox 4.8 image with the Forward plugin for the Skyforge platform (skyforge#760), so the pod installs nothing at start.

## Constraints
- Upstream base by digest; dependencies by hash; wheel only, no source tree.
- Postgres and Redis are the platform's; the image carries neither.
- The image files are left out of the public export.

## Touched Surfaces
The image Dockerfile and its hashed requirements, under scripts/, and the two hook scripts the chart's Jobs run (branch migrate, schema reconcile) with a test.

## Approach
The builder job (forge-ci) puts the wheel built from the merged commit on main next to the image files and builds with kaniko. The chart pins the pushed digest.

## Validation
Not built yet: this change adds the files only. The first builder run is the check: the build fails on a hash mismatch or an unmet dependency (`uv pip check`). A start of NetBox with the plugin belongs to the rehearsal before the roll.

## Rollback
Delete the image files; nothing consumes them until the builder job exists.

## Decision Log
Install at start was rejected for the end state: the pod would depend on the registry at every start.
The hook scripts moved from the chart into the image: the chart had excluded them from its package, so its Jobs ran an empty script and passed, and its release record has no room for them.
