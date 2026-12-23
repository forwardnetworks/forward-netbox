# Tenant permission paths

Every Forward source belongs to a NetBox tenant. To show each user only their own
tenant's data, the platform creates one `ObjectPermission` per user (not shared
through a group) with the constraint below for each model, where `<id>` is the
user's tenant id. The plugin does not create permissions or tenants.

A custom action (prune, release, apply, preview and the like) needs its own
permission, such as `run` on the sync, and acts only on rows the constraints
reach.

## Plugin models

| Model | Constraint |
| --- | --- |
| `forwardsource` | `{"tenant": <id>}` |
| `forwardsync` | `{"source__tenant": <id>}` |
| `forwardvalidationrun` | `{"sync__source__tenant": <id>}` |
| `forwardingestion` | `{"sync__source__tenant": <id>}` |
| `forwardmergeattempt` | `{"ingestion__sync__source__tenant": <id>}` |
| `forwardworkloadstate` | `{"sync__source__tenant": <id>}` |
| `forwardcontributorbaseline` | `{"sync__source__tenant": <id>}` |
| `forwardcontributorrelation` | `{"baseline__sync__source__tenant": <id>}` |
| `forwardcontributorrelationchunk` | `{"relation__baseline__sync__source__tenant": <id>}` |
| `forwardingestionissue` | `{"ingestion__sync__source__tenant": <id>}` |
| `forwardpreserveddevicetagassignment` | `{"device__tenant": <id>}` |
| `forwarddeviceidentity` | `{"sync__source__tenant": <id>}` |
| `forwarddevicetagclaim` | `{"sync__source__tenant": <id>}` |
| `forwarddeviceabsence` | `{"sync__source__tenant": <id>}` |
| `forwardmanagedvirtualcontext` | `{"virtual_context__device__tenant": <id>}` |
| `forwardvirtualparentclaim` | `{"sync__source__tenant": <id>}` |
| `forwardownershipreconciliation` | `{"sync__source__tenant": <id>}` |
| `forwardadoptedrow` | `{"sync__source__tenant": <id>}` |
| `forwarddeviceanalysis` | `{"sync__source__tenant": <id>}` |
| `forwardchange` | `{"source__tenant": <id>}` |
| `forwardchangeproposal` | `{"change__source__tenant": <id>}` |
| `forwardchangedevice` | `{"change__source__tenant": <id>}` |
| `forwardchangecriterion` | `{"change__source__tenant": <id>}` |
| `forwardchangeevidence` | `{"criterion__change__source__tenant": <id>}` |
| `forwardchangereview` | `{"change__source__tenant": <id>}` |
| `forwardchangecomment` | `{"change__source__tenant": <id>}` |
| `forwardchangecommentreply` | `{"comment__change__source__tenant": <id>}` |
| `forwardchangevalidationrun` | `{"change__source__tenant": <id>}` |
| `forwardchangevalidationresult` | `{"run__change__source__tenant": <id>}` |
| `forwardnqemap` | shared |
| `forwarddriftpolicy` | shared |
| `forwardchangepolicy` | shared |
| `forwardchangepolicyrule` | shared |
| `forwardchangeapprovalrule` | shared |
| `forwardchangevalidationpolicy` | shared |
| `forwardchangevalidationrule` | shared |
| `forwardmanageddevicetag` | shared |

`shared` means reference data: give every user `view` only; only an
administrator changes it.

## NetBox models

| Model | Constraint |
| --- | --- |
| `tenancy.tenant` | `{"id": <id>}` |
| `dcim.site`, `dcim.device`, `dcim.cable` | `{"tenant": <id>}` |
| `ipam.vrf`, `ipam.prefix`, `ipam.ipaddress`, `ipam.vlan`, `ipam.asn` | `{"tenant": <id>}` |
| `virtualization.cluster`, `virtualization.virtualmachine` | `{"tenant": <id>}` |
| `dcim.interface`, `dcim.module`, `dcim.inventoryitem` | `{"device__tenant": <id>}` |
| `extras.tag` (view and add) | `[{"name__startswith": "t<id>-"}, {"slug__startswith": "forward-"}]` |
| `core.job` (view) | `{"user": "$user"}` |

A job carries no tenant, so it is limited by who started it: `$user` is NetBox's
token for the signed-in user. On NetBox 4.7 job permissions alone decide who
reads a job, and a `core.job` view permission without this constraint lets a
user read every tenant's jobs, with their data, errors and logs, in the job
list, `/api/core/jobs/` and the Jobs tabs. Permissions add up, so no other
permission of the user may grant `core.job` more widely. On 4.8 a job of this
plugin also needs view on its object; give the same row there.

The row also hides from a user the jobs somebody else started on their own sync,
such as a run an administrator started: a link to one answers "not found". The
plugin's sync pages still show that run's results.

MAC addresses, FHRP groups and virtual chassis have no constraint path yet: they
are administrator-only, and the sync still manages them. So a user does not see
their own.

Manufacturers, device types, platforms, device roles and custom-field definitions
are reference data: `view` for all, changed only by an administrator.

## Branches are not a boundary

A netbox-branching branch is a copy of the schema and holds every tenant's rows.
The plugin cannot restrict it: give no user `view` or activate rights on a branch
they do not own.

## Unique values

NetBox keeps site names and slugs, VRF route distinguishers, ASNs and asset tags
unique across tenants, so two tenants cannot both own the same one; the sync
refuses the second with "held by another owner". Where you choose the value,
prefix it with `t<id>-`. Forward source and sync names are unique per tenant; a
management command that looks one up by name takes `--tenant`.
