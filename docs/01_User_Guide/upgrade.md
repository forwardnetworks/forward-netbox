# Upgrade and Rollback

This plugin pins hard minimum NetBox and `netbox-branching` versions per release
(see the compatibility matrix in the top-level README). Always confirm the target
plugin version supports your NetBox version before upgrading.

## Before you upgrade

1. **Back up the NetBox database.** The plugin's sync engine performs
   inventory-wide writes, and an upgrade applies schema migrations. A restorable
   database backup is the supported rollback path (see [Rollback](#rollback)).
2. **Quiesce syncs and branches.** Let in-flight Forward syncs finish, then merge
   or discard every nonterminal Branching branch. Version 2.6 ownership tables
   exist only in the main schema; do not install or migrate while a review,
   ready, failed, merging, or pending-migrations branch remains.
3. **Verify the exact runtime target.** Version 2.6 requires NetBox 4.6.5 and
   `netboxlabs-netbox-branching` 1.1.1 on web and every worker.
4. **Read the release notes** for the target version (the README compatibility
   table and `CHANGELOG.md`) for any migration or configuration notes.

## Upgrade

Run these in the NetBox Python environment (and inside every worker container in a
containerized deployment):

```bash
# 1. Install the target version. Keep the [integrations] extra if you run the
#    optional plugin maps (netbox-dlm / netbox-routing / netbox-cisco-aci /
#    netbox-peering-manager); plain forward-netbox is the core edition.
pip install --upgrade forward-netbox                 # core
pip install --upgrade "forward-netbox[integrations]" # keep optional plugin maps
# or pin explicitly:
# pip install "forward-netbox[integrations]==<version>"

# 2. Apply database migrations.
cd /opt/netbox/netbox && python manage.py migrate

# 3. Restart NetBox web and worker processes so the new code and any changed
#    background jobs are loaded.
```

After restart:

- Confirm the plugin version: `pip show forward-netbox`.
- Confirm NetBox starts cleanly (`python manage.py check`) with no
  `netbox_branching` dependency warnings in the log.
- For `2.6.0`, every upgrade from a pre-2.6 release must run **Publish Bundled
  Queries** once with overwrite enabled before validation. This installs the
  changed 2.6 device-model fallback contracts in addition to the earlier query
  fixes.
- The `2.6.0` data migration removes the legacy `auto_prune_orphans` sync
  parameter and registers existing plugin-managed tags. It deliberately invents
  no source claims and marks no pre-existing Virtual Device Context as owned.
  Subsequent complete syncs automatically remove only stale devices with an
  exact plugin-owned identity and no ownership protection. Historical or
  operator-owned orphan review remains manual.
- The same migration renames `max_changes_per_branch` to
  `max_changes_per_staging_item`, removes retired execution and automatic-prune
  controls, converts active validation/dependency-preview Job rows into
  canonical stored schedule intent, and disables the bundled no-op Virtual
  Chassis map. Customer-authored maps are unchanged.
- Existing sources with include tags and no explicit endpoint-scope decision
  are converted to `scope_endpoints_by_include_tags=true`. An explicit opt-out
  previously saved by the UI remains false. The transitional configured marker
  is removed.
- Ownerless syncs adopt the user from their latest attributable NetBox job when
  one exists. Before running an ownerless sync with no attributable history,
  edit it while signed in as the intended owner. Version 2.6 refuses execution
  without an invoking user or stored owner; it never falls back to an arbitrary
  superuser for ObjectChange attribution.
- Re-open each source after an endpoint-query upgrade. Keep **Import Generic
  SNMP Endpoints as Devices** off unless broad, sparse endpoint inventory is
  intentional; the normal endpoint toggle imports recognized console servers.
- Run **Preview Dependencies**, then run every relevant sync against a known
  snapshot so each one establishes generation-stamped scope/status/parent
  claims. When sources share a managed tag, run all of them before expecting a
  last-claim removal.
- Confirm each merge has zero failed changes. A partial merge remains open and
  retryable; it is not a baseline and does not enqueue ownership overlays.
- Wait for every required post-sync ownership job to complete. Pending, failed,
  stale, conflicting, or missing materialization evidence keeps Sync Health and
  Drift non-converged.
- Open the **Drift Report**. Dependency preview is a workload estimate and does
  not perform an object-level comparison. If the completed sync applied any
  changes, run the sync again against the same resolved snapshot. Accept
  convergence only when the report shows a merged, zero-change, zero-failure
  ingestion for that same snapshot.
- Review **Scope Reconciliation**, including the read-only post-upgrade catalog
  counts. Run **Reconcile device scope tags** before reviewing contradictory
  include/out-of-scope labels. Review and prune any source-scoped device orphans
  that are not covered by exact automatic ownership proof. A complete 2.6 DLM
  sync converges plugin-owned SoftwareVersion and CVE catalogs against their
  authoritative association workloads; DeviceType candidates remain
  manual-review items.
- Run the strict read-only control-plane gate:

  ```bash
  python manage.py forward_ownership_audit \
    --fail-on-inconsistent --require-no-open-branches
  ```

  Accept the upgrade only when `consistent` and `release_ready` are both true.
  A stale overlay reports a skip and requests catch-up against the newest
  completed ingestion.
- Module sync no longer requires an out-of-band bay import. Missing bays are
  created in the branch before their modules under the required 4.6.5/1.1.1
  matrix; Module Readiness remains an optional preflight.
- Export a support bundle. It carries aggregate post-upgrade DLM, CVE, Platform,
  and stale endpoint DeviceType counts without sampled inventory values.

## Upgrading to 26.12.0

26.12.0 runs on NetBox `4.7.4` with `netbox-branching` `1.2.3`, or NetBox
`4.8.0-beta1` with `netbox-branching` `1.3.0b1`. On 4.8, pin
`netboxlabs-netbox-branching==1.3.0b1` when installing.

NetBox 4.7.4 was verified only by a manual full test suite run, without the
upgrade, package or UI checks. The automated release checks cover NetBox 4.8
only.

- **NetBox 4.7 has no job access classes.** On 4.8 a job bound to a source or
  sync is readable by whoever may view that object. On 4.7 who reads a job is
  decided by object permissions on `Job` alone, so a tenant setup on 4.7 must
  constrain them to the user's own jobs.
- **Tenant scoping of the sync.** Every Forward source now belongs to a NetBox
  tenant, and its syncs look up, write and delete only inside that tenant. This
  is not a permission boundary by itself: what each user sees comes from NetBox
  object permissions, built from
  [the published paths](../02_Reference/tenant-permissions.md). After the
  migration every existing source belongs to `Forward (unassigned)`. Then:
  1. Take a database backup. A downgrade after the backfill is not supported.
  2. Set each source's tenant (an administrator, on the source).
  3. Run `python manage.py forward_tenant_backfill`. It stamps the tenant on
     the rows the change log proves the source created, renames its scope tags
     to `t<tenant id>-<name>`, and prints the rows it could not prove.
  4. If rows are left over, give them to the source with `--assign-leftovers`,
     or accept the report with `--accept-leftovers <administrator>`. Until every
     source is recorded complete, a second tenant cannot own a source.
  - A row an operator already gave another tenant is no longer seen by the sync.
  - A held device can be left with other ports deleted: the sync keeps the
    device that another tenant's row is on, and still deletes its other ports
    that Forward no longer reports.
  - While two tenants own sources, the hardware-notice cleanup and the fast
    baseline are off, and two tenants cannot own the same site, VRF route
    distinguisher, ASN or asset tag.
  - Source and sync names are unique per tenant. Commands that take a name also
    take `--tenant`.
- **The REST API field for the Forward base URL is `forward_url`.** `url` is now
  the object's own API link. Update any client that posts or reads `url`.
- **Running a sync needs `forward_netbox.run_forwardsync`.** Buttons and API
  actions that run something require it on the sync; view or change permission
  is no longer enough.
- Run `python manage.py collectstatic` and
  `python manage.py reindex forward_netbox` after upgrading.
- **Kubernetes pods.** Forward's Kubernetes collector reports each pod as a
  device. From 26.12.0 the plugin never writes a Kubernetes pod as a NetBox
  device: pod devices, their interfaces, addresses and MACs, a node's pod-link
  interfaces and cables to a pod are skipped and counted ("Kubernetes pod").
  Pod devices an earlier sync made are kept: they are not removed by any sync,
  prune or cleanup, because a skipped row is never read as absent. To list
  them, open `/dcim/interfaces/?name=node_port`: every device on that list is a
  pod, and nodes have no such interface. To list the pods of one container
  image, use `/dcim/devices/?device_type=<image device type>`: a pod's device
  type is its container image, a node's is its OS image. Do not filter by the
  cluster prefix (`?q=<cluster>_`): node names start with it too. Delete the
  pods by hand if you no longer want them.
- Run **Publish Bundled Queries** after upgrading if the source runs published
  copies of the bundled queries: older copies lack the `kubernetes_pod` column,
  so pods would still be written as devices until they are republished.
- **Kubernetes nodes and clusters** are an opt-in source setting,
  `sync_kubernetes`, off by default. See
  [Configuration](configuration.md#kubernetes-nodes-and-clusters).

## Rollback

If an upgrade misbehaves, roll back to the previously installed version.

> **Important:** Some releases include schema migrations, and a few (for example
> the split IP-address maps and the removal of the retired execution-run models)
> are **not fully reversible**. The reliable rollback across a schema change is to
> **restore the database backup** taken before the upgrade, not to reverse
> migrations. Reverse-migration is safe only for releases with no migration or
> with reversible migrations.

Version 2.6 adds the ownership control-plane schema and uses a one-way
initialization migration. Restoring the pre-upgrade database backup is the only
supported rollback from 2.6.

Restore-from-backup rollback:

```bash
# 1. Stop NetBox web + workers.
# 2. Restore the database backup taken before the upgrade.
# 3. Reinstall the prior plugin version.
pip install forward-netbox==<previous-version>
# 4. Start NetBox web + workers.
```

Reverse-migration rollback for releases that do not cross 2.6:

```bash
cd /opt/netbox/netbox
python manage.py migrate forward_netbox <previous-migration-name>
pip install forward-netbox==<previous-version>
# then restart web + workers
```

Version 2.6 validates source and sync parameter schemas strictly; unknown or
retired keys are rejected instead of ignored. Do not use parameter compatibility
as a rollback mechanism. A rollback across 2.6 requires the pre-upgrade database
backup described above.
