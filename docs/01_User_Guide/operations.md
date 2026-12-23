# Operations Guide

Day-to-day operator workflows on the Forward sync detail page, plus the
equivalent management commands. All of the heavy actions run as **background
jobs** — the button queues a job and returns immediately; watch the sync's
**Jobs** tab for the result.

## Snapshot selectors

Each sync resolves which Forward snapshot to read via its **Snapshot Selection**:

- `latestProcessed` — the most recent fully-processed snapshot.
- `latestCollected` — the most recent snapshot in which the in-scope devices were
  actually collected, skipping snapshots where collection was canceled and data
  was backfilled. Use this when a routine snapshot occasionally backfills your
  devices.
- A specific snapshot id — pin to one snapshot.

Note: `latestProcessed` and `latestCollected` often resolve to the **same**
snapshot. When the latest snapshot itself backfilled some in-scope devices,
neither selector hides them — see *Backfilled devices* below.

## Device scope reconciliation

The **Scope Reconciliation** page compares the devices NetBox holds against the
sync's Forward tag scope and reports:

- **In scope (collected)** — tagged devices freshly collected this snapshot.
- **Tagged but backfilled** — tagged devices whose data was backfilled (carried
  over, not freshly collected) in this snapshot. Not errors; see below.
- **Out of scope (orphans)** — NetBox devices not in the Forward scope at all
  (usually left by an earlier, broader sync).
- **In scope, missing from NetBox** — collected devices not yet synced in.

CLI equivalent:

```
python manage.py forward_device_scope_reconciliation_audit --sync-name "<sync>"
```

### SNMP endpoint import safety

For a tag-scoped source, enable both **Import SNMP Endpoints** and **Scope SNMP
Endpoints by Include Tags**. Endpoint import is limited to recognized Avocent
and Opengear console servers by default. **Import Generic SNMP Endpoints as
Devices** restores the broader MIB-2-only behavior and should remain off unless
sparse generic endpoint inventory is intentional. New sources default the
endpoint include-scope option on; existing sources retain their stored setting
so an upgrade does not silently remove previously imported endpoints. When an
existing source has include tags but endpoint include-scope is off, preview and
sync log a warning because untagged endpoints can still import.

**Apply Device Scope Tags** controls whether the matching Forward include tags
are shown as NetBox device tags. Endpoint tag intersections participate in that
same path in 2.5.10, so a tagged console server no longer arrives without its
matching scope tag.

After upgrading to 2.5.10:

1. Run **Publish Bundled Queries** with overwrite enabled for the source. This
   publishes the corrected device query as well as the DLM query fixes and
   refreshes path-backed query bindings.
2. Edit the Forward source and enable **Scope SNMP Endpoints by Include Tags**
   when include tags are configured.
3. Run **Preview Dependencies**. Do not apply while the preview warns that SNMP
   endpoints are not constrained by the configured include tags.
4. Leave **Import Generic SNMP Endpoints as Devices** off unless those sparse
   rows are explicitly required.
5. Run the sync, then review **Scope Reconciliation**. Dry-run **Prune orphans**
   before applying it to remove endpoint devices left by the old broad scope.

Console-server DeviceType identity is hardware-stable in 2.5.10. Opengear
kernel, firmware, build, and date suffixes are no longer part of the model, and
Opengear and Avocent endpoints use the **Console Server** role. Existing volatile
DeviceType rows are not deleted automatically because DeviceType is global
metadata. After the corrected sync moves all devices to stable types, manually
delete only unused DeviceType rows whose device count is zero.

Infoblox and Palo Alto Panorama endpoints are named by their vendor's
enterprise OID (or profile name) instead of the first word of the system
description. An Infoblox appliance reports `Linux <hostname> ...`, which used to
make its manufacturer and DeviceType "Linux"; it now reads **Infoblox**, and a
Panorama reads **Palo Alto Networks**. Endpoints already imported move to the new
manufacturer and DeviceType on the next sync, and the old `Linux` DeviceType rows
can be deleted once their device count is zero. Run **Publish Bundled Queries** so
a pinned org query picks the change up.

### What scope prune removes

The tag scope is **device-derived**: a Forward row is treated as out-of-scope
(and deleted from NetBox when prune is enabled) only when it is tied to a device
that is not in the included-tag set. Coverage by model:

| Model group | Out-of-scope rows removed? |
| --- | --- |
| `dcim.device` and device-anchored children — `interface`, `macaddress`, `ipaddress`, `module`, `inventoryitem`, `cable`, `virtualchassis`, `extras.taggeditem`, device-scoped `ipam.fhrpgroup` | **Yes** — removed when their device is out of scope |
| `dcim.site` | **Yes** — a site with no in-scope device is removed |
| `ipam.prefix`, `ipam.vlan`, `ipam.vrf`, `dcim.manufacturer`, `dcim.platform`, `dcim.devicetype`, `dcim.devicerole` | **No** — network-global; imported and updated, never scope-deleted |

Network-global IPAM and metadata (prefixes, VLANs, VRFs, manufacturers,
platforms, device types, device roles) are **not** pruned by tag scope. They are
not owned by a device, so the scope filter has no signal to classify one as
out-of-scope, and deleting shared global objects is high blast radius — a /16
aggregate or a network-wide VLAN would look "unreferenced" by a scoped device
subset and be wrongly removed. Delete those manually in NetBox if a run truly
needs them gone.

To verify what a run removed, read the per-model **delete count** on the
ingestion page (the `delete_count` field in the support bundle): it lists exactly
which models had out-of-scope deletions.

### The Audits page

Every read-only audit below is a page on the sync: open the sync and click
**Audits**. An audit that reads only NetBox (ambiguous device names, dangling
routing rows, interface untagged VLANs) is computed when its page opens. An
audit that has to ask Forward (primary-IP resolution, stale global IPAM, stale
hardware notices, apply-identity churn, APIC CIMC readiness, fast-baseline
eligibility) runs as a job from the **Run audit** button on its page and the
page shows the latest run, so opening a page never spends a query execution.
The same six are REST actions (`POST /api/plugins/forward/sync/<id>/audits/<name>/`).
The management commands remain as the scriptable equivalent.

### Auditing stale global IPAM

Because global IPAM is never scope-deleted, NetBox can accumulate prefixes, VLANs,
or VRFs that Forward no longer reports. The read-only audit lists them for manual
review — it reuses the apply engine's own identity matching, so a "stale" verdict
is exactly what the sync would consider the same object, and it **never deletes**:

GUI: **Audits → Stale global IPAM**, then **Run audit**. Command equivalent:

```
python manage.py forward_scope_ipam_audit --sync-name "<sync>"
```

The audit compares NetBox with the complete current result of every enabled map
for the model, never with a Forward diff or with only the rows that changed since
the last run. A model is **Not measured** when a map failed or was refused,
including a map that can only run as a diff, or when Forward returned no rows
while NetBox holds objects. Nothing in it is called stale, the **Tag
delete-eligible IPAM** action leaves its tags as they are, and
`--fail-on-stale` fails. A sync set to **Require diff** can still be audited:
that setting limits what a sync runs, and the audit always reads the full result.
The result covers the devices in the sync's scope. Device-tag filters choose
devices, and VLANs, VRFs and prefixes follow from them, so an object found only
on devices the filters leave out is listed as stale and tagged. After changing
site rules or device-tag filters, run and merge a sync before you tag: until
then, interfaces can still use an object the new result no longer reports.
Before deleting anything, check what uses it. NetBox removes a deleted VLAN from
the interfaces that use it, clears a VRF it lets you delete from interfaces, and
nothing stops the delete of a prefix.
After **Tag delete-eligible IPAM** finishes, read `skipped` and `remediation` in
the job data (the command prints the same two fields). A model listed there keeps
its old tags, so do not delete anything in it because of them.

**After upgrading, run the audit again.** Releases up to 3.0.19 could compare
NetBox with part of the Forward result and tag live objects
`forward-delete-eligible`. Do not delete anything because of a tag or an audit
result made by those releases. Running **Tag delete-eligible IPAM** again resets
the tags for every model it can measure.

`manage.py migrate` rewrites the old description on that tag, replacing any text
you gave it. The netbox-docker startup script runs `migrate` only when a
migration is pending, so after a container upgrade run it yourself, or run the
tag action again.

It prints, per model, `forward_rows`, `netbox_count`, `unmatchable_count` (objects
whose identity is indeterminate — never flagged), and `stale_count` with a
`stale_sample`. Restrict with `--models ipam.prefix,ipam.vlan,ipam.vrf`, size the
sample with `--limit`, and add `--fail-on-stale` for CI. Delete confirmed-stale
objects by hand in NetBox.

### How the device numbers fit together

On the Health page, above Counts explained, **How the device numbers fit together** lays out the
device counts from the latest Scope Reconciliation report, so no Forward call is made.
It names the sync's tag scope and then shows, in the same labels as Scope
Reconciliation, the devices Forward returns in that scope (collected, SNMP endpoints,
and the ones missing from NetBox), the tagged devices Forward could not collect, and
what NetBox holds: the named devices, the ones matched to a tagged Forward device, and
the ones that carry no include tag (created by this sync, which are the uncovered
devices, or not claimed by it) and, of those, the ones Scope Reconciliation also lists as
out-of-scope orphans. Devices outside the tag scope are not fetched, which is
why the in-scope number is smaller than your whole Forward network. The card says when
the report was made and links to run Scope Reconciliation again if it is old.

### Reading the drift table

The drift report's **Per-Model Drift** table has a **How to read this table** note that
says what each column counts, and a **What it means** column for each model that is out
of sync or not compared. The figures are the dependency preview's estimates, not a check
of NetBox row by row, and not a promise of what a sync will do. Forward rows is the rows
the preview counted for the model; for the bundled device maps that is the devices
matching the sync's tags, which may be smaller than your whole Forward network (the
Health page's device-numbers card lays this out). Upsert/change candidates are the
preview's estimate of rows to create or update, not a promise of what a sync will stage. Pending removals
are the removals the preview counted, and whether one happens follows the sync's removal
rules. The smaller "declared, not staged" line is how many more removals Forward declared than
this run stages, for reasons such as an earlier removal, a row never imported, or
protection.
Nothing about the figures themselves changes.

### Counts explained

The Health page has a **Counts explained** table for numbers that look wrong but may
not be: devices with no primary IP, uncovered devices, IP addresses assigned to
nothing, the latest ingestion's skipped rows, and device and module types that look
sync-created. Each row says why it is what it is, whether it can be fixed (yes, no
because it is by design, or needs a person) and the next action, and links to a list of
the things to fix. The same rows are in the support bundle, as counts only. Devices with no primary IP are split into one reason
each, so the reasons add up to the count: no longer returned by Forward, sharing an
address with another device, holding an address that was not chosen, interfaces
carrying no address, or no interfaces synced. Each row says whether it counts this
sync's devices or all of NetBox.

**Types the sync created.** NetBox does not record who made a device or module type, so
the rows use a lead: a type the sync creates has no component templates (interface,
port or bay templates), while one imported from the device-type library has them. Types
with none that this sync's devices use are split into those with an equivalent type
that does have templates (found by the same matching the sync uses: part number, or
name ignoring case, punctuation and a vendor name in front) and those with none, which
are probably not in your library. Types nothing uses anywhere in NetBox are listed as
unused. A hand-made type looks the same, so treat the list as a lead to check. To move
devices off a type that has an equivalent, open the list, follow the link to the
devices using it, select them in NetBox, bulk edit their device type to the equivalent,
and delete the old type straight away. Until the old type is deleted the next sync
matches it exactly and moves the devices back, so do it between syncs and not while a
sync branch is waiting to merge. Types the sync creates from now on reuse an existing
type when exactly one fits.

To see every device without a primary IP in one place, use **All devices without a
primary IP, by role and reason** above the table. It lists each device with its
reason, and the role buttons narrow it to one kind of device (for example routers and
switches). A legend says what each reason means, whether it can be fixed and what to
do. You see only the devices your own permissions allow, and the counts follow that.

### Unassigned IP addresses are mostly BGP neighbours

The routing sync creates a BGP peer's neighbour address as an IP address with no
interface, because the neighbour is a remote device. In IPAM those look like
orphans. The support bundle splits the unassigned count into addresses a BGP peer
uses and addresses nothing uses (`used_by_no_interface_and_no_bgp_peer`, the only
count that can be a real orphan). To filter them in IPAM, tag them:

Use **Tag these addresses** on the "IP addresses assigned to nothing" row of
**Counts explained** on the Health page. It queues a job that adds
`forward-bgp-neighbour` to every unassigned address a BGP peer uses and removes it
from any that gained an interface or lost their peer, so it is safe to run again. It
never deletes. The edits are change-logged to the person who clicked. The first run
writes one edit per address, which is why it is a button and not part of a sync.
Without `netbox_routing` it does nothing. The same action is on the REST API as
`tag-bgp-neighbour-ips`, and `manage.py forward_tag_bgp_neighbours --user <name>`
does it from a shell.

### Prune orphans

The **Prune orphans** button queues a job that deletes the out-of-scope devices
(and their interfaces/IPs). It refuses to run if the Forward scope query returns
zero devices (which would treat everything as an orphan), and it preserves
tagged-but-backfilled devices. When SNMP endpoint import is enabled, the same
endpoint scope used by sync protects imported endpoint devices from the orphan
set. A failed endpoint scope probe aborts reconciliation rather than treating
those devices as removable. CLI: add `--prune-orphans` (dry run) then `--apply`.

Prune orphans also removes empty sites Forward no longer uses. A site counts as
used when the sync's device map puts a device there or when a device's Forward
location has the site's slug, as the sync makes it (before 3.1 the location was
slugged differently, so a location with `_`, `.`, `&` or accented letters did not
match its site). Before 3.1 the location slugs counted only when the
device map gave no answer at all, so a site Forward knew only by a location could
be removed; 3.1 keeps it, so Prune now keeps more sites than before. A site that
something still points at (see [Site mapping rules](../02_Reference/site-mapping-rules.md#empty-an-old-site))
is kept too.

Prune reads the device map's complete current result, not only what changed since
the last sync. When the device map does not answer in full (one of its maps failed,
the read failed, or it returned no device while Forward lists some), Prune removes
no site: the job stores `site_prune_refused` with the reason, and the Scope page
counts no empty orphan site. Run Scope Reconciliation again once the device map
answers. A sync that does not sync devices (`dcim.device` off) has no device map by
design; its sites are still kept by the Forward location slugs alone, as before.
Merging site-relabel duplicates follows the same rule: while the stored report's
device map did not answer in full, every pair is held with the reason
`forward_device_map_unavailable`.

The site-move page (VLANs a site move left behind) offers to delete the VLANs of its
newest completed preview. Once a removal job has acted on that preview, the page marks
it **Used by removal job #N** with a link to the job and drops the delete button; press
**Preview removable VLANs** again for what is left. A refused removal does not use the
preview. See [Empty an old site](../02_Reference/site-mapping-rules.md#empty-an-old-site).

### Stale rows Forward no longer returns

Before 3.0.14, a run in which the set of in-scope devices changed (a device
entered or left the include tags) forgot every interface, IP address, MAC
address, cable, inventory item, module, BGP peer, BGP address family, BGP peer
address family and OSPF instance and interface Forward stopped returning on that
run, so no later run could delete them. 3.0.14 stops new ones. The **Stale Rows
Forward No Longer Returns** card on Scope Reconciliation clears the ones already
there:

1. **Preview stale rows** queues a read-only job. It compares the stored sync
   state against NetBox and NetBox's change log; it makes no Forward call.
   Reload the page when it finishes to see, per model, how many rows are on
   in-scope devices, how many Forward no longer returns, how many are
   removable and why the rest are held.
2. **Remove N stale rows** queues the removal. It recomputes the plan, refuses
   a model whose removable count grew past the preview you saw, and deletes
   through the same delete path a sync uses. The deletes are in the change log
   under your user.

A row is removable only when all of these hold:

- it is one of the models above;
- its device is still in this sync's scope and Forward returned that device on
  the last finalized run (rows of devices that left scope are kept on purpose).
  SNMP endpoints the sync imports as devices count as devices here. Without a
  device list from the latest run, the preview refuses every model and says
  so;
- no sync's current state still holds it (matched loosely: by interface name
  or abbreviation, address host, MAC value, device and neighbour address,
  device and inventory item name, device and module bay, BGP address family
  under any spelling of the family, OSPF process as the sync stores it). A
  BGP peer, BGP address family or OSPF instance is also kept while a child
  model's state (peer address families, peering sessions, OSPF interfaces) still
  names it, because applying the child writes the parent;
- the change log shows this sync created it and nobody else changed it.

Held, never removed: rows added or edited by hand, interfaces from the device
type or a module, a primary or out-of-band address, an interface that still
carries an address, MAC, cable, child, LAG member, OSPF interface or inventory
item that stays, a BGP address family or OSPF instance that still has a peer
address family or OSPF interface on it, a module with any component installed
in it (NetBox adopts a device's existing interfaces into a module, so most
real modules are held and module cleanup will rarely remove anything), and a
row whose create record is gone because NetBox's change-log
retention removed it (see the option below).
Also held: a row whose delete would take or blank anything else that is not
this sync's own (an FHRP assignment, OSPF interface or L2VPN termination added
by hand, another address's NAT link), and a BGP peer whose scope or router
another source made. A whole model is refused when its stored state is
missing, unreadable or older than the latest run, when another sync with the
model enabled has no comparable state yet, when a child model that names its
rows (peer address families, peering sessions, OSPF interfaces) is enabled with
no state, when the state and NetBox disagree about most rows, or when 20 or more
rows and more than 30% of the model's rows would go (a scope or query fault
looks like that).

**Rows the change log no longer remembers.** NetBox keeps 90 days of change log
by default, so on an estate with months of stale rows most of them are held as
`no_create_record_from_this_sync`. Tick **Also remove rows older than the change
log** before **Preview stale rows** to reach them. It applies only to a row with
no create record whose own created time is after the first sync was set up (a
row older than that cannot be the plugin's) and older than the oldest change
NetBox still retains (anywhere, by anyone): the log provably cannot say who made
it. A
row created after that point that lacks a create record stays held, and so does
any row with a retained change by anyone but this sync, always. Every other rule
above applies unchanged, including the BGP scope and router ownership check
(an old peer whose scope or router also lack a create record is held). By
ticking it you attest that nobody created or edited those rows by hand; the removal
confirmation says so again. The preview records your choice and the oldest
retained change it measured against, and shows the rows only the option reaches
as their own **Older than change log (option)** count. The removal uses the
preview's choice and that same point and never widens it: a preview run without
the option removes none of them, whatever the removal asks for. Without the
option the preview still counts what it would add, as the hold
`no_create_record_older_than_the_change_log`.

Left out on purpose, and why:

- FHRP groups (`ipam.fhrpgroup`): a group is shared by several devices, its
  virtual IP is a separate address that two groups can share and attach to only
  one of them, and removing the last member deletes the group and the IP. A
  group without that IP cannot be mapped back to its row, and the side effects
  land on objects no single device owns.
- OSPF areas (`netbox_routing.ospfarea`): a global catalogue row shared by every
  device that uses the area, not a device row.
- Peering sessions (`netbox_peering_manager.peeringsession`): the sync never
  removes one by absence, only through a Forward diff or its BGP peer. A session
  on a stale peer holds that peer.
- Tag assignments (`extras.taggeditem`): owned by the device-scope tag job,
  which decides what stays.

The counts, the hold reasons, your choice on the option, the oldest retained
change and when the preview ran are in the support bundle under
`scope_reconciliation.stale_row_cleanup`, and the last preview and removal jobs
under `operator_action_jobs`. API:
`POST /api/plugins/forward/sync/<id>/preview-stale-device-rows/` (optional JSON
body `{"include_older_than_change_log": true}`) then
`.../remove-stale-device-rows/` (removes within the latest completed preview and
takes its choice; `true` against a preview that did not opt in is refused,
`false` narrows).

### Platforms a sync run blanked

Before 3.0.14, a run in which the include tag matched no collected device read
every platform as gone. NetBox lets a platform be deleted while devices use it,
so the platform list was emptied and the platform was cleared on every device,
virtual machine and config context that had one. The next normal run puts it back on the devices it covers, but a
device outside the sync's scope is never revisited, so it stays blank.

The **Platforms a Sync Run Blanked** card on Scope Reconciliation puts those
back. **Preview platforms** reads NetBox's change log; it
makes no Forward call and changes nothing. It shows, under the card's labels:

- **Blanked by this sync**: devices and virtual machines with no platform, and
  config contexts missing a platform, whose latest change to it was one of this
  sync's own runs taking it away;
- **Restorable** (and, under it, **Restorable: devices**, **virtual machines**
  and **config contexts**): of those, the ones where nobody has touched the platform
  since and the platform that was removed can be found again, by its pk or, if
  it was deleted and recreated, by its slug;
- **Held**, with the reason for each: `platform_not_found_again`,
  `several_platforms_with_that_slug`, `platform_changed_by_someone_else_since`.

A preview that finds nothing blanked shows one line and no buttons. Otherwise
**Restore N platforms** (needs `dcim.change_device`,
`virtualization.change_virtualmachine` and `extras.change_configcontext`) puts the platform back. It
is refused without a completed preview, when a run finalized after the preview,
and while a sync run is active; it recomputes the plan and restores no more
than the preview counted. Each edit is change-logged to the person who pressed
the button. A platform someone else removed, or one a person set and cleared
again, is never touched.

A preview taken before upgrading to 3.0.15 counted devices only; preview again,
because the restore refuses when it finds more than the preview showed. The
restore does not run NetBox's validation, so check a platform that was recreated
under another manufacturer.

While a preview says something is restorable, **What to do** lists "Platforms a
sync run blanked on devices, VMs and config contexts". The card's figures, the hold split, when the
preview ran and the last restore are in the support bundle under
`scope_reconciliation.platform_restore`, and the last preview and restore jobs
under `operator_action_jobs`. API:
`POST /api/plugins/forward/sync/<id>/preview-platform-restore/` then
`.../restore-platforms/` (restores within the latest completed preview).

### Post-upgrade catalog reconciliation

The **Post-Upgrade Catalog Reconciliation** panel on Scope Reconciliation is a
read-only local audit for upgrades from 2.5.9/2.5.10-era DLM and endpoint maps.
It reports:

- Platforms with and without a manufacturer;
- zero-device SoftwareVersions retained by CVEs, vulnerabilities, image files,
  or validated-software rules;
- zero-device SoftwareVersions with no remaining DLM relation;
- total CVEs versus CVEs linked to Vulnerabilities or affected software; and
- unreferenced Opengear/Avocent DeviceTypes whose model still contains the old
  software-bearing `sysDescr` signature.

The audit itself does not delete catalog objects. A complete 2.6 sync does:
its DeviceSoftware and Vulnerability associations define the authoritative
SoftwareVersion union, while its full Vulnerability workload defines the CVE
catalog. A version outside the union is removed only when no DeviceSoftware,
Vulnerability, SoftwareImageFile, or ValidatedSoftware relation protects it. A
CVE outside its target is removed only when it has no Vulnerability; its
affected-software relation is derived exactly from current Vulnerabilities.
Removing a Vulnerability removes only its now-unrepresented SoftwareVersion
from that relation, and a guarded CVE delete clears any remainder.
Durable workload state protects identities asserted by another completed sync
and blocks deletion while a peer has not established comparable state.
Platforms and DeviceTypes remain global metadata for manual review.

Previously imported standalone CIMCs with exact, unprotected identities from
the current sync are removed through its normal branch and merge. The existing
source-scoped **Prune orphans** workflow remains available for historical or
operator-owned rows that cannot be proven safe for automatic removal.

A device successfully applied by the current sync automatically loses the
plugin-maintained `forward-out-of-scope` tag. Other NetBox tags are untouched.
This self-heals stale visual scope state independently of authoritative device
cleanup; it never treats a tag assignment alone as permission to delete a
device.

Support bundles include aggregate reconciliation counts but omit the sampled
Platform/version and DeviceType values.

### Backfilled devices

Backfilled devices are tagged, in scope, and real — Forward just did not collect
them in this snapshot and carried over older data. A persistent backfilled set
usually means a **collection gap in Forward** (unreachable device, canceled
collection), not a plugin problem.

The **Reconcile device scope tags** button queues a job that maintains the
`forward-backfilled` and `forward-out-of-scope` tags. Filter
`/dcim/devices/?tag=forward-backfilled` to see the backfilled list. The tags
self-heal on the next run. When **Apply Device Scope Tags** is enabled, the same
job also removes only the source's configured include-tag assignments from
devices that are now out of scope; unrelated operator tags remain untouched.
After each successful sync, the same pinned-generation job reconciles status
and include-tag ownership automatically. Out-of-scope status applies only to
devices previously claimed by that sync, so unrelated NetBox devices are never
classified by absence.

Automatic cleanup starts only after the sync is merged and completed, and it
uses the exact generation and snapshot recorded on that ingestion. Each sync
persists its claims in the main schema, and shared managed tags materialize from
the union of every current claim. The last assignment is removed only after all
relevant syncs reconcile their latest baselines. An empty or failed Forward
scope removes nothing and leaves failed reconciliation evidence. An obsolete
queued overlay completes without mutation and requests a catch-up for the
newest completed ingestion. Orphan pruning is never part of this automatic
path; it remains a reviewed manual job.

Snapshot catch-up waits until every required scope, status-tag, and virtual-
parent ownership domain for the ingestion is complete. Health reports the
durable pending or checking state; a failed check remains recoverable without
replaying the merged branch.

Deleting a source or sync releases only that object's durable tag and virtual
parent claims. Conflicting parent evidence owned by another source is preserved
for its operator to resolve and does not block deletion of an unrelated sync.

Virtual-parent reconciliation uses the same per-sync claim model. Compatible
claims materialize one parent link and one plugin-owned Virtual Device Context.
Conflicting claims are retained as evidence, preserve the current link, fail the
overlay, and block convergence until the source data is corrected.

The **Collection gap** health signal (sync health summary) flags when the
backfilled count is non-trivial so you can investigate collection in Forward.

### Backfilled vs out of scope

These are different buckets — only one is removable:

- **Backfilled** (`forward-backfilled` tag) — the device **matches an included
  Forward tag** (it is in scope) but Forward could not freshly collect it in the
  latest snapshot (auth/timeout/incomplete setup), so older data carried over.
  These are **kept on purpose**; pruning a real device over a transient collection
  failure would be wrong. Scope membership is decided by the live Forward tag, not
  the NetBox tag — so a backfilled device can be in scope even if its included tag
  is not (yet) shown in NetBox, because feature tags only refresh on a clean
  collection. Fix Forward collection and the device collects clean next run and
  drops the tag automatically.
- **Out of scope** (orphan) — the device matches **none** of the included Forward
  tags. These are the removable ones: review them on the Scope Reconciliation page
  and delete with **Prune orphans**. (`device_tag_prune_out_of_scope` only deletes
  out-of-scope rows the sync query still returns; devices absent from the result
  entirely are removed by Prune orphans.)

So a device showing `forward-backfilled` but not an included tag in NetBox is
**not** an out-of-scope orphan — it is in scope and intentionally retained.

## What the sync writes on a device

Another plugin can add its own data to a device the sync covers. The sync writes
a short, fixed list of device fields and leaves everything else alone:

- **Written by the sync:** `name`, `site`, `role`, `device_type`, `platform`,
  `serial`, `status`, and virtual-chassis membership. With the primary-IP options
  on it also sets the device's primary IP, and with **Apply device scope tags**
  on it adds and removes its own scope tags.
- **Never written or cleared:** `rack`, `location`, `position`, `face`, latitude
  and longitude, `description`, `comments`, `tenant`, `asset_tag`, custom fields,
  and any tags or objects another plugin adds. A value Forward does not have for
  one of these is not a reason to blank it; the sync only changes a field in the
  list above, and only when Forward's value differs from NetBox's.

Where a plugin can still compete with the sync:

1. **`site` belongs to the sync.** A plugin that sets the site from other data
   will see the next sync set it back to Forward's. Keep those devices out of the
   sync's scope if the other plugin should decide the site.
2. **A rack must stay in the device's site.** NetBox requires a device's rack and
   location to belong to its site. If Forward moves a device to another site
   while a plugin has it racked at the old one, that update is refused and the
   device is left as it was; it is never moved with a rack in the wrong site and
   never stripped of its rack.
3. **A device Forward stops reporting can be deleted** by the sync's prune
   settings, and its rack assignment goes with it. Disabling a device in Forward
   counts as no longer reporting it.

`test_device_fields_the_sync_owns` keeps this list true on both apply paths.

## Module synchronization

Under the required NetBox 4.6.5 and Branching 1.1.1 matrix, module sync creates
missing module bays inside the same branch before it creates each module. The
**Module Readiness** page remains an optional preflight that reports existing
and missing bays.

- It reports the exact `(device, bay)` identities the sync will create.
- Rows whose devices are not yet in NetBox are reported separately; device and
  module ordering is resolved inside the sync branch.

When modules are created, the device's existing Forward-synced interfaces are
**adopted** into the module rather than recreated, so enabling module sync does
not collide with the interface sync.

CLI equivalent: `python manage.py forward_module_readiness --sync-name "<sync>"`.

## Dependency preview

The **Preview Dependencies** button queues a job that builds the single-branch
dependency workload (a heavy live dry-run). When it finishes, **View Last Preview**
renders the cached result and `?format=json` downloads it. The preview never runs
the dry-run in the web request, so it does not time out on large fabrics.

Dependency preview reports fetched apply candidates and planned deletes as a
workload estimate. It does not compare every candidate with persisted NetBox
objects, so the Drift Report labels object drift as **Not measured** for the models
it cannot compare exactly. The report
also shows the latest ingestion's persisted created, updated, deleted, applied,
and failed counters. A merged sync with zero changes and zero failures confirms
convergence only when its snapshot ID matches the preview snapshot. If a sync
applied changes, run it once more against the same resolved snapshot.

### Recovering a sync wedged by a dead worker

If an RQ worker is hard-killed mid-merge, the sync is left `MERGING` (and its
branch `MERGING`) forever — the `forward_stuck_job_alert` command only
*detects* this. The companion command recovers it:

```
python manage.py forward_stuck_job_recover            # classify + report only
python manage.py forward_stuck_job_recover --apply    # act
```

A wedged `MERGING` sync whose worker is dead (no live RQ execution, past a
15-minute grace) is re-enqueued for merge — idempotently re-collapsing the
complete logical branch and converging rows already committed by bounded merge
sub-batches before continuing — up to 4 attempts, after which it is failed with
an issue recorded. Ingestion change counters are finalized only after the whole
logical branch has been processed; Branching audit rows are the durable
row-level resume evidence during an interrupted attempt. A
dead sync-run is failed cleanly so its schedule resumes. Never touches a
live merge or a `ready_to_merge` (operator review) sync. Cron `--apply` for
hands-off recovery.

### Auditing dangling netbox-routing rows

The post-prune sweep only covers devices the plugin itself pruned. Devices
deleted by hand (or other tooling) can still leave netbox-routing BGP rows
whose device references dangle. Read-only report:

GUI: **Audits → Dangling routing rows** (computed on open). Command equivalent:

```
python manage.py forward_routing_dangling_audit [--fail-on-dangling]
```

Skips cleanly when netbox-routing is not installed.

## DLM data not appearing?

If DLM maps are enabled but hardware notices / vulnerabilities aren't landing,
the sync **Health** panel now flags the two common causes:

- **2.5.10 CVE query repair** - 2.5.2 through 2.5.9 published the CVE and
  Vulnerability queries with an `@primaryKey` annotation stacked above their
  parameterized `@query` declaration. Forward rejects that source before it
  reads any CVE data. After installing 2.5.10, use **Publish Bundled Queries**
  with overwrite enabled, then rerun **Preview Dependencies**. Keep the sync's
  **Diff fallback mode** set to **Allow full fallback**: the Forward runtime
  cannot combine `@primaryKey` with these parameterized queries, so its diff
  endpoint rejects them and the plugin must execute the full CVE/Vulnerability
  query. **Require diff** intentionally blocks that fallback.

- **Software versions with zero devices** - the standalone **Forward DLM
  Software Versions** map used to import every supported version seen in the
  Forward network, including versions used only by devices absent from NetBox.
  In 2.5.10, **Forward DLM Device Software** carries the lifecycle dates and
  creates the SoftwareVersion plus DeviceSoftware association together; the
  standalone versions map only enriches an already-associated version. Enable
  the `netbox_dlm.devicesoftware` model/map and publish bundled queries with
  overwrite enabled. Vulnerability imports also ensure the same device-software
  association when enabled independently.

- **CVE detail fields and affected versions** - the CVE catalog imports only
  CVEs referenced by vulnerable findings on the same in-scope, completed,
  versioned devices eligible for the Vulnerability map. It adds the earliest
  Forward vendor-advisory date, a deterministic valid HTTP(S) vendor-advisory
  URL, and the maximum overall/CVSSv2/CVSSv3 scores reported across vendor
  records. Malformed advisory URLs are omitted instead of rejecting the CVE
  row. The Vulnerability map also adds its observed SoftwareVersion to the CVE's
  **Affected software** relation.

- **Post-upgrade catalog evidence** - Scope Reconciliation separates
  zero-device SoftwareVersions retained by catalog relations from completely
  unreferenced candidates, and reports CVEs linked to Vulnerabilities or
  affected software. A full sync after upgrading to 2.6 removes versions outside
  the authoritative DeviceSoftware/Vulnerability union when no local DLM
  relation protects them, and removes CVEs outside the full Vulnerability target
  when no Vulnerability protects them. Resulting deletes are recorded as durable
  tombstones after merge, so forced repeats do not retry already-applied catalog
  deletes.

- **DLM hardware-notice alias** — warns when the alias-aware device query is
  active but the *base* hardware-notice map is enabled (or vice versa). The
  notice looks up the DeviceType by the name the device query emits; a
  mismatch skips every notice ("device type not in NetBox yet"). Switch to
  **"Forward DLM Hardware Notices with NetBox Aliases"** when you run the
  alias-aware device query. If both notice maps are enabled, health warns and
  execution collapses them to the alias map instead of applying both row sets.
- **Enabled map, model not selected** — the most common DLM surprise:
  enabling a map in the **NQE Maps** list is *not* enough. The map only runs
  if its **model** is also checked in the sync's **Model Selection** (optional
  models like `netbox_dlm.cve` / `netbox_dlm.vulnerability` default to off).
  This warns when an optional-model map is enabled but its model is unselected
  — the map produces nothing, silently.
- **DLM dependency readiness** — warns when the last run skipped DLM rows
  because their device types / devices aren't synced. DLM notices and
  vulnerabilities and installed software hang off synced devices, so fix device
  (and device-type) sync first; the CVE catalog is projected from the complete
  in-scope Vulnerability workload. A flood of "not in NetBox yet" skips is now collapsed
  into capped detail plus one summary issue instead of one row per device type
  or vulnerability.

Device-derived DLM queries receive the same resolved device-name scope as the
device sync. This includes SoftwareVersion, HardwareNotice, DeviceSoftware, and
Vulnerability. Vulnerability rows are also filtered locally by device name, so
an out-of-scope Forward device cannot generate a DLM child apply failure.

## Forward Network Maps on a Site

A Forward Network Map is a saved, named diagram that Forward keeps current with every snapshot. Teams often keep one per branch, in place of an offline drawing. A NetBox Site page now shows the map that carries the Site's name, with a link into Forward.

- **What it shows:** the map's name (linked to Forward), its folder, who created it and when it last changed, for every Forward source the viewing user may see that has a network configured.
- **How a map is matched to a Site:** by exact name, ignoring case. Forward's map list has no site field, so the panel does not claim a match by the devices a map holds, and a map with a different name is not shown. The footer says how many maps the network has.
- **Nothing is stored and nothing is synced.** The page asks Forward for the map list through the SDK, with a 5-second timeout per stage (connect, read, write), no retries and no request pacing, and the answer is cached for 60 seconds, a failure included, so a slow or down Forward costs a page view one note and is not asked again on every reload. A Site with no map named for it shows no panel.
- **When the panel shows a note instead:** `Forward refused the maps request` means Forward answered HTTP 403: the login lacks the maps view permission (`VIEW_NETWORK_MAPS`), or the license or an org setting does not allow it. The other note carries the error Forward returned. An empty map list from a successful read just means the network has no saved maps, and shows nothing.
- **Folders** depend on Forward's `NETWORK_MAP_DIRECTORIES` organization setting. With it off, maps still list and the Folder column is empty.
- **Turning it off:** set `PLUGINS_CONFIG = {"forward_netbox": {"network_maps_panel": False}}` where the Forward login has no maps access or Site pages should not call Forward.
- **The link:** `<Forward URL>/network-maps?networkId=<network>&id=<map>`, the route Forward's own app declares. The maps endpoints are not part of Forward's documented API, so if Forward moves that route the link, not the list, is what to change (`map_url` in `forward_netbox/utilities/network_maps.py`).

## Device CVE tab (netbox-dlm)

With the netbox-dlm plugin installed and the 2.5.2 **CVE / Vulnerability**
maps enabled, every device with findings gets a **CVEs** tab on its detail
page: severity totals plus one row per CVE (id, severity, affected software
version, description) — the actual CVEs behind the exposure count, no
Forward round-trip. The tab hides itself when a device has no findings and
is not registered at all on core installs without the plugin. Rows refresh
with each sync run that has the Vulnerability map enabled.

## Running a sync

- **Run** / **Adhoc Ingestion** enqueues the sync job.
- **Validate** runs query validation without applying.
- **Export Support Bundle** / **Export ZIP** collects diagnostics (live source
  health, query drift, data-file checks) for support.

### Fast first-baseline procedure

The fast baseline is a disabled-by-default exception for a new, empty NetBox
inventory. It is not an alternate incremental engine. Every later run uses the
ordinary single-branch workflow.

Before starting the sync, enable **Auto merge**, **Use safe bulk ORM models**,
and **Use fast first-baseline load** on the sync, verify a PostgreSQL backup,
stop other inventory writers, then run the complete read-only preflight from
**Audits → Fast-baseline eligibility → Run audit** (the page names the exact
rejection when the sync would not take the fast path), or its command
equivalent:

```bash
python manage.py forward_fast_baseline_preflight \
  --sync <sync-id> --fail-on-ineligible
```

The preflight executes the configured Forward NQE workload so it can prove the
actual full/delete semantics and row shapes. It creates no ingestion, Branch,
ObjectChange, ChangeDiff, AppliedChange, or target inventory row. Its JSON
reports `eligible`, one exact `reason_code`, diagnostic `context`, the resolved
snapshot, model set, workload count, and estimated change count. Eligibility
can change after the command returns, so the real load repeats every mutable
check under the transaction advisory lock and target/side/control-table locks.
Do not bypass a rejection.

The standalone preflight must inspect the complete workload; a bounded row
sample cannot prove that a later relationship or identity is valid. To avoid
executing that workload twice, also enable **Abort unless the fast baseline is
eligible** and run the sync directly. That single-pass mode proves the already
fetched in-memory workload and aborts without branch provisioning or target
mutation if ineligible; the normal sync failure path records one failed
ingestion with the rejection reason. It is not a read-only preflight when
eligible: eligibility immediately leads to the direct baseline transaction.

The fast path applies only when all of these conditions pass:

- explicit opt-in, bulk ORM, and auto-merge are enabled;
- every returned workload is full, the primary-IP overlay is disabled, and any
  delete is the exact normalization-stamped out-of-scope CVE tombstone contract;
- the exact pinned NetBox, Branching, Forward NetBox, optional-plugin, and
  configured-application tuple is present;
- every model and actual row shape is in the versioned allowlist;
- every selected target and owned side table is empty;
- there is no earlier ingestion, workload baseline, contributor baseline, or
  device identity, and no competing nonterminal Branching branch;
- there is no unproved admitted-model custom field, enabled event rule, custom
  validator, or protection rule.

A successful load still produces ingestion statistics and issues, model
results, workload and contributor baseline state, device identities, ownership
and catch-up inputs, completed/baseline-ready lifecycle state, and a durable
attestation. It intentionally produces no Branch, BranchEvent, source or
destination ObjectChange, ChangeDiff, AppliedChange, or branch rollback point.
The ingestion page displays the **Fast Baseline Attestation**; the ingestion API,
log export, and support bundle expose the same persisted record for later audit.

This is the safety trade: failure during direct DML or finalization rolls back
the entire transaction, and a pre-DML rejection uses the ordinary branch path,
but a successful fast load has no branch rollback. Recovery after success is a
database restore or full reseed. Verify `baseline_ready`, zero unexpected
issues/failures, expected target and side-table counts, promoted workload and
contributor state, device identities, ownership/catch-up completion, and the
attestation before enabling scheduled or webhook runs. Disable the opt-in
afterward.

## Push-triggered sync (webhooks)

Instead of polling on a schedule, an external system (e.g. a Forward webhook
that fires when a new snapshot finishes processing) can push a sync run.

**Preferred — the NetBox-native API path.** If the sender can set an
`Authorization` header, use the standard token-authenticated action; it gets
NetBox token auth, object permissions, and job provenance for free:

```bash
curl -X POST https://netbox.example.com/api/plugins/forward/sync/<id>/sync/ \
  -H "Authorization: Token <api-token>"
```

Create a dedicated service account with the `forward_netbox.run_forwardsync`
permission and a write-enabled token for this.

**Fallback — the shared-secret webhook endpoint.** For senders that cannot set
an `Authorization` header, set **Webhook secret** on the sync (Execution
section of the sync form; empty disables the endpoint), then:

```bash
curl -X POST https://netbox.example.com/api/plugins/forward/sync/<id>/webhook/ \
  -H "X-Forward-Webhook-Secret: <secret>"
# or, only if the sender cannot set ANY header (the secret will appear in
# access logs — prefer the header):
#   POST .../webhook/?secret=<secret>
```

Behavior:

- `202 {"status": "queued", "job_id": N}` — sync enqueued (attributed to the
  sync's configured user).
- `202 {"status": "already_running"}` — a run is already queued or running;
  nothing is re-queued, so webhook retries stay idempotent.
- `403` — wrong or missing secret, no secret configured, or unknown sync. The
  response is deliberately identical for all failure causes.
- `409` — the sync cannot start (e.g. waiting for a branch merge).

Use a long random secret and rotate it from the sync form. A webhook per Forward
processing event keeps NetBox current without polling; delayed duplicate
deliveries no-op automatically when the baseline already uses that snapshot.

### Configuring Forward as the sender

Forward Enterprise ships an outbound webhook feature (**Settings > System >
Webhooks**, Forward Org Admin required) with a **"New Snapshot ready"**
(`SNAPSHOT_READY`) event — exactly the trigger for a push sync. Two Forward
limitations shape the setup:

- **Forward cannot set custom HTTP headers** on its webhooks (verified against
  the webhook schema: no header/auth/token fields; the only auth-adjacent
  option is a Basic Authentication toggle). The token path and the
  `X-Forward-Webhook-Secret` header path above are therefore not usable *from
  Forward* — they remain the right choice for senders that control headers
  (scripts, CI, middleware).
- The webhook URL is the one field Forward fully controls, so **use the query
  form** and treat the secret as rotatable:

```
https://netbox.example.com/api/plugins/forward/sync/<id>/webhook/?secret=<secret>
```

Setup in the Forward UI:

1. **Settings > System > Webhooks > Add a webhook.**
2. URL: the `?secret=` URL above. Content type: JSON.
3. Event: **New Snapshot ready**; select the network(s) the sync covers
   (empty = all networks).
4. The payload template is operator-editable (`$networkId`, `$snapshotId`,
   `$type` variables) — the NetBox endpoint ignores the body, so the default
   template is fine.
5. Use **Test connection** — it also shows the source IPs Forward will send
   from, useful when NetBox sits behind a firewall or allowlist.

Notes: the endpoint is idempotent for Forward's retries (an already-running
sync is acknowledged, not re-queued). Serve NetBox over HTTPS and remember a
query-string secret can appear in proxy/access logs — rotate it from the sync
form if exposed. Forward's delivery retry/timeout behavior is not documented;
keep a low-frequency scheduled sync as the safety net for missed deliveries.
Scheduled runs automatically no-op while the Forward snapshot remains unchanged;
the no-op also suppresses post-sync overlay jobs, so the complete occurrence
issues no NQE calls. A manual force-resync is rejected while another sync job is
active and can be retried after that job finishes.

## Automating operator jobs (API + standing schedules)

The operator jobs are also exposed as token-authenticated REST
actions, so an external scheduler can drive them:

```bash
POST /api/plugins/forward/sync/<id>/dependency-preview/
POST /api/plugins/forward/sync/<id>/prune-orphans/
POST /api/plugins/forward/sync/<id>/tag-delete-eligible-ipam/
POST /api/plugins/forward/sync/<id>/tag-bgp-neighbour-ips/
```

Each returns `201` with the job on success, `403` without permission, and
`202 {"status": "already_running", "job_id": N}` when an equivalent job is
already queued or running — duplicates never stack (across buttons, API
calls, and scheduled occurrences) and retries from a calendar-blind cron
stay green. Prune while a sync run is active answers
`202 {"status": "blocked_by_sync_run"}` instead: that prune did **not** run
(retry after the sync completes). Permissions: every action on a sync, from a
button or a POST to this viewset, needs `forward_netbox.run_forwardsync` on that
sync as well as the button's own permission (e.g. `dcim.delete_device` for
prune); `add_forwardsync` is only for creating a sync. Object constraints apply
to both, and the prune and site-relabel merge jobs delete only devices the
requesting user may delete — grant both to the service account. **Validate** (`POST .../validate/`) follows the same
contract. These four actions do not accept schedule parameters — a body
containing `schedule_at`/`interval` is rejected with `400` rather than
silently running once.

**Standing schedules.** Set them on the sync form (**Standing Schedules**
section: recurring validation / recurring dependency preview, in minutes;
blank disables) or via the API on `validate` and `dependency-preview`:

```bash
curl -X POST https://netbox.example.com/api/plugins/forward/sync/<id>/dependency-preview/ \
  -H "Authorization: Token <api-token>" -H "Content-Type: application/json" \
  -d '{"interval": 1440}'          # minutes; 0 cancels; optional "schedule_at"
```

- An empty body keeps the one-shot behavior unchanged.
- `interval` creates a recurring schedule (one per sync per job type) and
  records the intent on the sync. Without `schedule_at` the first run starts
  immediately, then recurs. `schedule_at` must be in the future and requires
  `interval`. The preview enforces a 60-minute floor — it is a full live
  dry-run against Forward; on large fabrics schedule it **daily or less
  often**.
- Responses: `201` created/replaced, `200` when the identical schedule
  already existed (idempotent re-post), `200 {"status": "cancelled"}` for
  `interval: 0`.
- **To cancel**: blank the form field, or POST `{"interval": 0}`. Deleting
  the scheduled job from the Jobs list alone is not enough anymore — the
  recorded intent recreates it (see self-healing below). Deleting the sync
  cancels pending schedules; deletion is rejected while any sync-bound worker
  is running so its terminal status and logs cannot be discarded. Cancelling
  while an occurrence is mid-run is safe: the in-flight run finishes, then its
  chain reads the cancelled intent and stops itself.
- **Self-healing**: the schedule intent lives on the sync; the plugin
  re-creates a missing schedule at the end of every sync run, every
  occurrence re-checks the intent (a stale or duplicate chain re-aligns or
  stops itself), checks RQ liveness before retaining a running occurrence, and
  schedules created on 2.5.6 (before intent storage) are adopted automatically.
  A worker hard-killed mid-occurrence (OOM/SIGKILL) no longer silently kills
  the schedule. The sync detail page shows each standing schedule and its next
  run.
- Editing the intent keys directly via a REST `PATCH` of `parameters` is
  validated (non-negative minutes; preview ≥ 60) but only takes effect at
  the next sync run, form save, or occurrence — the API actions above apply
  immediately.
- Recurrence requires the RQ scheduler. NetBox's `manage.py rqworker`
  command enables it unconditionally; only a worker started with a bare
  `rq worker` (bypassing the management command) lacks it.
- Recurring validation trims its own history: the newest 100 Validation Runs
  per sync are kept (configure with
  `PLUGINS_CONFIG["forward_netbox"]["validation_run_retention"]`; `0`
  disables trimming).

## Apply engine

Models apply through either the per-row **adapter** or the batched **bulk-ORM**
engine. The default safe set (all built-in models as of 1.5.10) runs bulk-ORM;
a handful of relationship-heavy models stay on the adapter. See
[Apply Engine Model Matrix](../02_Reference/apply-engine-model-matrix.md).

## Auditing Mgmt_ primary-IP resolution

## Why rows were skipped, and the interface state around them

A support bundle names why each row was skipped, not only the model it waited on.
`latest_ingestion_issues.summary.by_skip_reason` counts skips by reason across the whole
ingestion, including the rows past the per-model detail cap, and each issue carries its
`skip_reason`. Subinterface skips use `subinterface-parent-not-found`,
`subinterface-parent-is-itself`, `subinterface-parent-is-a-subinterface`,
`subinterface-parent-not-saved`, `subinterface-name-taken-by-parentless-interface` and
`subinterface-name-taken-by-top-level-row`.

`vlan-id-out-of-range`: Forward reported a VLAN id outside 1-4094, which NetBox cannot
store. The VLAN row is skipped instead of failing the run; each skip is an issue with
this reason (it never holds the baseline back) and a log warning naming the id and the
site. An interface whose untagged VLAN has such an id is still synced, without the
VLAN, and an ACI static port binding with such an encap is skipped; both log the same
reason. No VLAN NetBox already holds is removed because of it. Check the id on the
device in Forward. After an auto-merged run, look for these on the run's Issues tab or
in the support bundle: the run's per-model statistics then show the merge's counts.

`interface_state` records what NetBox holds that decides those skips, as counts and pks
only: dotted virtual interfaces with and without a parent, dotted interfaces that are not
virtual (by type), interfaces carrying several addresses across several VRFs, and IP
addresses assigned to nothing, and LAG membership. `change_log_writers` counts who changes devices,
interfaces and addresses, by user pk, with whether that login runs a sync, so "was this the sync or a
person" needs no shell. `primary_ip` also splits the devices with no primary IP by status and by whether
they have a management-looking interface.

When `set_primary_ip_from_mgmt_tag` is on, a device's `Mgmt_<iface>` tag sets its
primary IP from the IP on that interface. If few devices get a primary IP, this
read-only audit shows why, per device — it reuses the resolver's own matching, so
a verdict matches what a sync computes:

GUI: **Audits → Primary IP resolution**, then **Run audit**. Command equivalent:

```
python manage.py forward_primary_ip_audit --sync-name "<sync>"
```

It reports `mgmt_tagged_devices`, `resolvable`, and the unresolved split:
`device_not_in_netbox`, `interface_not_matched` (the Mgmt target interface name is
not on the device in NetBox), and `interface_present_no_ip` (the interface exists
but no IP is assigned to it in NetBox — an import/assignment gap, since the
resolver reads NetBox assignments, not Forward). Never writes.

A tag can agree with more than one interface on a device: `Mgmt_Ma1` matches both
`Management1` (often an interface NetBox created from the device type, which never
carries an address) and `ma1` (the interface Forward reports, which does). The
resolver tries every matching interface, the one whose name equals the tag first,
and uses the first that has an address, so a device-type interface with no address
no longer hides the real management interface. `interface_present_no_ip` now means
that every interface the tag matches has no address.

Both devices and SNMP endpoints are read, so an endpoint carrying a
`Mgmt_<iface>` tag (for example `Mgmt_eth0` on a console server) gets its
primary IP from the matching interface. When two NetBox devices share a name, the
copy that holds interface addresses is used; if none or several do, the name is
left unresolved until the duplicate is merged (Scope Reconciliation → merge
site-relabel duplicates).

### Falling back to Forward's management address

A device with no `Mgmt_<iface>` tag can be given a primary IP from the single
management address Forward records for it. Turn on **Fall back to Forward's
management IP** (`set_primary_ip_from_forward_management_ip`, off by default).
The address is used only when Forward records exactly one for the device and
that exact address is already on exactly one of the device's interfaces in
NetBox. A device with several recorded addresses uses the one Forward collected
it on, when that is one of them (a FortiGate's mgmt1 and mgmt2). With **Import
SNMP Endpoints as Devices** on, an imported endpoint uses the address Forward
collected it on. A device with a `Mgmt_` tag that resolved, several addresses
none of which Forward collected it on, or an address on no interface is left
alone. The audit above reports tag resolution only.

### Add a management interface for an address no interface carries

Forward records a device's management address apart from its interfaces, and on
some platforms none of them carries it: a Palo Alto's out-of-band management port
is not in its interface list, Forward models some FortiGates with no interfaces at
all, and a Fortinet vdom has no `mgmt` interface while its chassis holds the
address there. NetBox sets a primary IP only from an address on one of the
device's own interfaces, so these devices get none.

**Add a management interface for an address no interface carries**
(`add_management_interface`, off by default, needs the management-IP fallback
above) gives such a device a virtual, management-only interface tagged
`forward-management-interface`, carrying the address as its primary IP:

- A device whose address NetBox does not hold anywhere gets an interface named
  `mgmt` with the address as a host address (/32 or /128).
- With the per-context copy below also on, a context whose chassis holds the
  address on an interface the context lacks gets an interface of that name, and
  its copy of the address goes there.
- An interface of that name the sync did not add is never used, and an address
  NetBox already holds elsewhere (unassigned, or in another VRF) is never moved
  or duplicated; the bundle names the reason
  (`management-interface-name-taken`, `management-interface-address-elsewhere`).
- No Forward query emits these interfaces, so no sync deletes them; they go with
  their device. Turning the parameter off stops new ones; existing ones stay
  until deleted (filter interfaces by the `forward-management-interface` tag).
- The support bundle reports `primary_ip.management_interfaces` (on or off,
  interfaces, devices with one, devices whose primary IP is on one).

### Give firewall contexts their own management IP

A virtual firewall context (a Palo Alto vsys, a Fortinet vdom) is its own device in
Forward and reports its chassis's management address. NetBox allows one primary-IP
owner per address object, so only one of them gets the primary IP and the rest are
left without one. Forward has no per-context management address to tell them apart.

**Give firewall contexts their own copy of a shared management IP**
(`give_contexts_their_own_management_ip`, off by default, needs the management-IP
fallback above) makes a copy of the address for each such context: same address and
VRF, on the context's own interface of the same name as the chassis interface that
holds it, role **Anycast**, tagged `forward-context-copy`, and set as the context's
primary IP. NetBox accepts duplicate addresses only when every copy has a shared
role, so the original synced address is also marked Anycast.

- The sync's own address handling ignores the copies: it still sees one row per
  address. Only this step creates or changes them.
- A context with no interface named like the chassis's is left alone and the bundle
  names the reason (`context-copy-no-matching-interface`).
- Turning the parameter off stops new copies; existing copies stay until deleted
  (filter IP addresses by the `forward-context-copy` tag).
- The support bundle reports `primary_ip.context_copies` (on or off, copies, devices
  holding one as primary).

The support bundle's `primary_ip` section shows whether each source is on, how
many devices the sync manages, and how many have no primary IP, by role.

## Releasing the plugin

Maintainers cut releases with `invoke release` (see `scripts/release.py`):

```
invoke release --version X.Y.Z --summary "one-line note" --write
```

`--write` creates a release-candidate row and runs the local CI mirror while the
previous published release remains marked current. Rollout only happens with
`--publish`/`--finish`. Finalization promotes the candidate in a separately
tested commit, fast-forwards `main`, and pushes `vX.Y.Z`. The tag workflow builds
and validates one wheel/sdist pair, inventories the installed NetBox runtime in
a CycloneDX SBOM, publishes the pair to PyPI over OIDC, then attaches those exact
same bytes and the SBOM to the GitHub release. The release command waits for that
workflow to succeed before reporting completion.

### Which gate a push runs

The git `pre-push` hook calls `scripts/pre_push_gate.py`, which picks the tier:

- **A branch push runs `invoke ci-quick`** (about 35 minutes): the static checks, lint, docs, the built package and the upgrade leg, none of which needs the docker stack. Run the tests for what you changed yourself before pushing.
- **The release cut (`--write`) runs the full `invoke ci`** (about four hours), the Django, scenario, retry-scale and UI suites included. That is where a release is decided.
- **A tag push runs the quick tier only when its tree is proven to be the gated one.** The cut records a digest of every file except the release plan in the plan's Release Authorization, and `scripts/gated_tree.py` recomputes it from the tagged commit. If another change landed on `main` after the cut, or the plan records no digest, the tag push runs the full gate again.
- **`FORWARD_NETBOX_FULL_GATE=1 git push` forces the full gate** on any push.

`invoke ci` itself runs the cheap legs first and the long suites last, so a defect in the packaging or the upgrade path fails in minutes instead of at the end of a four-hour run.

## Large-fabric fetch safety

By default a workload's Forward fetch is bounded only by counts (HTTP request
timeout, async poll count, pagination page/row caps). On very large fabrics a
single pathological shard can still consume hours while the sync sits in the
planning phase. Set an optional per-workload **wall-clock** budget on the
source parameters:

```
workload_fetch_timeout_seconds: 10800   # 3 hours; 0 (default) = disabled
```

When set, one monotonic deadline spans all retries and the diff→full fallback
for that workload; on breach the fetch stops cooperatively (mid-poll or
between pages), the model is recorded as failed with a `fetch_budget_exceeded`
diagnostic (non-destructive — no deletes/prune run for a model that never
fetched), and the sync proceeds with the other models. Leave it at 0 unless a
sync is hanging; size it above your largest legitimate model fetch (2M-row
IPAM models are real at scale).

## Security and deployment hardening

The plugin has two operator-facing trust boundaries (see `SECURITY.md` for the
full policy):

- **Credential encryption + `SECRET_KEY`.** The Forward API password is encrypted
  at rest (Fernet, keyed off Django's `SECRET_KEY`) and masked/redacted in the
  UI/API/logs, so a database dump no longer contains a usable password. Protect
  `SECRET_KEY` accordingly, and note that **rotating `SECRET_KEY` requires
  re-entering the password on each Forward source** (old ciphertext can no longer
  be decrypted). Keep database backups access-controlled and give the Forward
  service account least privilege.
- **Restrict who can sync.** A sync performs inventory-wide create/update/delete
  across DCIM/IPAM and is not gated by NetBox object-level permissions. Treat
  creating a Forward source or triggering a sync as broad DCIM/IPAM write access
  and limit it to trusted operators. Destructive actions (device prune, IPAM
  delete-tagging) are dry-run-by-default and refuse to act on an empty Forward
  scope.

## Alerting

Two management commands surface problems without watching the UI; schedule them
(cron, systemd timer, or a NetBox custom script):

- `python manage.py forward_collection_gap_alert --fail-on-breach` — alerts when a
  sync's backfilled (tagged-but-not-freshly-collected) device count crosses a
  threshold.
- `python manage.py forward_stuck_job_alert --fail-on-stuck` — alerts when a
  forward_netbox background job is wedged (still PENDING/RUNNING in the database but
  with no live worker execution, e.g. a worker died or the heartbeat went stale).

Both print a JSON report and exit non-zero on breach when the `--fail-on-*` flag is
set, so a scheduler can treat a non-zero exit as the alert condition.

## Metrics

`python manage.py forward_metrics` emits plugin metrics in Prometheus
text-exposition format on stdout (source/sync/ingestion counts, jobs by status,
wedged-job count, and the age of the most recent completed job). Point a
node_exporter textfile collector at its output, or run it from a scrape sidecar, to
graph and alert on Forward sync health in Grafana/Datadog.

## Upgrades

See the [Upgrade and Rollback](upgrade.md) guide. Always back up the NetBox
database before upgrading; restore-from-backup is the supported rollback across a
schema migration, since some migrations are not fully reversible.
