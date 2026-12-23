# VMware hosts, clusters and virtual machines from Forward

## Goal

Operators who collect a vCenter in Forward can sync it into NetBox's
`virtualization` app: a cluster per vCenter and ESXi host group, the ESXi host
as one device, and the virtual machines Forward can see, with the data Forward
actually holds. The feature is opt-in and off by default.

## Constraints

- What Forward holds is thin. A vCenter is a `network.devices` row (vendor
  VMWARE, model "VirtualCenter" or none, device type OTHER). ESXi appears as one
  SWITCH row per host and virtual switch (OS ESXI, model "ESXi"), named
  `<vcenter>_<host>_<vswitch>`. Virtual machines exist only as `devices.hosts[]`
  rows on those switch rows (host type InferredHost or EdgeNode, a MAC, one to
  three addresses, sometimes no name).
- Forward does not hold cluster, power state, CPU, memory, disk or datastore.
  The sync must not invent them, and the docs must say so.
- A virtual machine without a name has no stable key. Those rows are counted and
  skipped, never created.
- Deletes follow the existing rule: a destructive path needs an explicit
  allowlist, and nothing is deleted on a partial or unmeasured result.
- This was not tested against a live vCenter; the first release says so.
- Optional-plugin and branching rules from `ARCHITECTURE.md` apply.

## Touched Surfaces

- `forward_netbox/queries/`: new `forward_vmware_hosts.nqe`,
  `forward_vmware_clusters.nqe` and `forward_vmware_virtual_machines.nqe`.
- `forward_netbox/utilities/sync.py` and the adapter modules for the new models.
- Source and sync parameters: a `sync_vmware` switch (all three sites: form,
  validator, apply path).
- `docs/02_Reference/built-in-nqe-maps.md`, user guide, support bundle.
- Tests: query fixtures taken from the shapes above, adapter tests, switch-off
  and unnamed-row tests (`scripts/tests/test_vmware_wiring.py`,
  `forward_netbox/tests/test_vmware_sync_run.py`).
- Wiring: `choices.py`, migration 0069, `sync_contracts.py`, `query_registry.py`,
  `apply_engine_decision.py`, `branch_budget.py`, `fast_baseline.py`,
  `full_removal_reconciliation.py`, `sync_facade.py`, `query_fetch_execution.py`,
  `sync_vmware_fetch.py`, `sync_vmware_apply.py`, `sync_runner_adapters.py`,
  `bundle_ui_figures.py`, `views.py` and the ingestion template.

## Approach

1. Group the per-switch ESXi rows into one host by the `<vcenter>_<host>_`
   prefix, and prove the grouping on recorded row shapes.
2. Cluster per vCenter first; a finer cluster only when Forward exposes one.
3. Virtual machines from named host rows on ESXi switches: name, MAC, addresses;
   interface only when present. Platform and resources stay empty.
4. Behind `sync_vmware`, default off. Counts of skipped unnamed rows shown in
   the run and in the support bundle.

## Validation

`invoke harness-check`, `invoke lint`, the full Django suite on a test host,
a broken-once mutation for the grouping and for the unnamed-row rule, the
operator-text check. No live check is available; say so in the release notes.

## Rollback

Turn `sync_vmware` off; objects it created keep their `forward-vmware` tag so
the operator can list them, and turning it off removes nothing. Migration 0069
only widens the NQE map model choices (an `AlterField`); reversing it is safe
once no map points at a VMware model.

## Decision Log

- Rejected: inventing cluster and resource fields from names. Forward does not
  hold them.
- Rejected: waiting for a Forward VMware data model. Craig chose to ship what
  Forward holds (2026-12-02).
- Kubernetes and OpenShift: not built. Forward has no NQE model for them yet.
- 2026-12-08, wiring: the three VMware models are registered like any other
  model (choices, contracts, built-in maps, apply-engine blockers, branch
  ordering, fast-baseline exclusions, removal policy) but never run as per-map
  jobs. One fetch step (`ForwardQueryFetcher._fetch_vmware_workloads`) reads
  their maps together, because a VM's cluster depends on how many vCenters the
  whole result holds; `sync_vmware_fetch` compares the plan with NetBox and
  emits only rows that would change something, so an unchanged estate stages no
  branch. The models count as enabled only while the source switch is on
  (`sync_facade.is_model_enabled`).
- 2026-12-08: a VM interface is `nic-<mac>` keyed by VM and MAC; addresses are
  assigned as global host addresses and never taken from another object.
  Ownership is the `forward-vmware` tag; untagged objects are counted as held.
  A VM with no single vCenter is counted and not created, and stays "seen" so
  it is never removed. Removals need a complete result with the switch on.
- 2026-12-08, hosts: the owner decided "whatever is native to the NetBox
  model": one `dcim.Device` per ESXi host, at the
  device sync's site, in the vCenter's cluster when there is exactly one, with
  `VirtualMachine.device` set; other device paths skip the `forward-vmware` tag.
- 2026-12-08, merge cycle (live, release-blocking): removing a VM failed the
  whole merge with "Cycle detected in dependency graph". Branching orders a
  DELETE before the DELETE of every row its prechange names; the interface
  names its MAC (`primary_mac_address`, SET_NULL) and the MAC names the
  interface (`assigned_object`). Branching's own sorter breaks that loop
  (`_break_dependency_cycles`), but the plugin's replacement sorter
  `_order_collapsed_changes_fast` never called it.
  `bulk_merge._break_set_null_delete_cycles`
  drops an edge derived only from a SET_NULL field, and only when it closes a
  cycle, so the MAC is deleted first and the database blanks the field. The
  same pair arises for a removed device interface with a primary MAC, so the
  fix is in the merge, not in the VMware delete path. Tests:
  `test_vmware_executor_run` (two runs, VM gone) and
  `test_set_null_delete_cycle` (device interface; VM with primary MAC and
  primary IPv4; VM with only a primary IPv4; each staged in a real branch and
  merged).
- 2026-12-08, review of 1d9c886b (red tests first): a VM the brake keeps
  keeps its interfaces; a hidden many-to-many (a ConfigContext's clusters, a
  Service's addresses) keeps the object; the sync's own addresses and MACs
  are checked for what a person attached before they cascade; an unassigned
  address the sync did not make is held, never taken; an interface holding
  the VM's primary address is kept; the card counts interfaces removed with
  their VM; a separately queried interface row's `collected` counts.
  Fixed in the commit after the red one. The empty-result check stays per
  model, not per vCenter (a renamed vCenter looks like a vanished one; ADR
  decision 7 says so). Spec amendment for S03/S04/S09 drafted, not
  confirmed, S02 left for a spec revision: `2026-12-08-vmware-spec-amendment.md`.
- 2026-12-08, second review of e7ef71b5 (decided): a cluster whose vCenter
  row is not in the run holds every removal in it (VMs, interfaces, hosts,
  the cluster), held before the brakes and counted
  (`removals_held_no_vcenter`); a present but empty vCenter still removes. A
  run therefore never removes a cluster. Red tests in afff9e9d.
- 2026-12-08, re-review of 7820d56e: the interface brake's total counts
  only interfaces the run could remove or still sees (not a vanished VM's,
  a held vCenter's or a name the sync does not give), so 1,000 held in one
  vCenter cannot let 50 of 100 go in another. While any owned cluster is
  missing from the run, owned hosts and VMs with no cluster are held too
  (unprefixed rows with several vCenters, NSX included). VMs with no
  cluster are never created, so that half is a guard. Red tests in ad3e2529.
  Found then: a VM whose rows sit on a device prefixed by a vCenter missing
  from the run falls back to the one remaining vCenter (`_vm_cluster`) and
  was moved there, ending the hold for its interfaces on the next run.
- 2026-12-08 (coordinator, decided): an owned host or VM is never moved out
  of an owned cluster whose vCenter row is not in the run; it stays and is
  counted (`moves_held_no_vcenter`). A move between two reported vCenters
  still happens. This reverses "a VM follows the single vCenter when it
  changes": two run tests changed with it. Red tests in 01cbb23f. Review
  found a held host still offered as a VM's host made that VM row differ on
  every run; a VM now names a host only in its own applied cluster (red test
  in 6834cf76).
- 2026-12-08, full private gate on integ/26.12: (1) the slice-2a sealed
  test S18 holds every ForwardSource method to its pre-slice tree, and the
  VMware branch had added `sync_vmware` to `get_masked_parameters`. The
  method is back as on main; the source page and API add the switch through
  `shown_vmware_parameters` beside it. (2) The case-insensitive device lookup
  imported a helper from `sync_primitives` inside a function, a backward
  import not in the cycle record; it now excludes the VMware tag itself
  (`FORWARD_VMWARE_TAG_SLUG`, domain). That also clears the "accepted later
  slice, inventory stale" findings for the decision record and the decision record.
  (3) the decision record records its gate (the private tool's the private spec verification);
  gate_lines 31 to 32. (4) `group_esx_hosts` is removed now that S03 and S04
  no longer call it (the ratchet flagged it as a new dead export).
- Not done:
  an address Forward stops reporting is not unassigned; the drift preview does
  not measure the VMware models; no live vCenter check.
