# VMware spec amendment draft

## Goal

Bind the sealed scenarios S03, S04 and S09 of the decision record to the functions
production calls, and record what S02 and S09 need beyond an amendment, so the
superseded `requested_queries` and `group_esx_hosts` can be removed afterwards.

**Status: recorded.** A second reader reviews the diff below
first. Recorded 2026-12-08 by agent:forward-netbox after the second review; the sealed file in the
tree is unchanged (sha256 `17016a2c...7b9b`, as the spec seals it).

## Constraints

- The private tool's `spec amend` records a reviewed edit when the scenarios are unchanged;
  it cannot tell whether an assertion was weakened. The reader checks that.
- `group_esx_hosts` and `requested_queries` stay until S02, S03 and S04 no
  longer call them: the sealed tests still do.
- Scenario text is not changed by `amend`. Where the text itself is stale
  (S02, S09 below) that needs a spec revision and re-acceptance.

## Touched Surfaces

- a private test (sealed): S03, S04, S09 bodies and the
  `ESX_ROWS` fixture (adds `hostNames`, as the shipped hosts query returns).
- Later, by spec revision: S02's binding and S09's given.

## Approach

- S03: `group_esx_hosts` -> `match_esx_rows`, with the vCenter names taken
  from `build_clusters` on the given vCenter row (as the planner takes them),
  not written in; the same assertions (no unmatched row, one host
  `esx07.lab.local`, vCenter `vc01`).
  The fixture rows gain `hostNames: ["esx07.lab.local"]`; the row names are the
  given ones.
- S04: `group_esx_hosts` -> `match_esx_rows`; same assertions (no host, the row
  is unmatched). The row gains a `hostNames` that does not prefix its name, so
  it is the name shape, not a missing field, that leaves it unmatched. Added:
  a `vc01_esx08_vSwitch0` row with `hostNames: ["esx07"]` (the separator shape
  and a known vCenter, but not its host) is unmatched too, so no `_` split
  can pass the test.
- S09: `plan_removals` -> `plan_vmware_removals(..., enabled=True)`, the gate
  `sync_vmware_fetch._removals` calls; same assertion (`b`, `c` removed). Its
  given still names `full_removal_reconciliation.py` as the delete rule;
  production refuses VMware models there and removes through
  `sync_vmware_fetch`. The given needs a spec revision.
- S02: not amended. It calls `requested_queries`, which production never calls.
  Its "then" ("the three VMware queries are not requested") cannot be shown
  from the pure module; any pure replacement would change what it asserts. It
  is shown through the fetch step by
  `forward_netbox/tests/test_vmware_sync_run.py::test_switch_off_reads_no_vmware_query_and_writes_nothing`.
  Recommended: rebind S02 to that test by a spec revision (re-acceptance).

The diff the tool's `spec amend` showed (pinned build 26.11.23, bash):

```diff
diff --git a/a private test b/a private test
index 57e1ac95..dab26880 100644
--- a/a private test
+++ b/a private test
@@ -10,10 +10,12 @@ ROOT = Path(__file__).resolve().parents[2]
 _LOADED = []

 VCENTER = {"name": "vc01", "vendor": "VMWARE", "os": "OTHER"}
+# hostNames as the shipped hosts query returns them: the
+# host is matched by host name, never by splitting the row name on `_`.
 ESX_ROWS = [
-    {"name": "vc01_esx07.lab.local_vSwitch0", "vendor": "VMWARE", "os": "ESXI"},
-    {"name": "vc01_esx07.lab.local_dvs-a", "vendor": "VMWARE", "os": "ESXI"},
-    {"name": "vc01_esx07.lab.local_dvs-b", "vendor": "VMWARE", "os": "ESXI"},
+    {"name": "vc01_esx07.lab.local_vSwitch0", "vendor": "VMWARE", "os": "ESXI", "hostNames": ["esx07.lab.local"]},
+    {"name": "vc01_esx07.lab.local_dvs-a", "vendor": "VMWARE", "os": "ESXI", "hostNames": ["esx07.lab.local"]},
+    {"name": "vc01_esx07.lab.local_dvs-b", "vendor": "VMWARE", "os": "ESXI", "hostNames": ["esx07.lab.local"]},
 ]


@@ -58,23 +60,31 @@ class ParameterTest(unittest.TestCase):
 class AdapterTest(unittest.TestCase):
     def test_s03_recorded_rows_become_one_host_one_cluster_and_one_vm_per_named_row(self):
         module = _module()
-        hosts, unmatched = module.group_esx_hosts(ESX_ROWS)
+        # The vCenter names come from the vCenter row, as the planner takes them.
+        clusters = module.build_clusters([VCENTER] + ESX_ROWS)
+        self.assertEqual([c["name"] for c in clusters], ["vc01"])
+        hosts, unmatched = module.match_esx_rows(
+            ESX_ROWS, vcenters=[c["name"] for c in clusters]
+        )
         self.assertEqual(unmatched, [])
         self.assertEqual(len(hosts), 1)
         self.assertEqual(hosts[0]["host"], "esx07.lab.local")
         self.assertEqual(hosts[0]["vcenter"], "vc01")
-        clusters = module.build_clusters([VCENTER] + ESX_ROWS)
-        self.assertEqual([c["name"] for c in clusters], ["vc01"])
         vms, skipped = module.build_vms([_host("app-01"), _host("db-01")])
         self.assertEqual(sorted(v["name"] for v in vms), ["app-01", "db-01"])
         self.assertEqual(skipped, 0)

     def test_s04_a_row_without_the_separator_shape_is_not_grouped(self):
         module = _module()
-        rows = [{"name": "odd name no separators", "vendor": "VMWARE", "os": "ESXI"}]
-        hosts, unmatched = module.group_esx_hosts(rows)
+        rows = [
+            {"name": "odd name no separators", "vendor": "VMWARE", "os": "ESXI", "hostNames": ["esx07.lab.local"]},
+            # Separator shape with a known vCenter, but its host is not one of
+            # the row's host names: still not grouped, never split on `_`.
+            {"name": "vc01_esx08_vSwitch0", "vendor": "VMWARE", "os": "ESXI", "hostNames": ["esx07"]},
+        ]
+        hosts, unmatched = module.match_esx_rows(rows, vcenters=["vc01"])
         self.assertEqual(hosts, [])
-        self.assertEqual(unmatched, ["odd name no separators"])
+        self.assertEqual(unmatched, ["odd name no separators", "vc01_esx08_vSwitch0"])

     def test_s05_unnamed_host_rows_are_counted_and_skipped(self):
         module = _module()
@@ -120,7 +130,10 @@ class AdapterTest(unittest.TestCase):
             {"name": "c", "owned": True},
             {"name": "p", "owned": False},
         ]
-        removed = module.plan_removals(existing, seen_names={"a", "p"}, complete=True)
+        # Production seam: the gate the VMware removal producer calls.
+        removed = module.plan_vmware_removals(
+            existing, seen_names={"a", "p"}, complete=True, enabled=True
+        )
         self.assertEqual(sorted(removed), ["b", "c"])

     def test_s10_a_partial_or_unmeasured_result_removes_nothing(self):
```

## Validation

To be run by the second reader and on the CI VMs, not here:

1. Read the diff; confirm no assertion is weaker.
2. Apply it and run `python -m pytest a private test on CI.
3. Record (bash, pinned build), from the repo root, after applying the diff:

```bash
export PATH=$HOME/.cache/<pinned-build-dir>/26.11.23:$PATH
<tool> spec amend the decision record --file a private test \
  --reason "the decision record: S03, S04 and S09 call the production seams match_esx_rows and plan_vmware_removals instead of group_esx_hosts and plan_removals; ESX_ROWS gain hostNames as the hosts query returns them; S03 takes the vCenter names from build_clusters; S04 adds a vc01_esx08_vSwitch0 row whose host is not in its hostNames; no assertion weakened" \
  --confirm 55ef50474a35b3169c68371a14d212305fdc175964e3d1fa8cc987867b960d5b
```

4. After S02 is rebound too: remove `group_esx_hosts` and `requested_queries`
   (and `_VMWARE_QUERIES` if nothing else reads it) after a whole-repo grep.
   `match_esx_hosts` stays: the wiring tests call it.

## Rollback

Nothing is recorded. Discard this file.

## Decision Log

- 2026-12-08: drafted by agent:forward-netbox at the coordinator's request;
  not confirmed, a second reader goes first. S02 was taken out of the
  amendment after review: a pure-module test would change its subject.
- 2026-12-08, second review: no assertion weakened; both suggested
  strengthenings taken (S03 vCenters from `build_clusters`, S04 second
  unmatched row); hash updated. Still not confirmed.
