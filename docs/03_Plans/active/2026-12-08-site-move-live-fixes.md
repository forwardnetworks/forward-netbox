# Three faults a live site-move run found

## Goal

A live run of the site-move feature (PR #8, unreleased) against a real Forward
network and NetBox found three faults:

1. The site-move report named no site after any merged sync. The Scope
   Reconciliation read the sync's device map through the sync's own fetch, which
   narrows each map to what changed since the last merge. After a merged sync it
   returned 0 rows (115 with the complete result), so the device map read as "not
   available" and the report, the preview and the removal named nothing. A newer
   snapshot that changed some devices would have returned only those, so every
   other site Forward uses would have looked unused.
2. One Forward VLAN row with an id NetBox cannot store (4096) failed the whole
   sync: the bulk VLAN apply raised `ValidationError` from `full_clean`.
3. After a removal finished, the page still showed the preview it used and its
   "Delete the N VLANs this preview lists" button.

After this change the report reads the complete device map, a VLAN id outside
1-4094 is skipped and counted, and a preview a removal used is marked and no
longer offers the delete.

## Constraints

- Nothing is deleted that was not deleted before. A skipped row never becomes a
  delete: the skip is made where the row is applied, after the fetch, so the saved
  workload state, full-run removals and the audits still see the row.
- VLAN identity is (site, vid), so a skipped out-of-range row cannot stand for an
  existing VLAN; no VLAN is made to look gone.
- The removal rules of the decision record are unchanged: the page only hides the
  confirm of a used preview. The sealed scenario tests stay as they are.
- No migration, no query change (a published or pinned query keeps working).
- No customer names, network ids or snapshot ids in the repo.

## Touched Surfaces

- `forward_netbox/utilities/scope_reconciliation.py`: `_forward_device_sites`
  fetches with `complete_result=True` and says the map is not available when one
  of its maps failed.
- Other callers that read a fetch as the whole result:
  `utilities/apply_identity_audit.py` (`_default_fetch_rows`) and
  `utilities/routing_catalogue_cleanup.py` (`_fetch_scope_names`, which feeds a
  delete).
- `forward_netbox/utilities/sync_primitives.py`: the out-of-range VLAN reason and
  the range check (`sync_reporting.py` re-exports them, so no module gains an
  import edge the private tool's ratchet would count); `skip_reason_catalogue.py` explains
  the reason. It is not a
  rollup reason: the bulk apply never emits rollup summaries, so each skip logs its
  own warning (up to the per-reason detail limit).
- `utilities/apply_engine_bulk.py` (bulk VLAN apply), `utilities/sync_ipam.py`
  (adapter VLAN apply), `utilities/sync_interface.py` (an interface's untagged
  VLAN), `utilities/sync_aci.py` (an ACI static port binding's encap VLAN).
- `utilities/site_move_leftovers.py`, `views.py`,
  `templates/forward_netbox/forwardsync_site_move.html`: the used preview.
- Tests: `test_complete_result_after_merged_sync.py` (a real single-branch sync
  that merges, then the Scope Reconciliation job and the site-move report),
  `test_vlan_id_out_of_range.py`, `test_site_move_used_preview.py`,
  `test_absence_readers_complete_result.py` (the apply-identity audit and the
  routing catalogue cleanup through the real fetcher), `test_sync_aci.py`.

## Approach

1. Every caller that reads absence from a fetch asks for the complete result.
   The Scope Reconciliation's device map, the apply-identity audit and the routing
   catalogue cleanup's scope names did not. The catalogue cleanup deletes: with a
   Forward diff, its in-scope names came from the changed rows only, so a
   definition an in-scope device still holds could be named out of scope. It now
   also refuses when a map failed. Callers that plan what a sync applies keep the
   narrowed fetch (the sync, the dependency preview, validation, the smoke plan and
   the fast-baseline proof, which refuses when any saved state exists).
2. A VLAN id outside 1-4094, or one that is not a number, is skipped where the row
   is applied, counted as skipped, logged with the id and the site, and recorded
   as a non-blocking skip issue with that reason (the Issues tab and the bundle
   count it by reason; on an auto-merged run the per-model statistics are reset to
   the merge's counts, so they are not where a person sees it).
   The same check covers an interface's untagged VLAN (the interface is still
   applied, without the VLAN) and an ACI static port binding's encap VLAN.
3. The page and the support bundle mark a preview a removal used ("Used by removal
   job"): the confirm button is gone and the page says to preview again. The
   preview's lists stay, under the heading "VLANs this preview lists", because the
   sealed S03 test requires every label the bundle carries (that one, "Site",
   "Kept, with the reason") on the page. A refused removal did not use it.

## Validation

- Red tests first: 397c336b. Fault 1 fix: e46a09b3 (complete result in the three
  readers). Fault 2 fix: 511660f8. Fault 3 fix: bae3a0ef. Review fixes: the commit after it
  (ACI primary encap checked after its drop, the identity audit refuses a failed
  map, the VLAN delete guards the id, two test fixes). CI at d7086239 (5144 ran, 3 failed) found the identity-audit
  test never failed its map, and the VLAN tests read statistics the merge resets;
  fixed in 149d93bb. Review of 149d93bb: red tests b5f2f5ab; fix in the commit
  after it (Prune orphans prunes no site and the pair proof holds every pair while
  the device map did not answer in full; a sync without `dcim.device` keeps the
  slug-only prune; the Scope page's orphan-site count follows the same gate;
  `vlan_id_in_range` handles an infinite float; docs). Tests run on the CI VMs only; not
  run on the development host.
- the private ratchet script (no new findings), `invoke harness-check`, `black`,
  `flake8` where they run without a build.
- Before release: a live run that merges a sync, then Refresh on the Scope page,
  then the site-move page names the old sites; a Forward VLAN 4096 row syncs.

## Rollback

Revert the commits. Nothing is stored in a new form; a removal job's data is read,
not changed.

## Decision Log

- Rejected: filtering VLAN ids in `forward_vlans.nqe`. A published or pinned query
  keeps emitting the row, and a filtered row is not counted anywhere.
- Rejected: dropping out-of-range rows in the fetch. The fetch feeds the saved
  workload state and the removal computations; a row dropped there is absence.
- Rejected: refusing a used preview in the removal itself. the decision record §3
  decides what is refused; each VLAN is tested again anyway. The page change is
  enough to stop the misleading offer.
- Not changed: the fast-baseline proof still refuses a VLAN id outside 1-4094 (a
  gate; the ordinary path now skips the row).
- Not changed: the drift preview's advisory count of out-of-scope routing policy
  (`views._catalogue_outside_scope_in_netbox`) reads the narrowed fetch; with a
  Forward diff it can be wrong. It deletes nothing.
- Released versions: fault 2 is in every 3.0.x release (bulk VLAN apply with
  `full_clean` and no range check). Fault 1's device-map read is in 3.0.19 too
  (site mismatch, duplicate-pair proof and Prune orphans' site list); the site-move
  feature is unreleased.
