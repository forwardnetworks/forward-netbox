# A Site Move Reports What It Leaves Behind and Removes Only VLANs It Can Prove It Created

## Goal

After site mapping rules move devices to new sites, the old sites still hold VLANs
(and prefixes, locations and change-policy rules), so the old sites cannot be
deleted and **Prune orphans** alone does not finish the job. The operator gets:

- a report, on the scope page and in the support bundle under the same labels, of
  everything that still points at a site the Forward result no longer uses;
- a reviewed action that removes only the VLANs the sync can prove it created, that
  Forward no longer returns, and that nothing uses;
- a fix so **Prune orphans** keeps a site a change-policy rule names instead of
  silently deleting the rule.

## Constraints

- Nothing is removed automatically: a sync run never calls the removal action.
- VLANs only. No prefix, interface, VLAN group, location or rack is deleted or
  edited, and no link is removed to make a VLAN removable.
- A result that is not complete (the fetch failed, or came back empty) removes
  nothing.
- A VLAN a person created, or one with no creation record, is kept.
- Every delete is recorded in the change log under the person who confirmed it.
- No customer names, network ids, snapshot ids or hostnames in the repo.

## Touched Surfaces

- `forward_netbox/utilities/site_move_leftovers.py` (new): `build_report`,
  `bundle_matches_report`, `removable_vlans`, `vlan_created_by_run`,
  `confirm_removal`.
- `forward_netbox/utilities/scope_reconciliation.py`: `_occupied_site_ids` counts
  sites named by a change-policy rule.
- `forward_netbox/utilities/bundle_diagnostics.py`: new `site_move_leftovers`
  support-bundle section.
- `forward_netbox/views.py`, `forwardsync_site_move.html`, scope page button: the
  operator view (report, preview, confirm).
- `docs/02_Reference/site-mapping-rules.md`: which objects follow a move, which do
  not, and the steps to empty an old site.
- Tests under `forward_netbox/tests/test_site_move_*.py`.
- After the review (2026-12-07): `forward_netbox/jobs.py` (`SiteMovePreviewJob`,
  `SiteMoveRemoveVlansJob`), `utilities/sync_facade.py` (two button kinds,
  `sync_write_active`), `api/views.py` (two REST actions),
  `tests/test_button_jobs.py` (work-function map). the decision record, accepted
  2026-12-07 (commits 8ff7f3e9, 893d8458).
- After the final reviews (2026-12-07): `scope_reconciliation.py` stores the
  sites Forward uses (`forward_site_ids`, `forward_site_slugs`) and
  `_orphan_site_candidates` (one rule for Prune orphans, its preview and the
  site-move page); `site_move_scope_report` reads those lists;
  `sync_facade.sync_wrote_since`; the removal's OpenAPI request body
  (`api/serializers.SiteMoveRemovalRequestSerializer`); `operations.md`.
- After the third review (2026-12-07): `site_move_leftovers.unused_sites`
  (the shared removal rule), `_unnamed_sites` (the report's sites),
  `_current_scope_report`, the per-VLAN device check.

## Approach

The report reads NetBox and the stored scope report; it never calls Forward. The
preview asks Forward for the complete result and lists the exact VLANs. Confirming
rechecks each VLAN (created by a run of this sync, absent from the complete
result, unused) and deletes only those that still pass, keeping the rest with a
reason. A VLAN's own change history does not count as a use.

After two reviews rejected the first build (2026-12-07):

- One reference check (`site_move_leftovers._references`) serves the VLAN use test,
  the site report and Prune orphans: foreign keys, one-to-ones, many-to-manys (hidden
  ones included), generic foreign keys and object custom fields. Rows that only
  record or index an object are not uses: change history, tags, NetBox's search index
  (`extras.CachedValue`), notifications, finished jobs, diffs of finished branches.
  A bookmark, subscription, journal entry, contact, image, L2VPN termination, a job
  still waiting and any unknown model are uses.
- The list shows only VLANs the person may see and offers only those they may
  delete; the removal deletes only those (`restrict=True` from the job).
- Preview and removal are button jobs; the removal names the reviewed preview job,
  refuses a stale one, refuses while a sync run or merge is queued or running (also
  before each VLAN), limits itself to candidate sites, and works in main.

## Validation

State on 2026-12-07 (branch `feat/site-move-leftovers`, PR #8):

- the decision record: 25 of 34 scenarios bound red and sealed (f98a6800): S01, S02,
  S07, S12, S14, S15, S17, S19, S20, S23, S24 red at b20efd69; S03 at d51f39c5;
  S08, S10, S11, S16, S21, S25 to S32 at acd013fc (the tests on the pre-fix
  tree). Pending: S04, S06, S09, S13, S18, S22, S33, S34 (a reader found their
  red proved nothing; S06 and S22 have new tests in
  `test_site_move_recorded_calls.py`) and S05 (a guard).
- Full suite green at e51511f1 (5100 tests) on a CI VM. Not yet run after the
  scope-report and mid-removal fixes.
- Not yet verified: a live run against a real Forward network and NetBox (the
  release gate's browser and live checks). This plan stays active until then.

- `<private test module>`, `_merge`, `_text`,
  `test_site_move_prune_keeps_policy_sites`, `test_site_move_view` and
  `test_bundle_diagnostics_parity`: 34 tests, run on a build host (the record
  names the host with each result).
- Break-once for each scenario test: the code was broken on purpose and the tests
  failed each time.
- `invoke harness-check`, `black`, `flake8`.
- Not yet verified: the full Django suite against the main baseline, and a browser
  run of the confirm path.
- Review fixes (2026-12-07): red commits and labels in PR #8. Tests run only on
  the CI VMs. Not yet verified at all: the NetBox field names the new code
  reads (CachedValue, Notification, Job, CustomField.related_object_type), checked
  only against this repo's own use of them.

## Rollback

Revert the feature commits. No migration is added. VLANs already removed through
the confirm action are recorded in the NetBox change log and can be recreated from
it.

## Decision Log

- Remove VLANs only. Prefixes and interfaces carry addresses and links the sync
  cannot prove it owns, so they stay in the report.
- Keep the action behind review, not in the sync run, so an incomplete fetch can
  never delete anything.
- Count a site named by a change-policy rule as occupied: the rule is a hidden
  relation (`related_name="+"`) that Django does not list, so the old check
  cascade-deleted it.
- Count config contexts and change-validation policies (many-to-many) and records
  people attach (generic) as references: the guide says prune once the report is
  empty, and a scope left with no site applies to everything.
- The search index, notifications and finished jobs are not uses: NetBox writes
  them for every VLAN, so counting them made nothing removable in production.
- Refuse the removal when the sync's own status says it is queued, syncing or
  merging even with no job behind it, from the REST API as from the page (S19).
- The removal job saves what it deleted every 25 VLANs and on a job timeout, and
  says it stopped, so a removal of thousands of VLANs never loses its record.
- The stored scope report carries every site Forward uses. The site-move code
  had read `forward_site_id_by_device_pk`, which holds only devices with
  duplicated names: with none the feature offered nothing, and with a pair every
  other live site became a candidate. Every test had built the report by hand;
  the new tests build it with the real producer. A report stored before this
  carries no lists, names no site, and the page asks for a new Scope
  Reconciliation.
- A site Forward names by device map or by location slug is never a candidate,
  for Prune orphans too: before, the slugs counted only when the device map
  gave no answer, so Prune could remove a site Forward knew only by location.
  Prune now keeps more sites (release note).
- Once a run of the sync is queued or one of its merges finishes after the
  removal started, the removal deletes nothing more: the
  Forward result and sites it read at the start may be out of date.
- Location slugs use the sync's own slug (`site_tag.site_slug`, the shared NQE
  `slugify`), with Django's form kept too; before, a location with `_`, `.`, `&`
  or accented letters missed its site, which a failed collection left protected
  by that slug alone. Prune orphans takes the same slugs.
- A site holding any NetBox device stays in the report with its devices
, and the preview shows its VLANs
  as kept ("its site holds a device"). Nothing on it is removed: not the
  preview's removable list, not the removal (each VLAN is rechecked under its
  lock, so a device that arrives after the preview or during the removal keeps
  it), not Prune (`unused_sites`, the one removal rule). This only narrows
  deletion, so neither ADR needs new text.
- A stored scope report whose device map could not be read names no site and
  asks for a refresh. The removal is refused
  (`scope_report_older_than_the_latest_run`) when a merge finished after the
  stored scope report was made.
