# The stale IPAM audit compares NetBox with the complete Forward result

## Goal

The stale global IPAM audit and the delete-eligible tag judge VLANs, VRFs and prefixes against the complete current result of every enabled map, and say "not measured" when that result cannot be had. Comparing only the rows a run would apply can no longer make live objects look stale, including after a site rules change. The comparison is against the sync's current scope: an object that a narrower device-tag scope leaves out of the result is still reported stale. The owner confirmed on 2026-12-01 that device tags choose devices and IPAM follows from them, so this is intended; the page, button, commands, tag advice and Operations Guide say it.

## Constraints

- The audit reads only and the tag action deletes nothing. A sync, the drift preview and the saved workload state behave as before.
- A model that is not measured keeps its tags as they are.
- No migration and no new query. The audit may take longer, because it always runs the full queries.
- The support bundle carries model names and reason codes for unmeasured models, never the text of a failed fetch.

## Touched Surfaces

- `forward_netbox/utilities/query_fetch_execution.py`: a fetch can ask for the complete result.
- `forward_netbox/utilities/scope_ipam_audit.py`: the "not measured" result.
- The audit page, the support bundle, the two commands, the Scope Reconciliation button text and the Operations Guide.
- a private test, `test_scope_ipam_audit_require_diff.py` and `test_scope_ipam_audit_surfaces.py`.

## Approach

A complete-result fetch never runs a Forward diff, never drops rows that an earlier run already applied, and neither reads nor writes the saved workload state. A failed or refused map, a map that can only run as a diff, or no rows while NetBox holds objects makes the model "not measured": nothing in it is stale. `Require diff` limits what a sync runs, so it does not stop the audit. `--fail-on-stale` fails when a model is not measured. A stored result from an earlier version tells the reader to run the audit again. Its rows and its stale count say it is from an earlier version, on the page and in the support bundle. The advice printed with delete-eligible tags says that NetBox does not refuse every delete of an object in use: in NetBox 4.7.4 a deleted VLAN is cleared from interfaces and nothing protects a prefix. A tag created by an earlier release gets its description rewritten at the start of the next tag run, even one that then fails, so a user allowed to run the action causes that fixed edit to the tag. An upgrade also rewrites the description of an existing tag, through the `post_migrate` signal and with no new migration, so an install that never runs the action does not keep the old text. It creates no tag. It is one UPDATE touching only `slug` and `description`, with no select and no change log entry, and does nothing without a tag table, so a database that is behind does not make `migrate` fail. netbox-docker starts `migrate` only when a migration is pending and this change adds none, so a container upgrade keeps the old text until `migrate` or the tag action is run; the guide and release note say so. A data migration was not added: it would make every open branch need migrating. It replaces a description an operator has edited. The description says tags from 3.0.19 or earlier may be wrong and to run the tag action again, because the upgrade does not change which objects are tagged. Also, the support bundle marks a stored tag run from an earlier release, and the audit command's advice carries the same scope and delete cautions.

## Validation

- The three test modules above, with the older `test_scope_ipam_audit`, `test_audit_report_views`, `test_log_export`, `test_bundle_label_index`, `test_button_jobs` and `test_query_fetch_execution`.
- Each guarantee in the fetch and the comparison was disabled once and a test failed.
- Before a release: reproduce on the local stack by changing site rules after a sync, then running the audit and the tag action.

## Release note

Container upgrades must run `manage.py migrate` by hand, or the tag action, to replace the old tag text.

Releases up to 3.0.19 could tag live VLANs, VRFs and prefixes `forward-delete-eligible`. The release row must say to run the tag action again after upgrading and to delete nothing because of an older tag or audit result.

## Rollback

Revert the change. Nothing is stored in a new form. A tag description rewritten by an upgrade or a tag run keeps the new text. Reverting brings back the false stale results.

## Decision Log

- Rejected: dropping the saved workload state before an audit. A read-only report must not change what the next sync does.
- Rejected: treating a failed map as zero rows. That calls every object of the model stale.
- Rejected: refusing the audit on a `Require diff` sync. The setting is about what a sync applies.
- Limit: a map with `diff_commit_id` set by hand fetches through a provenance query instead of the main query. Nothing here tests that the two return the same objects.
