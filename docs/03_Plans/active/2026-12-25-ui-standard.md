# Plugin pages: readable summaries and an accessible, phone-wide UI

## Goal

Plugin pages read as tables with the raw JSON behind a closed toggle, pass an
axe check, and do not scroll sideways on a 390 px screen.

## Constraints

NetBox and Tabler components only. No data, API or migration change. The
support bundle still holds every figure under the page's own card title.

## Touched Surfaces

Plugin templates and one template filter, the sync form's model checkbox
labels, the site rules widget, the UI harness (a new required journey), the
`axe-core` development dependency.

## Approach

One filter draws every stored summary. `page-audit` crawls the plugin pages and
fails on any finding not listed in `scripts/ui/audit-baseline.json`, and on any
listed entry that no longer happens. The baseline holds NetBox's own theme and
markup findings (described below), and `check_harness` refuses any addition to
it compared with the base branch.

Gate changes, in their own commit and for separate review:
`required-journeys.txt` and `release-legs.json` gain `page-audit`;
`audit-baseline.json` becomes a gate file, and the harness check compares it
with the base so it can only shrink. In the feature commit,
`test_bundle_label_index.py` matches the new include name and ignores generated
summary rows, and journey 02 reads the setting's label instead of its raw key.

The baseline excuses NetBox's theme colour on primary buttons, NetBox's `h5`
card-heading convention (which plugin cards follow) and, as NetBox renders no
`main` landmark, the `region` and `landmark-one-main` rules as a whole.

## Validation

`invoke ui-test`, `invoke test-isolated`, `invoke harness-test`, `invoke lint`.

## Rollback

Revert the commits. Nothing stored changes.

## Decision Log

- NetBox's look, not the Forma component library (the pages are server
  rendered inside NetBox).
- Progress stays as NetBox's percentage bars for now (issue 75).

The audit baseline, the required journey list, the release legs and the gate
file list change in their own commit, read separately.
`check_harness` and `gate_surface` carry that comparison.
The device analysis list links its blast radius to the analysis page.
It also excuses the three change validation policy pages at 390 px: NetBox's
page header prints the model's full name, which does not wrap.
It also repairs two failures already on main: black formatting in the harness
check and its test, and a README intro test that only accepted the release
candidate wording after 26.12.0 was promoted.
Each README intro must match the wording its own release table calls for.
