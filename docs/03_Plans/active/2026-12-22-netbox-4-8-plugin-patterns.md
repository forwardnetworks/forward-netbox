# NetBox 4.8 recommended plugin patterns

## Goal

The plugin follows NetBox 4.8's documented plugin patterns outside background
jobs: nothing depends on inline script, object pages are declared as UI layouts,
records appear in global search and list filters, the three policy models can be
bulk imported, the REST API gives each record its URL, internal bookkeeping
models are not offered as object types, and the plugin names its author.

## Constraints

- Every page keeps the information and actions it had.
- View permission behaviour is unchanged. New views use NetBox's own generic
  views and permissions.
- No credential, parameter or collected value is put in the search index.
- Background jobs are not touched here.

## Touched Surfaces

`search.py`, `views.py` (the layouts), `forms.py`, `filtersets.py`,
`widgets.py`, the API serializers, `models.py` (`_netbox_private` only),
templates, static scripts, `README.md`, `COMPATIBILITY.md`, `ARCHITECTURE.md`.

## Approach

- Card markup moves unchanged into one panel template each; a layout places them.
- The 10 report and tab pages keep their templates: NetBox applies a layout only
  to object views, and these are report views.
- Confirmation prompts move to a `data-forward-confirm` attribute read by one
  static script.
- Bulk import covers drift policies, change policies and validation policies.
  Sources hold credentials; NQE maps and syncs are validated by their forms.

## Validation

- `invoke test-isolated` on the NetBox 4.8 image, including
  `forward_netbox.tests.test_netbox_patterns`.
- A comparison of every page's text, links and forms before and after, on one
  seeded database.
- A browser check of the confirmation prompts and the site-rule builder.

## Rollback

Revert the commits. There is no migration. Search cache rows for the plugin's
records are dropped by `manage.py reindex forward_netbox`.

## Upgrade notes

Run `collectstatic` (new static scripts) and `reindex forward_netbox` (existing
records are not searchable until then). NetBox's `upgrade.sh` does both.

## Decision Log

- Attribute panels (`ObjectAttributesPanel`) were not used: they change how
  values read, and the support bundle's label index reads the page templates.
- The source serializer keeps `url` as the Forward base URL; adding the API
  self-link there would change what existing clients read.
- The layouts live in `views.py`, not in their own module: a new module imported by
  the views would have needed a new `web-ui` adapter group member, which the
  architecture ratchet refuses.
