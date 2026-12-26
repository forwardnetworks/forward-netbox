from django import forms
from django.templatetags.static import static
from django.utils.html import format_html
from django.utils.html import format_html_join
from django.utils.safestring import mark_safe

# The endpoint the device-tag filters already use to list the tags Forward has.
AVAILABLE_TAGS_URL = "/api/plugins/forward/source/available-tags/"
# And the one that lists its locations, offered as suggestions for a location rule.
AVAILABLE_LOCATIONS_URL = "/api/plugins/forward/source/available-locations/"

_TABLE = """
<div class="mt-2" data-forward-site-rule-table="{field_id}" hidden>
  <table class="table table-sm align-middle mb-1">
    <thead><tr>
      <th class="text-body">Match a device by its</th><th class="text-body">Forward location or tag</th>
      <th class="text-body">NetBox site</th>
      <th><span class="visually-hidden">Remove</span></th>
    </tr></thead>
    <tbody data-rows></tbody>
  </table>
  <datalist id="{field_id}_sites">{site_options}</datalist>
  <button type="button" class="btn btn-sm btn-outline-primary" data-add-row>Add row</button>
  <button type="button" class="btn btn-sm btn-outline-secondary" data-edit-text>Edit as text</button>
  <div class="form-text text-danger" data-table-status></div>
  <span class="form-text d-block">Rules apply top to bottom; the first match wins. A NetBox_Site_ tag on a device beats every rule.</span>
</div>
"""

_BUILDER = """
<div class="border rounded p-2 mt-2" data-forward-site-rule-builder="{field_id}"
     data-source-id="{source_id}" data-tags-url="{tags_url}"
     data-locations-url="{locations_url}">
  <div class="fw-bold mb-1">Add a rule</div>
  <div class="row g-2 align-items-end">
    <div class="col-12 col-md-3">
      <label class="form-label mb-0">Match a device by its</label>
      <select class="form-select no-ts" style="min-width:11rem" data-kind
              aria-label="Match a device by its">
        <option value="location">Forward location</option>
        <option value="tag">Forward tag</option>
      </select>
    </div>
    <div class="col-12 col-md-4">
      <label class="form-label mb-0" data-value-label for="{field_id}_value">Location (a pattern, e.g. DC01*)</label>
      <input type="text" class="form-control" data-location placeholder="DC01*"
             id="{field_id}_value"
             list="{field_id}_locations" autocomplete="off">
      <datalist id="{field_id}_locations" data-location-options></datalist>
      <select class="form-select no-ts" data-tag hidden aria-label="Forward tag"></select>
    </div>
    <div class="col-12 col-md-3">
      <label class="form-label mb-0" for="{field_id}_rule_site">NetBox site</label>
      <input type="text" class="form-control" data-site placeholder="dc1"
             id="{field_id}_rule_site">
    </div>
    <div class="col-12 col-md-2">
      <button type="button" class="btn btn-outline-primary w-100" data-add>Add rule</button>
    </div>
  </div>
  <div class="form-text" data-status>{status}</div>
</div>
"""


def _site_options():
    """The NetBox sites that exist, as suggestions. A rule may name a site that does
    not exist yet (the sync creates it), so the field stays free text."""
    from dcim.models import Site

    try:
        names = Site.objects.order_by("name").values_list("name", flat=True)[:2000]
        return format_html_join("", '<option value="{}">', ((n,) for n in names))
    except Exception:  # suggestions are optional
        return ""


class SiteRulesWidget(forms.Textarea):
    """The site mapping rules: one rule per line, with a builder beneath.

    The textarea is the field and works on its own. The builder is an aid: for a tag
    rule it lists the tags Forward has, so a tag is picked and never mistyped.
    """

    def __init__(self, attrs=None):
        defaults = {
            "rows": 5,
            "spellcheck": "false",
            # The table is built from the value the server rendered; a browser that
            # restores older text into the box would leave the two disagreeing.
            "autocomplete": "off",
            "class": "form-control font-monospace",
        }
        super().__init__({**defaults, **(attrs or {})})
        self.source_id = None

    def render(self, name, value, attrs=None, renderer=None):
        area = super().render(name, value, attrs, renderer)
        field_id = (attrs or {}).get("id") or self.attrs.get("id") or f"id_{name}"
        if self.source_id:
            status = ""
        else:
            status = "Save the source to pick tags from Forward."
        table = format_html(_TABLE, field_id=field_id, site_options=_site_options())
        builder = format_html(
            _BUILDER,
            field_id=field_id,
            source_id=self.source_id or "",
            tags_url=AVAILABLE_TAGS_URL,
            locations_url=AVAILABLE_LOCATIONS_URL,
            status=status,
        )
        # A static file, not an inline script, so a Content-Security-Policy that
        # refuses inline script does not switch the builder off.
        script = format_html(
            '<script src="{}"></script>', static("forward_netbox/js/site_rules.js")
        )
        return mark_safe(f"{area}{table}{builder}{script}")
