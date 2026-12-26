# Draw a stored summary dictionary as tables, with the raw JSON behind a toggle.
import json
import re

from django import template
from django.core.serializers.json import DjangoJSONEncoder
from django.utils.html import format_html
from django.utils.html import format_html_join
from django.utils.translation import gettext as _

register = template.Library()

MAX_ROWS = 50
MAX_DEPTH = 4
VERDICT_KEYS = {"status", "verdict", "result"}
VERDICT_CLASSES = {
    "passed": "success",
    "completed": "success",
    "ready": "success",
    "ok": "success",
    "warning": "warning",
    "failed": "danger",
    "blocked": "danger",
    "errored": "danger",
}


def _label(key):
    text = str(key)
    # Anything that is not a plain snake_case field name is somebody's identifier
    # (dcim.device, a tag such as Prot_BGP, a camelCase key): show it as written.
    if not re.fullmatch(r"[a-z0-9_]+", text):
        return text
    return text.replace("_", " ").capitalize()


def _is_nested(value):
    if isinstance(value, dict):
        return bool(value)
    return isinstance(value, (list, tuple)) and any(
        isinstance(item, (dict, list, tuple)) for item in value
    )


def _as_json(value, indent=None):
    return json.dumps(
        value,
        indent=indent,
        sort_keys=True,
        cls=DjangoJSONEncoder,
        ensure_ascii=False,
    )


def _scalar(value, key=None):
    if value is None or value == "" or value == [] or value == {}:
        return format_html('<span class="text-muted">{}</span>', "—")
    if isinstance(value, bool):
        return _("Yes") if value else _("No")
    if isinstance(value, (list, tuple)):
        shown = ", ".join(str(item) for item in value[:MAX_ROWS])
        if len(value) > MAX_ROWS:
            shown += ", " + _("and %(count)s more") % {"count": len(value) - MAX_ROWS}
        return format_html('<span class="text-break">{}</span>', shown)
    colour = VERDICT_CLASSES.get(str(value).lower()) if key in VERDICT_KEYS else None
    if colour:
        return format_html('<span class="badge text-bg-{}">{}</span>', colour, value)
    return format_html('<span class="text-break">{}</span>', value)


def _table(head, rows):
    # tabindex lets a keyboard user scroll a table that is wider than the screen.
    return format_html(
        '<div class="table-responsive" tabindex="0">'
        '<table class="table table-sm table-hover mb-0">{}<tbody>{}</tbody></table>'
        "</div>",
        head,
        rows,
    )


def _render(value, depth=0):
    if depth >= MAX_DEPTH:
        return format_html('<code class="text-break">{}</code>', _as_json(value))
    if isinstance(value, dict):
        return _render_mapping(value, depth)
    return _render_sequence(value, depth)


def _render_mapping(value, depth):
    plain = [(k, v) for k, v in value.items() if not _is_nested(v)]
    nested = [(k, v) for k, v in value.items() if _is_nested(v)]
    # Verdicts first: the answer before the evidence.
    plain.sort(key=lambda item: str(item[0]) not in VERDICT_KEYS)
    parts = []
    if plain:
        rows = format_html_join(
            "",
            '<tr><th data-summary scope="row">{}</th><td>{}</td></tr>',
            ((_label(k), _scalar(v, str(k))) for k, v in plain),
        )
        parts.append((_table("", rows),))
    for key, item in nested:
        parts.append(
            (
                format_html(
                    '<details class="mt-2"><summary>{} ({})</summary>{}</details>',
                    _label(key),
                    len(item),
                    _render(item, depth + 1),
                ),
            )
        )
    return format_html_join("", "{}", parts)


def _render_sequence(value, depth):
    items = list(value)[:MAX_ROWS]
    if all(isinstance(item, dict) for item in items):
        columns = list(dict.fromkeys(k for item in items for k in item))
        head = format_html(
            "<thead><tr>{}</tr></thead>",
            format_html_join(
                "", '<th scope="col">{}</th>', ((_label(c),) for c in columns)
            ),
        )
        rows = format_html_join(
            "",
            "<tr>{}</tr>",
            (
                (
                    format_html_join(
                        "",
                        "<td>{}</td>",
                        (
                            (
                                (
                                    _render(item[c], depth + 1)
                                    if _is_nested(item.get(c))
                                    else _scalar(item.get(c), str(c))
                                ),
                            )
                            for c in columns
                        ),
                    ),
                )
                for item in items
            ),
        )
        body = _table(head, rows)
    else:
        body = format_html(
            "<ul>{}</ul>",
            format_html_join(
                "",
                "<li>{}</li>",
                (
                    (_render(i, depth + 1) if _is_nested(i) else _scalar(i),)
                    for i in items
                ),
            ),
        )
    if len(value) > MAX_ROWS:
        body += format_html(
            '<p class="text-muted mb-0">{}</p>',
            _("%(count)s more rows are in the JSON.")
            % {"count": len(value) - MAX_ROWS},
        )
    return body


@register.filter
def data_summary(value):
    if value is None or value == {} or value == []:
        return format_html('<p class="text-muted mb-0">{}</p>', _("No data recorded."))
    if not isinstance(value, (dict, list, tuple)):
        return _scalar(value)
    return _render(value)


@register.filter
def data_json(value):
    return _as_json(value, indent=4)
