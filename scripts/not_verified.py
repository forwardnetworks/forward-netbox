# A release plan's "Not verified" list is read.
#
# Every item must be named by an automated browser journey or a test, or be recorded under
# the plan's "Accepted risks" heading as `- <item>: accepted by <owner>`. An item that is
# neither, or an accepted risk with no owner, refuses the authorization and names the item.
import re
from pathlib import Path

NOT_VERIFIED_RE = re.compile(
    r"^- Not verified:\s*(?P<body>.+?)(?=\n\n|\n- |\n#|\Z)", re.MULTILINE | re.DOTALL
)
RISK_RE = re.compile(
    r"^- (?P<item>.+?):\s*accepted(?:\s+by\s+(?P<owner>.+))?\s*$", re.MULTILINE
)
WORD_RE = re.compile(r"[a-z0-9]+")


def _items(plan_text):
    items = []
    for match in NOT_VERIFIED_RE.finditer(plan_text):
        body = " ".join(match.group("body").split()).rstrip(".")
        items.extend(
            part.strip()
            for part in re.split(r";|\band\b(?=\s+a\s)", body)
            if part.strip()
        )
    return items


def _risks(plan_text):
    section = plan_text.split("## Accepted risks", 1)
    if len(section) < 2:
        return {}
    risks = {}
    for match in RISK_RE.finditer(section[1].split("\n## ", 1)[0]):
        risks[match.group("item").strip().lower()] = (
            match.group("owner") or ""
        ).strip()
    return risks


def _normal(text):
    """Lowercase words joined by single spaces, so `test_the_tag_dropdown`, a journey
    title and a plan item compare by the words they use."""
    return " ".join(WORD_RE.findall(text.lower()))


def _corpus(root):
    root = Path(root)
    paths = list((root / "scripts" / "ui" / "journeys").glob("*.mjs"))
    paths += list((root / "forward_netbox" / "tests").rglob("test_*.py"))
    paths += list((root / "scripts" / "tests").glob("test_*.py"))
    return [
        _normal(path.read_text(encoding="utf-8", errors="ignore")) for path in paths
    ]


def _covered(item, corpus):
    """An item is covered only when its own words appear, in order and together, in a
    journey or a test. Matching loose words would let any item look covered."""
    phrase = _normal(item)
    return bool(phrase) and any(phrase in text for text in corpus)


def check(plan_text, root):
    """The reasons a plan's Not verified list cannot stand; empty when it can."""
    items = _items(plan_text)
    if not items:
        return []
    corpus = _corpus(root)
    risks = _risks(plan_text)
    problems = []
    for item in items:
        if _covered(item, corpus):
            continue
        key = item.strip().lower()
        if key in risks:
            if not risks[key]:
                problems.append(f"accepted risk '{item}' names no release owner")
            continue
        problems.append(
            f"'{item}' is not verified by any journey or test and is not an accepted risk"
        )
    return problems
