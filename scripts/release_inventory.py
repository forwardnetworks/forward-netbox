# The release gate's legs as a declared, ordered list.
#
# scripts/release-legs.json names, in order, the legs `invoke ci` and `invoke ci-quick`
# run, and the browser journeys the UI gate requires. A change that removes, adds or
# reorders a leg, or drops a journey, differs from that file and fails the inventory
# test, so it is a visible edit to this file and never a silent one.
import json
from pathlib import Path

DECLARED_FILE = Path("scripts") / "release-legs.json"
KEYS = ("ci", "ci-quick", "journeys")


def load_declared(root):
    path = Path(root) / DECLARED_FILE
    try:
        declared = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError(f"{DECLARED_FILE} cannot be read: {exc}") from exc
    missing = [key for key in KEYS if not isinstance(declared.get(key), list)]
    if missing:
        raise ValueError(f"{DECLARED_FILE} lacks: {', '.join(missing)}")
    return declared


def check(declared, actual, tier):
    """Why `actual` is not the declared leg list for `tier`; empty when it is."""
    expected = declared[tier]
    problems = [
        f"{tier}: leg {leg} is missing" for leg in expected if leg not in actual
    ]
    problems += [
        f"{tier}: leg {leg} is not declared" for leg in actual if leg not in expected
    ]
    if not problems and list(actual) != list(expected):
        problems.append(f"{tier}: legs run in a different order than declared")
    return problems


def check_journeys(declared, required_lines):
    """The required-journeys file must equal the declared journey list."""
    required = [
        line.strip()
        for line in required_lines
        if line.strip() and not line.startswith("#")
    ]
    if required != declared["journeys"]:
        return ["the required browser journeys differ from the declared list"]
    return []
