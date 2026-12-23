# Release evidence is parsed from each leg's own output and fails closed.
#
# The gate prints `::leg:: <name> begin` and `::leg:: <name> end rc=<n>` around every leg
# it runs. Every number in the Release Authorization comes from the matching leg's text;
# a leg that yields no count, a required suite that ran zero tests, and a skip that no
# named, recorded and listed degradation covers each fail the cut.
import json
import re

LEG_RE = re.compile(
    r"^::leg:: (?P<name>\S+) begin\n(?P<body>.*?)^::leg:: (?P=name) end rc=(?P<rc>-?\d+)$",
    re.MULTILINE | re.DOTALL,
)
RAN_RE = re.compile(r"^Ran (?P<count>\d+) tests? in ", re.MULTILINE)
SKIPPED_RE = re.compile(r"\bskipped=(?P<count>\d+)")
FAILED_RE = re.compile(r"^FAILED\b.*?(?:failures|errors)=(?P<count>\d+)", re.MULTILINE)
VERDICT_FAILED_RE = re.compile(r"^FAILED\b", re.MULTILINE)
PREFLIGHT_RE = re.compile(
    r"^release preflight (?P<kind>skipped|unverified): (?P<what>.+)$", re.MULTILINE
)
PASSED_JOURNEY_RE = re.compile(r"^PASSED (?P<id>\S+)", re.MULTILINE)

# Suites that must run at least one test, and the leg whose output holds each count.
REQUIRED_SUITES = (
    "harness-test",
    "scenario-test-ci",
    "bulk-merge-retry-scale-test",
    "test-ci",
)
# The upgrade leg prints no test count; it is accepted only with exit 0 and this line, and
# it is never a named degradation, so no plan can excuse a missing one.
UPGRADE_LEG = "artifact-upgrade-test"
UPGRADE_PASSED_RE = re.compile(r"^artifact-upgrade-test passed:", re.MULTILINE)
# The named degradations a cut may carry, and the preflight text each one covers.
DEGRADATIONS = {
    "sensitive-pattern-parity-gap": re.compile(
        r"sensitive pattern parity UNVERIFIED", re.IGNORECASE
    ),
}


class EvidenceError(Exception):
    pass


def split_legs(log_text):
    """Each leg's own output and exit status, keyed by leg name."""
    return {
        match.group("name"): {"text": match.group("body"), "rc": int(match.group("rc"))}
        for match in LEG_RE.finditer(log_text)
    }


def plan_degradations(plan_text):
    """The degradation names a release plan lists under its Degradations heading."""
    names = set()
    inside = False
    for line in (plan_text or "").splitlines():
        if line.startswith("## "):
            inside = line.strip().lower() == "## degradations"
            continue
        if inside and line.startswith("- "):
            names.add(line[2:].strip())
    return names


def _suite(name, leg):
    text = leg["text"]
    ran = RAN_RE.findall(text)
    if not ran:
        raise EvidenceError(f"leg {name} yields no test count; the cut cannot continue")
    count = sum(int(c) for c in ran)
    skipped = sum(int(c) for c in SKIPPED_RE.findall(text))
    failed = (
        sum(int(c) for c in FAILED_RE.findall(text))
        if VERDICT_FAILED_RE.search(text)
        else 0
    )
    if leg["rc"] != 0 or (VERDICT_FAILED_RE.search(text) and not failed):
        failed = failed or 1
    if count == 0:
        raise EvidenceError(f"suite {name} ran zero tests")
    return {"run": count, "skipped": skipped, "failed": failed}


def _json_objects(text):
    decoder = json.JSONDecoder()
    index = 0
    while index < len(text):
        brace = text.find("{", index)
        if brace < 0:
            return
        try:
            value, end = decoder.raw_decode(text, brace)
        except ValueError:
            index = brace + 1
            continue
        yield value
        index = end


def _count_routes(artifact_log):
    for value in _json_objects(artifact_log):
        if isinstance(value, dict) and "installed_menu_routes" in value:
            return len(value["installed_menu_routes"]) + len(
                value.get("installed_detail_routes", [])
            )
    raise EvidenceError("the artifact leg yields no route count (routes)")


def _count_components(artifact_log):
    for value in _json_objects(artifact_log):
        if isinstance(value, dict) and "component_count" in value:
            return int(value["component_count"])
    raise EvidenceError("the artifact leg yields no component count (sbom)")


def summarize(
    *,
    gate_log,
    artifact_log,
    required_journeys,
    recorded_degradations=frozenset(),
    plan_text="",
):
    """The evidence for a cut, or an EvidenceError naming what is missing."""
    legs = split_legs(gate_log)
    covered = set(recorded_degradations) & plan_degradations(plan_text)
    problems = []
    suites = {}
    for name in REQUIRED_SUITES:
        if name not in legs:
            problems.append(f"required suite {name} did not run")
            continue
        try:
            suites[name] = _suite(name, legs[name])
        except EvidenceError as exc:
            problems.append(str(exc))
            continue
        if suites[name]["failed"]:
            problems.append(f"suite {name} reports failures")
    upgrade = legs.get(UPGRADE_LEG)
    if upgrade is None:
        problems.append(f"required leg {UPGRADE_LEG} did not run")
    elif upgrade["rc"] != 0:
        problems.append(f"leg {UPGRADE_LEG} exited {upgrade['rc']}")
    elif not UPGRADE_PASSED_RE.search(upgrade["text"]):
        problems.append(f"leg {UPGRADE_LEG} did not print its passed line")
    # The scale test skips under host load; a skip there is never a pass.
    scale = suites.get("bulk-merge-retry-scale-test")
    if scale and scale["skipped"]:
        problems.append("bulk-merge-retry-scale-test was skipped")

    preflight = legs.get("release-preflight", {"text": ""})["text"]
    for match in PREFLIGHT_RE.finditer(preflight):
        what = match.group("what")
        excused = any(
            name in covered and pattern.search(what)
            for name, pattern in DEGRADATIONS.items()
        )
        if not excused:
            problems.append(f"preflight {match.group('kind')}: {what}")

    journeys = None
    if "ui-test" in legs:
        passed = {
            m.group("id") for m in PASSED_JOURNEY_RE.finditer(legs["ui-test"]["text"])
        }
        missing = [j for j in required_journeys if j not in passed]
        if missing:
            problems.append(f"required journeys did not pass: {', '.join(missing)}")
        journeys = {
            "passed": len(passed & set(required_journeys)),
            "required": len(required_journeys),
        }
    else:
        problems.append("the ui-test leg did not run")

    routes = components = None
    try:
        routes = _count_routes(artifact_log)
    except EvidenceError as exc:
        problems.append(str(exc))
    try:
        components = _count_components(artifact_log)
    except EvidenceError as exc:
        problems.append(str(exc))

    if problems:
        raise EvidenceError("; ".join(problems))
    return {
        "suites": suites,
        "routes": routes,
        "components": components,
        "journeys": journeys,
        "degradations": sorted(covered),
    }


def describe(result):
    """The evidence as the sentence the authorization carries."""
    parts = [
        f"{name}: {s['run']} run, {s['skipped']} skipped, {s['failed']} failed"
        for name, s in result["suites"].items()
    ]
    j = result["journeys"]
    parts.append(
        f"{j['passed']} of {j['required']} required journeys passed; "
        f"{result['routes']} routes; {result['components']} components"
    )
    if result["degradations"]:
        parts.append("degradations: " + ", ".join(result["degradations"]))
    return "; ".join(parts)


def require_unchanged_during_gate(*, before, after):
    if before != after:
        raise EvidenceError(
            f"the tree changed during the gate (digest {before[:12]} became {after[:12]})"
        )


def require_binding(*, recorded, tagged_digest, rebuilt):
    """The tagged tree and the rebuilt artifacts must be exactly what was gated."""
    if tagged_digest != recorded["digest"]:
        raise EvidenceError(
            f"tree digest {tagged_digest[:12]} is not the gated digest {recorded['digest'][:12]}"
        )
    for kind in ("wheel", "sdist"):
        if rebuilt[kind] != recorded[kind]:
            raise EvidenceError(f"the rebuilt {kind} differs from the gated {kind}")
