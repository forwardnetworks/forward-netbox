# The files that decide whether a release passes.
#
# A change to any of them is reviewed on its own, so a gate edit cannot ride along with
# unrelated release changes. Their expected contents are read from the base branch, never
# from the tree under test, and the declared legs and journeys may only grow.
import subprocess

GATE_FILES = frozenset(
    {
        "scripts/check_release_authorization.py",
        "scripts/check_release_preflight.py",
        "scripts/check_harness.py",
        "scripts/gated_tree.py",
        "scripts/pre_push_gate.py",
        "scripts/verify_release_provenance.py",
        "scripts/sensitive_content.py",
        "scripts/check_sensitive_content.py",
        "scripts/attestation.py",
        "scripts/check_release_attestation.py",
        "scripts/release_attestation.py",
        "scripts/release_epoch.py",
        "scripts/build_reproducible_distribution.py",
        "scripts/release.py",
        "tasks.py",
        "scripts/scratch_run.py",
        "scripts/release_evidence.py",
        "scripts/release_inventory.py",
        "scripts/not_verified.py",
        "scripts/gate_surface.py",
        "scripts/release-legs.json",
        "scripts/ui/required-journeys.txt",
        "scripts/ui/audit-baseline.json",
        ".github/workflows/release.yml",
        ".pre-commit-config.yaml",
    }
)
# What may accompany a gate edit: its tests, documentation and plan notes.
COMPANION_PREFIXES = ("scripts/tests/", "forward_netbox/tests/", "docs/")


RELEASE_DECIDING = (
    "tasks.py",
    "scripts/scratch_run.py",
    "scripts/release.py",
    "scripts/release_epoch.py",
    "scripts/release_attestation.py",
    "scripts/check_release_attestation.py",
    "scripts/attestation.py",
    "scripts/build_reproducible_distribution.py",
    ".github/workflows/release.yml",
)


def check_release_surface(gate_files):
    """Release-deciding files that `gate_files` does not name; empty when all are named."""
    return [
        f"{path} decides or builds a release and must be a gate file"
        for path in RELEASE_DECIDING
        if path not in gate_files
    ]


def check_isolated(changed_paths):
    """Why a change set edits a gate file together with unrelated files; empty when fine."""
    paths = list(changed_paths)
    gates = sorted(p for p in paths if p in GATE_FILES)
    if not gates:
        return []
    unrelated = sorted(
        p for p in paths if p not in GATE_FILES and not p.startswith(COMPANION_PREFIXES)
    )
    if not unrelated:
        return []
    return [
        f"gate file(s) {', '.join(gates)} changed together with unrelated "
        f"{', '.join(unrelated)}; gate files are edited only in a change reviewed on its own"
    ]


def expected_from_base(ref, path, root):
    """A file's contents on the base ref. An unreadable base fails closed."""
    shown = subprocess.run(
        ["git", "show", f"{ref}:{path}"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    if shown.returncode != 0:
        raise RuntimeError(
            f"cannot read {path} on {ref}; fetch the base, never assume it"
        )
    return shown.stdout


def check_not_removed(base, current):
    """Legs and journeys on the base that the change no longer declares."""
    problems = []
    for key in ("ci", "ci-quick", "journeys"):
        for item in base.get(key, []):
            if item not in current.get(key, []):
                problems.append(
                    f"{key}: {item} was declared on the base and is removed"
                )
    return problems


def check_baseline_not_grown(base, current):
    """Page-audit exceptions the change adds or widens; the baseline only shrinks."""
    problems = []
    for rule, pattern in current.get("rules", {}).items():
        before = base.get("rules", {}).get(rule)
        if before is None or not set(pattern.split("|")) <= set(before.split("|")):
            problems.append(f"audit baseline: rule {rule} is added or widened")
    for page in current.get("overflow390", []):
        if page not in base.get("overflow390", []):
            problems.append(f"audit baseline: overflow {page} is added")
    return problems
