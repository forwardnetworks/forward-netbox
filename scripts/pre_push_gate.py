#!/usr/bin/env python3
"""The tier of gate a push has to pass.

A push runs the quick tier (`invoke ci-quick`, about 35 minutes): static checks,
docs, the built package and the upgrade leg. The full gate (`invoke ci`, about
four hours) is run by the release cut, which is where it decides anything, and
by a push that sets FORWARD_NETBOX_FULL_GATE=1.

A tag push is the one place the full gate used to run a third time. It runs the
quick tier only when the tagged tree is proven to be the tree the cut gated
(`scripts/gated_tree.py`); otherwise it runs the full gate.

Git's pre-push hook passes one `<local ref> <local sha> <remote ref> <remote
sha>` line per ref on stdin.
"""
import os
import re
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import gated_tree  # noqa: E402

FULL_GATE_ENV = "FORWARD_NETBOX_FULL_GATE"
RELEASE_TAG_RE = re.compile(r"^refs/tags/v(?P<version>\d+\.\d+\.\d+)$")


def parse_refs(stdin_text: str):
    refs = []
    for line in stdin_text.splitlines():
        parts = line.split()
        if len(parts) == 4:
            refs.append(
                {
                    "local_ref": parts[0],
                    "local_sha": parts[1],
                    "remote_ref": parts[2],
                    "remote_sha": parts[3],
                }
            )
    return refs


def choose_tier(refs, *, env, tag_tree_check=gated_tree.check_ref):
    """`("full" | "quick", reason)` for the refs being pushed."""
    if (env.get(FULL_GATE_ENV) or "").strip() in {"1", "true", "yes"}:
        return "full", f"{FULL_GATE_ENV} is set"
    for ref in refs:
        tag = RELEASE_TAG_RE.match(ref["remote_ref"])
        if tag is None:
            continue
        ok, reason = tag_tree_check(ref["local_sha"], tag.group("version"))
        if not ok:
            return "full", f"tag {ref['remote_ref']}: {reason}"
    return "quick", "a push runs the quick tier; the release cut runs the full gate"


ZERO_SHA = "0" * 40


def tree_mismatch(refs, *, head, dirty):
    """Why the gate cannot test what is being pushed, or "" when it can.

    The gate runs against the working tree, so it only proves the pushed commit when
    HEAD is that commit and nothing is uncommitted."""
    pushed = [r for r in refs if r["local_sha"] != ZERO_SHA]
    if not pushed:
        return ""
    if any(r["local_sha"] != head for r in pushed):
        return "HEAD is not the commit being pushed; check it out so the gate tests the pushed commit"
    if dirty:
        return "uncommitted changes in the working tree; the gate would test them, not the pushed commit"
    return ""


def sensitive_ref_names(refs, patterns):
    """Branch and tag names, local and remote, that match a customer or local pattern."""
    from scripts.sensitive_content import scan_name

    blocked = []
    for ref in refs:
        for key in ("local_ref", "remote_ref"):
            name = ref.get(key) or ""
            if (
                name
                and name != "(delete)"
                and scan_name(name, kind="ref name", patterns=patterns)
                and name not in blocked
            ):
                blocked.append(name)
    return blocked


def _git_out(*args):
    return subprocess.run(
        ["git", *args], cwd=REPO_ROOT, capture_output=True, text=True, check=False
    ).stdout.strip()


def main() -> int:
    refs = parse_refs(sys.stdin.read())
    mismatch = tree_mismatch(
        refs,
        head=_git_out("rev-parse", "HEAD"),
        dirty=bool(_git_out("status", "--porcelain", "--untracked-files=no")),
    )
    if mismatch:
        print(f"[forward-netbox] pre-push gate refused: {mismatch}", file=sys.stderr)
        return 1
    if str(REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(REPO_ROOT))
    from scripts.sensitive_content import load_sensitive_patterns
    from scripts.sensitive_content import require_local_patterns

    try:
        require_local_patterns(REPO_ROOT)
    except ValueError as exc:
        print(f"[forward-netbox] pre-push gate refused: {exc}", file=sys.stderr)
        return 1
    blocked = sensitive_ref_names(refs, load_sensitive_patterns(REPO_ROOT))
    if blocked:
        print(
            "[forward-netbox] pre-push gate refused: sensitive ref name(s): "
            + ", ".join(blocked),
            file=sys.stderr,
        )
        return 1
    tier, reason = choose_tier(refs, env=os.environ)
    task = "ci" if tier == "full" else "ci-quick"
    print(f"[forward-netbox] pre-push gate: invoke {task} ({reason})", flush=True)
    return subprocess.run(["invoke", task], cwd=REPO_ROOT).returncode


if __name__ == "__main__":
    sys.exit(main())
