#!/usr/bin/env python3
"""The single-tenant differential.

Runs one sync scenario on the tree before the change and on the tree after it, and
fails on any difference in the rows, the change-log counts or the issues that the
reviewed file does not approve. The file is read from the *base* tree, so a change
cannot approve its own difference.

    python scripts/tenant_differential.py --base origin/main --head HEAD

Each side runs `invoke test-isolated`, so this needs Docker and `invoke` on PATH.
"""
from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

APPROVED = "scripts/tenant_differential_approved.json"
DUMP_TEST = "forward_netbox/tests/test_tenant_differential_dump.py"
LABEL = "forward_netbox.tests.test_tenant_differential_dump"
MARK = "TENANT-DUMP:"


def read_approved(repo, base_ref):
    """The sections the base branch approves; none when it has no file."""
    shown = subprocess.run(
        ["git", "-C", str(repo), "show", f"{base_ref}:{APPROVED}"],
        capture_output=True,
        text=True,
    )
    if shown.returncode:
        return set()
    return {entry["section"] for entry in json.loads(shown.stdout)["approved"]}


def _sections(dump):
    for run, snapshot in dump.items():
        for label, rows in snapshot["rows"].items():
            yield run, f"rows.{label}", rows
        yield run, "object_changes", sorted(snapshot["object_changes"].items())


def compare(before, after, approved):
    """The unapproved differences between two dumps, one line each."""
    old = {(run, name): value for run, name, value in _sections(before)}
    new = {(run, name): value for run, name, value in _sections(after)}
    differences = []
    for key in sorted(old.keys() | new.keys()):
        run, name = key
        if name in approved or old.get(key) == new.get(key):
            continue
        differences.append(
            f"{run} {name}: before {old.get(key)!r} after {new.get(key)!r}"
        )
    return differences


def parse_dump(output):
    for line in output.splitlines():
        if MARK in line:
            return json.loads(line.split(MARK, 1)[1])
    raise SystemExit("The scenario printed no dump; its run did not pass.")


def _export(repo, ref, target):
    target.mkdir(parents=True)
    archive = subprocess.run(
        ["git", "-C", str(repo), "archive", ref], check=True, capture_output=True
    )
    subprocess.run(["tar", "-x", "-C", str(target)], input=archive.stdout, check=True)


def _run_tree(tree, project):
    finished = subprocess.run(
        [
            "invoke",
            "test-isolated",
            "--test-label",
            LABEL,
            "--project-name",
            project,
            "--no-keep-runtime",
        ],
        cwd=tree,
        capture_output=True,
        text=True,
    )
    if finished.returncode:
        sys.stderr.write(finished.stdout[-4000:] + finished.stderr[-4000:])
        raise SystemExit(f"The scenario failed on {tree.name}.")
    return parse_dump(finished.stdout)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True, help="The ref before the change.")
    parser.add_argument("--head", default="HEAD", help="The ref after it.")
    args = parser.parse_args(argv)
    repo = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="tenant-diff-") as scratch:
        before_tree = Path(scratch) / "before"
        after_tree = Path(scratch) / "after"
        _export(repo, args.base, before_tree)
        _export(repo, args.head, after_tree)
        shutil.copy(after_tree / DUMP_TEST, before_tree / DUMP_TEST)
        before = _run_tree(before_tree, "tenant-diff-before")
        after = _run_tree(after_tree, "tenant-diff-after")
    differences = compare(before, after, read_approved(repo, args.base))
    for line in differences:
        print(line)
    print(f"tenant differential: {len(differences)} unapproved difference(s)")
    return 1 if differences else 0


if __name__ == "__main__":
    raise SystemExit(main())
