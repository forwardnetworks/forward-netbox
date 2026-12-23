#!/usr/bin/env python3
"""Attest the evidence commit, and verify the tagged commit against it without building.

`stage_authorize` signs a statement about the evidence base, the commit the tag's parent will
be: its hash, its commit time (the build epoch), and the digest of its tree. Before the tag is
created, and again in the workflow, the tagged commit is checked against that statement: the
signature, the parent, the epoch, the packaged paths and the tree digest. Nothing is built, so
the result does not depend on the machine that checks it. The public key is read from a GitHub
repository variable, read only; nothing here sets or changes a variable.
"""
import argparse
import json
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import attestation  # noqa: E402
import check_release_attestation  # noqa: E402
import gated_tree  # noqa: E402

AttestationError = attestation.AttestationError
REPO_ROOT = Path(__file__).resolve().parents[1]
PACKAGED_PATHS = ("forward_netbox", "pyproject.toml", "README.md", "LICENSE")
VARIABLE = "FORWARD_NETBOX_ATTESTATION_PUBLIC_KEY"
GITHUB_REPOSITORY = "forwardnetworks/forward-netbox"
KEY_ENV = "FORWARD_NETBOX_ATTESTATION_KEY"
HEADING = "## Release Attestation"
REQUIRED = (
    "version",
    "tree_digest",
    "evidence_commit",
    "source_date_epoch",
    "legs",
    "gate_tool",
)
EARLIER_FORMAT = ("wheel_sha256", "sdist_sha256")


def _git(repo, *args):
    try:
        return subprocess.run(
            ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
        ).stdout.strip()
    except (subprocess.CalledProcessError, OSError) as error:
        raise AttestationError(f"git {' '.join(args[:2])} failed: {error}") from error


def commit_time(repo, ref):
    epoch = _git(repo, "show", "-s", "--format=%ct", ref)
    if not epoch.isdecimal():
        raise AttestationError("git returned an invalid commit time")
    return epoch


def tree_digest(repo, ref, version):
    """The gated-tree digest of `ref` (every tracked file but the release plan)."""
    entries = [line for line in _git(repo, "ls-tree", "-r", ref).splitlines() if line]
    return gated_tree.digest_entries(entries, version)


def sign_payload(payload, key_path):
    """The payload and its OpenSSH signature."""
    result = subprocess.run(
        [
            "ssh-keygen",
            "-Y",
            "sign",
            "-f",
            str(key_path),
            "-n",
            attestation.NAMESPACE,
            "-q",
        ],
        input=attestation.canonical(payload),
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        raise AttestationError(
            "signing failed: " + result.stderr.decode(errors="ignore")
        )
    return {"payload": payload, "signature": result.stdout.decode()}


def _key_path(env):
    import release_attestation

    return release_attestation.key_path(env)


def sign_evidence(plan_text, *, repo, evidence_commit, version, legs, gate_tool, env):
    """The plan with a signed attestation of `evidence_commit` appended."""
    if HEADING in plan_text:
        raise AttestationError("the plan already carries a Release Attestation")
    key = _key_path(env)
    if not key.is_file():
        raise AttestationError(f"the signing key was not found at {key}")
    attestation.require_key_outside_tree(key, repo)
    commit = _git(repo, "rev-parse", "--verify", f"{evidence_commit}^{{commit}}")
    payload = {
        "version": version,
        "tree_digest": tree_digest(repo, commit, version),
        "evidence_commit": commit,
        "source_date_epoch": commit_time(repo, commit),
        "legs": legs if legs is not None else {},
        "gate_tool": gate_tool,
    }
    signed = sign_payload(payload, key)
    return f"{plan_text.rstrip()}\n\n{HEADING}\n\n```json\n{json.dumps(signed)}\n```\n"


def _require_format(payload):
    if any(name in payload for name in EARLIER_FORMAT):
        raise AttestationError(
            "the attestation is in the earlier format (signed artifact hashes); "
            "sign it again with the evidence commit"
        )
    for name in REQUIRED:
        if name not in payload:
            raise AttestationError(f"the attestation lacks {name}; sign it again")


def verify_evidence(plan_text, *, repo, tagged_commit, version, public_key):
    """The attested payload; AttestationError unless the tagged commit matches it. Builds nothing."""
    if not public_key or not str(public_key).strip():
        raise AttestationError(
            "no attestation public key was supplied; refusing to skip the check"
        )
    signed = check_release_attestation.extract(plan_text)
    if not attestation._signature_valid(signed, public_key):
        raise AttestationError("the signature does not verify against the public key")
    payload = signed["payload"]
    _require_format(payload)
    if payload["version"] != version:
        raise AttestationError(
            f"the attestation is for {payload['version']}, not {version}"
        )
    evidence = payload["evidence_commit"]
    parent = _git(repo, "rev-parse", f"{tagged_commit}^")
    if parent != evidence:
        raise AttestationError(
            f"the tagged commit's parent {parent[:12]} is not the attested evidence commit "
            f"{str(evidence)[:12]}"
        )
    if str(payload["source_date_epoch"]) != commit_time(repo, evidence):
        raise AttestationError("the attested epoch is not the evidence commit's time")
    changed = _git(
        repo, "diff", "--name-only", evidence, tagged_commit, "--", *PACKAGED_PATHS
    )
    if changed:
        raise AttestationError(
            f"packaged file differs from the evidence commit: {changed.splitlines()[0]}"
        )
    if payload["tree_digest"] != tree_digest(repo, tagged_commit, version):
        raise AttestationError("the tagged tree is not the attested tree")
    return payload


def run_gh(args):
    """`gh` with the given arguments; read only by construction of its callers."""
    return subprocess.run(
        ["gh", *args], check=True, capture_output=True, text=True
    ).stdout


def public_key_from_github(gh):
    """The public key in the repository variable; AttestationError if unreadable or empty."""
    try:
        value = gh(["variable", "get", VARIABLE, "--repo", GITHUB_REPOSITORY])
    except Exception as error:  # noqa: BLE001 - any failure to read refuses the release
        raise AttestationError(
            f"the repository variable could not be read: {error}"
        ) from error
    if not value or not str(value).strip():
        raise AttestationError(
            "the repository variable holding the public key is empty"
        )
    return str(value).strip()


def verify_before_tag(plan_text, *, repo, tagged_commit, version, run_gh):
    return verify_evidence(
        plan_text,
        repo=repo,
        tagged_commit=tagged_commit,
        version=version,
        public_key=public_key_from_github(run_gh),
    )


def tag_if_attested(plan_text, *, repo, tagged_commit, version, run_gh, create_tag):
    """Create the tag only after the attestation verifies; no failure reaches `create_tag`."""
    verify_before_tag(
        plan_text,
        repo=repo,
        tagged_commit=tagged_commit,
        version=version,
        run_gh=run_gh,
    )
    return create_tag()


def plan_epoch(plan_text):
    """The epoch the plan attests, to build with; the later check binds it to the signature."""
    payload = check_release_attestation.extract(plan_text)["payload"]
    value = str(payload.get("source_date_epoch", ""))
    if not value.isdecimal():
        raise AttestationError("the attestation lacks source_date_epoch; sign it again")
    return value


def main(argv=None):
    parser = argparse.ArgumentParser(description="Print the epoch a plan attests.")
    parser.add_argument("--version", required=True)
    parser.add_argument("plan", type=Path, nargs="?")
    args = parser.parse_args(argv)
    try:
        plan = args.plan
        if plan is None:
            import check_release_authorization

            plan = check_release_authorization.discover_release_plan(args.version)
        print(plan_epoch(Path(plan).read_text()))
    except (AttestationError, ValueError, OSError) as error:
        print(f"release epoch refused: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
