#!/usr/bin/env python3
"""Check the signed attestation in a release plan against the tagged commit (evidence mode).

The plan carries a `## Release Attestation` section holding the signed statement as one
fenced JSON block. The command checks it against the tagged commit without building anything
(`release_epoch.verify_evidence`).

The earlier format, which signed wheel and sdist hashes, was replaced by this evidence mode.
`check()` below is that earlier format: it is not called by the release flow, it is refused at
the command line, and it is kept only until the decisions that seal its tests are superseded.
"""
import argparse
import json
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import attestation  # noqa: E402

AttestationError = attestation.AttestationError
REPO_ROOT = Path(__file__).resolve().parents[1]
BLOCK_RE = re.compile(
    r"^## Release Attestation\s*\n+```json\n(?P<body>.*?)\n```",
    re.MULTILINE | re.DOTALL,
)


def extract(plan_text):
    found = BLOCK_RE.search(plan_text)
    if not found:
        raise AttestationError("the plan has no Release Attestation block")
    try:
        signed = json.loads(found.group("body"))
    except ValueError as error:
        raise AttestationError(f"the attestation is not valid JSON: {error}") from error
    if (
        not isinstance(signed, dict)
        or not isinstance(signed.get("payload"), dict)
        or not isinstance(signed.get("signature"), str)
    ):
        raise AttestationError("the attestation lacks its payload or signature")
    return signed


def check(plan_text, *, tagged_digest, rebuilt, public_key, repo_root=REPO_ROOT):
    """The attested payload when everything matches; AttestationError otherwise."""
    if not public_key or not str(public_key).strip():
        raise AttestationError(
            "no attestation public key was supplied; refusing to skip the check"
        )
    return attestation.verify_release(
        extract(plan_text),
        tagged_digest=tagged_digest,
        rebuilt=rebuilt,
        public_key=public_key,
        repo_root=Path(repo_root),
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "plan",
        type=Path,
        nargs="?",
        help="the release plan; found from --version when omitted",
    )
    parser.add_argument("--version", required=True)
    parser.add_argument("--commit", default="HEAD", help="the tagged commit")
    parser.add_argument("--wheel-sha256")
    parser.add_argument("--sdist-sha256")
    parser.add_argument(
        "--repo",
        type=Path,
        default=REPO_ROOT,
        help="the repository holding the tagged commit",
    )
    parser.add_argument(
        "--public-key-env",
        default="FORWARD_NETBOX_ATTESTATION_PUBLIC_KEY",
        help="environment variable holding the public key (a repository variable)",
    )
    args = parser.parse_args(argv)
    try:
        if args.wheel_sha256 is not None or args.sdist_sha256 is not None:
            raise AttestationError(
                "the signed-hash format was replaced by the evidence mode; "
                "run this command without --wheel-sha256 and --sdist-sha256"
            )
        plan = args.plan
        if plan is None:
            import check_release_authorization

            plan = check_release_authorization.discover_release_plan(args.version)
        import release_epoch

        payload = release_epoch.verify_evidence(
            Path(plan).read_text(encoding="utf-8"),
            repo=args.repo,
            tagged_commit=args.commit,
            version=args.version,
            public_key=os.environ.get(args.public_key_env, ""),
        )
    except (AttestationError, ValueError, OSError) as error:
        print(f"release attestation refused: {error}", file=sys.stderr)
        return 1
    print(f"release attestation verified for {payload['version']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
