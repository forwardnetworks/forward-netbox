#!/usr/bin/env python3
"""The earlier format of the release attestation: signed wheel and sdist hashes.

This is the earlier format. It was replaced by the evidence-commit attestation
(`release_epoch.py`), and nothing in the release flow calls `emit` or `verify_from_env`: they are
not called by the release flow and are kept only until the decisions that seal their tests are
superseded. `key_path` is still used by the evidence attestation. Nothing here sets or changes
a repository variable.
"""
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import attestation  # noqa: E402
import check_release_attestation  # noqa: E402

AttestationError = attestation.AttestationError
KEY_ENV = "FORWARD_NETBOX_ATTESTATION_KEY"
PUBLIC_ENV = "FORWARD_NETBOX_ATTESTATION_PUBLIC_KEY"
DEFAULT_KEY = ".config/forward-netbox/release-signing-key"
HEADING = "## Release Attestation"


def key_path(env):
    """The signing key: the environment variable, else the default under the home directory."""
    configured = (env.get(KEY_ENV) or "").strip()
    if configured:
        return Path(configured).expanduser()
    home = env.get("HOME") or str(Path.home())
    return Path(home) / DEFAULT_KEY


def emit(plan_text, *, gate_passed, payload, env, repo_root, forbidden=()):
    """The plan with a signed attestation block appended; AttestationError writes nothing."""
    if not gate_passed:
        raise AttestationError("the gate has not passed; no attestation is signed")
    if HEADING in plan_text:
        raise AttestationError("the plan already carries a Release Attestation")
    key = key_path(env)
    if not key.is_file():
        raise AttestationError(f"the signing key was not found at {key}")
    attestation.require_key_outside_tree(key, repo_root)
    signed = attestation.sign(payload, key, forbidden=forbidden)
    return f"{plan_text.rstrip()}\n\n{HEADING}\n\n```json\n{json.dumps(signed)}\n```\n"


def verify_from_env(plan_text, *, tagged_digest, rebuilt, env, repo_root):
    """The attested payload; AttestationError unless the public key in `env` verifies it."""
    return check_release_attestation.check(
        plan_text,
        tagged_digest=tagged_digest,
        rebuilt=rebuilt,
        public_key=(env.get(PUBLIC_ENV) or "").strip(),
        repo_root=repo_root,
    )


if __name__ == "__main__":
    print(
        "use scripts/check_release_attestation.py to verify; this module holds the earlier format"
    )
    sys.exit(os.EX_USAGE)
