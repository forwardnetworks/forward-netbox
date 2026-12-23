# The signed attestation that binds a gated tree to a release tag.
#
# After a green gate the release machine signs a small statement: the digest of the tree it
# gated, the version, the per-leg counts and the wheel and sdist SHA-256 values. Verification
# recomputes the tagged tree's digest and the rebuilt hashes and checks the signature against
# a public key held OUTSIDE the tagged tree (a repository variable), so a change cannot
# supply its own key. Signing uses OpenSSH (`ssh-keygen -Y`), which needs no new dependency.
import json
import re
import subprocess
import tempfile
from pathlib import Path

NAMESPACE = "forward-netbox-release"
IDENTITY = "release-machine"
REQUIRED = (
    "version",
    "tree_digest",
    "wheel_sha256",
    "sdist_sha256",
    "legs",
    "gate_tool",
)


class AttestationError(Exception):
    pass


def canonical(payload):
    return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()


def _reject_forbidden(payload, forbidden):
    text = canonical(payload).decode()
    for word in forbidden or ():
        if re.search(word, text, re.IGNORECASE):
            raise AttestationError("the attestation carries a forbidden word")


def sign(payload, key_path, forbidden=()):
    """The payload and its OpenSSH signature."""
    missing = [key for key in REQUIRED if key not in payload]
    if missing:
        raise AttestationError(f"the attestation lacks: {', '.join(missing)}")
    _reject_forbidden(payload, forbidden)
    result = subprocess.run(
        ["ssh-keygen", "-Y", "sign", "-f", str(key_path), "-n", NAMESPACE, "-q"],
        input=canonical(payload),
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        raise AttestationError(
            "signing failed: " + result.stderr.decode(errors="ignore")
        )
    return {"payload": payload, "signature": result.stdout.decode()}


def _signature_valid(signed, public_key):
    with tempfile.TemporaryDirectory() as scratch:
        scratch = Path(scratch)
        allowed = scratch / "allowed_signers"
        allowed.write_text(
            f'{IDENTITY} namespaces="{NAMESPACE}" {public_key.strip()}\n'
        )
        signature = scratch / "signature"
        signature.write_text(signed.get("signature", ""))
        result = subprocess.run(
            [
                "ssh-keygen",
                "-Y",
                "verify",
                "-f",
                str(allowed),
                "-I",
                IDENTITY,
                "-n",
                NAMESPACE,
                "-s",
                str(signature),
            ],
            input=canonical(signed.get("payload", {})),
            capture_output=True,
            check=False,
        )
    return result.returncode == 0


def require_key_outside_tree(key_path, repo_root):
    """A verification key read from the tagged tree would let a change vouch for itself."""
    key, root = Path(key_path).resolve(), Path(repo_root).resolve()
    if root == key or root in key.parents:
        raise AttestationError("the verification key is inside the tagged tree")


def verify_release(signed, *, tagged_digest, rebuilt, public_key, repo_root):
    """The attested payload when the tag matches what was gated; AttestationError otherwise."""
    if not _signature_valid(signed, public_key):
        raise AttestationError("the signature does not verify against the public key")
    payload = signed["payload"]
    if tagged_digest != payload["tree_digest"]:
        raise AttestationError(
            f"the tagged tree digest {tagged_digest[:12]} is not the attested "
            f"{payload['tree_digest'][:12]}"
        )
    for kind in ("wheel", "sdist"):
        if rebuilt.get(kind) != payload[f"{kind}_sha256"]:
            raise AttestationError(
                f"the rebuilt {kind} differs from the attested {kind}"
            )
    return payload
