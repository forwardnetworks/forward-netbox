# Further cases for the command-line refusals: a missing plan and a signed non-object payload.
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"


def run(script, *argv, env_extra=None):
    env = {
        k: v
        for k, v in os.environ.items()
        if k != "FORWARD_NETBOX_ATTESTATION_PUBLIC_KEY"
    }
    env.update(env_extra or {})
    return subprocess.run(
        [sys.executable, str(SCRIPTS / script), *argv],
        capture_output=True,
        text=True,
        env=env,
        cwd=ROOT,
    )


class ExtraRefusalTest(unittest.TestCase):
    def test_a_hash_flag_without_a_plan_argument_is_a_message_not_a_traceback(self):
        # the form the workflow uses: no plan argument, so the plan is discovered
        result = run(
            "check_release_attestation.py", "--version", "0.0.0", "--wheel-sha256", "x"
        )

        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("evidence mode", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_a_missing_plan_is_a_message_not_a_traceback(self):
        result = run(
            "check_release_attestation.py", "/nonexistent/plan.md", "--version", "0.0.0"
        )

        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_a_signed_non_object_payload_is_a_refusal_everywhere(self):
        outside = Path(tempfile.mkdtemp())
        key = outside / "key"
        subprocess.run(
            ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key)], check=True
        )
        public = Path(f"{key}.pub").read_text().strip()
        sys.path.insert(0, str(SCRIPTS))
        import release_epoch

        for payload in ("text", ["version"], 5):
            signed = release_epoch.sign_payload(payload, key)
            plan = Path(tempfile.mkdtemp()) / "plan.md"
            plan.write_text(
                f"# Plan\n\n## Release Attestation\n\n```json\n{json.dumps(signed)}\n```\n"
            )
            for script, argv, env in (
                (
                    "check_release_attestation.py",
                    [str(plan), "--version", "1.0.0"],
                    {"FORWARD_NETBOX_ATTESTATION_PUBLIC_KEY": public},
                ),
                ("release_epoch.py", [str(plan), "--version", "1.0.0"], {}),
            ):
                result = run(script, *argv, env_extra=env)
                self.assertEqual(result.returncode, 1, (script, payload, result.stderr))
                self.assertNotIn("Traceback", result.stderr, (script, payload))


if __name__ == "__main__":
    unittest.main()
