# The earlier format: a signed attestation of wheel and sdist hashes.
#
# This is the earlier format. The release flow now signs the evidence commit instead, so these
# functions are not called by the release flow; they are kept, with these tests, only until the
# decision that seals them is superseded.
import importlib.util
import json
import re
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github" / "workflows" / "release.yml"
KEY_ENV = "FORWARD_NETBOX_ATTESTATION_KEY"
PUBLIC_ENV = "FORWARD_NETBOX_ATTESTATION_PUBLIC_KEY"
DEFAULT_RELATIVE = ".config/forward-netbox/release-signing-key"
PAYLOAD = {
    "version": "3.1.0",
    "tree_digest": "a" * 64,
    "wheel_sha256": "b" * 64,
    "sdist_sha256": "c" * 64,
    "legs": {"unit": 10},
    "gate_tool": "26.11.23",
}
REBUILT = {"wheel": "b" * 64, "sdist": "c" * 64}
_LOADED = []


def _module():
    if _LOADED:
        return _LOADED[0]
    spec = importlib.util.spec_from_file_location(
        "release_attestation", ROOT / "scripts" / "release_attestation.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    _LOADED.append(module)
    return module


def keypair(directory, name="key"):
    path = Path(directory) / name
    subprocess.run(
        ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(path)], check=True
    )
    return path, Path(f"{path}.pub").read_text().strip()


class Setup(unittest.TestCase):
    def setUp(self):
        self.repo = Path(tempfile.mkdtemp())
        self.outside = Path(tempfile.mkdtemp())
        self.key, self.public = keypair(self.outside)
        self.plan = "# Plan\n\n## Release Authorization\n\n- ok\n"

    def emit(self, *, gate_passed=True, env=None, payload=None, forbidden=()):
        return _module().emit(
            self.plan,
            gate_passed=gate_passed,
            payload=payload or PAYLOAD,
            env=env if env is not None else {KEY_ENV: str(self.key)},
            repo_root=self.repo,
            forbidden=forbidden,
        )

    def verify(self, plan, *, env=None, tagged=None, rebuilt=None):
        return _module().verify_from_env(
            plan,
            tagged_digest=tagged or PAYLOAD["tree_digest"],
            rebuilt=rebuilt or REBUILT,
            env={PUBLIC_ENV: self.public} if env is None else env,
            repo_root=self.repo,
        )


class EmitTest(Setup):
    def test_a_passing_gate_adds_a_signed_block_that_verifies(self):
        plan = self.emit()

        self.assertIn("## Release Attestation", plan)
        self.assertIn("```json", plan)
        self.assertEqual(self.verify(plan)["tree_digest"], PAYLOAD["tree_digest"])

    def test_the_default_key_path_is_used_when_the_variable_is_unset(self):
        home = Path(tempfile.mkdtemp())
        default = home / DEFAULT_RELATIVE
        default.parent.mkdir(parents=True)
        key, public = keypair(default.parent, "release-signing-key")
        self.assertEqual(key, default)

        plan = _module().emit(
            self.plan,
            gate_passed=True,
            payload=PAYLOAD,
            env={"HOME": str(home)},
            repo_root=self.repo,
        )

        self.assertEqual(
            _module().verify_from_env(
                plan,
                tagged_digest=PAYLOAD["tree_digest"],
                rebuilt=REBUILT,
                env={PUBLIC_ENV: public},
                repo_root=self.repo,
            )["version"],
            "3.1.0",
        )

    def test_a_key_inside_the_tree_is_refused_and_nothing_is_written(self):
        inside, _ = keypair(self.repo)

        with self.assertRaises(_module().AttestationError):
            self.emit(env={KEY_ENV: str(inside)})

    def test_a_failed_gate_writes_no_block(self):
        with self.assertRaises(_module().AttestationError):
            self.emit(gate_passed=False)

    def test_a_missing_key_is_an_error_and_no_block(self):
        with self.assertRaises(_module().AttestationError) as caught:
            self.emit(env={KEY_ENV: str(self.outside / "absent")})

        self.assertIn("key", str(caught.exception).lower())

    def test_the_block_carries_no_forbidden_name_or_key_material(self):
        forbidden = ("private-name", r"records/", r"\.private")
        for legs in ({"unit": 10}, {"journeys": 4, "artifact": 1}, {}):
            plan = self.emit(payload=dict(PAYLOAD, legs=legs), forbidden=forbidden)
            block = plan[plan.index("## Release Attestation") :]

            for word in forbidden:
                self.assertIsNone(re.search(word, block, re.IGNORECASE), word)
            self.assertNotIn("PRIVATE KEY", block)
        for leak in ("private-name", "records/x.md", ".private/loop"):
            with self.assertRaises(_module().AttestationError):
                self.emit(payload=dict(PAYLOAD, legs={leak: 1}), forbidden=forbidden)

    def test_any_alteration_of_the_attested_values_fails_verification(self):
        plan = self.emit()
        block = re.search(r"```json\n(.*?)\n```", plan, re.DOTALL).group(1)
        signed = json.loads(block)
        for field in ("tree_digest", "wheel_sha256", "sdist_sha256"):
            for altered in (
                "0" + signed["payload"][field][1:],
                signed["payload"][field][:-1],
                "x",
            ):
                forged = json.loads(block)
                forged["payload"][field] = altered
                text = plan.replace(block, json.dumps(forged))

                with self.assertRaises(_module().AttestationError):
                    self.verify(text)


class WorkflowCheckTest(Setup):
    def workflow_step(self):
        text = WORKFLOW.read_text()
        match = re.search(
            r"      - name: [^\n]*\n(?:(?!      - name:)[^\n]*\n)*?[^\n]*check_release_attestation\.py[^\n]*\n(?:(?!      - name:)[^\n]*\n?)*",
            text,
        )
        return match.group(0) if match else ""

    def test_the_workflow_runs_both_checks_with_the_variable_as_the_key(self):
        text = WORKFLOW.read_text()
        step = self.workflow_step()

        self.assertIn("check_release_authorization.py", text)
        self.assertIn("check_release_attestation.py", step)
        self.assertIn(f"{PUBLIC_ENV}: ${{{{ vars.{PUBLIC_ENV} }}}}", step)

    def test_a_valid_attestation_with_the_variable_set_passes(self):
        self.assertEqual(self.verify(self.emit())["version"], "3.1.0")

    def test_an_unset_or_empty_variable_fails_and_the_step_cannot_skip(self):
        plan = self.emit()
        for env in ({}, {PUBLIC_ENV: ""}, {PUBLIC_ENV: "   "}):
            with self.assertRaises(_module().AttestationError):
                self.verify(plan, env=env)
        step = self.workflow_step()
        self.assertIn("check_release_attestation.py", step)
        self.assertNotRegex(step, r"continue-on-error\s*:\s*true")
        self.assertNotRegex(step, r"^\s+if\s*:", re.MULTILINE)

    def test_a_block_signed_by_another_key_or_with_altered_payload_fails(self):
        other, _ = keypair(self.outside, "other")
        forged = _module().emit(
            self.plan,
            gate_passed=True,
            payload=PAYLOAD,
            env={KEY_ENV: str(other)},
            repo_root=self.repo,
        )

        with self.assertRaises(_module().AttestationError):
            self.verify(forged)
        with self.assertRaises(_module().AttestationError):
            self.verify(self.emit(), tagged="d" * 64)


class VariableTest(Setup):
    def test_no_release_code_sets_or_edits_the_repository_variable(self):
        files = [
            ROOT / "scripts" / "release_attestation.py",
            ROOT / "scripts" / "release.py",
            ROOT / "scripts" / "check_release_attestation.py",
            WORKFLOW,
        ]
        for path in files:
            text = path.read_text()
            for pattern in (
                r"gh\s+variable\s+(set|delete)",
                r"/actions/variables",
                r"gh\s+api[^\n]*variables",
            ):
                self.assertIsNone(re.search(pattern, text), (path.name, pattern))

    def test_with_the_variable_unset_the_check_refuses_and_no_release_is_cut(self):
        plan = self.emit()
        with self.assertRaises(_module().AttestationError):
            self.verify(plan, env={})
        self.assertNotRegex(self.workflow_step_text(), r"continue-on-error\s*:\s*true")

    def workflow_step_text(self):
        return WorkflowCheckTest.workflow_step(self)

    def test_once_the_variable_holds_the_matching_key_the_check_passes(self):
        plan = self.emit()
        payload = self.verify(plan, env={PUBLIC_ENV: self.public})

        self.assertEqual(payload["wheel_sha256"], PAYLOAD["wheel_sha256"])
        wrong = keypair(self.outside, "wrong")[1]
        with self.assertRaises(_module().AttestationError):
            self.verify(plan, env={PUBLIC_ENV: wrong})


if __name__ == "__main__":
    unittest.main()
