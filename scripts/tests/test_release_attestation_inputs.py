# What the release signs, and what it refuses before it pushes or tags. Real repositories;
# the release driver's own functions are called, with git and the key real.
import importlib.util
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import release_epoch  # noqa: E402


def _sibling(name):
    spec = importlib.util.spec_from_file_location(
        name, Path(__file__).with_name(f"{name}.py")
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_checks = _sibling("test_release_epoch_checks")
FakeGh = _checks.FakeGh
GATE_TOOL = _checks.GATE_TOOL
git = _checks.git
Keys = _checks.Keys
make_repo = _checks.make_repo
VERSION = _checks.VERSION

_SPEC = importlib.util.spec_from_file_location(
    "release_inputs_tool", SCRIPTS / "release.py"
)
release = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(release)

TOOL_ENV = release.GATE_TOOL_ENV


class InputsTest(Keys):
    def setUp(self):
        super().setUp()
        self.repo, self.evidence, self.tagged = make_repo()
        self.record = {
            "evidence": {"unit": 10, "ui": 3},
            "gated_tree_digest": release_epoch.tree_digest(
                self.repo, self.evidence, VERSION
            ),
        }

    def status(self):
        return git(self.repo, "status", "--porcelain")

    def inputs(self, record=None, env=None):
        return release.attestation_inputs(
            self.record if record is None else record,
            version=VERSION,
            evidence_base=self.evidence,
            repo_root=self.repo,
            env={TOOL_ENV: GATE_TOOL} if env is None else env,
        )

    def test_the_signed_legs_are_the_recorded_evidence_and_the_tool_is_the_operators(
        self,
    ):
        legs, tool = self.inputs()

        self.assertEqual(legs, self.record["evidence"])
        self.assertEqual(tool, GATE_TOOL)

    def test_missing_evidence_is_not_signed(self):
        for evidence in (None, {}, []):
            with self.subTest(evidence), self.assertRaises(release.ReleaseError):
                self.inputs(dict(self.record, evidence=evidence))

    def test_an_unset_or_blank_gate_tool_is_not_signed_and_no_placeholder_is_used(self):
        for env in ({}, {TOOL_ENV: ""}, {TOOL_ENV: "  "}):
            with self.subTest(env), self.assertRaisesRegex(
                release.ReleaseError, TOOL_ENV
            ):
                self.inputs(env=env)

    def test_a_tree_other_than_the_gated_tree_is_refused_and_both_digests_are_named(
        self,
    ):
        record = dict(self.record, gated_tree_digest="0" * 64)

        with self.assertRaises(release.ReleaseError) as caught:
            self.inputs(record)

        self.assertIn("0" * 64, str(caught.exception))
        self.assertIn(
            release_epoch.tree_digest(self.repo, self.evidence, VERSION),
            str(caught.exception),
        )

    def test_a_record_without_a_gated_digest_is_not_signed(self):
        record = {k: v for k, v in self.record.items() if k != "gated_tree_digest"}

        with self.assertRaisesRegex(release.ReleaseError, "gated_tree_digest"):
            self.inputs(record)

    def test_the_preflight_checks_the_same_inputs_and_writes_nothing(self):
        before = self.status()
        release.signing_preflight(
            VERSION, record=self.record, repo_root=self.repo, env={TOOL_ENV: GATE_TOOL}
        )
        for env, record in (
            ({}, self.record),
            ({TOOL_ENV: GATE_TOOL}, dict(self.record, evidence={})),
        ):
            with self.subTest(env), self.assertRaises(release.ReleaseError):
                release.signing_preflight(
                    VERSION, record=record, repo_root=self.repo, env=env
                )
        self.assertEqual(self.status(), before)


class RefusalTest(Keys):
    def test_a_failure_to_sign_is_a_release_error_with_a_resume_hint(self):
        repo, evidence, _tagged = make_repo()

        with self.assertRaises(release.ReleaseError) as caught:
            release.attest_evidence(
                "# Plan\n",
                version=VERSION,
                evidence_base=evidence,
                repo_root=repo,
                env={
                    "HOME": str(self.outside),
                    release_epoch.KEY_ENV: str(self.outside / "none"),
                },
                legs={"unit": 1},
                gate_tool=GATE_TOOL,
            )

        self.assertIn("authorize", str(caught.exception))

    def test_a_git_failure_is_a_release_error_not_a_raw_error(self):
        repo, _evidence, _tagged = make_repo()

        with self.assertRaises(release.ReleaseError):
            release.attest_evidence(
                "# Plan\n",
                version=VERSION,
                evidence_base="no-such-commit",
                repo_root=repo,
                env=self.env(),
                legs={"unit": 1},
                gate_tool=GATE_TOOL,
            )

    def test_every_refusal_before_the_tag_is_a_release_error_and_leaves_no_tag(self):
        repo, evidence, tagged = make_repo()
        signed = release.attest_evidence(
            "# Plan\n",
            version=VERSION,
            evidence_base=evidence,
            repo_root=repo,
            env=self.env(),
            legs={"unit": 1},
            gate_tool=GATE_TOOL,
        )
        tampered = signed.replace('"unit": 1', '"unit": 2')
        cases = {
            "other key": (signed, FakeGh(self.other_public)),
            "tampered": (tampered, FakeGh(self.public)),
            "unreadable variable": (signed, FakeGh(RuntimeError("down"))),
            "empty variable": (signed, FakeGh("")),
            "no attestation": ("# Plan\n", FakeGh(self.public)),
        }
        for name, (plan, gh) in cases.items():
            created = []
            with self.subTest(name), self.assertRaisesRegex(
                release.ReleaseError, "finish stage"
            ):
                release.attest_before_tag(
                    VERSION,
                    f"v{VERSION}",
                    tagged,
                    repo_root=repo,
                    plan_text=plan,
                    run_gh=gh,
                    create_tag=lambda: created.append(1),
                )
            self.assertEqual(created, [])

    def test_a_verified_attestation_creates_the_tag(self):
        repo, evidence, tagged = make_repo()
        signed = release.attest_evidence(
            "# Plan\n",
            version=VERSION,
            evidence_base=evidence,
            repo_root=repo,
            env=self.env(),
            legs={"unit": 1},
            gate_tool=GATE_TOOL,
        )
        created = []

        release.attest_before_tag(
            VERSION,
            f"v{VERSION}",
            tagged,
            repo_root=repo,
            plan_text=signed,
            run_gh=FakeGh(self.public),
            create_tag=lambda: created.append(1) or "tag",
        )

        self.assertEqual(created, [1])
        self.assertIn("Release Attestation", signed)
        self.assertTrue(
            json.loads(signed.split("```json\n")[1].split("\n```")[0])["payload"]
        )


if __name__ == "__main__":
    unittest.main()
