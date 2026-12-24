# The release signs a statement about the evidence commit, and the tagged commit is checked
# against it without building anything. Real git repositories and real keys.
import contextlib
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import release_epoch  # noqa: E402

VERSION = "3.1.0"
T_EVIDENCE = 1700000000
T_SQUASH = 1700090000
PLAN = f"docs/03_Plans/active/2026-11-25-release-{VERSION}.md"
GATE_TOOL = "26.11.23"


def git(repo, *args, when=None):
    env = dict(os.environ)
    env.update(
        GIT_AUTHOR_NAME="t",
        GIT_AUTHOR_EMAIL="t@example.invalid",
        GIT_COMMITTER_NAME="t",
        GIT_COMMITTER_EMAIL="t@example.invalid",
    )
    if when is not None:
        env["GIT_AUTHOR_DATE"] = env["GIT_COMMITTER_DATE"] = f"{when} +0000"
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
        env=env,
    ).stdout.strip()


def write(repo, relative, text):
    target = Path(repo) / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text)


def make_repo(*, squash_changes=None):
    """(repo, evidence_commit, tagged_commit): the tagged commit sits on the evidence commit."""
    repo = Path(tempfile.mkdtemp())
    write(repo, "forward_netbox/__init__.py", "VALUE = 1\n")
    write(repo, "pyproject.toml", "[tool.poetry]\nname='x'\n")
    write(repo, "README.md", "readme\n")
    write(repo, "LICENSE", "license\n")
    write(repo, "docs/other.md", "other\n")
    write(repo, PLAN, "# plan\n")
    git(repo, "init", "-q", "-b", "main")
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", "evidence base", when=T_EVIDENCE)
    evidence = git(repo, "rev-parse", "HEAD")
    write(repo, PLAN, "# plan\n\n## Release Authorization\n\n- ok\n")
    for name, text in (squash_changes or {}).items():
        write(repo, name, text)
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", "squash", when=T_SQUASH)
    return repo, evidence, git(repo, "rev-parse", "HEAD")


def keypair(directory, name="key"):
    path = Path(directory) / name
    subprocess.run(
        ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(path)], check=True
    )
    return path, Path(f"{path}.pub").read_text().strip()


class Keys(unittest.TestCase):
    def setUp(self):
        self.outside = Path(tempfile.mkdtemp())
        self.key, self.public = keypair(self.outside)
        self.other_key, self.other_public = keypair(self.outside, "other")

    def env(self, key=None):
        return {"HOME": str(self.outside), release_epoch.KEY_ENV: str(key or self.key)}

    def payload(self, repo, evidence, tagged, **override):
        base = {
            "version": VERSION,
            "tree_digest": release_epoch.tree_digest(repo, tagged, VERSION),
            "evidence_commit": evidence,
            "source_date_epoch": str(T_EVIDENCE),
            "legs": {"unit": 10},
            "gate_tool": GATE_TOOL,
        }
        base.update(override)
        return base

    def plan_with(self, payload, key=None):
        signed = release_epoch.sign_payload(payload, key or self.key)
        return (
            f"# Plan\n\n## Release Attestation\n\n```json\n{json.dumps(signed)}\n```\n"
        )

    def verify(self, plan, repo, tagged, public=None, version=VERSION):
        return release_epoch.verify_evidence(
            plan,
            repo=repo,
            tagged_commit=tagged,
            version=version,
            public_key=public or self.public,
        )


class SigningTest(Keys):
    def sign(self, repo, evidence, plan="# Plan\n", **override):
        arguments = dict(
            repo=repo,
            evidence_commit=evidence,
            version=VERSION,
            legs={"unit": 10},
            gate_tool=GATE_TOOL,
            env=self.env(),
        )
        arguments.update(override)
        return release_epoch.sign_evidence(plan, **arguments)

    def test_the_signed_statement_describes_the_evidence_commit(self):
        repo, evidence, tagged = make_repo()

        plan = self.sign(repo, evidence)
        signed = json.loads(plan.split("```json\n")[1].split("\n```")[0])

        self.assertEqual(signed["payload"]["evidence_commit"], evidence)
        self.assertEqual(signed["payload"]["source_date_epoch"], str(T_EVIDENCE))
        self.assertEqual(signed["payload"]["gate_tool"], GATE_TOOL)
        self.assertEqual(signed["payload"]["legs"], {"unit": 10})
        self.assertEqual(self.verify(plan, repo, tagged)["version"], VERSION)

    def test_the_epoch_is_the_evidence_commit_time_not_the_tagged_commit_time(self):
        repo, evidence, tagged = make_repo()

        plan = self.sign(repo, evidence)

        self.assertEqual(release_epoch.plan_epoch(plan), str(T_EVIDENCE))
        self.assertNotEqual(release_epoch.plan_epoch(plan), str(T_SQUASH))

    def test_no_artifact_hash_is_signed(self):
        repo, evidence, _ = make_repo()

        plan = self.sign(repo, evidence)

        self.assertNotIn("sha256", plan.split("```json")[1].replace("tree_digest", ""))

    def test_a_plan_that_already_carries_an_attestation_is_refused(self):
        repo, evidence, _ = make_repo()
        plan = self.sign(repo, evidence)

        with self.assertRaises(release_epoch.AttestationError):
            self.sign(repo, evidence, plan=plan)

    def test_a_missing_key_is_refused(self):
        repo, evidence, _ = make_repo()

        with self.assertRaises(release_epoch.AttestationError):
            self.sign(
                repo,
                evidence,
                env={
                    "HOME": str(self.outside),
                    release_epoch.KEY_ENV: str(self.outside / "nope"),
                },
            )

    def test_a_key_inside_the_repository_is_refused(self):
        repo, evidence, _ = make_repo()
        inside, _public = keypair(repo, "inside-key")

        with self.assertRaises(release_epoch.AttestationError):
            self.sign(repo, evidence, env=self.env(inside))


class VerifyTest(Keys):
    def attested(self, **squash):
        repo, evidence, tagged = make_repo(**squash)
        return repo, evidence, tagged

    def test_a_difference_only_in_the_plan_verifies(self):
        repo, evidence, tagged = self.attested()
        payload = self.payload(repo, evidence, tagged)

        self.assertEqual(self.verify(self.plan_with(payload), repo, tagged), payload)

    def test_a_changed_packaged_file_is_refused_and_named(self):
        repo, evidence, tagged = self.attested(
            squash_changes={"forward_netbox/__init__.py": "VALUE = 2\n"}
        )
        plan = self.plan_with(self.payload(repo, evidence, tagged))

        with self.assertRaisesRegex(
            release_epoch.AttestationError, "forward_netbox/__init__.py"
        ):
            self.verify(plan, repo, tagged)

    def test_a_change_outside_the_package_is_caught_by_the_tree_digest(self):
        outside = {
            "docs/other.md": "changed\n",
            "scripts/tool.py": "x = 1\n",
            ".github/workflows/release.yml": "name: changed\n",
        }
        for name, text in outside.items():
            with self.subTest(name):
                repo, evidence, tagged = make_repo(squash_changes={name: text})
                plan = release_epoch.sign_evidence(
                    "# Plan\n",
                    repo=repo,
                    evidence_commit=evidence,
                    version=VERSION,
                    legs={"unit": 1},
                    gate_tool=GATE_TOOL,
                    env=self.env(),
                )

                with self.assertRaisesRegex(
                    release_epoch.AttestationError, "attested tree"
                ):
                    self.verify(plan, repo, tagged)

    def test_a_change_to_any_packaged_file_is_refused_and_named(self):
        for name in (
            "pyproject.toml",
            "README.md",
            "LICENSE",
            "forward_netbox/__init__.py",
        ):
            with self.subTest(name):
                repo, evidence, tagged = make_repo(squash_changes={name: "changed\n"})
                plan = self.plan_with(self.payload(repo, evidence, tagged))

                with self.assertRaisesRegex(release_epoch.AttestationError, name):
                    self.verify(plan, repo, tagged)

    def test_a_tagged_commit_with_no_parent_is_refused(self):
        repo, evidence, _tagged = make_repo()
        plan = self.plan_with(self.payload(repo, evidence, evidence))

        with self.assertRaises(release_epoch.AttestationError):
            self.verify(plan, repo, evidence)

    def test_each_bad_check_is_refused(self):
        repo, evidence, tagged = self.attested()
        # same time and same packaged files, but not the commit the tagged commit sits on
        git(repo, "checkout", "-q", "-b", "side", evidence)
        git(repo, "commit", "-q", "--allow-empty", "-m", "twin", when=T_EVIDENCE)
        other_commit = git(repo, "rev-parse", "HEAD")
        git(repo, "checkout", "-q", "main")
        cases = {
            "signature": (
                self.plan_with(
                    self.payload(repo, evidence, tagged), key=self.other_key
                ),
                None,
            ),
            "parent": (self.plan_with(self.payload(repo, other_commit, tagged)), None),
            "epoch": (
                self.plan_with(
                    self.payload(
                        repo, evidence, tagged, source_date_epoch=str(T_SQUASH)
                    )
                ),
                None,
            ),
            "tree": (
                self.plan_with(
                    self.payload(repo, evidence, tagged, tree_digest="0" * 64)
                ),
                None,
            ),
            "version": (
                self.plan_with(self.payload(repo, evidence, tagged, version="3.1.1")),
                None,
            ),
        }
        for name, (plan, public) in cases.items():
            with self.subTest(name), self.assertRaises(release_epoch.AttestationError):
                self.verify(plan, repo, tagged, public=public)

    def test_an_altered_payload_fails_the_signature(self):
        repo, evidence, tagged = self.attested()
        plan = self.plan_with(self.payload(repo, evidence, tagged))
        altered = plan.replace('"unit": 10', '"unit": 11')

        self.assertNotEqual(altered, plan)
        with self.assertRaisesRegex(release_epoch.AttestationError, "signature"):
            self.verify(altered, repo, tagged)

    def test_a_signature_by_another_key_is_refused(self):
        repo, evidence, tagged = self.attested()
        plan = self.plan_with(self.payload(repo, evidence, tagged))

        with self.assertRaisesRegex(release_epoch.AttestationError, "signature"):
            self.verify(plan, repo, tagged, public=self.other_public)

    def test_an_empty_public_key_refuses_rather_than_skips(self):
        repo, evidence, tagged = self.attested()
        plan = self.plan_with(self.payload(repo, evidence, tagged))

        for public in ("", "   ", None):
            with self.subTest(public), self.assertRaises(
                release_epoch.AttestationError
            ):
                release_epoch.verify_evidence(
                    plan,
                    repo=repo,
                    tagged_commit=tagged,
                    version=VERSION,
                    public_key=public,
                )

    def test_an_earlier_format_or_incomplete_statement_is_refused(self):
        repo, evidence, tagged = self.attested()
        base = self.payload(repo, evidence, tagged)
        bad = [dict(base, wheel_sha256="b" * 64), dict(base, sdist_sha256="c" * 64)]
        bad += [
            {k: v for k, v in base.items() if k != name}
            for name in release_epoch.REQUIRED
        ]
        for payload in bad:
            with self.subTest(sorted(payload)), self.assertRaises(
                release_epoch.AttestationError
            ):
                self.verify(self.plan_with(payload), repo, tagged)

    def test_verification_builds_nothing(self):
        repo, evidence, tagged = self.attested()
        plan = self.plan_with(self.payload(repo, evidence, tagged))
        import build_reproducible_distribution as build

        with mock.patch.object(
            build,
            "build_reproducible_distribution",
            side_effect=AssertionError("built"),
        ):
            self.verify(plan, repo, tagged)


class FakeGh:
    def __init__(self, value):
        self.value = value
        self.calls = []

    def __call__(self, args):
        self.calls.append(list(args))
        if isinstance(self.value, Exception):
            raise self.value
        return self.value


class VariableAndTagTest(Keys):
    def test_the_key_comes_from_the_repository_variable_by_a_read(self):
        gh = FakeGh(self.public + "\n")

        self.assertEqual(release_epoch.public_key_from_github(gh), self.public)
        self.assertEqual(len(gh.calls), 1)
        self.assertEqual(gh.calls[0][:2], ["variable", "get"])

    def test_an_unreadable_or_empty_variable_refuses(self):
        for value in (RuntimeError("no network"), "", "  \n"):
            with self.subTest(repr(value)), self.assertRaises(
                release_epoch.AttestationError
            ):
                release_epoch.public_key_from_github(FakeGh(value))

    def test_the_key_comes_from_the_variable_even_when_the_environment_holds_another(
        self,
    ):
        repo, evidence, tagged = make_repo()
        plan = self.plan_with(self.payload(repo, evidence, tagged))

        with mock.patch.dict(
            os.environ, {"FORWARD_NETBOX_ATTESTATION_PUBLIC_KEY": self.other_public}
        ):
            release_epoch.verify_before_tag(
                plan,
                repo=repo,
                tagged_commit=tagged,
                version=VERSION,
                run_gh=FakeGh(self.public),
            )

    def test_the_tag_is_created_only_after_the_attestation_verifies(self):
        repo, evidence, tagged = make_repo()
        plan = self.plan_with(self.payload(repo, evidence, tagged))
        created = []

        release_epoch.tag_if_attested(
            plan,
            repo=repo,
            tagged_commit=tagged,
            version=VERSION,
            run_gh=FakeGh(self.public),
            create_tag=lambda: created.append(1),
        )

        self.assertEqual(created, [1])

    def test_a_refused_attestation_creates_no_tag(self):
        repo, evidence, tagged = make_repo()
        plan = self.plan_with(self.payload(repo, evidence, tagged))
        for gh in (FakeGh(self.other_public), FakeGh(""), FakeGh(RuntimeError("down"))):
            created = []
            with self.subTest(gh.value), self.assertRaises(
                release_epoch.AttestationError
            ):
                release_epoch.tag_if_attested(
                    plan,
                    repo=repo,
                    tagged_commit=tagged,
                    version=VERSION,
                    run_gh=gh,
                    create_tag=lambda: created.append(1),
                )
            self.assertEqual(created, [])

    def test_nothing_here_sets_the_repository_variable(self):
        text = (SCRIPTS / "release_epoch.py").read_text()

        self.assertNotIn("variable set", text)
        self.assertNotIn('"set"', text)
        self.assertNotIn("variable delete", text)


class CommandLineTest(unittest.TestCase):
    def test_the_build_command_refuses_without_an_epoch(self):
        result = subprocess.run(
            [sys.executable, str(SCRIPTS / "build_reproducible_distribution.py")],
            cwd=ROOT,
            capture_output=True,
            text=True,
            env={**os.environ, "SOURCE_DATE_EPOCH": str(T_EVIDENCE)},
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--epoch", result.stderr)

    def test_the_epoch_command_prints_the_attested_epoch(self):
        outside = Path(tempfile.mkdtemp())
        key, _public = keypair(outside)
        repo, evidence, _tagged = make_repo()
        plan_text = release_epoch.sign_evidence(
            "# Plan\n",
            repo=repo,
            evidence_commit=evidence,
            version=VERSION,
            legs={"unit": 1},
            gate_tool=GATE_TOOL,
            env={"HOME": str(outside), release_epoch.KEY_ENV: str(key)},
        )
        plan = outside / "plan.md"
        plan.write_text(plan_text)

        result = subprocess.run(
            [
                sys.executable,
                str(SCRIPTS / "release_epoch.py"),
                "--version",
                VERSION,
                str(plan),
            ],
            capture_output=True,
            text=True,
        )

        self.assertEqual(result.stdout.strip(), str(T_EVIDENCE))
        self.assertEqual(result.returncode, 0)


class AttestationCheckCommandTest(unittest.TestCase):
    def run_check(self, *flags):
        plan = Path(tempfile.mkdtemp()) / "plan.md"
        plan.write_text("# Plan\n")
        return subprocess.run(
            [
                sys.executable,
                str(SCRIPTS / "check_release_attestation.py"),
                str(plan),
                "--version",
                VERSION,
                "--commit",
                "HEAD",
                *flags,
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
            env={
                **os.environ,
                "FORWARD_NETBOX_ATTESTATION_PUBLIC_KEY": "ssh-ed25519 AAAA",
            },
        )

    def test_a_hash_flag_is_refused_whatever_its_value(self):
        for flags in (
            ["--wheel-sha256", "b" * 64],
            ["--sdist-sha256", "c" * 64],
            ["--wheel-sha256", "x", "--sdist-sha256", "y"],
            ["--wheel-sha256=" + "d" * 64],
        ):
            with self.subTest(flags):
                result = self.run_check(*flags)

                self.assertNotEqual(result.returncode, 0)
                self.assertIn("evidence mode", result.stderr)
                self.assertNotIn("Traceback", result.stderr)

    def test_a_plan_without_an_attestation_exits_one_without_a_traceback(self):
        result = self.run_check()

        self.assertEqual(result.returncode, 1)
        self.assertIn("attestation", result.stderr)
        self.assertNotIn("public key", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def attested(self):
        outside = Path(tempfile.mkdtemp())
        key, public = keypair(outside)
        repo, evidence, tagged = make_repo()
        plan = outside / "plan.md"
        plan.write_text(
            release_epoch.sign_evidence(
                "# Plan\n",
                repo=repo,
                evidence_commit=evidence,
                version=VERSION,
                legs={"unit": 1},
                gate_tool=GATE_TOOL,
                env={"HOME": str(outside), release_epoch.KEY_ENV: str(key)},
            )
        )
        return repo, tagged, plan, public

    def command(self, plan, repo, tagged, public):
        env = {
            k: v
            for k, v in os.environ.items()
            if k != "FORWARD_NETBOX_ATTESTATION_PUBLIC_KEY"
        }
        if public is not None:
            env["FORWARD_NETBOX_ATTESTATION_PUBLIC_KEY"] = public
        return subprocess.run(
            [
                sys.executable,
                str(SCRIPTS / "check_release_attestation.py"),
                str(plan),
                "--version",
                VERSION,
                "--commit",
                tagged,
                "--repo",
                str(repo),
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
            env=env,
        )

    def test_a_valid_attestation_with_the_key_variable_set_passes(self):
        repo, tagged, plan, public = self.attested()

        result = self.command(plan, repo, tagged, public)

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(VERSION, result.stdout)

    def test_an_unset_or_wrong_key_fails(self):
        repo, tagged, plan, public = self.attested()
        _key, other = keypair(tempfile.mkdtemp())

        for key in (None, "", other):
            with self.subTest(key):
                result = self.command(plan, repo, tagged, key)

                self.assertEqual(result.returncode, 1)
                self.assertIn("refused", result.stderr)


class WorkflowTest(unittest.TestCase):
    TEXT = (ROOT / ".github" / "workflows" / "release.yml").read_text()

    def jobs(self):
        build = self.TEXT[self.TEXT.index("  build:") : self.TEXT.index("  publish:")]
        return build, self.TEXT[self.TEXT.index("  publish:") :]

    def test_the_build_uses_the_epoch_the_plan_attests(self):
        build, _ = self.jobs()

        self.assertIn("release_epoch.py", build)
        self.assertRegex(build, r"build_reproducible_distribution\.py\s+--epoch")
        self.assertEqual(self.TEXT.count("build_reproducible_distribution.py"), 1)

    def test_the_attestation_check_follows_the_build_and_cannot_be_skipped(self):
        build, publish = self.jobs()

        check = build.index("check_release_attestation.py")
        self.assertGreater(check, build.index("build_reproducible_distribution.py"))
        step = build[build.rindex("- name:", 0, check) : check]
        self.assertNotIn("continue-on-error", step)
        self.assertNotRegex(step, r"\n\s+if:")
        self.assertIn("needs: build", publish)


class BuildEpochTest(unittest.TestCase):
    def test_the_build_command_builds_with_the_epoch_it_was_given(self):
        import build_reproducible_distribution as build

        seen = []

        def once(directory, *, source_date_epoch, **_):
            seen.append(source_date_epoch)
            return {}

        output = Path(tempfile.mkdtemp()) / "dist"
        with mock.patch.object(build, "_build_once", side_effect=once), mock.patch.dict(
            os.environ, {"SOURCE_DATE_EPOCH": "1999"}
        ), mock.patch.object(
            sys, "argv", ["build", "--epoch", "1700000000", "--output", str(output)]
        ):
            with contextlib.redirect_stdout(io.StringIO()):
                build.main()

        self.assertEqual(seen, ["1700000000", "1700000000"])

    def test_a_non_numeric_epoch_is_refused(self):
        result = subprocess.run(
            [
                sys.executable,
                str(SCRIPTS / "build_reproducible_distribution.py"),
                "--epoch",
                "soon",
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--epoch", result.stderr)


class ReleaseFlowOrderTest(unittest.TestCase):
    """The order of the steps in the release driver, read from its source."""

    SOURCE = (SCRIPTS / "release.py").read_text()

    def body(self, name):
        start = self.SOURCE.index(f"def {name}(")
        end = self.SOURCE.index("\ndef ", start + 1)
        return self.SOURCE[start:end]

    def test_the_tag_is_created_only_through_the_attestation_check(self):
        body = self.body("stage_finish")

        self.assertRegex(
            body,
            r"attest_before_tag\([\s\S]*?create_tag=lambda: ensure_release_tag\(",
        )
        self.assertEqual(len(re.findall(r"ensure_release_tag\(", body)), 1)
        self.assertLess(
            body.index("attest_before_tag("), body.index("wait_for_release_workflow(")
        )

    def test_the_signing_preflight_runs_before_anything_is_pushed(self):
        publish = self.body("stage_publish")
        self.assertLess(publish.index("signing_preflight("), publish.index('"push"'))
        unattended = self.body("stage_finish_unattended")
        self.assertIn("signing_preflight(", unattended)
        self.assertLess(
            unattended.index("signing_preflight("), unattended.index("stage_finish(")
        )

    def test_authorize_signs_what_the_inputs_check_returned_and_refuses_before_the_checkout(
        self,
    ):
        body = self.body("stage_authorize")

        self.assertLess(body.index("attestation_inputs("), body.index('"checkout"'))
        self.assertLess(body.index('"checkout"'), body.index("attest_evidence("))
        self.assertRegex(body, r"legs, gate_tool = attestation_inputs\(")
        self.assertRegex(
            body, r"attest_evidence\([\s\S]*?legs=legs,\s*gate_tool=gate_tool"
        )


if __name__ == "__main__":
    unittest.main()
