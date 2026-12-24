# The removed-leg check on the release that first introduces the gate surface, and never after.
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import check_harness

LEGS = "scripts/release-legs.json"
SURFACE = "scripts/gate_surface.py"
DECLARED = {"ci": ["unit", "docs"], "ci-quick": ["unit"], "journeys": ["login"]}
IDENTITY = dict(
    GIT_AUTHOR_NAME="t",
    GIT_AUTHOR_EMAIL="t@example.invalid",
    GIT_COMMITTER_NAME="t",
    GIT_COMMITTER_EMAIL="t@example.invalid",
)


class FirstUseTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.git("init", "-q", "-b", "main")

    def git(self, *args):
        return subprocess.run(
            ["git", "-C", str(self.root), *args],
            check=True,
            capture_output=True,
            text=True,
            env={**os.environ, **IDENTITY},
        ).stdout.strip()

    def commit(self, files):
        for name, text in files.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        self.git("add", "-A")
        self.git("commit", "-q", "-m", "c")
        return self.git("rev-parse", "HEAD")

    def failures(self, base):
        found = []
        with patch.object(check_harness, "REPO_ROOT", self.root):
            check_harness._check_gate_surface(found, base)
        return found

    def introduce(self):
        self.commit({LEGS: json.dumps(DECLARED), SURFACE: "# surface\n"})

    def test_the_first_introduction_has_nothing_to_remove(self):
        base = self.commit({"README.md": "r\n"})
        self.introduce()

        self.assertEqual(self.failures(base), [])

    def test_gate_isolation_still_applies_on_first_introduction(self):
        base = self.commit({"README.md": "r\n"})
        self.commit(
            {LEGS: json.dumps(DECLARED), SURFACE: "# s\n", "forward_netbox/x.py": "x\n"}
        )

        self.assertIn("forward_netbox/x.py", " ".join(self.failures(base)))

    def test_a_removed_leg_is_still_refused_once_the_base_declares_it(self):
        self.commit({"README.md": "r\n"})
        self.introduce()
        base = self.git("rev-parse", "HEAD")
        self.commit({LEGS: json.dumps({**DECLARED, "ci": ["unit"]})})

        self.assertIn("docs", " ".join(self.failures(base)))

    def test_a_base_holding_only_one_of_the_two_files_still_fails_closed(self):
        for only in (SURFACE, LEGS):
            self.setUp()
            self.commit({"README.md": "r\n"})
            base = self.commit(
                {only: json.dumps(DECLARED) if only == LEGS else "# s\n"}
            )
            self.commit({LEGS: json.dumps({**DECLARED, "ci": []}), SURFACE: "# s2\n"})

            self.assertTrue(self.failures(base), only)

    def test_a_base_that_cannot_be_read_still_fails_closed(self):
        self.commit({"README.md": "r\n"})
        self.introduce()

        self.assertTrue(self.failures("no-such-ref"))


if __name__ == "__main__":
    unittest.main()
