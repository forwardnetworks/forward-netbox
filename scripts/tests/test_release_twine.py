from __future__ import annotations

import importlib.util
import unittest
from pathlib import Path
from unittest.mock import patch

_SPEC = importlib.util.spec_from_file_location(
    "release_tool_twine", Path(__file__).resolve().parents[1] / "release.py"
)
release = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(release)


class TwineCheckTest(unittest.TestCase):
    def _completed(self, status):
        return release.subprocess.CompletedProcess([], status)

    def test_a_failing_twine_check_fails_the_release(self):
        artifacts = [
            Path("dist/pkg-1.0.0-py3-none-any.whl"),
            Path("dist/pkg-1.0.0.tar.gz"),
        ]

        with (
            patch.object(release.subprocess, "run", return_value=self._completed(1)),
            self.assertRaises(release.ReleaseError),
        ):
            release.twine_check(artifacts, env={})

    def test_a_passing_twine_check_checks_every_artifact(self):
        artifacts = [
            Path("dist/pkg-1.0.0-py3-none-any.whl"),
            Path("dist/pkg-1.0.0.tar.gz"),
        ]

        with patch.object(
            release.subprocess, "run", return_value=self._completed(0)
        ) as called:
            release.twine_check(artifacts, env={})

        command = called.call_args.args[0]
        self.assertEqual(command[-2:], [str(path) for path in artifacts])
        self.assertIn("twine", command)
        self.assertIn("check", command)

    def test_no_artifacts_is_refused_rather_than_passing_on_nothing(self):
        with self.assertRaises(release.ReleaseError):
            release.twine_check([], env={})


if __name__ == "__main__":
    unittest.main()
