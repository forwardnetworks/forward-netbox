# The README runtime claim is checked both before and after a release is promoted.
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import check_harness

README = """- **Requires:** tested on NetBox `4.8.0-beta1` and NetBox `4.7.4`.

The `26.12.0` {label} {verb} NetBox `{netbox}` and NetBox `4.7.4`.

| `v26.12.0` | tested on NetBox `4.8.0-beta1` and NetBox `4.7.4` | Current release; notes |
"""
RUNTIME = {
    "TESTED_NETBOX_PRERELEASE": "beta1",
    "TESTED_NETBOX_4_7_VERSION": "4.7.4",
}


class ReadmeRuntimeClaimTest(unittest.TestCase):
    def failures(self, label, netbox="4.8.0-beta1", verb="is tested on"):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "README.md").write_text(README.format(label=label, netbox=netbox, verb=verb))
            found = []
            with (
                patch.object(check_harness, "REPO_ROOT", root),
                patch.object(
                    check_harness, "_tested_netbox_version", lambda: "4.8.0"
                ),
                patch.object(check_harness, "_tested_runtime_value", RUNTIME.get),
            ):
                check_harness._check_readme_runtime_claim(found)
            return found

    def test_candidate_and_promoted_paragraphs_are_accepted(self):
        self.assertEqual(self.failures("release candidate"), [])
        self.assertEqual(self.failures("release"), [])

    def test_both_verbs_the_release_script_writes_are_accepted(self):
        for label in ("release candidate", "release"):
            self.assertEqual(self.failures(label, verb="requires"), [])

    def test_promoted_paragraph_is_still_checked(self):
        self.assertTrue(self.failures("release", netbox="4.6.1"))
        self.assertTrue(self.failures("announcement"))
