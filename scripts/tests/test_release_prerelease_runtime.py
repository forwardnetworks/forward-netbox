# The release driver must work on a pre-release runtime: the README files say "is tested on"
# (the harness refuses "supports"), and the release authorization names the full runtime,
# suffix included.
import re
import unittest
from pathlib import Path

from scripts import check_release_authorization
from scripts import release

REPO = Path(__file__).resolve().parents[2]
INTRO_FILES = ("README.md", "docs/README.md", "docs/01_User_Guide/README.md")


class CandidateIntroTest(unittest.TestCase):
    def test_the_repository_intros_are_promoted_and_keep_their_claim(self):
        version = release.read_current_version()
        found = 0
        for name in INTRO_FILES:
            text = (REPO / name).read_text(encoding="utf-8")
            if "Expand for the published release history" not in text:
                continue
            found += 1
            with self.subTest(name):
                candidate = release.set_release_intro_text(
                    text, version, candidate=True
                )
                promoted = release.set_release_intro_text(
                    text, version, candidate=False
                )
                # The file's own release table says which of the two it must be.
                row = next(
                    x for x in text.splitlines() if x.startswith(f"| `v{version}` |")
                )
                self.assertEqual(
                    text, candidate if "| Release candidate;" in row else promoted
                )
                line = next(x for x in promoted.splitlines() if "release history" in x)
                self.assertIn(f"The `{version}` release is tested on NetBox", line)
                self.assertNotIn("candidate", line)
        self.assertEqual(found, len(INTRO_FILES))


class RecordedRuntimeTest(unittest.TestCase):
    def test_the_recorded_runtime_is_one_the_authorization_accepts(self):
        claim = f"on NetBox {release._recorded_netbox_version()}, Branching"
        accepted = re.compile(r"\bNetBox\s+4\.8\.0-beta1\b", re.IGNORECASE)
        self.assertIn(
            accepted.pattern,
            Path(check_release_authorization.__file__).read_text(encoding="utf-8"),
        )
        self.assertRegex(claim, accepted)


if __name__ == "__main__":
    unittest.main()
