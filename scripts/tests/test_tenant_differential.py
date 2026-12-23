# An unapproved single-tenant difference fails, and a change cannot approve its own
# difference.
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from scripts import tenant_differential


def dump(devices, changes):
    return {
        "first": {
            "rows": {"dcim.device": devices},
            "object_changes": {"dcim.device create": changes},
        }
    }


class UnapprovedDifferenceTest(unittest.TestCase):
    def test_a_row_or_change_count_difference_fails(self):
        before = dump(["a"], 1)

        self.assertEqual(tenant_differential.compare(before, before, set()), [])
        self.assertEqual(
            len(tenant_differential.compare(before, dump(["b"], 1), set())), 1
        )
        self.assertEqual(
            len(tenant_differential.compare(before, dump(["a"], 2), set())), 1
        )

    def test_approvals_are_read_as_they_are_on_the_base_branch(self):
        with tempfile.TemporaryDirectory() as scratch:
            repo = Path(scratch)

            def git(*args):
                subprocess.run(
                    [
                        "git",
                        "-C",
                        scratch,
                        "-c",
                        "user.name=t",
                        "-c",
                        "user.email=t@example.invalid",
                        *args,
                    ],
                    check=True,
                    capture_output=True,
                )

            def approve(*sections):
                path = repo / tenant_differential.APPROVED
                path.parent.mkdir(exist_ok=True)
                path.write_text(
                    json.dumps({"approved": [{"section": s} for s in sections]})
                )

            git("init", "-q", "-b", "base")
            approve()
            git("add", "-A")
            git("commit", "-qm", "base")
            git("checkout", "-qb", "change")
            approve("rows.dcim.device")
            git("commit", "-qam", "approve my own difference")

            approved = tenant_differential.read_approved(repo, "base")

            self.assertEqual(approved, set())
            self.assertTrue(
                tenant_differential.compare(dump(["a"], 1), dump(["b"], 1), approved)
            )


if __name__ == "__main__":
    unittest.main()
