# The forward-sdk pin agrees wherever it is written, and the plugin avoids what would break.
import tempfile
import unittest
from pathlib import Path

from scripts import forward_sdk_pin

ROOT = Path(__file__).resolve().parents[2]
VERSION = "26.12.0"
HASHES = forward_sdk_pin.RELEASE_HASHES[VERSION]


def fixture(constraints=VERSION, sdist=None):
    """A tree with the four places the pin is written."""
    directory = tempfile.TemporaryDirectory()
    root = Path(directory.name)
    (root / "scripts").mkdir()
    (root / "pyproject.toml").write_text(f'forward-sdk = "{VERSION}"\n')
    (root / "constraints.txt").write_text(f"forward-sdk=={constraints}\n")
    (root / "scripts" / "validate_sbom.py").write_text(f'"forward-sdk": "{VERSION}",\n')
    (root / "poetry.lock").write_text(
        f'[[package]]\nname = "forward-sdk"\nversion = "{VERSION}"\nfiles = [\n'
        f'  {{file = "forward_sdk-{VERSION}-py3-none-any.whl", hash = "sha256:{HASHES["wheel"]}"}},\n'
        f'  {{file = "forward_sdk-{VERSION}.tar.gz", hash = "sha256:{sdist or HASHES["sdist"]}"}},\n]\n'
    )
    return directory, root


def plugin(source):
    directory = tempfile.TemporaryDirectory()
    root = Path(directory.name)
    (root / "forward_netbox").mkdir()
    (root / "forward_netbox" / "module.py").write_text(source)
    return directory, root


class RepositoryTest(unittest.TestCase):
    def test_this_repository_pins_one_sdk_release_and_uses_it_compatibly(self):
        self.assertEqual(forward_sdk_pin.main([VERSION]), 0)

    def test_an_unknown_release_is_not_reported_as_good(self):
        self.assertEqual(forward_sdk_pin.main(["9.9.9"]), 2)


class PinTest(unittest.TestCase):
    def problems(self, **changes):
        directory, root = fixture(**changes)
        self.addCleanup(directory.cleanup)
        return forward_sdk_pin.check_pin(root, VERSION, hashes=HASHES)

    def test_agreeing_places_pass(self):
        self.assertEqual(self.problems(), [])

    def test_a_place_left_behind_is_named(self):
        self.assertIn("constraints.txt", " ".join(self.problems(constraints="0.1.40")))

    def test_a_range_is_refused(self):
        self.assertTrue(self.problems(constraints=f">={VERSION}"))

    def test_another_artifact_hash_in_the_lock_is_refused(self):
        self.assertIn("poetry.lock", " ".join(self.problems(sdist="0" * 64)))


class UsageTest(unittest.TestCase):
    def problems(self, source):
        directory, root = plugin(source)
        self.addCleanup(directory.cleanup)
        return forward_sdk_pin.scan_plugin_usage(root)

    def test_an_unannotated_hooks_subclass_is_compatible(self):
        source = "class Mine(Hooks):\n    def on_request(self, operation, request):\n        pass\n"
        self.assertEqual(self.problems(source), [])

    def test_an_httpx_annotation_on_a_hook_is_refused(self):
        source = (
            "import httpx\n\n\nclass Mine(Hooks):\n"
            "    def on_response(self, operation, response: httpx.Response):\n        pass\n"
        )
        self.assertIn("on_response", " ".join(self.problems(source)))

    def test_the_moved_module_is_refused(self):
        self.assertTrue(
            self.problems("from forward_sdk.nqe.cells import flatten_cells\n")
        )


class UnknownVersionTest(unittest.TestCase):
    def test_a_version_with_no_recorded_hashes_is_refused_not_guessed(self):
        directory, root = fixture()
        self.addCleanup(directory.cleanup)

        problems = forward_sdk_pin.check_pin(root, "0.1.99")

        self.assertEqual(len(problems), 1)
        self.assertIn("0.1.99", problems[0])


class LockVersionTest(unittest.TestCase):
    def test_a_lock_whose_version_field_differs_is_refused_even_with_the_right_files(
        self,
    ):
        directory, root = fixture()
        self.addCleanup(directory.cleanup)
        lock = root / "poetry.lock"
        lock.write_text(
            lock.read_text().replace(f'version = "{VERSION}"', 'version = "0.1.43"')
        )

        problems = forward_sdk_pin.check_pin(root, VERSION)

        self.assertTrue(any("poetry.lock pins" in line for line in problems), problems)


if __name__ == "__main__":
    unittest.main()
