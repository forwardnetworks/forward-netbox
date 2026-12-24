# The installed-artifact check must accept exactly the declared NetBox beta as the
# netbox-docker image reports it, and nothing else. That image adds its own build tag
# (`build: Docker-5.1.2`), which NetBox appends to `full_version`; it says which
# container recipe was used, not which NetBox runs.
import contextlib
import importlib.util
import io
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parents[1] / "validate_installed_artifact.py"


class Release:
    def __init__(self, version, designation=None, build=None):
        self.version = version
        self.designation = designation
        self.build = build

    @property
    def full_version(self):
        # NetBox 4.8 utilities/release.py
        parts = (self.version, self.designation, self.build)
        return "-".join(part for part in parts if part)


def run_check(release):
    plugin = types.ModuleType("forward_netbox")
    plugin.__file__ = "/venv/lib/site-packages/forward_netbox/__init__.py"
    release_module = types.ModuleType("utilities.release")
    release_module.load_release_data = lambda: release
    modules = {
        "forward_netbox": plugin,
        "utilities": types.ModuleType("utilities"),
        "utilities.release": release_module,
    }
    versions = {
        "forward-netbox": "26.12.0",
        "netboxlabs-netbox-branching": "1.3.0b1",
    }
    with patch.dict(sys.modules, modules), patch.object(sys, "path", list(sys.path)):
        spec = importlib.util.spec_from_file_location("artifact_check", SCRIPT)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        argv = [str(SCRIPT), "--expected-version", "26.12.0"]
        with patch.object(sys, "argv", argv), patch(
            "importlib.metadata.version", versions.__getitem__
        ), contextlib.redirect_stdout(io.StringIO()):
            module.main()


class InstalledRuntimeTest(unittest.TestCase):
    def test_the_beta_passes_with_or_without_the_image_build_tag(self):
        for build in ("Docker-5.1.2", "Docker-6.0.0", None):
            with self.subTest(build=build):
                run_check(Release("4.8.0", "beta1", build))

    def test_any_other_netbox_is_refused(self):
        for version, designation in (
            ("4.8.0", None),
            ("4.8.0", "beta2"),
            ("4.8.0", "rc1"),
            ("4.8.1", "beta1"),
            ("4.7.4", None),
        ):
            with self.subTest(version=version, designation=designation):
                with self.assertRaises(SystemExit):
                    run_check(Release(version, designation, "Docker-5.1.2"))


if __name__ == "__main__":
    unittest.main()
