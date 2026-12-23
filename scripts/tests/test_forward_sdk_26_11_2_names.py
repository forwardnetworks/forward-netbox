# Every name the plugin imports from forward_sdk resolves on the installed forward-sdk, and a
# non-JSON body the SDK raises as ForwardResponseError reaches the plugin as a
# ForwardClientError, not as an unhandled SDK exception.
#
# Written from the requirement, not from the implementation: the names are read from the plugin's
# own source with `ast`, then each one is imported from the installed SDK. A scan that finds no
# imports fails, so an empty scan cannot pass.
import ast
import importlib.metadata
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = ROOT / "forward_netbox"
WANTED = "26.12.0"


def _is_sdk(module):
    return module == "forward_sdk" or module.startswith("forward_sdk.")


def plugin_sdk_imports():
    """(file, module, name) for every forward_sdk import in the plugin, tests excluded.

    `name` is None for a plain `import forward_sdk.<sub>`.
    """
    found = set()
    for path in sorted(PACKAGE.rglob("*.py")):
        if "tests" in path.relative_to(PACKAGE).parts:
            continue
        file = path.relative_to(ROOT).as_posix()
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.level == 0:
                if _is_sdk(node.module or ""):
                    found.update((file, node.module, a.name) for a in node.names)
            elif isinstance(node, ast.Import):
                found.update(
                    (file, a.name, None) for a in node.names if _is_sdk(a.name)
                )
    return found


def _imports(module):
    try:
        importlib.import_module(module)
    except ImportError:
        return False
    return True


def resolves(module, name):
    """True when the module imports and `name`, if any, is in it or is a submodule."""
    if not _imports(module):
        return False
    if name is None or hasattr(importlib.import_module(module), name):
        return True
    return _imports(f"{module}.{name}")


class SdkNamesTest(unittest.TestCase):
    def test_the_installed_sdk_is_the_decided_release(self):
        self.assertEqual(importlib.metadata.version("forward-sdk"), WANTED)

    def test_the_scan_finds_the_plugins_sdk_imports(self):
        # Zero imports would make the next test pass without checking anything.
        imports = {(module, name) for _, module, name in plugin_sdk_imports()}
        self.assertIn(("forward_sdk.errors", "ForwardTransportError"), imports)
        self.assertIn(("forward_sdk.errors", "ForwardResponseError"), imports)

    def test_every_name_the_plugin_imports_from_forward_sdk_resolves(self):
        missing = sorted(
            f"{file}: {module} {name or '(module)'}"
            for file, module, name in plugin_sdk_imports()
            if not resolves(module, name)
        )
        self.assertEqual(missing, [], "the installed forward-sdk lacks these names")


class NonJsonBodyTest(unittest.TestCase):
    def test_a_response_error_from_the_sdk_is_translated_not_raised_through(self):
        # The plugin's translator is loaded from its file with NetBox's base class replaced,
        # as test_forward_sdk_stream_failure does, so this runs without a NetBox install.
        from forward_sdk.errors import ForwardResponseError
        from test_forward_sdk_stream_failure import _plugin_errors

        translator = _plugin_errors()
        try:
            raise ForwardResponseError("response body is not JSON")
        except ForwardResponseError as original:
            translated = translator.translate_client_exception(original)

        self.assertIsInstance(translated, translator.ForwardClientError)
        # The plugin's own branch for this error, not the generic catch-all wording.
        self.assertIn("unexpected response shape", str(translated))
        self.assertIn("response body is not JSON", str(translated))


if __name__ == "__main__":
    unittest.main()
