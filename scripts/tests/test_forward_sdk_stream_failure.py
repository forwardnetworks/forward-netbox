# A forward-sdk stream failure reaches the user as the same error as before: a timeout cause is
# reported as a timeout and any other cause as a connection failure. The plugin's own error
# translation is loaded from its file, with only the NetBox base class replaced, and run against
# the installed forward-sdk.
import importlib.util
import sys
import types
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _plugin_errors():
    """forward_client_errors loaded from its file, with NetBox's base class replaced."""
    key = "_stream_plugin.utilities.forward_client_errors"
    if key in sys.modules:
        return sys.modules[key]
    core = types.ModuleType("core")
    core_exceptions = types.ModuleType("core.exceptions")
    core_exceptions.SyncError = type("SyncError", (Exception,), {})
    saved = {name: sys.modules.get(name) for name in ("core", "core.exceptions")}
    sys.modules.setdefault("core", core)
    sys.modules["core.exceptions"] = core_exceptions
    package = types.ModuleType("_stream_plugin")
    package.__path__ = []
    utilities = types.ModuleType("_stream_plugin.utilities")
    utilities.__path__ = []
    sys.modules["_stream_plugin"] = package
    sys.modules["_stream_plugin.utilities"] = utilities
    ports = types.ModuleType("_stream_plugin.ports")
    ports.__path__ = []
    sys.modules["_stream_plugin.ports"] = ports
    for name, path in (
        ("_stream_plugin.exceptions", "forward_netbox/exceptions.py"),
        (
            "_stream_plugin.utilities.license_tier",
            "forward_netbox/utilities/license_tier.py",
        ),
        ("_stream_plugin.ports.exceptions", "forward_netbox/ports/exceptions.py"),
        (
            "_stream_plugin.ports.license_tier",
            "forward_netbox/ports/license_tier.py",
        ),
        (
            "_stream_plugin.utilities.forward_client_errors",
            "forward_netbox/utilities/forward_client_errors.py",
        ),
    ):
        spec = importlib.util.spec_from_file_location(name, ROOT / path)
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    for name, module in saved.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module
    return sys.modules["_stream_plugin.utilities.forward_client_errors"]


def _stream_failure(cause):
    from forward_sdk.errors import ForwardTransportError

    try:
        raise cause
    except Exception as original:
        error = ForwardTransportError("stream failed while its body was read")
        error.__cause__ = original
    return error


class StreamFailureTest(unittest.TestCase):
    def test_the_installed_sdk_is_the_pinned_release(self):
        import importlib.metadata

        self.assertEqual(importlib.metadata.version("forward-sdk"), "26.12.0")

    TIMEOUT = "timed out"
    CONNECTION = "Could not connect"

    @classmethod
    def translate(cls, cause):
        import httpx  # noqa: F401

        return _plugin_errors().translate_client_exception(_stream_failure(cause))

    def test_a_body_read_timeout_is_reported_as_a_timeout(self):
        import httpx

        error = self.translate(httpx.ReadTimeout("slow"))

        self.assertIn(self.TIMEOUT, str(error))
        self.assertNotIn(self.CONNECTION, str(error))

    def test_another_cause_is_reported_as_a_connection_failure(self):
        import httpx

        error = self.translate(httpx.RemoteProtocolError("peer closed the stream"))

        self.assertIn(self.CONNECTION, str(error))
        self.assertIn("peer closed the stream", str(error))

    def test_a_non_timeout_cause_is_never_reported_as_a_timeout(self):
        import httpx

        for cause in (
            httpx.ReadError("reset"),
            httpx.RemoteProtocolError("closed"),
            httpx.ConnectError("refused"),
            httpx.NetworkError("down"),
        ):
            self.assertNotIn(self.TIMEOUT, str(self.translate(cause)), cause)

    def test_a_timeout_cause_is_never_reported_as_a_connection_failure(self):
        import httpx

        for cause in (
            httpx.ReadTimeout("a"),
            httpx.ConnectTimeout("b"),
            httpx.WriteTimeout("c"),
            httpx.PoolTimeout("d"),
        ):
            self.assertNotIn(self.CONNECTION, str(self.translate(cause)), cause)

    def test_the_result_depends_only_on_whether_the_cause_is_a_timeout(self):
        import httpx

        for cause in (
            httpx.ReadTimeout("x"),
            httpx.PoolTimeout("y"),
            httpx.ReadError("x"),
            httpx.LocalProtocolError("y"),
            httpx.ProxyError("z"),
        ):
            is_timeout = isinstance(cause, httpx.TimeoutException)
            error = self.translate(cause)

            self.assertEqual(self.TIMEOUT in str(error), is_timeout, cause)
            self.assertEqual(self.CONNECTION in str(error), not is_timeout, cause)


if __name__ == "__main__":
    unittest.main()
