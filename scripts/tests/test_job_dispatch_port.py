# The job-dispatch port: what is registered is what is handed out, and an empty registry
# refuses without looking for the job module.
import importlib.util
import subprocess
import sys
import unittest
from pathlib import Path

PORT = (
    Path(__file__).resolve().parents[2] / "forward_netbox" / "ports" / "job_dispatch.py"
)


def load():
    spec = importlib.util.spec_from_file_location("job_dispatch_under_test", PORT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.clear()
    return module


class JobDispatchPortTest(unittest.TestCase):
    def test_the_registered_implementation_is_handed_out(self):
        port = load()
        implementation = object()

        port.register(implementation)

        self.assertIs(port.get(), implementation)

    def test_a_later_registration_replaces_the_earlier_one(self):
        port = load()
        first, second = object(), object()

        port.register(first)
        port.register(second)

        self.assertIs(port.get(), second)

    def test_an_empty_registry_refuses(self):
        port = load()

        with self.assertRaises(port.JobDispatchNotRegistered):
            port.get()

    def test_clearing_empties_the_registry(self):
        port = load()
        port.register(object())

        port.clear()

        with self.assertRaises(port.JobDispatchNotRegistered):
            port.get()

    def test_an_empty_registry_does_not_import_the_job_module(self):
        code = (
            "import importlib.util, sys\n"
            f"spec = importlib.util.spec_from_file_location('p', {str(PORT)!r})\n"
            "m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)\n"
            "try:\n    m.get()\nexcept m.JobDispatchNotRegistered:\n    print('refused')\n"
            "print('forward_netbox.jobs' in sys.modules)\n"
        )

        done = subprocess.run(
            [sys.executable, "-c", code], capture_output=True, text=True
        )

        self.assertEqual(done.stdout.split(), ["refused", "False"], done.stderr)

    def test_the_protocol_names_every_operation_the_use_cases_call(self):
        port = load()

        for name in (
            "enqueue_change_validation",
            "enqueue_change_verify",
            "complete_recovered_sync_producers",
            "enqueue_post_sync_overlays",
            "terminate_job_once",
            "validation_job_class",
            "dependency_preview_job_class",
        ):
            self.assertTrue(hasattr(port.JobDispatch, name), name)


if __name__ == "__main__":
    unittest.main()
