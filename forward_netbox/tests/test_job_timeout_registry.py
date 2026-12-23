# Slice D: rq's timeout class reaches the models through a registry filled
# in ready(), and the shape enums are imported by name.
import importlib
from types import SimpleNamespace
from unittest import mock

from django.test import SimpleTestCase
from rq.timeouts import JobTimeoutException


def _forward_api(**calls):
    return mock.patch(
        "forward_netbox.models.model_hooks.forward_api",
        return_value=SimpleNamespace(**calls),
    )


def _preview_source(get_client):
    return SimpleNamespace(
        parameters={"network_id": "net-1", "device_tag_include_tags": ["edge"]},
        get_client=get_client,
    )


def _sync():
    return SimpleNamespace(get_network_id=lambda: "net-1")


class JobTimeoutRegistryTest(SimpleTestCase):
    # S03
    def test_after_ready_the_registry_holds_rqs_own_class(self):
        from forward_netbox import job_timeouts

        self.assertIs(job_timeouts.job_timeout_exception(), JobTimeoutException)

    # S06
    def test_a_timeout_is_caught_only_if_it_is_the_registered_class(self):
        from forward_netbox import job_timeouts
        from forward_netbox.models import ForwardSource
        from forward_netbox.models import ForwardSync

        def preview(error):
            return ForwardSource.get_tag_scope_preview(
                _preview_source(mock.Mock(side_effect=error))
            )

        def baseline_check(error):
            with _forward_api(get_snapshots=mock.Mock(side_effect=error)):
                return ForwardSync._baseline_snapshot_exists(
                    _sync(), "snap-1", client=object()
                )

        for call in (preview, baseline_check):
            with self.subTest(call=call.__name__, error="timeout"):
                with self.assertRaises(JobTimeoutException):
                    call(JobTimeoutException("out of time"))
            with self.subTest(call=call.__name__, error="other"):
                result = call(RuntimeError("boom"))
                if call is preview:
                    self.assertTrue(result["error"])
                else:
                    self.assertIs(result, False)

        class Other(Exception):
            pass

        registered = job_timeouts.job_timeout_exception()
        job_timeouts.register(Other)
        self.addCleanup(job_timeouts.register, registered)
        self.assertTrue(preview(JobTimeoutException("absorbed"))["error"])
        self.assertIs(baseline_check(JobTimeoutException("absorbed")), False)

    # S12
    def test_normal_replies_give_what_they_gave_on_the_base(self):
        from forward_netbox.models import ForwardSource
        from forward_netbox.models import ForwardSync

        with _forward_api(get_latest_processed_snapshot=mock.Mock(return_value={})):
            result = ForwardSource.get_tag_scope_preview(
                _preview_source(mock.Mock(return_value=object()))
            )
        self.assertEqual(
            result["error"],
            "No processed snapshot is available for the configured network.",
        )
        with _forward_api(get_snapshots=mock.Mock(return_value=[{"id": "snap-1"}])):
            self.assertIs(
                ForwardSync._baseline_snapshot_exists(
                    _sync(), "snap-1", client=object()
                ),
                True,
            )


class ShapeModuleTest(SimpleTestCase):
    # S07
    def test_the_shape_enums_are_imported_by_name(self):
        from forward_netbox.utilities import diagnostics

        for name in ("forward_netbox.choices", "netbox_branching.choices"):
            with self.subTest(name=name):
                self.assertIs(
                    diagnostics._shape_module(name), importlib.import_module(name)
                )
        with mock.patch.object(diagnostics, "_SAFE_JOB_ERROR_SHAPES", None):
            built = diagnostics._safe_job_error_shapes()
        with mock.patch.object(
            diagnostics, "_SAFE_JOB_ERROR_SHAPES", None
        ), mock.patch.object(diagnostics, "_shape_module", importlib.import_module):
            by_importlib = diagnostics._safe_job_error_shapes()
        self.assertEqual(
            [p.pattern if hasattr(p, "pattern") else p for p in built],
            [p.pattern if hasattr(p, "pattern") else p for p in by_importlib],
        )
        self.assertEqual(len(built), 3)

    # S08
    def test_any_other_module_name_is_refused_as_missing(self):
        from forward_netbox.utilities import diagnostics

        for name in ("os", "forward_netbox.models"):
            with self.subTest(name=name):
                with self.assertRaises(ImportError):
                    diagnostics._shape_module(name)
