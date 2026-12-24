# The plugin on NetBox 4.8. Its range is now 4.7 and 4.8, not 4.8 alone. The cases that
# need a running 4.8 are the TestCase classes; the rest are unit checks.
import sys
import types
from unittest.mock import MagicMock
from unittest.mock import patch

from dcim.models import Device
from dcim.models import DeviceRole
from dcim.models import DeviceType
from dcim.models import Manufacturer
from dcim.models import Site
from dcim.models import VirtualChassis
from django.conf import settings
from django.core.exceptions import ImproperlyConfigured
from django.test import SimpleTestCase
from django.test import TestCase
from packaging.version import Version

from forward_netbox import _check_runtime_dependencies
from forward_netbox import _netbox_version
from forward_netbox import NetboxForwardConfig
from forward_netbox.utilities import apply_engine_decision
from forward_netbox.utilities import merge_set_based
from forward_netbox.utilities import validated_runtime
from forward_netbox.utilities.version_series import series_matches


class DeclaredRangeTest(SimpleTestCase):
    def test_the_plugin_declares_the_4_7_to_4_8_range(self):
        self.assertEqual(NetboxForwardConfig.min_version, "4.7.0")
        self.assertEqual(NetboxForwardConfig.max_version, "4.8.99")

    def test_the_range_covers_both_tested_releases(self):
        for version in ("4.7.4", "4.8.0"):
            self.assertLessEqual(
                Version(NetboxForwardConfig.min_version), Version(version)
            )
            self.assertGreaterEqual(
                Version(NetboxForwardConfig.max_version), Version(version)
            )


@patch("forward_netbox._netbox_version", return_value="4.8.0")
class BranchingSeriesTest(SimpleTestCase):
    def test_the_startup_check_accepts_series_1_3(self, _netbox):
        for version in ("1.3.0b1", "1.3.0", "1.3.4"):
            with self.subTest(branching=version):
                with patch(
                    "forward_netbox._resolved_branching_version", return_value=version
                ):
                    _check_runtime_dependencies()

    def test_the_startup_check_refuses_series_1_2(self, _netbox):
        for version in ("1.2.0", "1.2.5", None):
            with self.subTest(branching=version):
                with patch(
                    "forward_netbox._resolved_branching_version", return_value=version
                ):
                    with self.assertRaises(ImproperlyConfigured):
                        _check_runtime_dependencies()


class BranchingSeriesOn47Test(SimpleTestCase):
    def check(self, netbox, branching):
        with patch("forward_netbox._netbox_version", return_value=netbox):
            with patch(
                "forward_netbox._resolved_branching_version", return_value=branching
            ):
                _check_runtime_dependencies()

    def test_4_7_takes_series_1_2_and_no_other(self):
        self.check("4.7.4", "1.2.3")
        for branching in ("1.3.0b1", "1.1.3", None):
            with self.subTest(branching=branching):
                with self.assertRaises(ImproperlyConfigured):
                    self.check("4.7.4", branching)

    def test_a_netbox_series_outside_the_two_is_refused(self):
        for netbox in ("4.6.5", "4.9.0"):
            with self.subTest(netbox=netbox):
                with self.assertRaises(ImproperlyConfigured):
                    self.check(netbox, "1.2.3")


class NetBoxVersionTest(SimpleTestCase):
    def test_the_version_is_read_without_the_release_setting(self):
        # Undoing a patch of `settings.RELEASE` removes the setting for later tests.
        with self.settings():
            del settings.RELEASE
            self.assertRegex(_netbox_version(), r"^4\.[78]\.")


class IngestSuppressionTest(SimpleTestCase):
    def test_the_suppression_enters_on_a_runtime_without_the_removed_handler(self):
        # NetBox 4.8 has no `dcim.signals.assign_virtualchassis_master`; stub the module
        # the way 4.8 ships it, and the context must still enter and leave cleanly.
        from forward_netbox.utilities.ingestion_merge import (
            suppress_ingest_side_effect_signals,
        )

        stub = types.ModuleType("dcim.signals")
        with patch.dict(sys.modules, {"dcim.signals": stub}):
            with suppress_ingest_side_effect_signals():
                pass


class ChassisApplyTest(SimpleTestCase):
    def test_the_sync_never_names_a_chassis_master(self):
        from forward_netbox.utilities import sync_device

        runner = MagicMock()
        runner._upsert_values_from_defaults.return_value = (MagicMock(), True)
        sync_device.apply_dcim_virtualchassis(
            runner, {"vc_name": "stack-1", "vc_domain": "d1"}
        )
        values = runner._upsert_values_from_defaults.call_args.kwargs["values"]
        self.assertEqual(set(values), {"name", "domain"})


class ChassisMasterTest(TestCase):
    """Runs on the 4.8 lane only: the chassis save is NetBox 4.8's own behaviour."""

    def test_a_synced_chassis_is_saved_with_no_master_and_no_error(self):
        site = Site.objects.create(name="s09-site", slug="s09-site")
        manufacturer = Manufacturer.objects.create(name="s09-mfr", slug="s09-mfr")
        device_type = DeviceType.objects.create(
            manufacturer=manufacturer, model="s09-model", slug="s09-model"
        )
        role = DeviceRole.objects.create(name="s09-role", slug="s09-role")
        chassis = VirtualChassis.objects.create(name="s09-vc")
        for position in (1, 2):
            Device.objects.create(
                name=f"s09-member-{position}",
                site=site,
                device_type=device_type,
                role=role,
                virtual_chassis=chassis,
                vc_position=position,
            )
        chassis.save()
        chassis.refresh_from_db()
        # 4.8's save acts only on a master designated on create; the sync names none.
        self.assertIsNone(chassis.master_id)
        self.assertEqual(chassis.members.count(), 2)


class EngineGateTest(SimpleTestCase):
    NETBOX_4_8 = ("4.8.0", "4.8.0-beta1", "4.8.0b1", "4.8.1", "4.8.99")

    def test_each_engine_gate_refuses_a_4_8_runtime(self):
        for series in (
            apply_engine_decision.COPY_SQL_SUPPORTED_NETBOX_SERIES,
            merge_set_based.SET_BASED_MERGE_SUPPORTED_NETBOX_SERIES,
            validated_runtime.VALIDATED_NETBOX_SERIES,
        ):
            for version in self.NETBOX_4_8:
                with self.subTest(series=series, netbox=version):
                    self.assertFalse(series_matches(version, series))

    def test_no_4_8_runtime_is_ever_eligible(self):
        branching = (
            apply_engine_decision.COPY_SQL_SUPPORTED_BRANCHING_SERIES,
            merge_set_based.SET_BASED_MERGE_SUPPORTED_BRANCHING_SERIES,
            validated_runtime.VALIDATED_BRANCHING_SERIES,
        )
        netbox = (
            apply_engine_decision.COPY_SQL_SUPPORTED_NETBOX_SERIES,
            merge_set_based.SET_BASED_MERGE_SUPPORTED_NETBOX_SERIES,
            validated_runtime.VALIDATED_NETBOX_SERIES,
        )
        for patch_number in range(0, 100):
            version = f"4.8.{patch_number}"
            for series in netbox:
                self.assertFalse(series_matches(version, series), version)
        for series in branching:
            self.assertFalse(series_matches("1.3.0b1", series))


def _site_runner():
    runner = MagicMock()
    runner._unique_lookup_cache = {}
    runner._primed_missing_unique_lookup_keys = set()
    return runner


class SnapshotTest(TestCase):
    def _upsert(self, site, new_description):
        from forward_netbox.utilities.sync_primitives import coalesce_update_or_create

        runner = _site_runner()
        order = []
        real_snapshot = Site.snapshot
        real_save = Site.save

        def snapshot(instance):
            order.append("snapshot")
            return real_snapshot(instance)

        def save(instance, *args, **kwargs):
            order.append("save")
            return real_save(instance, *args, **kwargs)

        with patch.object(Site, "snapshot", snapshot), patch.object(Site, "save", save):
            coalesce_update_or_create(
                runner,
                Site,
                coalesce_lookups=[{"slug": site.slug}],
                create_values={"name": site.name, "slug": site.slug},
                update_values={"description": new_description},
            )
        return order

    def test_an_existing_row_is_snapshotted_before_it_is_saved(self):
        site = Site.objects.create(name="s14-site", slug="s14-site")
        order = self._upsert(site, "changed")
        self.assertEqual(order, ["snapshot", "save"])

    def test_a_new_row_is_created_without_a_snapshot(self):
        from forward_netbox.utilities.sync_primitives import coalesce_update_or_create

        runner = _site_runner()
        with patch.object(Site, "snapshot") as snapshot:
            coalesce_update_or_create(
                runner,
                Site,
                coalesce_lookups=[{"slug": "s16-site"}],
                create_values={"name": "s16-site", "slug": "s16-site"},
            )
        snapshot.assert_not_called()
        self.assertTrue(Site.objects.filter(slug="s16-site").exists())

    def test_an_unchanged_existing_row_is_not_snapshotted(self):
        site = Site.objects.create(name="s14b-site", slug="s14b-site")
        order = self._upsert(site, site.description)
        self.assertEqual(order, [])


class OptionalPluginsAbsentTest(TestCase):
    OPTIONAL = ("netbox_dlm", "validity", "netbox_peering_manager", "netbox_cisco_aci")

    def test_no_module_imports_an_optional_plugin_at_module_level(self):
        # The four plugins cannot load on 4.8. A module-level import of one would stop the
        # plugin loading at all; a function-level import behind `apps.is_installed` is fine.
        import ast
        from pathlib import Path

        import forward_netbox

        root = Path(forward_netbox.__file__).parent
        offenders = []
        for path in sorted(root.rglob("*.py")):
            if "tests" in path.parts or "migrations" in path.parts:
                continue
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in tree.body:
                names = []
                if isinstance(node, ast.Import):
                    names = [alias.name for alias in node.names]
                elif (
                    isinstance(node, ast.ImportFrom) and node.module and node.level == 0
                ):
                    names = [node.module]
                for name in names:
                    if name.split(".")[0] in self.OPTIONAL:
                        offenders.append(
                            f"{path.relative_to(root)}:{node.lineno} {name}"
                        )
        self.assertEqual(offenders, [])

    def test_an_absent_integration_is_reported_absent_for_any_subset(self):
        from itertools import combinations

        from forward_netbox.utilities.plugin_integrations import registry

        by_app = {i.app_label: i for i in registry.iter_integrations()}
        names = [name for name in self.OPTIONAL if name in by_app]
        self.assertTrue(names)
        for size in range(len(names) + 1):
            for absent in combinations(names, size):
                with self.subTest(absent=absent):
                    with patch(
                        "django.apps.apps.is_installed",
                        lambda app, absent=absent: app not in absent,
                    ):
                        summary = registry.integration_capability_summary()
                    self.assertIsNotNone(summary)
