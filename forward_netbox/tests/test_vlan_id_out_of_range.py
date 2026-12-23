# A VLAN id NetBox cannot store (it accepts 1-4094) in a Forward row that names a
# VLAN by id: an interface's untagged VLAN on both interface apply paths. The row
# itself is applied (the interface is not made to look gone); only the VLAN is left
# off, and the skip says the id is out of range rather than that a VLAN is missing.
# The VLAN rows themselves are covered end to end in
# test_complete_result_after_merged_sync.
from unittest.mock import Mock

from dcim.models import Device
from dcim.models import DeviceRole
from dcim.models import DeviceType
from dcim.models import Interface
from dcim.models import Manufacturer
from dcim.models import Site
from django.test import TestCase
from ipam.models import VLAN

from forward_netbox.models import ForwardDeviceIdentity
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.utilities.apply_engine_bulk import bulk_orm_apply_interface
from forward_netbox.utilities.sync import ForwardSyncRunner
from forward_netbox.utilities.sync_interface import apply_dcim_interface


class UntaggedVlanIdOutOfRangeTest(TestCase):
    def setUp(self):
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="vid-source",
            type="saas",
            url="https://fwd.app",
            parameters={"network_id": "network"},
        )
        self.sync = ForwardSync.objects.create(
            name="vid-sync", source=source, parameters={"dcim.interface": True}
        )
        maker = Manufacturer.objects.create(name="Vid", slug="vid")
        kind = DeviceType.objects.create(manufacturer=maker, model="v", slug="v")
        role = DeviceRole.objects.create(name="vid-role", slug="vid-role")
        site = Site.objects.create(name="vid-site", slug="vid-site")
        # A VLAN NetBox holds at the site, so a lookup by id could not be what
        # explains the skip.
        VLAN.objects.create(site=site, vid=4094, name="top")
        self.device = Device.objects.create(
            name="sw-9", device_type=kind, role=role, site=site
        )
        ForwardDeviceIdentity.objects.create(
            sync=self.sync, source_device_key="sw-9", device=self.device
        )
        self.runner = ForwardSyncRunner(
            sync=self.sync, ingestion=None, client=None, logger_=Mock()
        )
        self.runner._record_issue = Mock()
        self.warnings = []
        self.runner._record_aggregated_skip_warning = (
            lambda **kwargs: self.warnings.append(kwargs)
        )

    def row(self, name, vid):
        return {
            "device": "sw-9",
            "name": name,
            "type": "1000base-t",
            "enabled": True,
            "mode": "access",
            "untagged_vlan": vid,
        }

    def assertSkippedOutOfRange(self, name, vid):
        interface = Interface.objects.get(device=self.device, name=name)
        self.assertIsNone(interface.untagged_vlan)
        [warning] = [w for w in self.warnings if str(vid) in w["warning_message"]]
        self.assertEqual(warning["model_string"], "dcim.interface")
        self.assertIn("4094", warning["warning_message"])
        self.assertNotIn("not imported", warning["warning_message"])

    def test_the_adapter_applies_the_interface_without_the_vlan(self):
        apply_dcim_interface(self.runner, self.row("eth1", 4096))

        self.assertSkippedOutOfRange("eth1", 4096)

    def test_the_bulk_path_applies_the_interface_without_the_vlan(self):
        bulk_orm_apply_interface(
            self.runner, [self.row("eth2", 4095), self.row("eth3", 0)]
        )

        self.assertSkippedOutOfRange("eth2", 4095)
        interface = Interface.objects.get(device=self.device, name="eth3")
        self.assertIsNone(interface.untagged_vlan)


class VlanIdRangeTest(TestCase):
    def test_an_id_no_integer_holds_is_out_of_range_not_an_error(self):
        from forward_netbox.utilities.sync_primitives import vlan_id_in_range

        for value in (float("inf"), float("-inf"), float("nan"), 4095, 0, "x", None):
            with self.subTest(value=value):
                self.assertIsNone(vlan_id_in_range(value))
        for value in (1, "4094", 4094.0):
            with self.subTest(value=value):
                self.assertIsNotNone(vlan_id_in_range(value))
