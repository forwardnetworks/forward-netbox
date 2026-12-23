# Two tenants on one NetBox: the write and delete paths that reach past the shared
# lookup, each shown leaving the other tenant's rows alone.
from dcim.models import Device
from dcim.models import Interface
from dcim.models import MACAddress
from dcim.models import Site
from dcim.models import VirtualChassis
from django.core.exceptions import ValidationError
from extras.models import Tag
from ipam.models import FHRPGroup
from ipam.models import FHRPGroupAssignment
from ipam.models import IPAddress

from forward_netbox.models import ForwardDeviceIdentity
from forward_netbox.models import ForwardDeviceTagClaim
from forward_netbox.models import ForwardManagedDeviceTag
from forward_netbox.tests.test_tenant_on_source import created_by
from forward_netbox.tests.test_tenant_scope import _Base
from forward_netbox.utilities import ownership
from forward_netbox.utilities import primary_ip
from forward_netbox.utilities import tenant_scope
from forward_netbox.utilities.sync_ipam import apply_ipam_ipaddress
from forward_netbox.utilities.sync_primitives import get_unique_or_raise
from forward_netbox.utilities.workload_state import ForeignDeleteBlockerHeld
from forward_netbox.utilities.workload_state import release_foreign_delete_blockers


class ScopedPathTest(_Base):
    def setUp(self):
        super().setUp()
        self.second_tenant()
        self.mine = self.device("mine", self.a)
        self.theirs = self.device("theirs", self.b)
        self.port_a = self.port(self.mine)
        self.port_b = self.port(self.theirs)

    def port(self, device, name="e0"):
        return Interface.objects.create(device=device, name=name, type="virtual")

    def test_another_tenants_mac_is_not_found_to_be_moved(self):
        MACAddress.objects.create(
            mac_address="02:00:00:00:00:01", assigned_object=self.port_b
        )

        found = get_unique_or_raise(
            self.runner(), MACAddress, {"mac_address": "02:00:00:00:00:01"}
        )

        self.assertIsNone(found)

    def test_another_tenants_global_address_is_not_taken_for_an_interface(self):
        theirs = IPAddress.objects.create(
            address="10.1.0.1/24", tenant=self.b, assigned_object=self.port_b
        )
        scope = tenant_scope.scope_for(self.sync_a)

        rows = tenant_scope.matching(
            scope,
            IPAddress.objects.filter(address__net_host="10.1.0.1"),
            {"address__net_host": "10.1.0.1"},
            limit=None,
        )

        self.assertEqual(rows, [])
        self.assertTrue(IPAddress.objects.filter(pk=theirs.pk).exists())

    def test_the_address_writer_does_not_move_another_tenants_address(self):
        theirs = IPAddress.objects.create(
            address="10.4.0.1/24", tenant=self.b, assigned_object=self.port_b
        )

        try:
            apply_ipam_ipaddress(
                self.runner(),
                {
                    "device": "mine",
                    "interface": "e0",
                    "host_ip": "10.4.0.1",
                    "address": "10.4.0.1/30",
                    "vrf": None,
                    "status": "active",
                },
            )
        except ValidationError:
            pass  # NetBox may refuse a second copy of a global address

        theirs.refresh_from_db()
        self.assertEqual(str(theirs.address), "10.4.0.1/24")
        self.assertEqual(theirs.assigned_object_id, self.port_b.pk)

    def test_another_tenants_fhrp_group_is_not_primed(self):
        from forward_netbox.utilities.sync_primitives import _prime_fhrp_group_cache

        group = FHRPGroup.objects.create(protocol="hsrp", group_id=1, name="g")
        FHRPGroupAssignment.objects.create(
            group=group, interface=self.port_b, priority=1
        )
        runner = self.runner()

        _prime_fhrp_group_cache(runner, [("hsrp", 1, "g")])

        self.assertNotIn(group, runner._unique_lookup_cache.values())

    def test_management_address_steps_see_only_the_sources_devices(self):
        IPAddress.objects.create(
            address="10.2.0.1/24", tenant=self.b, assigned_object=self.port_b
        )

        with tenant_scope.active(self.sync_a):
            devices, _, _ = primary_ip._branch_interface_ips(["mine", "theirs"])
            shared = primary_ip._devices_sharing_management_address(
                {"mine": "no-interface"}, {"mine": ["10.2.0.1"]}
            )

        self.assertEqual(sorted(devices), ["mine"])
        self.assertEqual(shared, {})

    def test_a_routing_row_of_another_tenants_device_is_not_released(self):
        self.assertTrue(tenant_scope.devices_held(self.sync_a, {self.theirs.pk}))
        self.assertTrue(tenant_scope.devices_held(self.sync_a, set()))
        self.assertFalse(tenant_scope.devices_held(self.sync_a, {self.mine.pk}))

    def test_a_blocker_of_another_tenant_is_not_released(self):
        self.assertTrue(
            tenant_scope.release_held(self.mine, self.port_b, {self.theirs.pk})
        )
        self.assertFalse(
            tenant_scope.release_held(self.mine, self.port_a, {self.mine.pk})
        )

    def test_the_blocker_release_leaves_a_row_shared_with_another_tenant(self):
        # A chassis whose master is mine protects my device and holds theirs.
        chassis = VirtualChassis.objects.create(name="stack", master=None)
        for position, device in enumerate((self.mine, self.theirs), start=1):
            device.virtual_chassis = chassis
            device.vc_position = position
            device.save()
        chassis.master = self.mine
        chassis.save()

        with self.assertRaises(ForeignDeleteBlockerHeld):
            release_foreign_delete_blockers(self.mine, allowed_app_labels={"dcim"})

        self.assertTrue(VirtualChassis.objects.filter(pk=chassis.pk).exists())

    def test_a_protected_device_delete_still_reads_its_cascade(self):
        mine = created_by(self.sync_a, lambda: self.device("made", self.a))
        port = created_by(self.sync_a, lambda: self.port(mine))
        IPAddress.objects.create(
            address="10.3.0.1/32", tenant=self.b, assigned_object=port
        )
        ForwardDeviceIdentity.objects.create(
            sync=self.sync_a, source_device_key="made", device=mine
        )

        self.assertIn("held", tenant_scope.delete_refusal(self.sync_a, mine))

    def test_stale_tags_stay_on_a_tenant_whose_syncs_say_nothing(self):
        tag = Tag.objects.create(name="scope-x", slug="scope-x")
        managed = ForwardManagedDeviceTag.objects.create(tag=tag, claim_type="scope")
        self.theirs.tags.add(tag)

        ownership._materialize_managed_tag(
            managed, excluded_sync_ids={self.sync_a.pk}, force_current=True
        )

        self.assertEqual(list(self.theirs.tags.all()), [tag])
        self.assertFalse(ForwardDeviceTagClaim.objects.exists())

    def test_releasing_a_sync_still_removes_its_own_tenants_tags(self):
        tag = Tag.objects.create(name="scope-x", slug="scope-x")
        managed = ForwardManagedDeviceTag.objects.create(tag=tag, claim_type="scope")
        self.mine.tags.add(tag)

        ownership._materialize_managed_tag(
            managed, excluded_sync_ids={self.sync_a.pk}, force_current=True
        )

        self.assertEqual(list(self.mine.tags.all()), [])


class AdoptedSiteTest(_Base):
    def test_an_adopted_site_is_not_pruned(self):
        from forward_netbox.utilities.scope_reconciliation import prune_orphan_sites

        loose = Site.objects.create(name="loose", slug="loose")
        get_unique_or_raise(self.runner(), Site, {"slug": "loose"})

        prune_orphan_sites(
            self.sync_a,
            report={"_tagged_names": {"x"}, "_forward_site_slugs": {"kept"}},
        )

        self.assertTrue(Site.objects.filter(pk=loose.pk).exists())
        self.assertFalse(Device.objects.exists())
