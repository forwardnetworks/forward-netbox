# Two tenants on one NetBox: what a sync's lookups may see and what its deletes may remove.
from unittest.mock import Mock

from dcim.models import Device
from dcim.models import DeviceRole
from dcim.models import DeviceType
from dcim.models import Interface
from dcim.models import MACAddress
from dcim.models import Manufacturer
from dcim.models import Site
from django.db import connection
from django.test import TestCase
from ipam.models import IPAddress
from ipam.models import VLAN

from forward_netbox.models import ForwardAdoptedRow
from forward_netbox.ports.exceptions import ForwardDependencySkipError
from forward_netbox.tests.test_tenant_on_source import admin
from forward_netbox.tests.test_tenant_on_source import backfill
from forward_netbox.tests.test_tenant_on_source import created_by
from forward_netbox.tests.test_tenant_on_source import source
from forward_netbox.tests.test_tenant_on_source import sync_of
from forward_netbox.tests.test_tenant_on_source import tenant
from forward_netbox.utilities import tenant_scope
from forward_netbox.utilities.sync import ForwardSyncRunner
from forward_netbox.utilities.sync_primitives import delete_by_coalesce
from forward_netbox.utilities.sync_primitives import get_device_by_name
from forward_netbox.utilities.sync_primitives import get_unique_or_raise


class _Base(TestCase):
    def setUp(self):
        self.a = tenant("alice")
        self.b = tenant("bob")
        self.sync_a = sync_of(source("a", self.a))
        maker = Manufacturer.objects.create(name="Maker", slug="maker")
        self.device_type = DeviceType.objects.create(
            manufacturer=maker, model="Box", slug="box"
        )
        self.role = DeviceRole.objects.create(name="Role", slug="role")
        self.site_a = Site.objects.create(name="a-site", slug="a-site", tenant=self.a)
        self.site_b = Site.objects.create(name="b-site", slug="b-site", tenant=self.b)

    def second_tenant(self):
        # A second owner is allowed only once the backfill is recorded.
        _, failed = backfill(accept=admin().username)
        assert not failed
        self.sync_b = sync_of(source("b", self.b))
        return self.sync_b

    def device(self, name, owner, site=None):
        return Device.objects.create(
            name=name,
            tenant=owner,
            site=site or (self.site_b if owner == self.b else self.site_a),
            device_type=self.device_type,
            role=self.role,
        )

    def runner(self, sync=None):
        return ForwardSyncRunner(
            sync=sync or self.sync_a, ingestion=None, client=None, logger_=Mock()
        )


class LookupScopeTest(_Base):
    def test_a_same_named_device_of_another_tenant_is_not_found(self):
        self.second_tenant()
        mine = self.device("core1", self.a)
        self.device("core1", self.b)

        self.assertEqual(get_device_by_name(self.runner(), "core1").pk, mine.pk)

    def test_another_tenants_only_device_reads_as_absent(self):
        self.device("core1", self.b)

        with self.assertRaises(Device.DoesNotExist):
            get_device_by_name(self.runner(), "core1")

    def test_a_single_owner_adopts_stamps_and_records(self):
        loose = self.device("loose", None)

        found = get_unique_or_raise(self.runner(), Device, {"name": "loose"})

        self.assertEqual(found.pk, loose.pk)
        loose.refresh_from_db()
        self.assertEqual(loose.tenant_id, self.a.pk)
        self.assertEqual(ForwardAdoptedRow.objects.get().object_id, loose.pk)

    def test_no_adoption_while_two_tenants_own_sources(self):
        self.second_tenant()
        loose = self.device("loose", None)

        with self.assertRaisesRegex(
            ForwardDependencySkipError, "held by another owner"
        ):
            get_unique_or_raise(self.runner(), Device, {"name": "loose"})

        loose.refresh_from_db()
        self.assertIsNone(loose.tenant_id)
        self.assertFalse(ForwardAdoptedRow.objects.exists())

    def test_a_site_slug_of_another_tenant_is_held_and_not_named(self):
        self.second_tenant()

        with self.assertRaisesRegex(
            ForwardDependencySkipError, "held by another owner"
        ) as raised:
            get_unique_or_raise(self.runner(), Site, {"slug": "b-site"})

        self.assertNotIn("b-site", str(raised.exception))
        self.assertNotIn("bob", str(raised.exception))

    def test_a_row_a_run_creates_takes_the_sources_tenant(self):
        with tenant_scope.active(self.sync_a):
            site = Site.objects.create(name="new", slug="new")

        self.assertEqual(site.tenant_id, self.a.pk)

    def test_one_tenant_keeps_the_fast_engines(self):
        Site.objects.filter(pk=self.site_b.pk).delete()

        self.assertTrue(tenant_scope.fast_engines_allowed(self.sync_a))

        self.second_tenant()
        self.assertFalse(tenant_scope.fast_engines_allowed(self.sync_a))


class DeleteScopeTest(_Base):
    def refused(self, model, lookup, sync=None):
        with self.assertRaises(ForwardDependencySkipError):
            delete_by_coalesce(self.runner(sync), model, [lookup])

    def test_one_tenant_deletes_an_unused_catalog_row(self):
        unused = DeviceRole.objects.create(name="Unused", slug="unused")

        delete_by_coalesce(self.runner(), DeviceRole, [{"slug": "unused"}])

        self.assertFalse(DeviceRole.objects.filter(pk=unused.pk).exists())

    def test_two_tenants_keep_an_unused_catalog_row(self):
        self.second_tenant()
        DeviceRole.objects.create(name="Unused", slug="unused")

        self.refused(DeviceRole, {"slug": "unused"})

        self.assertTrue(DeviceRole.objects.filter(slug="unused").exists())

    def test_a_device_the_sync_made_is_deleted(self):
        self.second_tenant()
        mine = created_by(self.sync_a, lambda: self.device("made", self.a))

        delete_by_coalesce(self.runner(), Device, [{"name": "made"}])

        self.assertFalse(Device.objects.filter(pk=mine.pk).exists())

    def test_an_adopted_device_is_not_deleted(self):
        loose = self.device("loose", None)
        get_unique_or_raise(self.runner(), Device, {"name": "loose"})

        self.refused(Device, {"name": "loose"})

        self.assertTrue(Device.objects.filter(pk=loose.pk).exists())

    def test_two_tenants_an_unproven_row_is_held(self):
        self.second_tenant()
        self.device("hand", self.a)

        self.refused(Device, {"name": "hand"})

        self.assertTrue(Device.objects.filter(name="hand").exists())

    def test_another_tenants_row_is_never_resolved(self):
        theirs = self.device("theirs", self.b)

        deleted = delete_by_coalesce(self.runner(), Device, [{"name": "theirs"}])

        self.assertFalse(deleted)
        self.assertTrue(Device.objects.filter(pk=theirs.pk).exists())

    def test_a_cascade_into_another_tenant_is_refused(self):
        self.second_tenant()
        mine = created_by(self.sync_a, lambda: self.device("made", self.a))
        port = created_by(
            self.sync_a,
            lambda: Interface.objects.create(device=mine, name="e0", type="virtual"),
        )
        theirs = IPAddress.objects.create(
            address="10.0.0.1/32", tenant=self.b, assigned_object=port
        )

        self.refused(Device, {"name": "made"})

        self.assertTrue(IPAddress.objects.filter(pk=theirs.pk).exists())
        self.assertTrue(Device.objects.filter(pk=mine.pk).exists())

    def test_a_cascade_into_an_unproven_row_with_no_tenant_is_refused(self):
        mine = created_by(self.sync_a, lambda: self.device("made", self.a))
        port = created_by(
            self.sync_a,
            lambda: Interface.objects.create(device=mine, name="e0", type="virtual"),
        )
        hand = IPAddress.objects.create(address="10.0.0.2/32", assigned_object=port)

        self.refused(Device, {"name": "made"})

        self.assertTrue(IPAddress.objects.filter(pk=hand.pk).exists())

    def test_a_protected_delete_names_nothing_of_the_other_tenant(self):
        self.second_tenant()
        theirs = self.device("secret-bob-device", self.b, site=self.site_a)

        with tenant_scope.active(self.sync_a):
            self.assertFalse(tenant_scope.may_show([theirs]))

    def test_two_tenants_refuse_a_virtual_chassis_delete(self):
        from dcim.models import VirtualChassis

        self.second_tenant()
        VirtualChassis.objects.create(name="stack")

        self.refused(VirtualChassis, {"name": "stack"})

        self.assertTrue(VirtualChassis.objects.filter(name="stack").exists())

    def test_only_the_sources_tenant_is_tagged(self):
        from extras.models import Tag

        from forward_netbox.utilities.scope_ipam_audit import (
            _apply_maintained_ipam_tag,
        )

        self.second_tenant()
        mine = VLAN.objects.create(vid=10, name="v", tenant=self.a)
        theirs = VLAN.objects.create(vid=11, name="w", tenant=self.b)
        tag = Tag.objects.create(name="stale", slug="stale")
        theirs.tags.add(tag)

        with tenant_scope.active(self.sync_a):
            _apply_maintained_ipam_tag(
                VLAN,
                {mine.pk, theirs.pk},
                slug="stale",
                name="stale",
                color="9e9e9e",
                description="",
            )
            _apply_maintained_ipam_tag(
                VLAN,
                set(),
                slug="stale",
                name="stale",
                color="9e9e9e",
                description="",
            )

        self.assertEqual(list(mine.tags.all()), [])
        self.assertEqual(list(theirs.tags.all()), [tag])

    def test_a_raw_mac_delete_keeps_another_tenants_address(self):
        mine = self.device("mine", self.a)
        theirs = self.device("theirs", self.b)
        macs = []
        for device, address in (
            (mine, "02:00:00:00:00:01"),
            (theirs, "02:00:00:00:00:02"),
        ):
            port = Interface.objects.create(device=device, name="e0", type="virtual")
            macs.append(
                MACAddress.objects.create(mac_address=address, assigned_object=port)
            )

        with connection.cursor() as cursor:
            cursor.execute(
                "CREATE TEMP TABLE fnb_delta (operation text, target_id bigint)"
            )
            for mac in macs:
                cursor.execute("INSERT INTO fnb_delta VALUES ('D', %s)", [mac.pk])
            tenant_scope.drop_foreign_mac_deletes(cursor, "fnb_delta", self.a.pk)
            cursor.execute("SELECT target_id FROM fnb_delta")
            left = [row[0] for row in cursor.fetchall()]
            cursor.execute("DROP TABLE fnb_delta")

        self.assertEqual(left, [macs[0].pk])


class PruneScopeTest(_Base):
    def test_a_prune_of_another_tenants_device_is_refused(self):
        from forward_netbox.utilities.scope_reconciliation import (
            _delete_prunable_devices,
        )

        self.second_tenant()
        mine = self.device("mine", self.a)
        theirs = self.device("theirs", self.b)

        _delete_prunable_devices(self.sync_a, [mine.pk, theirs.pk], unmanaged=True)

        self.assertEqual(list(Device.objects.values_list("pk", flat=True)), [theirs.pk])

    def test_another_tenants_empty_site_is_not_a_candidate(self):
        from forward_netbox.utilities.scope_reconciliation import prune_orphan_sites

        self.second_tenant()
        report = {
            "_tagged_names": {"x"},
            "_forward_site_slugs": {"kept"},
        }

        prune_orphan_sites(self.sync_a, report=report)

        self.assertEqual(
            list(Site.objects.values_list("slug", flat=True)), [self.site_b.slug]
        )

    def test_a_notice_sweep_is_refused_with_two_tenants(self):
        from forward_netbox.utilities.full_removal_reconciliation import (
            network_complete_removals,
        )

        self.second_tenant()

        rows, reason = network_complete_removals(
            "netbox_dlm.hardwarenotice", current_rows=[{"device_type_slug": "box"}]
        )

        self.assertEqual(rows, [])
        self.assertIn("more than one tenant", reason)

    def test_a_second_adoption_of_one_row_stamps_nothing(self):
        other = sync_of(source("a2", self.a))
        loose = self.device("loose", None)
        stale = Device.objects.get(pk=loose.pk)

        self.assertTrue(tenant_scope.adopt_tenantless_row(self.sync_a, loose))
        self.assertFalse(tenant_scope.adopt_tenantless_row(other, stale))
        self.assertEqual(ForwardAdoptedRow.objects.count(), 1)

    def test_a_second_owner_stops_an_adoption(self):
        loose = self.device("loose", None)
        self.second_tenant()

        self.assertFalse(tenant_scope.adopt_tenantless_row(self.sync_a, loose))
        loose.refresh_from_db()
        self.assertIsNone(loose.tenant_id)

    def test_a_foreign_row_is_refused_by_the_guard(self):
        theirs = self.device("theirs", self.b)

        self.assertIn("held", tenant_scope.delete_refusal(self.sync_a, theirs))


class JobUserTest(_Base):
    def test_a_job_runs_as_the_user_who_started_it(self):
        owner = admin("owner")
        starter = admin("starter")
        self.sync_a.user = owner
        self.sync_a.save()

        job = self.sync_a.enqueue_sync_job(user=starter, adhoc=True)

        self.assertEqual(job.user, starter)
