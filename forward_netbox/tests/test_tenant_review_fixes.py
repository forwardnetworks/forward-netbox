# What a delete, a merge and ownership completeness do at the edges of a tenant: the
# change log while a branch is active, adoption during a delete, another tenant's
# unfinished sync, and a row another tenant attaches in main before the merge.
import logging
import uuid
from unittest.mock import patch

from core.models import ObjectChange
from core.models import ObjectType
from dcim.models import Device
from dcim.models import DeviceRole
from dcim.models import DeviceType
from dcim.models import Interface
from dcim.models import InventoryItem
from dcim.models import Manufacturer
from dcim.models import Site
from django.apps import apps
from django.contrib.auth import get_user_model
from django.db import DEFAULT_DB_ALIAS
from django.db import transaction
from django.db.models.signals import post_save
from django.test import RequestFactory
from django.urls import reverse
from extras.models import JournalEntry
from extras.models import Tag
from ipam.models import FHRPGroup
from ipam.models import FHRPGroupAssignment
from ipam.models import IPAddress
from ipam.models import VLAN
from ipam.models import VRF
from netbox.context import current_request
from netbox.context_managers import event_tracking
from netbox_branching.utilities import activate_branch
from netbox_branching.utilities import record_applied_change
from users.models import ObjectPermission

from forward_netbox.management.commands.forward_seed_ui_harness import (
    Command as SeedCommand,
)
from forward_netbox.management.commands.forward_smoke_sync import (
    Command as SmokeCommand,
)
from forward_netbox.models import ForwardAdoptedRow
from forward_netbox.models import ForwardChange
from forward_netbox.models import ForwardChangeDevice
from forward_netbox.models import ForwardDeviceIdentity
from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardIngestionIssue
from forward_netbox.models import ForwardManagedDeviceTag
from forward_netbox.models import ForwardPreservedDeviceTagAssignment
from forward_netbox.models import ForwardSync
from forward_netbox.tests.test_bulk_merge import CleanTransactionTestCase
from forward_netbox.tests.test_bulk_merge import provision_branch
from forward_netbox.tests.test_tenant_on_source import admin
from forward_netbox.tests.test_tenant_on_source import backfill
from forward_netbox.tests.test_tenant_on_source import source
from forward_netbox.tests.test_tenant_on_source import sync_of
from forward_netbox.tests.test_tenant_on_source import tenant
from forward_netbox.tests.test_tenant_scope import _Base
from forward_netbox.utilities import ownership
from forward_netbox.utilities import tenancy
from forward_netbox.utilities import tenant_scope
from forward_netbox.utilities.bulk_merge import bulk_merge_changes
from forward_netbox.utilities.bundle_diagnostics import _inventory_items
from forward_netbox.utilities.bundle_diagnostics import _issue_references
from forward_netbox.utilities.bundle_diagnostics import _routing_name_collisions
from forward_netbox.utilities.ingestion_issues import is_blocking_issue
from forward_netbox.utilities.merge import merge_branch
from forward_netbox.utilities.sync_reporting import delete_model_rows
from forward_netbox.utilities.sync_vmware import vmware_owner_tag_slug
from forward_netbox.views import _ownership_records_bundle_payload


class DeleteNeverAdoptsTest(_Base):
    def test_deleting_an_unproven_tenantless_row_records_no_adoption(self):
        Site.objects.filter(pk=self.site_b.pk).delete()
        VLAN.objects.create(vid=40, name="old", site=self.site_a)

        delete_model_rows(
            self.runner(),
            "ipam.vlan",
            [{"vid": 40, "name": "old", "site": "a-site", "site_slug": "a-site"}],
        )

        self.assertFalse(VLAN.objects.filter(vid=40).exists())
        self.assertFalse(ForwardAdoptedRow.objects.exists())


class OtherTenantsUnfinishedSyncTest(_Base):
    def test_another_tenants_unfinished_sync_does_not_hold_this_one(self):
        self.second_tenant()
        device = self.device("mine", self.a)
        tag = Tag.objects.create(name="t-status", slug="forward-backfilled")
        ForwardManagedDeviceTag.objects.create(tag=tag, claim_type="backfilled")
        mine = ForwardIngestion.objects.create(
            sync=self.sync_a, snapshot_id="s-a", baseline_ready=True
        )
        # Bob's sync has a baseline and has reconciled nothing.
        ForwardIngestion.objects.create(
            sync=self.sync_b, snapshot_id="s-b", baseline_ready=True
        )
        for domain in ownership.required_ownership_domains(self.sync_a):
            if domain.endswith("tags"):
                ownership.mark_ownership_pending(
                    self.sync_a, mine.pk, "s-a", domains=[domain]
                )
                ownership.finalize_device_tag_domain(
                    self.sync_a, domain, mine.pk, "s-a"
                )
            else:
                ownership.reconcile_virtual_parent_claims(
                    self.sync_a, {}, generation=mine.pk, snapshot_id="s-a"
                )
        self.assertTrue(Device.objects.filter(pk=device.pk).exists())

        summary = ownership.ownership_finalization_summary(self.sync_a)

        self.assertTrue(summary["complete"], summary)

    def test_the_integrity_summary_runs_with_two_tenants_and_no_syncs(self):
        self.sync_a.delete()
        self.second_tenant().delete()
        tag = Tag.objects.create(name="t-status", slug="forward-backfilled")
        ForwardManagedDeviceTag.objects.create(tag=tag, claim_type="backfilled")

        ownership.ownership_integrity_summary()


class BranchDeleteAndMergeTest(CleanTransactionTestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_user(username="merge-user")
        self.request = RequestFactory().get(reverse("home"))
        self.request.user = self.user
        self.logger = logging.getLogger("forward_netbox.tests.tenant_merge")
        self.a = tenant("alice")
        self.b = tenant("bob")
        self.sync = sync_of(source("a", self.a))
        maker = Manufacturer.objects.create(name="Maker", slug="maker")
        self.kind = DeviceType.objects.create(
            manufacturer=maker, model="Box", slug="box"
        )
        self.role = DeviceRole.objects.create(name="Role", slug="role")
        self.site = Site.objects.create(name="a-site", slug="a-site", tenant=self.a)

    def run_of(self, request_id):
        return ForwardIngestion.objects.create(
            sync=self.sync, change_request_id=request_id
        )

    def as_request(self, request_id):
        self.request.id = request_id
        return event_tracking(self.request)

    def vlan(self, vid):
        return VLAN.objects.create(
            vid=vid, name=f"v{vid}", site=self.site, tenant=self.a
        )

    def test_a_row_an_earlier_merged_run_created_is_proven_inside_a_branch(self):
        earlier = uuid.uuid4()
        self.run_of(earlier)
        with self.as_request(earlier):
            row = self.vlan(100)
        branch = provision_branch(user=self.user, name="Earlier")

        with activate_branch(branch):
            self.assertTrue(tenant_scope.proven(self.sync, VLAN.objects.get(pk=row.pk)))

    def test_a_row_this_run_created_in_its_branch_is_proven(self):
        current = uuid.uuid4()
        self.run_of(current)
        branch = provision_branch(user=self.user, name="Current")

        with activate_branch(branch), self.as_request(current):
            row = self.vlan(101)
            self.assertTrue(tenant_scope.proven(self.sync, row))

    def _apply_one(self, branch):
        def apply_one(collapsed):
            dummy = collapsed.generate_object_change()

            def handler(instance, **kwargs):
                record_applied_change(instance, branch)

            post_save.connect(handler, sender=ObjectChange, weak=False)
            try:
                with transaction.atomic():
                    with self.as_request(uuid.uuid4()):
                        dummy.apply(branch, using=DEFAULT_DB_ALIAS, logger=self.logger)
                return True
            finally:
                post_save.disconnect(handler, sender=ObjectChange)

        return apply_one

    def test_a_merge_refuses_a_delete_that_now_reaches_another_tenant(self):
        device = Device.objects.create(
            name="mine",
            tenant=self.a,
            site=self.site,
            device_type=self.kind,
            role=self.role,
        )
        port = Interface.objects.create(device=device, name="e0", type="virtual")
        branch = provision_branch(user=self.user, name="Delete Port")
        with activate_branch(branch), self.as_request(uuid.uuid4()):
            Interface.objects.get(pk=port.pk).delete()
        theirs = IPAddress.objects.create(
            address="10.9.0.1/24", tenant=self.b, assigned_object=port
        )

        applied, failed, _models = bulk_merge_changes(
            branch,
            branch.get_unmerged_changes().order_by("time"),
            self.request,
            self.user,
            self.logger,
            apply_one=self._apply_one(branch),
            merge_sync_id=self.sync.pk,
        )

        self.assertEqual((applied, failed), (0, 1))
        self.assertTrue(Interface.objects.filter(pk=port.pk).exists())
        theirs.refresh_from_db()
        self.assertEqual(theirs.assigned_object_id, port.pk)


class MergeBranchHoldTest(CleanTransactionTestCase):
    """With a second tenant, through the merge the sync runs."""

    def setUp(self):
        self.user = get_user_model().objects.create_user(username="hold-user")
        self.request = RequestFactory().get(reverse("home"))
        self.request.user = self.user
        self.a = tenant("alice")
        self.b = tenant("bob")
        self.sync = sync_of(source("a", self.a))
        backfill(accept=admin().username)
        source("b", self.b)
        maker = Manufacturer.objects.create(name="Maker", slug="maker")
        kind = DeviceType.objects.create(manufacturer=maker, model="Box", slug="box")
        role = DeviceRole.objects.create(name="Role", slug="role")
        site = Site.objects.create(name="a-site", slug="a-site", tenant=self.a)
        self.device = Device.objects.create(
            name="mine", tenant=self.a, site=site, device_type=kind, role=role
        )
        self.port = Interface.objects.create(
            device=self.device, name="e0", type="virtual"
        )
        self.group = FHRPGroup.objects.create(protocol="vrrp2", group_id=7)
        self.assignment = FHRPGroupAssignment.objects.create(
            group=self.group, interface=self.port, priority=10
        )
        self.entry = JournalEntry.objects.create(
            assigned_object=self.port, comments="note"
        )

    def merge_deletes(self, *rows):
        branch = provision_branch(user=self.user, name="Delete")
        with activate_branch(branch), event_tracking(self.request):
            self.request.id = uuid.uuid4()
            for row in rows:
                type(row).objects.get(pk=row.pk).delete()
        ingestion = ForwardIngestion.objects.create(
            sync=self.sync,
            snapshot_selector="latestProcessed",
            snapshot_id="snapshot",
            branch=branch,
        )
        merge_branch(ingestion, user=self.user)
        ingestion.refresh_from_db()
        branch.refresh_from_db()
        return ingestion, branch

    def gone(self, row):
        return not type(row).objects.filter(pk=row.pk).exists()

    def test_a_held_delete_is_recorded_and_does_not_block_the_merge(self):
        branch = provision_branch(user=self.user, name="Held")
        with activate_branch(branch), event_tracking(self.request):
            self.request.id = uuid.uuid4()
            Interface.objects.get(pk=self.port.pk).delete()
        theirs = IPAddress.objects.create(
            address="10.9.0.1/24", tenant=self.b, assigned_object=self.port
        )
        ingestion = ForwardIngestion.objects.create(
            sync=self.sync,
            snapshot_selector="latestProcessed",
            snapshot_id="snapshot",
            branch=branch,
        )

        merge_branch(ingestion, user=self.user)

        ingestion.refresh_from_db()
        branch.refresh_from_db()
        self.assertEqual(branch.status, "merged")
        self.assertEqual(ingestion.failed_change_count, 0)
        self.assertFalse(self.gone(self.port))
        self.assertFalse(self.gone(theirs))
        issues = list(ingestion.issues.all())
        self.assertTrue(issues)
        self.assertFalse([i for i in issues if is_blocking_issue(i)])
        self.assertIn("Held by another owner", issues[-1].message)

    def test_the_rows_that_belong_only_to_a_deleted_row_go_with_it(self):
        ingestion, branch = self.merge_deletes(self.port)

        self.assertEqual(branch.status, "merged")
        self.assertEqual(
            [i.message for i in ingestion.issues.all()], [], "nothing is held"
        )
        for row in (self.port, self.assignment, self.entry):
            self.assertTrue(self.gone(row), row)

    def test_a_child_deleted_without_its_parent_is_still_held(self):
        ingestion, _branch = self.merge_deletes(self.assignment, self.entry)

        self.assertFalse(self.gone(self.assignment))
        self.assertFalse(self.gone(self.entry))
        self.assertEqual(ingestion.skipped_change_count, 2)
        self.assertEqual(ingestion.failed_change_count, 0)

    def test_a_row_held_on_its_own_goes_with_a_parent_that_may_be_deleted(self):
        # No tenant on the address: alone it is held while two tenants own
        # sources, but deleting its interface removes it, so "kept" would be false.
        address = IPAddress.objects.create(
            address="10.9.1.1/24", assigned_object=self.port
        )
        guard = tenant_scope.merge_delete_guard(self.sync.pk)

        alone = guard(IPAddress, address.pk, frozenset())
        with_port = guard(
            IPAddress, address.pk, frozenset({("dcim.interface", self.port.pk)})
        )

        self.assertIsNotNone(alone)
        self.assertIsNone(with_port)

    def test_a_row_under_a_held_parent_is_held_with_it(self):
        address = IPAddress.objects.create(
            address="10.9.2.1/24", tenant=self.a, assigned_object=self.port
        )
        spare = Interface.objects.create(device=self.device, name="e1", type="virtual")
        IPAddress.objects.create(
            address="10.9.3.1/24", tenant=self.b, assigned_object=spare
        )
        guard = tenant_scope.merge_delete_guard(self.sync.pk)
        deleting = frozenset(
            {("dcim.device", self.device.pk), ("dcim.interface", self.port.pk)}
        )

        self.assertIsNotNone(guard(Device, self.device.pk, deleting))
        self.assertIsNotNone(guard(Interface, self.port.pk, deleting))
        self.assertIsNotNone(guard(IPAddress, address.pk, deleting))


class CommandNamesPerTenantTest(_Base):
    def build(self, tenant_name):
        return SmokeCommand()._build_source(
            source_name="shared",
            url="https://fwd.app",
            username="u",
            password="p",
            network_id="n",
            tenant_name=tenant_name,
        )

    def build_sync(self, forward_source):
        return SmokeCommand()._build_sync(
            sync_name="smoke",
            source=forward_source,
            user=None,
            snapshot_id="latestProcessed",
            selected_models={"dcim.device"},
            auto_merge=False,
            max_changes_per_staging_item=1000,
            enable_bulk_orm=True,
        )

    def test_the_smoke_command_creates_and_keeps_one_source_per_tenant(self):
        self.second_tenant()
        first = self.build("alice")
        second = self.build("bob")

        self.assertNotEqual(first.pk, second.pk)
        self.assertEqual((first.tenant, second.tenant), (self.a, self.b))
        self.assertEqual(self.build("alice").pk, first.pk)
        sync_a = self.build_sync(first)
        sync_b = self.build_sync(second)
        self.assertNotEqual(sync_a.pk, sync_b.pk)
        self.assertEqual((sync_a.source, sync_b.source), (first, second))
        self.assertEqual(self.build_sync(first).pk, sync_a.pk)

    def test_the_ui_harness_seed_leaves_another_tenants_names_alone(self):
        self.second_tenant()
        theirs = source("harness", self.b)
        theirs_sync = sync_of(theirs, "harness-sync")

        command = SeedCommand()
        mine = command._ensure_source(source_name="harness", network_id="n")
        sync = command._ensure_sync(
            sync_name="harness-sync",
            source=mine,
            user=None,
            policy=command._ensure_drift_policy(),
        )

        self.assertNotEqual(mine.pk, theirs.pk)
        self.assertNotEqual(sync.pk, theirs_sync.pk)
        theirs.refresh_from_db()
        self.assertEqual(theirs.tenant, self.b)


class TenantCountTest(_Base):
    def request_as(self, user):
        request = RequestFactory().get("/")
        request.user = user
        return request

    def test_a_row_without_its_own_permissions_is_read_through_its_parent(self):
        change = ForwardChange.objects.create(title="c", source=self.sync_a.source)
        ForwardChangeDevice.objects.create(
            change=change, device=self.device("mine", self.a)
        )
        nobody = get_user_model().objects.create_user(username="nobody")

        token = current_request.set(self.request_as(nobody))
        try:
            count = tenant_scope.user_visible(ForwardChangeDevice.objects.all()).count()
        finally:
            current_request.reset(token)
        token = current_request.set(self.request_as(admin()))
        try:
            all_rows = tenant_scope.user_visible(
                ForwardChangeDevice.objects.all()
            ).count()
        finally:
            current_request.reset(token)

        self.assertEqual((count, all_rows), (0, 1))

    def test_the_preserved_tag_count_is_this_syncs_own(self):
        self.second_tenant()
        tag = Tag.objects.create(name="kept", slug="kept")
        for owner, forward_sync in ((self.a, self.sync_a), (self.b, self.sync_b)):
            device = self.device(f"d-{owner.slug}", owner)
            ForwardDeviceIdentity.objects.create(
                sync=forward_sync, device=device, source_device_key=device.name
            )
            ForwardPreservedDeviceTagAssignment.objects.create(device=device, tag=tag)

        payload = _ownership_records_bundle_payload(self.sync_a)

        self.assertEqual(payload["preserved_operator_tag_assignments"], 1)


class BundleRowCountsTest(_Base):
    """The support bundle's VRF, inventory and OSPF figures are the reader's own."""

    def setUp(self):
        super().setUp()
        self.second_tenant()
        self.mine = self.device("mine", self.a)
        self.theirs = self.device("theirs", self.b)
        self.vrfs = [
            VRF.objects.create(name=f"v-{owner.slug}", tenant=owner)
            for owner in (self.a, self.b)
        ]
        for device in (self.mine, self.theirs):
            InventoryItem.objects.create(device=device, name="psu")
        self.reader = get_user_model().objects.create_user(username="reader-a")
        for model, constraint in (
            (VRF, {"tenant": self.a.pk}),
            (InventoryItem, {"device__tenant": self.a.pk}),
        ):
            permission = ObjectPermission.objects.create(
                name=model.__name__, actions=["view"], constraints=constraint
            )
            permission.object_types.add(ObjectType.objects.get_for_model(model))
            permission.users.add(self.reader)

    def as_reader(self, call):
        request = RequestFactory().get("/")
        request.user = self.reader
        token = current_request.set(request)
        try:
            return call()
        finally:
            current_request.reset(token)

    def test_inventory_items_are_counted_for_the_readers_tenant_only(self):
        section = self.as_reader(lambda: _inventory_items(self.sync_a))

        self.assertEqual(section["total"], 1)

    def test_another_tenants_vrf_is_not_described(self):
        ingestion = ForwardIngestion.objects.create(sync=self.sync_a)
        for vrf in self.vrfs:
            ForwardIngestionIssue.objects.create(
                ingestion=ingestion,
                model="ipam.vrf",
                message="x",
                raw_data={"netbox_pk": vrf.pk},
            )

        section = self.as_reader(lambda: _issue_references(self.sync_a))

        self.assertEqual([row["pk"] for row in section["vrfs"]], [self.vrfs[0].pk])

    def test_ospf_instances_are_counted_for_the_readers_tenant_only(self):
        if not apps.is_installed("netbox_routing"):
            self.skipTest("netbox-routing is not installed")
        OSPFInstance = apps.get_model("netbox_routing", "OSPFInstance")
        for index, device in enumerate((self.mine, self.theirs), start=1):
            OSPFInstance.objects.create(
                name="one", device=device, process_id=index, router_id="10.0.0.1"
            )
        permission = ObjectPermission.objects.create(
            name="ospf", actions=["view"], constraints={"device__tenant": self.a.pk}
        )
        permission.object_types.add(ObjectType.objects.get_for_model(OSPFInstance))
        permission.users.add(self.reader)

        section = self.as_reader(lambda: _routing_name_collisions(self.sync_a))

        self.assertEqual(section["instances"], 1)


class VmwareOwnerTagTest(_Base):
    def owned_tag(self):
        slug = vmware_owner_tag_slug(self.sync_a.pk)
        return Tag.objects.create(name=slug, slug=slug)

    def test_a_row_another_sources_vmware_tag_marks_is_no_leftover(self):
        self.second_tenant()
        parameters = dict(self.sync_b.parameters or {})
        parameters["dcim.device"] = True
        ForwardSync.objects.filter(pk=self.sync_b.pk).update(parameters=parameters)
        device = self.device("vm-host", None, site=self.site_a)
        device.tags.add(self.owned_tag())

        leftovers = tenancy.leftover_rows(self.sync_b.source)

        self.assertNotIn(device.pk, leftovers.get("dcim.device", []))

    def test_the_owner_tag_is_read_once_in_a_run(self):
        device = self.device("mine", self.a)
        port = Interface.objects.create(device=device, name="e0", type="virtual")
        for address in ("10.1.0.1/24", "10.1.0.2/24"):
            IPAddress.objects.create(address=address, assigned_object=port)
        with patch.object(tenant_scope, "vmware_made_pks", return_value=set()) as read:
            with tenant_scope.active(self.sync_a):
                tenant_scope.delete_refusal(self.sync_a, port, require_proof=False)
                tenant_scope.delete_refusal(self.sync_a, port, require_proof=False)

        self.assertEqual(read.call_count, 1)
