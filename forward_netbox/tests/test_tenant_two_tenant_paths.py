# Two tenants, the paths that had no proof: the site-relabel routing release, the CVE
# delete, the BGP neighbour tag job and the cascade re-read after a protected delete.
import unittest
import uuid
from unittest.mock import Mock
from unittest.mock import patch

from core.models import Job
from dcim.models import Device
from dcim.models import Interface
from dcim.models import VirtualChassis
from django.apps import apps
from django.contrib.contenttypes.models import ContentType
from django.core.exceptions import ValidationError
from django.core.management.base import CommandError
from django.test import TestCase
from ipam.models import IPAddress

from forward_netbox.jobs import _tag_bgp_neighbour_ips_work
from forward_netbox.management.commands.forward_watch_sync import (
    Command as WatchCommand,
)
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests import test_scope_reconciliation_site_aware as aware
from forward_netbox.tests import test_site_relabel_pairs_merge as relabel
from forward_netbox.tests.test_tenant_on_source import admin
from forward_netbox.tests.test_tenant_on_source import source
from forward_netbox.tests.test_tenant_on_source import tenant
from forward_netbox.tests.test_tenant_scope import _Base
from forward_netbox.utilities import tenant_scope
from forward_netbox.utilities.device_cascade_delete import DeviceCascadeRefused
from forward_netbox.utilities.device_cascade_delete import release_routing_rows
from forward_netbox.utilities.scope_reconciliation import merge_site_relabel_duplicates
from forward_netbox.utilities.sync_dlm import delete_netbox_dlm_cve

ROUTING = apps.is_installed("netbox_routing")


@unittest.skipUnless(ROUTING, "netbox-routing is not installed")
class RelabelRoutingReleaseTest(TestCase):
    setUp = relabel.SiteRelabelPairsTest.setUp
    _device = relabel.SiteRelabelPairsTest._device
    _report = relabel.SiteRelabelPairsTest._report
    _pair = relabel.SiteRelabelPairsTest._pair
    _bgp_peer_addressed_on = relabel.SiteRelabelPairsTest._bgp_peer_addressed_on

    def test_another_tenants_routing_row_is_not_released_to_merge_a_pair(self):
        older, newer, sites = self._pair(identity="older")
        peer = self._bgp_peer_addressed_on(newer)
        theirs = Device.objects.create(
            name="bobs-router",
            site=self.old_site,
            role=self.role,
            device_type=self.device_type,
            tenant=tenant("bob"),
        )
        router = peer.scope.router
        router.assigned_object_id = theirs.pk
        router.save()
        self._report(sites)

        result = merge_site_relabel_duplicates(self.sync)

        self.assertEqual(result["merged_count"], 0, result)
        self.assertTrue(Device.objects.filter(pk=newer.pk).exists())
        self.assertTrue(type(peer).objects.filter(pk=peer.pk).exists())


class CveDeleteTest(_Base):
    # netbox-dlm does not load on NetBox 4.8, so the CVE is a stand-in: this pins
    # the guard in the adapter, not the plugin's models.
    def test_a_refused_cve_delete_leaves_its_links(self):
        cve = Mock()
        cve.vulnerabilities.exists.return_value = False
        runner = Mock(sync=self.sync_a)
        runner._get_unique_or_raise.return_value = cve
        with patch(
            "forward_netbox.utilities.sync_dlm._dlm_model", return_value=Mock()
        ), patch.object(tenant_scope, "delete_refusal", return_value="held"):
            delete_netbox_dlm_cve(runner, {"cve_id": "CVE-2026-1"})

        cve.affected_software.clear.assert_not_called()


@unittest.skipUnless(ROUTING, "netbox-routing is not installed")
class BgpNeighbourTagJobTest(_Base):
    def test_the_job_tags_only_its_own_tenants_addresses(self):
        from forward_netbox.utilities.sync_primitives import optional_model

        self.second_tenant()
        label = "netbox_routing.bgppeer"
        tagged = []

        def unassigned():
            return IPAddress.objects.filter(
                pk__in=[mine.pk, theirs.pk], assigned_object_id__isnull=True
            )

        mine = IPAddress.objects.create(address="10.0.0.2/32", tenant=self.a)
        theirs = IPAddress.objects.create(address="10.0.0.3/32", tenant=self.b)
        optional_model("netbox_routing", "BGPPeer", label)
        job = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=self.sync_a.pk,
            name="a - tag bgp",
            user=admin(),
            job_id=uuid.uuid4(),
        )
        with patch(
            "forward_netbox.utilities.bgp_neighbour_ips.bgp_neighbour_ip_addresses",
            side_effect=unassigned,
        ):
            _tag_bgp_neighbour_ips_work(job)

        tagged = set(
            IPAddress.objects.filter(tags__slug="forward-bgp-neighbour").values_list(
                "pk", flat=True
            )
        )
        self.assertEqual(tagged, {mine.pk})


class ProtectedCascadeTest(_Base):
    def held(self, *, theirs):
        self.second_tenant()
        device = self.device("mine", self.a)
        port = Interface.objects.create(device=device, name="e0", type="virtual")
        IPAddress.objects.create(
            address="10.3.0.1/24",
            tenant=self.b if theirs else self.a,
            assigned_object=port,
        )
        # A virtual chassis protects its master, so Django refuses to collect.
        VirtualChassis.objects.create(name="vc", master=device)
        return tenant_scope.delete_refusal(self.sync_a, device, require_proof=False)

    def test_a_protected_delete_is_still_read_for_another_tenants_rows(self):
        self.assertEqual(self.held(theirs=True), tenant_scope.HELD_TEXT)

    def test_the_same_delete_with_its_own_rows_is_not_held(self):
        self.assertEqual(self.held(theirs=False), "")


@unittest.skipUnless(ROUTING, "netbox-routing is not installed")
class BulkDeleteRoutingReleaseTest(TestCase):
    setUp = relabel.SiteRelabelPairsTest.setUp
    _device = relabel.SiteRelabelPairsTest._device
    _bgp_peer_addressed_on = relabel.SiteRelabelPairsTest._bgp_peer_addressed_on

    def test_a_routing_row_reaching_two_tenants_is_not_released(self):
        mine = self._device("mine", self.old_site)
        mine.tenant = tenant("alice")
        mine.save()
        theirs = self._device("theirs", self.new_site)
        theirs.tenant = tenant("bob")
        theirs.save()
        peer = self._bgp_peer_addressed_on(mine)
        router = peer.scope.router
        router.assigned_object_id = theirs.pk
        router.save()

        with self.assertRaises(DeviceCascadeRefused):
            release_routing_rows([mine, theirs])

        self.assertTrue(type(peer).objects.filter(pk=peer.pk).exists())


class ScopeReportTenantTest(TestCase):
    setUp = aware.ScopeReconciliationSiteAwareTest.setUp
    _device = aware.ScopeReconciliationSiteAwareTest._device
    _scope_row = aware.ScopeReconciliationSiteAwareTest._scope_row
    _report = aware.ScopeReconciliationSiteAwareTest._report

    def test_the_report_reads_only_the_sources_tenant(self):
        self._device("mine", self.old_site)
        theirs = self._device("theirs", self.new_site)
        theirs.tenant = tenant("bob")
        theirs.save()

        report = self._report([self._scope_row("theirs", "x")])

        self.assertEqual(report["netbox_device_count"], 1)


class NamesPerTenantTest(_Base):
    def setUp(self):
        super().setUp()
        self.second_tenant()

    def test_two_tenants_may_use_one_name_and_one_tenant_may_not(self):
        other = source("a", self.b)

        sync = ForwardSync.objects.create(name=self.sync_a.name, source=other)

        self.assertEqual(sync.tenant_id, self.b.pk)
        again = ForwardSource(
            name="a", tenant=self.a, type="saas", url="https://fwd.app"
        )
        with self.assertRaisesMessage(
            ValidationError, "A Forward source with this name already exists."
        ):
            again.validate_constraints()
        duplicate = ForwardSync(name=self.sync_a.name, source=self.sync_a.source)
        with self.assertRaisesMessage(
            ValidationError, "A Forward sync with this name already exists."
        ):
            duplicate.clean()

    def test_a_command_refuses_a_name_two_tenants_use(self):
        ForwardSync.objects.create(name=self.sync_a.name, source=source("a", self.b))
        options = {"sync_id": 0, "sync_name": self.sync_a.name}

        with self.assertRaisesMessage(CommandError, "--tenant"):
            WatchCommand()._resolve_sync(options)

        found = WatchCommand()._resolve_sync({**options, "tenant": self.a.name})
        self.assertEqual(found.pk, self.sync_a.pk)
