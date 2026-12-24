# A merge whose deletes include an interface and the MAC it names as primary
# failed whole with "Cycle detected in dependency graph", and so did every merge
# after it. Branching orders a delete before the delete of every row its
# prechange data names ("child before parent"): the interface names the MAC
# (`primary_mac_address`, SET_NULL) and the MAC names the interface
# (`assigned_object`), so each waits for the other. Branching's own sorter breaks
# this loop (`_break_dependency_cycles`); the plugin's replacement sorter,
# `_order_collapsed_changes_fast`, did not.
#
# Seen live on a VMware virtual machine removal. The same graph arises for a
# device interface: NetBox 4.2's migration set `primary_mac_address` on every
# interface that had a MAC, and a person can set one at any time, so a sync that
# removes such an interface stages exactly this pair.
#
# These stage the deletes in a real branch and merge it the way a sync does.
import uuid
from types import SimpleNamespace

from dcim.models import Device
from dcim.models import DeviceRole
from dcim.models import DeviceType
from dcim.models import Interface
from dcim.models import MACAddress
from dcim.models import Manufacturer
from dcim.models import Site
from django.contrib.auth import get_user_model
from django.contrib.contenttypes.models import ContentType
from django.test import RequestFactory
from django.test import TestCase
from django.urls import reverse
from ipam.models import IPAddress
from netbox.context_managers import event_tracking
from netbox_branching.merge_strategies.squash import ActionType
from netbox_branching.utilities import activate_branch
from virtualization.models import Cluster
from virtualization.models import ClusterType
from virtualization.models import VirtualMachine
from virtualization.models import VMInterface

from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.tests.test_bulk_merge import CleanTransactionTestCase
from forward_netbox.tests.test_primary_ip_integration import provision_branch
from forward_netbox.utilities.bulk_merge import _break_set_null_delete_cycles
from forward_netbox.utilities.merge import merge_branch


def _with_primary_mac(interface, mac_address):
    mac = MACAddress.objects.create(
        mac_address=mac_address,
        assigned_object_type=ContentType.objects.get_for_model(type(interface)),
        assigned_object_id=interface.pk,
    )
    interface.primary_mac_address = mac
    interface.save()
    return mac


def _with_address(interface, address):
    return IPAddress.objects.create(
        address=address,
        assigned_object_type=ContentType.objects.get_for_model(type(interface)),
        assigned_object_id=interface.pk,
    )


class SetNullDeleteCycleMergeTest(CleanTransactionTestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_user(username="cycle-user")
        self.request = RequestFactory().get(reverse("home"))
        self.request.user = self.user
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="cycle-src",
            type="saas",
            url="https://fwd.app",
            parameters={"network_id": "net-1"},
        )
        self.sync = ForwardSync.objects.create(
            name="cycle-sync", source=source, parameters={}
        )

    def _stage_and_merge(self, delete):
        branch = provision_branch(user=self.user, name=f"Cycle {uuid.uuid4().hex[:8]}")
        with activate_branch(branch), event_tracking(self.request):
            self.request.id = uuid.uuid4()
            delete()
        ingestion = ForwardIngestion.objects.create(
            sync=self.sync,
            snapshot_selector="latestProcessed",
            snapshot_id="snapshot",
            branch=branch,
        )
        merge_branch(ingestion, user=self.user)
        ingestion.refresh_from_db()
        return ingestion

    def _device(self):
        manufacturer = Manufacturer.objects.create(name="Acme", slug="acme")
        device_type = DeviceType.objects.create(
            manufacturer=manufacturer, model="Model X", slug="model-x"
        )
        role = DeviceRole.objects.create(name="Router", slug="router")
        site = Site.objects.create(name="Site 1", slug="site-1")
        return Device.objects.create(
            name="r1", device_type=device_type, role=role, site=site
        )

    def test_a_device_interface_and_its_primary_mac_are_merged_away(self):
        device = self._device()
        doomed = Interface.objects.create(
            device=device, name="Gi0/1", type="1000base-t"
        )
        doomed_mac = _with_primary_mac(doomed, "02:00:00:00:00:01")
        doomed_ip = _with_address(doomed, "192.0.2.1/24")
        kept = Interface.objects.create(device=device, name="Gi0/2", type="1000base-t")
        kept_mac = _with_primary_mac(kept, "02:00:00:00:00:02")

        # As the sync's `delete_dcim_interface` does it: `obj.delete()`, which
        # cascades the interface's MACs and addresses.
        ingestion = self._stage_and_merge(
            lambda: Interface.objects.get(pk=doomed.pk).delete()
        )

        self.assertEqual(int(ingestion.failed_change_count or 0), 0)
        self.assertIsNotNone(ingestion.merge_applied_at)
        self.assertFalse(Interface.objects.filter(pk=doomed.pk).exists())
        self.assertFalse(MACAddress.objects.filter(pk=doomed_mac.pk).exists())
        self.assertFalse(IPAddress.objects.filter(pk=doomed_ip.pk).exists())
        kept.refresh_from_db()
        self.assertEqual(kept.primary_mac_address_id, kept_mac.pk)

    def test_a_vm_with_a_primary_mac_and_primary_ip_is_merged_away(self):
        # The three-row variant: the VM names its interface's address as
        # primary_ip4 (SET_NULL), the address names the interface, and the
        # interface names the VM.
        cluster_type = ClusterType.objects.create(name="vSphere", slug="vsphere")
        cluster = Cluster.objects.create(name="vc01", type=cluster_type)
        vm = VirtualMachine.objects.create(name="app-01", cluster=cluster)
        interface = VMInterface.objects.create(virtual_machine=vm, name="nic-1")
        mac = _with_primary_mac(interface, "00:50:56:aa:bb:01")
        ip = _with_address(interface, "10.0.0.5/32")
        vm.primary_ip4 = ip
        vm.save()
        kept = VirtualMachine.objects.create(name="app-02", cluster=cluster)
        kept_interface = VMInterface.objects.create(virtual_machine=kept, name="nic-2")
        kept_mac = _with_primary_mac(kept_interface, "00:50:56:aa:bb:02")

        ingestion = self._stage_and_merge(
            lambda: VirtualMachine.objects.get(pk=vm.pk).delete()
        )

        self.assertEqual(int(ingestion.failed_change_count or 0), 0)
        self.assertIsNotNone(ingestion.merge_applied_at)
        self.assertFalse(VirtualMachine.objects.filter(pk=vm.pk).exists())
        self.assertFalse(VMInterface.objects.filter(pk=interface.pk).exists())
        self.assertFalse(MACAddress.objects.filter(pk=mac.pk).exists())
        self.assertFalse(IPAddress.objects.filter(pk=ip.pk).exists())
        kept_interface.refresh_from_db()
        self.assertEqual(kept_interface.primary_mac_address_id, kept_mac.pk)

    def test_a_vm_with_only_a_primary_ip_is_merged_away(self):
        # The three-row loop on its own, without a MAC: VM -> address
        # (primary_ip4) -> interface (assigned_object) -> VM.
        cluster_type = ClusterType.objects.create(name="vSphere", slug="vsphere")
        cluster = Cluster.objects.create(name="vc01", type=cluster_type)
        vm = VirtualMachine.objects.create(name="app-03", cluster=cluster)
        interface = VMInterface.objects.create(virtual_machine=vm, name="nic-3")
        ip = _with_address(interface, "10.0.0.7/32")
        vm.primary_ip4 = ip
        vm.save()

        ingestion = self._stage_and_merge(
            lambda: VirtualMachine.objects.get(pk=vm.pk).delete()
        )

        self.assertEqual(int(ingestion.failed_change_count or 0), 0)
        self.assertIsNotNone(ingestion.merge_applied_at)
        self.assertFalse(VirtualMachine.objects.filter(pk=vm.pk).exists())
        self.assertFalse(VMInterface.objects.filter(pk=interface.pk).exists())
        self.assertFalse(IPAddress.objects.filter(pk=ip.pk).exists())


def _delete(model_class, pk, prechange, *depends_on):
    return SimpleNamespace(
        final_action=ActionType.DELETE,
        model_class=model_class,
        key=(model_class._meta.label_lower, pk),
        prechange_data=prechange,
        depends_on=set(depends_on),
        depended_by=set(),
    )


class BreakSetNullDeleteCyclesTest(TestCase):
    def _graph(self, *changes):
        graph = {change.key: change for change in changes}
        for change in changes:
            for dependency in change.depends_on:
                graph[dependency].depended_by.add(change.key)
        return graph

    def test_a_set_null_edge_that_closes_no_cycle_is_kept(self):
        # The MAC is not assigned to the interface, so nothing orders the
        # interface after the MAC; the framework's edge stays as it was.
        interface_key = ("dcim.interface", 1)
        graph = self._graph(
            _delete(Interface, 1, {"primary_mac_address": 7}),
            _delete(MACAddress, 7, {}, interface_key),
        )
        self.assertEqual(_break_set_null_delete_cycles(graph, _Logger()), 0)
        self.assertIn(interface_key, graph[("dcim.macaddress", 7)].depends_on)

    def test_only_the_set_null_edge_of_a_cycle_is_dropped(self):
        interface_type = ContentType.objects.get_for_model(Interface)
        interface_key = ("dcim.interface", 1)
        mac_key = ("dcim.macaddress", 7)
        graph = self._graph(
            # The MAC names the interface (assigned_object): interface after MAC.
            _delete(Interface, 1, {"primary_mac_address": 7}, mac_key),
            # The interface names the MAC (SET_NULL): MAC after interface.
            _delete(
                MACAddress,
                7,
                {"assigned_object_type": interface_type.pk, "assigned_object_id": 1},
                interface_key,
            ),
        )
        self.assertEqual(_break_set_null_delete_cycles(graph, _Logger()), 1)
        self.assertNotIn(interface_key, graph[mac_key].depends_on)
        self.assertNotIn(mac_key, graph[interface_key].depended_by)
        self.assertIn(mac_key, graph[interface_key].depends_on)

    def test_a_cycle_of_only_non_nullable_edges_still_raises(self):
        # Interface.device is a non-null CASCADE field. A cycle through it has
        # no edge the breaker may drop, so the sort must still refuse it.
        import logging
        from unittest.mock import patch

        from netbox_branching.merge_strategies.squash import SquashMergeStrategy

        from forward_netbox.utilities import bulk_merge

        interface_key = ("dcim.interface", 1)
        device_key = ("dcim.device", 5)
        interface = _delete(Interface, 1, {"device": 5}, device_key)
        device = _delete(Device, 5, {}, interface_key)
        for change in (interface, device):
            change.last_change = SimpleNamespace(time=0)
            change.postchange_data = None
        graph = self._graph(interface, device)
        self.assertEqual(_break_set_null_delete_cycles(graph, _Logger()), 0)
        with (
            patch.object(SquashMergeStrategy, "_build_fk_dependency_graph"),
            patch.object(SquashMergeStrategy, "_log_cycle_details", create=True),
            patch.object(bulk_merge.squash_dependency_graph_built, "send"),
        ):
            with self.assertRaisesRegex(RuntimeError, "Cycle detected"):
                bulk_merge._order_collapsed_changes_fast(
                    graph, logging.getLogger("forward_netbox.tests.cycle"), "merge"
                )


class _Logger:
    def debug(self, *args, **kwargs):
        pass
