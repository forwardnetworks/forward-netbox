# The opt-in VMware sync run through its real fetch step and its real apply handlers.
#
# Only the Forward API is faked. It answers the shipped VMware queries with rows
# shaped exactly as their selects return them:
#   forward_vmware_clusters.nqe         name, vendor, os, collected
#   forward_vmware_hosts.nqe            name, vendor, os, hostNames, site, site_slug,
#                                       collected
#   forward_vmware_virtual_machines.nqe device, name, macAddress, addresses,
#                                       collected
# Map resolution, the fetch, the plan, the NetBox comparison and the runner's
# apply/delete handlers are the plugin's own. The rows are applied through the
# runner handlers the branch executor calls, in the executor's model order; the
# branch itself is not provisioned here.
from unittest.mock import Mock
from unittest.mock import patch

from dcim.models import Device
from dcim.models import Interface
from django.test import TestCase
from ipam.models import IPAddress
from virtualization.models import Cluster
from virtualization.models import ClusterType
from virtualization.models import VirtualMachine
from virtualization.models import VMInterface

from forward_netbox.choices import FORWARD_SUPPORTED_MODELS
from forward_netbox.choices import FORWARD_VMWARE_MODELS
from forward_netbox.models import ForwardNQEMap
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.utilities.branch_budget import APPLY_DEPENDENCY_MODEL_ORDER
from forward_netbox.utilities.branch_budget import DELETE_DEPENDENCY_MODEL_ORDER
from forward_netbox.utilities.bundle_ui_figures import vmware_figures
from forward_netbox.utilities.forward_api import LATEST_PROCESSED_SNAPSHOT
from forward_netbox.utilities.query_fetch import ForwardQueryFetcher
from forward_netbox.utilities.sync import ForwardSyncRunner
from forward_netbox.utilities.sync_vmware_apply import holds_person_objects

SNAPSHOT = "snapshot-1"
OWNED = "forward-vmware"
VMWARE_MAP_NAMES = (
    "Forward VMware Clusters",
    "Forward VMware Virtual Machines",
    "Forward VMware VM Interfaces",
)


def cluster_row(name, collected=True):
    return {"name": name, "vendor": "VMWARE", "os": "OTHER", "collected": collected}


def host_row(name, host_names, site="dc1", collected=True):
    return {
        "name": name,
        "vendor": "VMWARE",
        "os": "ESXI",
        "hostNames": host_names,
        "site": site,
        "site_slug": site,
        "collected": collected,
    }


def vm_row(device, name, mac, addresses=(), collected=True):
    return {
        "device": device,
        "name": name,
        "macAddress": mac,
        "addresses": list(addresses),
        "collected": collected,
    }


# A row that keeps a result from being empty: an empty result is refused as a
# removal signal (the plugin's other removal producers refuse it too).
KEEPER_VM = vm_row("esx07.lab.local_vSwitch0", "keeper", "00:50:56:ff:ff:01")
KEEPER_HOST = host_row("esx08.lab.local_vSwitch0", ["esx08.lab.local"])


class FakeForward:
    """Forward as the fetch sees it: one answer per shipped VMware query."""

    def __init__(self):
        self.clusters = []
        self.hosts = []
        self.vms = []
        self.fail = False
        self.fail_hosts = False
        self.queries = []

    def run_nqe_query(self, *, query=None, query_id=None, **kwargs):
        from forward_netbox.exceptions import ForwardQueryError

        text = query or ""
        if "hostNames" in text:
            kind = "hosts"
        elif "device.hosts" in text:
            kind = "vms"
        elif '"OTHER"' in text:
            kind = "clusters"
        else:
            raise AssertionError(f"unexpected query: {text[:200]!r}")
        self.queries.append(kind)
        if (self.fail and kind != "hosts") or (self.fail_hosts and kind == "hosts"):
            raise ForwardQueryError("Forward could not run the query.")
        return [dict(row) for row in getattr(self, kind)]

    def get_snapshots(self, network_id, **kwargs):
        return [
            {
                "id": SNAPSHOT,
                "state": "PROCESSED",
                "created_at": "2026-01-01T00:00:00Z",
                "processed_at": "2026-01-01T00:00:00Z",
                "label": "",
            }
        ]

    def get_latest_processed_snapshot(self, network_id):
        return {
            "id": SNAPSHOT,
            "state": "PROCESSED",
            "createdAt": "2026-01-01T00:00:00Z",
            "processedAt": "2026-01-01T00:00:00Z",
        }

    def get_latest_processed_snapshot_id(self, network_id):
        return SNAPSHOT

    def get_snapshot_metrics(self, snapshot_id):
        return {}


FORWARDED_CALLS = {
    "forward_netbox.utilities.query_fetch_execution": (
        "get_snapshots",
        "get_latest_processed_snapshot",
        "get_snapshot_metrics",
        "run_nqe_query",
    ),
    "forward_netbox.utilities.sync_facade": ("get_latest_processed_snapshot_id",),
    "forward_netbox.utilities.forward_api": ("get_snapshots",),
}


class VmwareSyncRunTestCase(TestCase):
    def setUp(self):
        for module, names in FORWARDED_CALLS.items():
            for name in names:
                patcher = patch(
                    f"{module}.{name}",
                    side_effect=lambda client, *args, __name=name, **kwargs: getattr(
                        client, __name
                    )(*args, **kwargs),
                )
                patcher.start()
                self.addCleanup(patcher.stop)
        self.forward = FakeForward()
        self.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="vmware-source",
            type="saas",
            url="https://fwd.app",
            parameters={"network_id": "network", "sync_vmware": True},
        )
        parameters = {
            model: model in FORWARD_VMWARE_MODELS for model in FORWARD_SUPPORTED_MODELS
        }
        parameters["snapshot_id"] = LATEST_PROCESSED_SNAPSHOT
        self.sync = ForwardSync.objects.create(
            name="vmware-sync", source=self.source, parameters=parameters
        )
        ForwardNQEMap.objects.exclude(name__in=VMWARE_MAP_NAMES).update(enabled=False)
        ForwardNQEMap.objects.filter(name__in=VMWARE_MAP_NAMES).update(enabled=True)

    # Runs

    def fetch(self):
        fetcher = ForwardQueryFetcher(self.sync, self.forward, Mock())
        context = fetcher.resolve_context()
        workloads = fetcher.fetch_workloads(context, include_diagnostics=False)
        return fetcher, context, workloads

    def apply(self, workloads):
        """Apply the workloads through the runner handlers, in executor order."""
        runner = ForwardSyncRunner(
            sync=self.sync, ingestion=None, client=None, logger_=Mock()
        )
        by_model = {workload.model_string: workload for workload in workloads}
        results = []
        for model in APPLY_DEPENDENCY_MODEL_ORDER:
            if model in by_model:
                handler = getattr(runner, "_apply_" + model.replace(".", "_"))
                results += [handler(row) for row in by_model[model].upsert_rows]
        for model in DELETE_DEPENDENCY_MODEL_ORDER:
            if model in by_model:
                handler = getattr(runner, "_delete_" + model.replace(".", "_"))
                results += [handler(row) for row in by_model[model].delete_rows]
        return results

    def sync_once(self):
        fetcher, context, workloads = self.fetch()
        self.apply(workloads)
        return fetcher, context, workloads

    def one_vcenter(self, vms):
        self.forward.clusters = [cluster_row("vc01")]
        self.forward.hosts = [
            host_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"]),
        ]
        self.forward.vms = vms

    def person_cluster(self, name="people"):
        cluster_type, _ = ClusterType.objects.get_or_create(
            slug="manual", defaults={"name": "Manual"}
        )
        return Cluster.objects.create(name=name, type=cluster_type)

    # The switch

    def test_switch_off_reads_no_vmware_query_and_writes_nothing(self):
        self.source.parameters = {"network_id": "network", "sync_vmware": False}
        self.source.save()
        self.sync.refresh_from_db()
        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        for model in FORWARD_VMWARE_MODELS:
            self.assertNotIn(model, self.sync.get_model_strings())
        _, context, workloads = self.fetch()
        self.assertEqual(self.forward.queries, [])
        self.assertEqual(workloads, [])
        self.assertNotIn("vmware", context.snapshot_info)

    def test_turning_the_switch_off_removes_nothing_the_sync_made(self):
        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        self.sync_once()
        self.source.parameters = {"network_id": "network", "sync_vmware": False}
        self.source.save()
        self.sync.refresh_from_db()
        self.forward.vms = []
        self.forward.clusters = []
        _, _, workloads = self.fetch()
        self.assertEqual(workloads, [])
        self.assertTrue(VirtualMachine.objects.filter(name="app-01").exists())
        self.assertTrue(Cluster.objects.filter(name="vc01").exists())

    # Creates

    def test_one_vcenter_creates_cluster_vm_and_mac_named_interface(self):
        self.one_vcenter(
            [
                vm_row(
                    "esx07.lab.local_vSwitch0",
                    "app-01",
                    "00:50:56:AA:BB:01",
                    ["10.0.0.5"],
                ),
                vm_row("esx07.lab.local_dvs-a", "app-01", "00:50:56:aa:bb:02"),
            ]
        )
        _, context, _ = self.sync_once()

        cluster = Cluster.objects.get(name="vc01")
        self.assertEqual(cluster.type.slug, "vmware-vcenter")
        vm = VirtualMachine.objects.get(name="app-01")
        self.assertEqual(vm.cluster, cluster)
        self.assertIsNone(vm.platform)
        self.assertIsNone(vm.vcpus)
        self.assertIsNone(vm.memory)
        interfaces = {i.name: i for i in VMInterface.objects.filter(virtual_machine=vm)}
        self.assertEqual(sorted(interfaces), ["nic-005056aabb01", "nic-005056aabb02"])
        nic = interfaces["nic-005056aabb01"]
        self.assertEqual(
            str(nic.primary_mac_address.mac_address).lower(), "00:50:56:aa:bb:01"
        )
        address = IPAddress.objects.get(address="10.0.0.5/32")
        self.assertEqual(address.assigned_object, nic)
        for obj in (cluster, vm, nic, address):
            self.assertTrue(obj.tags.filter(slug=OWNED).exists())

        figures = vmware_figures(context.snapshot_info["vmware"])
        self.assertEqual(figures["Virtual machines in Forward"], 1)
        self.assertEqual(figures["Virtual machines to create or move"], 1)
        self.assertEqual(figures["VM interfaces to create or update"], 2)

    def test_an_unchanged_estate_stages_nothing_on_the_next_run(self):
        self.one_vcenter(
            [
                vm_row(
                    "esx07.lab.local_vSwitch0",
                    "app-01",
                    "00:50:56:aa:bb:01",
                    ["10.0.0.5"],
                )
            ]
        )
        self.sync_once()
        _, _, workloads = self.fetch()
        self.assertEqual(workloads, [])

    def test_two_vcenters_create_no_vm_and_remove_none(self):
        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        self.sync_once()
        self.forward.clusters = [cluster_row("vc01"), cluster_row("vc02")]
        self.forward.vms = [
            vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01"),
            vm_row("esx08.lab.local_vSwitch0", "db-01", "00:50:56:aa:bb:04"),
        ]
        _, context, workloads = self.sync_once()
        self.assertFalse(VirtualMachine.objects.filter(name="db-01").exists())
        # app-01 is still in Forward, so it is not a removal even unplaced.
        self.assertTrue(VirtualMachine.objects.filter(name="app-01").exists())
        self.assertTrue(VMInterface.objects.filter(name="nic-005056aabb01").exists())
        summary = context.snapshot_info["vmware"]
        self.assertEqual(summary["vms_without_cluster"], 2)
        self.assertEqual(summary["vms_to_remove"], 0)
        self.assertEqual(summary["interfaces_to_remove"], 0)

    def test_an_unnamed_row_is_counted_and_creates_nothing(self):
        self.one_vcenter(
            [
                vm_row("vc01", None, "00:50:56:aa:bb:05", ["10.0.0.9"]),
                vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01"),
            ]
        )
        _, context, _ = self.sync_once()
        self.assertEqual(
            list(VirtualMachine.objects.values_list("name", flat=True)), ["app-01"]
        )
        self.assertFalse(IPAddress.objects.filter(address="10.0.0.9/32").exists())
        self.assertEqual(context.snapshot_info["vmware"]["unnamed_vm_rows"], 1)

    # What a person made

    def test_a_person_made_vm_and_cluster_are_never_written_or_removed(self):
        cluster = self.person_cluster("vc01")
        vm = VirtualMachine.objects.create(name="app-01", cluster=cluster)
        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        _, context, _ = self.sync_once()
        vm.refresh_from_db()
        self.assertFalse(vm.tags.exists())
        self.assertFalse(cluster.tags.exists())
        self.assertFalse(VMInterface.objects.filter(virtual_machine=vm).exists())
        summary = context.snapshot_info["vmware"]
        self.assertEqual(summary["clusters_held"], 1)
        self.assertEqual(summary["vms_held"], 1)

        self.forward.vms = []
        self.forward.clusters = [cluster_row("vc02")]
        self.sync_once()
        self.assertTrue(VirtualMachine.objects.filter(pk=vm.pk).exists())
        self.assertTrue(Cluster.objects.filter(pk=cluster.pk).exists())

    def test_an_address_another_object_holds_is_not_moved(self):
        cluster = self.person_cluster()
        other_vm = VirtualMachine.objects.create(name="other", cluster=cluster)
        other_nic = VMInterface.objects.create(virtual_machine=other_vm, name="eth0")
        held = IPAddress.objects.create(
            address="10.0.0.5/32", assigned_object=other_nic
        )
        self.one_vcenter(
            [
                vm_row(
                    "esx07.lab.local_vSwitch0",
                    "app-01",
                    "00:50:56:aa:bb:01",
                    ["10.0.0.5"],
                )
            ]
        )
        _, context, _ = self.sync_once()
        held.refresh_from_db()
        self.assertEqual(held.assigned_object, other_nic)
        self.assertEqual(
            IPAddress.objects.filter(address__net_host="10.0.0.5").count(), 1
        )
        self.assertEqual(context.snapshot_info["vmware"]["addresses_held"], 1)

    def test_a_person_made_address_on_a_removed_interface_survives(self):
        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        self.sync_once()
        nic = VMInterface.objects.get(name="nic-005056aabb01")
        kept = IPAddress.objects.create(address="10.9.9.9/32", assigned_object=nic)
        self.forward.vms = [KEEPER_VM]
        self.sync_once()
        self.assertFalse(VirtualMachine.objects.filter(name="app-01").exists())
        kept.refresh_from_db()
        self.assertIsNone(kept.assigned_object_id)

    # Removals

    def test_owned_objects_forward_stops_reporting_are_removed(self):
        self.one_vcenter(
            [
                vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01"),
                vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:02"),
                vm_row("esx07.lab.local_vSwitch0", "db-01", "00:50:56:aa:bb:04"),
            ]
        )
        self.sync_once()
        self.forward.vms = [
            vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01"),
        ]
        self.sync_once()
        self.assertFalse(VirtualMachine.objects.filter(name="db-01").exists())
        self.assertEqual(
            list(VMInterface.objects.values_list("name", flat=True)),
            ["nic-005056aabb01"],
        )

        # vc01 is no longer in the run: absence of its vCenter row is not
        # evidence its objects are gone, so app-01 and vc01 are held.
        self.forward.clusters = [cluster_row("vc02")]
        self.forward.vms = [KEEPER_VM]
        _, context, _ = self.sync_once()
        self.assertEqual(
            sorted(VirtualMachine.objects.values_list("name", flat=True)),
            ["app-01", "keeper"],
        )
        self.assertTrue(Cluster.objects.filter(name="vc01").exists())
        summary = context.snapshot_info["vmware"]
        # app-01 and vc01; the host is still reported, so it is not a removal
        # (its move to vc02 is held and counted apart).
        self.assertEqual(summary["removals_held_no_vcenter"], 2)
        self.assertEqual(
            (summary["vms_to_remove"], summary["clusters_to_remove"]), (0, 0)
        )

    def test_a_failed_query_writes_and_removes_nothing(self):
        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        self.sync_once()
        self.forward.fail = True
        self.forward.vms = []
        fetcher, context, workloads = self.fetch()
        self.assertEqual(workloads, [])
        self.assertTrue(VirtualMachine.objects.filter(name="app-01").exists())
        failed = {r.model_string for r in fetcher.model_results if r.failure_count}
        self.assertEqual(failed, set(FORWARD_VMWARE_MODELS))
        self.assertTrue(context.snapshot_info["vmware"]["result"].startswith("failed"))

    def test_a_cluster_still_holding_a_person_made_vm_is_kept(self):
        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        self.sync_once()
        cluster = Cluster.objects.get(name="vc01")
        VirtualMachine.objects.create(name="by-hand", cluster=cluster)
        self.forward.clusters = [cluster_row("vc02")]
        self.forward.vms = [KEEPER_VM]
        self.sync_once()
        self.assertTrue(Cluster.objects.filter(pk=cluster.pk).exists())
        self.assertTrue(VirtualMachine.objects.filter(name="by-hand").exists())
        # vc01 has no vCenter row in this run, so its own VM is held too.
        self.assertTrue(VirtualMachine.objects.filter(name="app-01").exists())

    def test_a_vm_holding_a_person_made_interface_is_kept(self):
        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        self.sync_once()
        vm = VirtualMachine.objects.get(name="app-01")
        by_hand = VMInterface.objects.create(virtual_machine=vm, name="eth-mgmt")
        self.forward.vms = [KEEPER_VM]
        self.sync_once()
        self.assertTrue(VirtualMachine.objects.filter(pk=vm.pk).exists())
        self.assertTrue(VMInterface.objects.filter(pk=by_hand.pk).exists())

    def test_a_vm_stays_in_its_vcenter_when_that_vcenter_leaves_the_run(self):
        # vc01's row is gone and vc02 is the one vCenter left: Forward does not
        # say app-01 moved, only that vc01 was not reported. It stays in vc01
        # and is counted held (was: it followed the single vCenter to vc02).
        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        self.sync_once()
        self.forward.clusters = [cluster_row("vc02")]
        _, context, _ = self.sync_once()
        vm = VirtualMachine.objects.get(name="app-01")
        self.assertEqual(vm.cluster.name, "vc01")
        # app-01 and its host esx07.
        self.assertEqual(context.snapshot_info["vmware"]["moves_held_no_vcenter"], 2)
        # The old cluster has no vCenter row: held, never removed by a run.
        self.assertTrue(Cluster.objects.filter(name="vc01").exists())
        self.assertEqual(context.snapshot_info["vmware"]["clusters_to_remove"], 0)

    # ESXi hosts as NetBox devices (owner: "whatever is native to the NetBox
    # model")

    def host(self, name="esx07.lab.local"):
        return Device.objects.get(name=name)

    def test_one_vcenter_makes_one_host_device_in_its_cluster_and_site(self):
        self.forward.clusters = [cluster_row("vc01")]
        self.forward.hosts = [
            host_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"]),
            host_row("esx07.lab.local_dvs-a", ["esx07.lab.local"]),
        ]
        self.forward.vms = [
            vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")
        ]
        _, context, _ = self.sync_once()
        host = self.host()
        self.assertEqual(Device.objects.filter(name__startswith="esx07").count(), 1)
        self.assertEqual(host.site.slug, "dc1")
        self.assertEqual(host.cluster.name, "vc01")
        self.assertEqual(host.role.slug, "hypervisor")
        self.assertEqual(host.device_type.manufacturer.slug, "vmware")
        self.assertTrue(host.tags.filter(slug=OWNED).exists())
        self.assertEqual(VirtualMachine.objects.get(name="app-01").device, host)
        figures = vmware_figures(context.snapshot_info["vmware"])
        self.assertEqual(figures["ESXi hosts to create or update"], 1)

    def test_the_device_syncs_per_switch_device_is_left_alone(self):
        self.one_vcenter([])
        self.sync_once()
        switch_row = self.make_person_device("esx07.lab.local_vSwitch0")
        before = (switch_row.site_id, switch_row.cluster_id, set(switch_row.tags.all()))
        self.sync_once()
        switch_row.refresh_from_db()
        self.assertEqual(
            (switch_row.site_id, switch_row.cluster_id, set(switch_row.tags.all())),
            before,
        )
        self.assertTrue(self.host().tags.filter(slug=OWNED).exists())

    def test_two_vcenters_make_the_host_without_a_cluster(self):
        self.forward.clusters = [cluster_row("vc01"), cluster_row("vc02")]
        self.forward.hosts = [host_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"])]
        self.forward.vms = [
            vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")
        ]
        self.sync_once()
        self.assertIsNone(self.host().cluster)
        self.assertFalse(VirtualMachine.objects.filter(name="app-01").exists())

    def make_person_device(self, name, site_slug="dc1"):
        from dcim.models import DeviceRole
        from dcim.models import DeviceType
        from dcim.models import Manufacturer
        from dcim.models import Site

        site, _ = Site.objects.get_or_create(
            slug=site_slug, defaults={"name": site_slug}
        )
        maker, _ = Manufacturer.objects.get_or_create(
            slug="acme", defaults={"name": "Acme"}
        )
        device_type, _ = DeviceType.objects.get_or_create(
            slug="acme-box", defaults={"model": "Box", "manufacturer": maker}
        )
        role, _ = DeviceRole.objects.get_or_create(
            slug="server", defaults={"name": "Server"}
        )
        return Device.objects.create(
            name=name, site=site, device_type=device_type, role=role
        )

    def test_a_person_made_device_with_the_host_name_is_held(self):
        person = self.make_person_device("esx07.lab.local")
        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        _, context, _ = self.sync_once()
        person.refresh_from_db()
        self.assertIsNone(person.cluster)
        self.assertFalse(person.tags.exists())
        self.assertEqual(person.device_type.slug, "acme-box")
        self.assertIsNone(VirtualMachine.objects.get(name="app-01").device)
        self.assertEqual(context.snapshot_info["vmware"]["hosts_held"], 1)

    def test_a_host_seen_under_two_sites_is_held(self):
        self.forward.clusters = [cluster_row("vc01")]
        self.forward.hosts = [
            host_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"], site="dc1"),
            host_row("esx07.lab.local_dvs-a", ["esx07.lab.local"], site="dc2"),
        ]
        self.forward.vms = []
        _, context, _ = self.sync_once()
        self.assertFalse(Device.objects.filter(name="esx07.lab.local").exists())
        self.assertEqual(context.snapshot_info["vmware"]["hosts_conflicting"], 1)

    def test_a_host_forward_stops_reporting_is_removed(self):
        self.one_vcenter([])
        self.sync_once()
        self.forward.hosts = [KEEPER_HOST]
        self.sync_once()
        self.assertFalse(Device.objects.filter(name="esx07.lab.local").exists())

    def test_a_host_a_person_added_to_is_kept(self):
        self.one_vcenter([])
        self.sync_once()
        Interface.objects.create(device=self.host(), name="vmnic0", type="1000base-t")
        # vc01 stays in the run, so only the person's interface keeps the host.
        self.forward.hosts = [KEEPER_HOST]
        self.sync_once()
        self.assertTrue(Device.objects.filter(name="esx07.lab.local").exists())

    def test_a_failed_hosts_query_writes_and_removes_no_host(self):
        self.one_vcenter([])
        self.sync_once()
        self.forward.fail_hosts = True
        self.forward.hosts = []
        fetcher, _, workloads = self.fetch()
        self.assertEqual(workloads, [])
        self.assertTrue(Device.objects.filter(name="esx07.lab.local").exists())

    # The plugin's other device paths leave the VMware hosts alone

    def test_no_prune_deletes_a_vmware_host_device(self):
        from forward_netbox.utilities.scope_reconciliation import (
            _delete_prunable_devices,
        )

        self.one_vcenter([])
        self.sync_once()
        host = self.host()
        person = self.make_person_device("by-hand")
        deleted, _total, _tally, _blocked = _delete_prunable_devices(
            self.sync, [host.pk, person.pk]
        )
        self.assertNotIn(host.pk, deleted)
        self.assertTrue(Device.objects.filter(pk=host.pk).exists())
        # The backstop only spares the VMware host: the other device goes.
        self.assertIn(person.pk, deleted)

    def test_the_identity_audit_does_not_list_a_vmware_host(self):
        from forward_netbox.utilities.apply_identity_audit import (
            audit_model_identity,
        )

        self.one_vcenter([])
        self.sync_once()
        report = audit_model_identity("dcim.device", [])
        self.assertEqual(report["would_delete_count"], 0)

    def test_a_host_with_a_persons_journal_entry_or_tag_is_kept(self):
        from extras.models import JournalEntry
        from extras.models import Tag

        self.one_vcenter([])
        self.sync_once()
        JournalEntry.objects.create(assigned_object=self.host(), comments="rack B4")
        self.forward.hosts = [KEEPER_HOST]
        self.sync_once()
        self.assertTrue(Device.objects.filter(name="esx07.lab.local").exists())

        JournalEntry.objects.all().delete()
        tag, _ = Tag.objects.get_or_create(slug="keep", defaults={"name": "keep"})
        self.host().tags.add(tag)
        self.sync_once()
        self.assertTrue(Device.objects.filter(name="esx07.lab.local").exists())

    def test_removing_a_host_detaches_the_syncs_vms_and_keeps_them(self):
        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        self.sync_once()
        self.forward.hosts = [KEEPER_HOST]
        self.sync_once()
        self.assertFalse(Device.objects.filter(name="esx07.lab.local").exists())
        vm = VirtualMachine.objects.get(name="app-01")
        self.assertIsNone(vm.device)

    def test_an_unmatched_esxi_row_holds_every_host_removal(self):
        self.one_vcenter([])
        self.sync_once()
        self.forward.hosts = [host_row("odd_name", [])]
        self.sync_once()
        self.assertTrue(Device.objects.filter(name="esx07.lab.local").exists())

    def test_a_person_made_cluster_with_the_vcenter_name_is_not_joined(self):
        self.person_cluster("vc01")
        self.one_vcenter([])
        self.sync_once()
        self.assertIsNone(self.host().cluster)
        # And nothing is restaged on the next run.
        _, _, workloads = self.fetch()
        self.assertEqual(workloads, [])

    def test_a_person_made_device_differing_only_in_case_is_held(self):
        person = self.make_person_device("ESX07.lab.local")
        self.one_vcenter([])
        _, context, _ = self.sync_once()
        self.assertEqual(
            list(
                Device.objects.filter(name__iexact="esx07.lab.local").values_list(
                    "pk", flat=True
                )
            ),
            [person.pk],
        )
        self.assertEqual(context.snapshot_info["vmware"]["hosts_held"], 1)

    def test_a_host_changing_cluster_leaves_a_persons_vm_on_it_alone(self):
        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        self.sync_once()
        host = self.host()
        person_vm = VirtualMachine.objects.create(
            name="by-hand", cluster=host.cluster, device=host
        )
        self.forward.clusters = [cluster_row("vc02")]
        self.sync_once()
        person_vm.refresh_from_db()
        self.assertEqual(person_vm.device_id, host.pk)
        # vc01 has no row in this run: the host and app-01 stay in it (was:
        # both followed the single vCenter to vc02).
        self.assertEqual(self.host().cluster.name, "vc01")
        ours = VirtualMachine.objects.get(name="app-01")
        self.assertEqual((ours.cluster.name, ours.device_id), ("vc01", host.pk))

    # Each sync owns only what it created (two VMware-enabled syncs)

    def second_sync(self):
        parameters = dict(self.sync.parameters)
        return ForwardSync.objects.create(
            name="vmware-sync-2", source=self.source, parameters=parameters
        )

    def run_as(self, sync):
        mine = self.sync
        self.sync = sync
        try:
            return self.sync_once()
        finally:
            self.sync = mine

    def test_another_sync_never_updates_or_removes_this_syncs_objects(self):
        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        self.sync_once()
        other = self.second_sync()
        # The other sync sees the same estate: everything is held, nothing taken.
        _, context, workloads = self.run_as(other)
        summary = context.snapshot_info["vmware"]
        self.assertEqual(summary["vms_held"], 1)
        self.assertEqual(summary["clusters_held"], 1)
        self.assertEqual(summary["hosts_held"], 1)
        # It sees app-01 gone: still not its to remove.
        self.forward.vms = [KEEPER_VM]
        self.run_as(other)
        self.assertTrue(VirtualMachine.objects.filter(name="app-01").exists())
        vm = VirtualMachine.objects.get(name="app-01")
        self.assertTrue(
            vm.tags.filter(slug=f"forward-vmware-sync-{self.sync.pk}").exists()
        )
        self.assertFalse(
            vm.tags.filter(slug=f"forward-vmware-sync-{other.pk}").exists()
        )

    # Only a measured result removes

    def test_an_uncollected_vmware_row_removes_nothing(self):
        self.one_vcenter(
            [
                vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01"),
                vm_row("esx07.lab.local_vSwitch0", "db-01", "00:50:56:aa:bb:02"),
            ]
        )
        self.sync_once()
        self.forward.hosts = [
            host_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"], collected=False)
        ]
        self.forward.vms = [
            vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")
        ]
        _, context, _ = self.sync_once()
        self.assertTrue(VirtualMachine.objects.filter(name="db-01").exists())
        summary = context.snapshot_info["vmware"]
        self.assertEqual(summary["uncollected_rows"], 1)
        self.assertEqual(summary["vms_to_remove"], 0)

    def test_an_empty_result_removes_nothing(self):
        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        self.sync_once()
        self.forward.vms = []
        self.forward.hosts = []
        self.sync_once()
        self.assertTrue(VirtualMachine.objects.filter(name="app-01").exists())
        self.assertTrue(Device.objects.filter(name="esx07.lab.local").exists())

    def test_a_large_share_of_vms_missing_at_once_is_refused(self):
        rows = [
            vm_row("esx07.lab.local_vSwitch0", f"vm-{i:02d}", f"00:50:56:aa:00:{i:02x}")
            for i in range(25)
        ]
        self.one_vcenter(rows)
        self.sync_once()
        self.forward.vms = rows[:1]
        _, context, _ = self.sync_once()
        self.assertEqual(VirtualMachine.objects.count(), 25)
        self.assertGreaterEqual(context.snapshot_info["vmware"]["removals_refused"], 1)

    # What a person added keeps a VM, an interface and a cluster

    def journal(self, obj):
        from extras.models import JournalEntry

        return JournalEntry.objects.create(assigned_object=obj, comments="note")

    def test_nothing_the_sync_made_counts_as_a_persons_addition(self):
        # The sync's own tag is a TaggedItem row behind taggit's `tagged_items`
        # generic relation; it must not read as something a person added.
        from forward_netbox.utilities.sync_vmware_apply import holds_person_objects
        from forward_netbox.utilities.sync_vmware_apply import (
            vm_holds_person_objects,
        )

        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        self.sync_once()
        self.assertFalse(holds_person_objects(Cluster.objects.get(name="vc01")))
        self.assertFalse(vm_holds_person_objects(VirtualMachine.objects.get()))
        self.assertFalse(holds_person_objects(VMInterface.objects.get()))
        self.assertFalse(holds_person_objects(self.host()))

    def test_a_vm_or_interface_or_cluster_a_person_added_to_is_kept(self):
        self.one_vcenter(
            [
                vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01"),
                vm_row("esx07.lab.local_vSwitch0", "db-01", "00:50:56:aa:bb:02"),
            ]
        )
        self.sync_once()
        self.journal(VirtualMachine.objects.get(name="db-01"))
        self.journal(VMInterface.objects.get(name="nic-005056aabb01"))
        # app-01's interface goes, db-01 goes: both have a person's note.
        self.forward.vms = [
            KEEPER_VM,
            vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:09"),
        ]
        self.sync_once()
        self.assertTrue(VirtualMachine.objects.filter(name="db-01").exists())
        self.assertTrue(VMInterface.objects.filter(name="nic-005056aabb01").exists())

        cluster = Cluster.objects.get(name="vc01")
        self.assertFalse(holds_person_objects(cluster))
        self.journal(cluster)
        self.assertTrue(holds_person_objects(cluster))
        VirtualMachine.objects.filter(cluster=cluster).delete()
        Device.objects.filter(cluster=cluster).update(cluster=None)
        self.forward.clusters = [cluster_row("vc02")]
        self.sync_once()
        self.assertTrue(Cluster.objects.filter(pk=cluster.pk).exists())

    # The device sync never becomes a second writer of a host

    def device_row_named_like_the_host(self):
        return {
            "name": "esx07.lab.local",
            "manufacturer": "Avocent",
            "manufacturer_slug": "avocent",
            "device_type": "ACS",
            "device_type_slug": "acs",
            "site": "dc1",
            "site_slug": "dc1",
            "role": "Console",
            "role_slug": "console",
            "role_color": "9e9e9e",
            "platform": "",
            "platform_slug": "",
            "platform_manufacturer_authoritative": False,
            "status": "active",
        }

    def test_the_bulk_device_path_holds_a_row_named_like_a_vmware_host(self):
        from dcim.models import DeviceRole
        from dcim.models import DeviceType
        from dcim.models import Manufacturer

        from forward_netbox.utilities.apply_engine_bulk import bulk_orm_apply_device

        self.one_vcenter([])
        self.sync_once()
        host = self.host()
        # Every parent pre-staged, so the row takes the bulk path, not the adapter.
        manufacturer = Manufacturer.objects.create(name="Avocent", slug="avocent")
        DeviceType.objects.create(manufacturer=manufacturer, model="ACS", slug="acs")
        DeviceRole.objects.create(name="Console", slug="console", color="9e9e9e")
        runner = ForwardSyncRunner(
            sync=self.sync, ingestion=None, client=None, logger_=Mock()
        )
        bulk_orm_apply_device(runner, [self.device_row_named_like_the_host()])
        refreshed = self.host()
        self.assertEqual(refreshed.device_type_id, host.device_type_id)
        self.assertEqual(refreshed.role_id, host.role_id)
        self.assertEqual(
            Device.objects.filter(name__iexact="esx07.lab.local").count(), 1
        )

    def test_rows_keyed_by_the_hosts_name_never_resolve_to_the_host(self):
        # An SNMP endpoint's interfaces, addresses and tags are keyed by its
        # device name; with the host's name they must not land on the host.
        from forward_netbox.utilities.sync_primitives import get_device_by_name
        from forward_netbox.utilities.sync_primitives import lookup_device_by_name

        self.one_vcenter([])
        self.sync_once()
        from forward_netbox.utilities.sync_primitives import (
            prime_dependency_lookup_caches,
        )

        runner = ForwardSyncRunner(
            sync=self.sync, ingestion=None, client=None, logger_=Mock()
        )
        # As a run does: the lookup caches are warmed before rows apply.
        prime_dependency_lookup_caches(
            runner,
            "dcim.interface",
            [{"device": "esx07.lab.local", "name": "eth0", "type": "other"}],
        )
        self.assertIsNone(lookup_device_by_name(runner, "esx07.lab.local"))
        with self.assertRaises(Device.DoesNotExist):
            get_device_by_name(runner, "esx07.lab.local")
        self.assertIsNone(runner._lookup_device_by_name_insensitive("ESX07.lab.local"))

    def test_the_device_adapter_holds_a_row_named_like_a_vmware_host(self):
        self.one_vcenter([])
        self.sync_once()
        host = self.host()
        runner = ForwardSyncRunner(
            sync=self.sync, ingestion=None, client=None, logger_=Mock()
        )
        result = runner._apply_dcim_device(self.device_row_named_like_the_host())
        self.assertFalse(result)
        refreshed = self.host()
        self.assertEqual(refreshed.device_type_id, host.device_type_id)
        self.assertEqual(refreshed.role_id, host.role_id)

    # The `<vcenter>_<host>_<vswitch>` shape (Forward 26.12 with a vCenter)

    def test_prefixed_hosts_and_their_vms_join_their_own_vcenter(self):
        self.forward.clusters = [cluster_row("vc-a"), cluster_row("vc-b")]
        self.forward.hosts = [
            host_row("vc-a_esx1_vSwitch0", ["esx1", "esx1.netlab"]),
            host_row("vc-b_esx2_vSwitch0", ["esx2"]),
        ]
        self.forward.vms = [
            vm_row("vc-a_esx1_vSwitch0", "app-01", "00:50:56:aa:bb:01"),
            vm_row("vc-b_esx2_vSwitch0", "db-01", "00:50:56:aa:bb:02"),
        ]
        self.sync_once()
        esx1 = Device.objects.get(name="esx1.netlab")
        esx2 = Device.objects.get(name="esx2")
        self.assertEqual((esx1.cluster.name, esx2.cluster.name), ("vc-a", "vc-b"))
        app = VirtualMachine.objects.get(name="app-01")
        db = VirtualMachine.objects.get(name="db-01")
        self.assertEqual((app.cluster.name, app.device), ("vc-a", esx1))
        self.assertEqual((db.cluster.name, db.device), ("vc-b", esx2))

    def test_a_host_seen_in_both_shapes_is_one_device(self):
        self.forward.clusters = [cluster_row("vc-a")]
        self.forward.hosts = [
            host_row("esx1.netlab_vSwitch0", ["esx1", "esx1.netlab"]),
            host_row("vc-a_esx1_vSwitch1", ["esx1", "esx1.netlab"]),
        ]
        self.sync_once()
        self.assertEqual(
            list(
                Device.objects.filter(name__istartswith="esx1").values_list(
                    "name", flat=True
                )
            ),
            ["esx1.netlab"],
        )

    def test_a_host_whose_row_stops_matching_is_not_removed(self):
        self.forward.clusters = [cluster_row("vc-a"), cluster_row("vc-b")]
        self.forward.hosts = [
            host_row("vc-a_esx1_vSwitch0", ["esx1"]),
            host_row("vc-b_esx2_vSwitch0", ["esx2"]),
        ]
        self.sync_once()
        # vc-a's row is renamed so no vCenter prefix fits: unmatched, not gone.
        self.forward.clusters = [cluster_row("vc-b")]
        self.forward.hosts = [
            host_row("vc-a_esx1_vSwitch0", ["esx1"]),
            host_row("vc-b_esx2_vSwitch0", ["esx2"]),
        ]
        _, context, _ = self.sync_once()
        self.assertTrue(Device.objects.filter(name="esx1").exists())
        self.assertEqual(context.snapshot_info["vmware"]["unmatched_esx_rows"], 1)

    # Review of 1d9c886b: removal brakes, person holds and address taking

    def test_interfaces_of_vms_the_brake_keeps_are_not_removed(self):
        # 24 of 26 VMs vanish: the VM brake refuses. Their 24 interfaces are
        # under 30% of the 85 the sync owns, so the interface brake alone would
        # let them go; a refused VM must keep its interfaces.
        singles = [
            vm_row("esx07.lab.local_vSwitch0", f"vm-{i:02d}", f"00:50:56:aa:00:{i:02x}")
            for i in range(25)
        ]
        big = [
            vm_row("esx07.lab.local_vSwitch0", "big", f"00:50:56:bb:00:{i:02x}")
            for i in range(60)
        ]
        self.one_vcenter(singles + big)
        self.sync_once()
        self.assertEqual(VMInterface.objects.count(), 85)
        self.forward.vms = singles[:1] + big
        _, context, _ = self.sync_once()
        self.assertEqual(VirtualMachine.objects.count(), 26)
        self.assertEqual(VMInterface.objects.count(), 85)
        summary = context.snapshot_info["vmware"]
        self.assertGreaterEqual(summary["removals_refused"], 1)
        self.assertEqual(summary["interfaces_to_remove"], 0)

    def test_interfaces_removed_with_a_vm_are_counted(self):
        self.one_vcenter(
            [
                vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01"),
                vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:02"),
            ]
        )
        self.sync_once()
        self.forward.vms = [KEEPER_VM]
        _, context, _ = self.sync_once()
        self.assertFalse(VirtualMachine.objects.filter(name="app-01").exists())
        summary = context.snapshot_info["vmware"]
        self.assertEqual(summary["vms_to_remove"], 1)
        self.assertEqual(summary["interfaces_to_remove"], 2)

    def test_a_cluster_a_persons_config_context_names_is_kept(self):
        # ConfigContext.clusters is a hidden (related_name="+") many-to-many:
        # deleting the cluster would silently widen the context to everything.
        from extras.models import ConfigContext

        self.one_vcenter(
            [vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        )
        self.sync_once()
        cluster = Cluster.objects.get(name="vc01")
        self.assertFalse(holds_person_objects(cluster))
        context = ConfigContext.objects.create(name="for-vc01", data={"a": 1})
        context.clusters.add(cluster)
        # Read directly: a cluster without its vCenter row is held anyway.
        self.assertTrue(holds_person_objects(cluster))
        VirtualMachine.objects.filter(cluster=cluster).delete()
        Device.objects.filter(cluster=cluster).update(cluster=None)
        self.forward.clusters = [cluster_row("vc02")]
        self.forward.vms = [KEEPER_VM]
        self.sync_once()
        self.assertTrue(Cluster.objects.filter(pk=cluster.pk).exists())
        self.assertEqual(list(context.clusters.all()), [cluster])

    def test_a_vm_whose_own_address_a_persons_service_uses_is_kept(self):
        from ipam.models import Service

        self.one_vcenter(
            [
                vm_row(
                    "esx07.lab.local_vSwitch0",
                    "app-01",
                    "00:50:56:aa:bb:01",
                    ["10.0.0.5"],
                )
            ]
        )
        self.sync_once()
        address = IPAddress.objects.get(address__net_host="10.0.0.5")
        other_vm = VirtualMachine.objects.create(
            name="other", cluster=self.person_cluster()
        )
        # NetBox 4.7 stores `port_mappings` ("tcp/443"); `protocol` and
        # `ports` are read-only accessors there. Older NetBox has the fields.
        field_names = {field.name for field in Service._meta.get_fields()}
        if "port_mappings" in field_names:
            ports = {"port_mappings": ["tcp/443"]}
        else:
            ports = {"protocol": "tcp", "ports": [443]}
        service = Service.objects.create(parent=other_vm, name="https", **ports)
        service.ipaddresses.add(address)
        self.forward.vms = [KEEPER_VM]
        _, context, _ = self.sync_once()
        self.assertTrue(VirtualMachine.objects.filter(name="app-01").exists())
        self.assertTrue(IPAddress.objects.filter(pk=address.pk).exists())
        self.assertEqual(list(service.ipaddresses.all()), [address])
        self.assertEqual(context.snapshot_info["vmware"]["vms_to_remove"], 0)

    def test_an_interface_whose_own_mac_a_person_noted_is_kept(self):
        from dcim.models import MACAddress

        self.one_vcenter(
            [
                vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01"),
                vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:02"),
            ]
        )
        self.sync_once()
        nic = VMInterface.objects.get(name="nic-005056aabb02")
        mac = MACAddress.objects.get(pk=nic.primary_mac_address_id)
        self.journal(mac)
        self.forward.vms = [
            vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")
        ]
        _, context, _ = self.sync_once()
        self.assertTrue(VMInterface.objects.filter(pk=nic.pk).exists())
        self.assertTrue(MACAddress.objects.filter(pk=mac.pk).exists())
        self.assertEqual(context.snapshot_info["vmware"]["interfaces_to_remove"], 0)

    def test_an_address_another_object_points_at_keeps_its_interface(self):
        # A person's address NATs to the sync's own address: deleting the
        # interface would delete the address and blank the person's nat_inside.
        self.one_vcenter(
            [
                vm_row(
                    "esx07.lab.local_vSwitch0",
                    "app-01",
                    "00:50:56:aa:bb:01",
                    ["10.0.0.5"],
                ),
                vm_row(
                    "esx07.lab.local_vSwitch0",
                    "app-01",
                    "00:50:56:aa:bb:02",
                    ["10.0.0.6"],
                ),
            ]
        )
        self.sync_once()
        inside = IPAddress.objects.get(address__net_host="10.0.0.6")
        outside = IPAddress.objects.create(address="198.51.100.6/32", nat_inside=inside)
        self.forward.vms = [
            vm_row(
                "esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01", ["10.0.0.5"]
            )
        ]
        self.sync_once()
        self.assertTrue(VMInterface.objects.filter(name="nic-005056aabb02").exists())
        outside.refresh_from_db()
        self.assertEqual(outside.nat_inside_id, inside.pk)

    def test_an_unassigned_address_the_sync_did_not_make_is_not_taken(self):
        loose = IPAddress.objects.create(address="10.0.0.5/32")
        self.one_vcenter(
            [
                vm_row(
                    "esx07.lab.local_vSwitch0",
                    "app-01",
                    "00:50:56:aa:bb:01",
                    ["10.0.0.5"],
                )
            ]
        )
        _, context, _ = self.sync_once()
        loose.refresh_from_db()
        self.assertIsNone(loose.assigned_object_id)
        self.assertEqual(
            IPAddress.objects.filter(address__net_host="10.0.0.5").count(), 1
        )
        self.assertEqual(context.snapshot_info["vmware"]["addresses_held"], 1)

    def test_an_interface_holding_the_vms_primary_address_is_kept(self):
        # Removing it would unassign (or delete) the address the VM names as
        # primary_ip4 and leave the VM pointing at an address on no interface.
        self.one_vcenter(
            [
                vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01"),
                vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:02"),
            ]
        )
        self.sync_once()
        vm = VirtualMachine.objects.get(name="app-01")
        nic = VMInterface.objects.get(name="nic-005056aabb02")
        primary = IPAddress.objects.create(address="10.9.9.9/32", assigned_object=nic)
        vm.primary_ip4 = primary
        vm.save()
        self.forward.vms = [
            vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01")
        ]
        _, context, _ = self.sync_once()
        self.assertTrue(VMInterface.objects.filter(pk=nic.pk).exists())
        vm.refresh_from_db()
        primary.refresh_from_db()
        self.assertEqual(vm.primary_ip4_id, primary.pk)
        self.assertEqual(primary.assigned_object_id, nic.pk)
        self.assertEqual(context.snapshot_info["vmware"]["interfaces_to_remove"], 0)

    def test_an_uncollected_vm_row_is_counted_once(self):
        # The shipped VM interface map runs the VM query itself; its rows are
        # the same rows and must not be counted a second time.
        self.one_vcenter(
            [
                vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01"),
                vm_row("esx07.lab.local_vSwitch0", "db-01", "00:50:56:aa:bb:02"),
            ]
        )
        self.sync_once()
        self.forward.vms = [
            vm_row(
                "esx07.lab.local_vSwitch0",
                "app-01",
                "00:50:56:aa:bb:01",
                collected=False,
            )
        ]
        _, context, _ = self.sync_once()
        summary = context.snapshot_info["vmware"]
        self.assertEqual(summary["uncollected_rows"], 1)
        self.assertEqual(summary["vms_to_remove"], 0)
        self.assertTrue(VirtualMachine.objects.filter(name="db-01").exists())

    # A vCenter missing from the run holds removals of everything in its cluster

    def two_prefixed_vcenters(self):
        self.forward.clusters = [cluster_row("vc-a"), cluster_row("vc-b")]
        self.forward.hosts = [
            host_row("vc-a_esx1_vSwitch0", ["esx1"]),
            host_row("vc-b_esx2_vSwitch0", ["esx2"]),
        ]
        self.forward.vms = [
            vm_row("vc-a_esx1_vSwitch0", "app-01", "00:50:56:aa:bb:01"),
            vm_row("vc-b_esx2_vSwitch0", "db-01", "00:50:56:aa:bb:02"),
        ]
        self.sync_once()
        self.assertEqual(VirtualMachine.objects.get(name="db-01").cluster.name, "vc-b")

    def test_a_vcenter_missing_from_the_run_holds_its_objects(self):
        self.two_prefixed_vcenters()
        self.forward.clusters = [cluster_row("vc-a")]
        self.forward.hosts = [host_row("vc-a_esx1_vSwitch0", ["esx1"])]
        self.forward.vms = [vm_row("vc-a_esx1_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        _, context, _ = self.sync_once()
        self.assertTrue(Cluster.objects.filter(name="vc-b").exists())
        self.assertTrue(Device.objects.filter(name="esx2").exists())
        self.assertTrue(VirtualMachine.objects.filter(name="db-01").exists())
        self.assertTrue(VMInterface.objects.filter(name="nic-005056aabb02").exists())
        summary = context.snapshot_info["vmware"]
        self.assertEqual(summary["removals_held_no_vcenter"], 3)  # VM, host, cluster
        for key in (
            "clusters_to_remove",
            "hosts_to_remove",
            "vms_to_remove",
            "interfaces_to_remove",
        ):
            self.assertEqual(summary[key], 0, key)

    def test_a_vcenter_present_but_empty_still_removes(self):
        self.two_prefixed_vcenters()
        self.forward.vms = [vm_row("vc-a_esx1_vSwitch0", "app-01", "00:50:56:aa:bb:01")]
        _, context, _ = self.sync_once()
        self.assertFalse(VirtualMachine.objects.filter(name="db-01").exists())
        self.assertFalse(VMInterface.objects.filter(name="nic-005056aabb02").exists())
        summary = context.snapshot_info["vmware"]
        self.assertEqual(summary["vms_to_remove"], 1)
        self.assertEqual(summary["removals_held_no_vcenter"], 0)

    def test_a_large_unreported_vcenter_neither_trips_nor_hides_behind_a_brake(self):
        # 25 VMs sit in vc-b, which drops out of the run. Held before the
        # brakes, they do not refuse the one real removal in vc-a, and they
        # are all counted as held rather than as a refusal.
        self.forward.clusters = [cluster_row("vc-a"), cluster_row("vc-b")]
        self.forward.hosts = [
            host_row("vc-a_esx1_vSwitch0", ["esx1"]),
            host_row("vc-b_esx2_vSwitch0", ["esx2"]),
        ]
        vc_a = [
            vm_row("vc-a_esx1_vSwitch0", "app-01", "00:50:56:aa:bb:01"),
            vm_row("vc-a_esx1_vSwitch0", "app-02", "00:50:56:aa:bb:02"),
        ]
        vc_b = [
            vm_row("vc-b_esx2_vSwitch0", f"b-{i:02d}", f"00:50:56:cc:00:{i:02x}")
            for i in range(25)
        ]
        self.forward.vms = vc_a + vc_b
        self.sync_once()
        self.forward.clusters = [cluster_row("vc-a")]
        self.forward.hosts = [host_row("vc-a_esx1_vSwitch0", ["esx1"])]
        self.forward.vms = vc_a[:1]
        _, context, _ = self.sync_once()
        self.assertFalse(VirtualMachine.objects.filter(name="app-02").exists())
        self.assertEqual(
            VirtualMachine.objects.filter(cluster__name="vc-b").count(), 25
        )
        summary = context.snapshot_info["vmware"]
        self.assertEqual(summary["removals_refused"], 0)
        self.assertEqual(summary["vms_to_remove"], 1)
        # 25 VMs, the host esx2 and the cluster vc-b.
        self.assertEqual(summary["removals_held_no_vcenter"], 27)

    # Re-review of 7820d56e

    def test_the_interface_brake_counts_only_interfaces_it_could_remove(self):
        # vc-b (100 interfaces on a VM that vanishes with it) drops out; in
        # vc-a, 20 of a VM's 30 interfaces vanish. 20 of 30 eligible is past
        # the brake; 20 of the 130 the sync owns would not be.
        self.forward.clusters = [cluster_row("vc-a"), cluster_row("vc-b")]
        self.forward.hosts = [
            host_row("vc-a_esx1_vSwitch0", ["esx1"]),
            host_row("vc-b_esx2_vSwitch0", ["esx2"]),
        ]
        nics_a = [
            vm_row("vc-a_esx1_vSwitch0", "app-01", f"00:50:56:aa:00:{i:02x}")
            for i in range(30)
        ]
        nics_b = [
            vm_row("vc-b_esx2_vSwitch0", "big-b", f"00:50:56:bb:00:{i:02x}")
            for i in range(100)
        ]
        self.forward.vms = nics_a + nics_b
        self.sync_once()
        self.assertEqual(VMInterface.objects.count(), 130)
        self.forward.clusters = [cluster_row("vc-a")]
        self.forward.hosts = [host_row("vc-a_esx1_vSwitch0", ["esx1"])]
        self.forward.vms = nics_a[20:]
        _, context, _ = self.sync_once()
        self.assertEqual(
            VMInterface.objects.filter(virtual_machine__name="app-01").count(), 30
        )
        summary = context.snapshot_info["vmware"]
        self.assertGreaterEqual(summary["removals_refused"], 1)
        self.assertEqual(summary["interfaces_to_remove"], 0)

    def test_the_interface_brake_leaves_out_a_held_vcenters_interfaces(self):
        # As above, but vc-b's VM is still reported by one NIC: it has not
        # vanished, and its 99 other interfaces are held with its vCenter. They
        # are not the brake's to count: 20 of 31, not 20 of 130.
        self.forward.clusters = [cluster_row("vc-a"), cluster_row("vc-b")]
        self.forward.hosts = [
            host_row("vc-a_esx1_vSwitch0", ["esx1"]),
            host_row("vc-b_esx2_vSwitch0", ["esx2"]),
        ]
        nics_a = [
            vm_row("vc-a_esx1_vSwitch0", "app-01", f"00:50:56:aa:00:{i:02x}")
            for i in range(30)
        ]
        nics_b = [
            vm_row("vc-b_esx2_vSwitch0", "big-b", f"00:50:56:bb:00:{i:02x}")
            for i in range(100)
        ]
        self.forward.vms = nics_a + nics_b
        self.sync_once()
        self.forward.clusters = [cluster_row("vc-a")]
        self.forward.hosts = [host_row("vc-a_esx1_vSwitch0", ["esx1"])]
        self.forward.vms = nics_a[20:] + nics_b[:1]
        _, context, _ = self.sync_once()
        self.assertEqual(
            VMInterface.objects.filter(virtual_machine__name="app-01").count(), 30
        )
        self.assertEqual(
            VMInterface.objects.filter(virtual_machine__name="big-b").count(), 100
        )
        summary = context.snapshot_info["vmware"]
        self.assertGreaterEqual(summary["removals_refused"], 1)
        self.assertEqual(summary["interfaces_to_remove"], 0)

    def test_a_host_without_a_cluster_is_held_while_a_vcenter_is_missing(self):
        # Two vCenters and unprefixed rows (an NSX manager looks the same):
        # the hosts join no cluster. When the second vCenter row goes, a host
        # that is gone too cannot be told from one under that vCenter.
        self.forward.clusters = [cluster_row("vc01"), cluster_row("vc02")]
        self.forward.hosts = [
            host_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"]),
            host_row("esx08.lab.local_vSwitch0", ["esx08.lab.local"]),
        ]
        self.forward.vms = []
        self.sync_once()
        self.assertIsNone(Device.objects.get(name="esx08.lab.local").cluster)
        self.forward.clusters = [cluster_row("vc01")]
        self.forward.hosts = [
            host_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"]),
        ]
        _, context, _ = self.sync_once()
        self.assertTrue(Device.objects.filter(name="esx08.lab.local").exists())
        summary = context.snapshot_info["vmware"]
        self.assertEqual(summary["hosts_to_remove"], 0)
        # esx08 (no cluster) and the cluster vc02.
        self.assertEqual(summary["removals_held_no_vcenter"], 2)

    def test_a_host_without_a_cluster_is_removed_when_every_vcenter_reports(self):
        self.forward.clusters = [cluster_row("vc01"), cluster_row("vc02")]
        self.forward.hosts = [
            host_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"]),
            host_row("esx08.lab.local_vSwitch0", ["esx08.lab.local"]),
        ]
        self.forward.vms = []
        self.sync_once()
        self.forward.hosts = [
            host_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"]),
        ]
        _, context, _ = self.sync_once()
        self.assertFalse(Device.objects.filter(name="esx08.lab.local").exists())
        self.assertEqual(context.snapshot_info["vmware"]["removals_held_no_vcenter"], 0)

    def owned_cluster(self, name):
        from extras.models import Tag

        cluster = Cluster.objects.create(
            name=name,
            type=ClusterType.objects.get_or_create(
                slug="direct-delete-test", defaults={"name": "Direct delete test"}
            )[0],
        )
        for slug in (OWNED, f"forward-vmware-sync-{self.sync.pk}"):
            cluster.tags.add(
                Tag.objects.get_or_create(slug=slug, defaults={"name": slug})[0]
            )
        return cluster

    def test_the_cluster_delete_refuses_while_a_person_relies_on_it(self):
        from extras.models import ConfigContext

        runner = ForwardSyncRunner(
            sync=self.sync, ingestion=None, client=None, logger_=Mock()
        )
        # Control: an owned cluster nothing points at is deleted.
        self.owned_cluster("empty")
        self.assertTrue(runner._delete_virtualization_cluster({"name": "empty"}))
        self.assertFalse(Cluster.objects.filter(name="empty").exists())

        with_vm = self.owned_cluster("with-vm")
        VirtualMachine.objects.create(name="by-hand", cluster=with_vm)
        with_context = self.owned_cluster("with-context")
        ConfigContext.objects.create(name="ctx", data={}).clusters.add(with_context)
        with_journal = self.owned_cluster("with-journal")
        self.journal(with_journal)
        for cluster in (with_vm, with_context, with_journal):
            with self.subTest(cluster=cluster.name):
                self.assertFalse(
                    runner._delete_virtualization_cluster({"name": cluster.name})
                )
                self.assertTrue(Cluster.objects.filter(pk=cluster.pk).exists())

    # Nothing is moved out of a vCenter missing from the run

    def test_a_vm_is_not_moved_out_of_a_vcenter_missing_from_the_run(self):
        self.forward.clusters = [cluster_row("vc-a"), cluster_row("vc-b")]
        self.forward.hosts = [
            host_row("vc-a_esx1_vSwitch0", ["esx1"]),
            host_row("vc-b_esx2_vSwitch0", ["esx2"]),
        ]
        big_b = [
            vm_row("vc-b_esx2_vSwitch0", "big-b", f"00:50:56:bb:00:{i:02x}")
            for i in range(3)
        ]
        app = vm_row("vc-a_esx1_vSwitch0", "app-01", "00:50:56:aa:00:01")
        self.forward.vms = [app] + big_b
        self.sync_once()
        self.assertEqual(VirtualMachine.objects.get(name="big-b").cluster.name, "vc-b")

        # vc-b's row goes; its ESXi row no longer matches, and big-b is still
        # reported by one NIC. With vc-a the one vCenter left, the planner
        # would place big-b there: it stays in vc-b, held and counted.
        self.forward.clusters = [cluster_row("vc-a")]
        self.forward.vms = [app] + big_b[:1]
        for run in (2, 3):
            with self.subTest(run=run):
                _, context, _ = self.sync_once()
                vm = VirtualMachine.objects.get(name="big-b")
                self.assertEqual(vm.cluster.name, "vc-b")
                self.assertEqual(
                    VMInterface.objects.filter(virtual_machine=vm).count(), 3
                )
                summary = context.snapshot_info["vmware"]
                self.assertEqual(summary["moves_held_no_vcenter"], 1)
                self.assertEqual(
                    (summary["vms_to_remove"], summary["interfaces_to_remove"]),
                    (0, 0),
                )

    def test_a_vm_still_moves_between_two_vcenters_in_the_run(self):
        self.forward.clusters = [cluster_row("vc-a"), cluster_row("vc-b")]
        self.forward.hosts = [
            host_row("vc-a_esx1_vSwitch0", ["esx1"]),
            host_row("vc-b_esx2_vSwitch0", ["esx2"]),
        ]
        self.forward.vms = [vm_row("vc-a_esx1_vSwitch0", "app-01", "00:50:56:aa:00:01")]
        self.sync_once()
        self.assertEqual(VirtualMachine.objects.get(name="app-01").cluster.name, "vc-a")
        self.forward.vms = [vm_row("vc-b_esx2_vSwitch0", "app-01", "00:50:56:aa:00:01")]
        _, context, _ = self.sync_once()
        vm = VirtualMachine.objects.get(name="app-01")
        self.assertEqual((vm.cluster.name, vm.device.name), ("vc-b", "esx2"))
        self.assertEqual(context.snapshot_info["vmware"]["moves_held_no_vcenter"], 0)

    def test_a_new_vm_on_a_held_host_is_written_once(self):
        # vc01 is replaced by vc02 (unprefixed rows): esx07 stays in vc01, and
        # a new VM on it is created in vc02 without a host (the host is not in
        # its cluster). The next run has nothing to write, not that VM again.
        self.one_vcenter([])
        self.sync_once()
        self.forward.clusters = [cluster_row("vc02")]
        self.forward.vms = [
            vm_row("esx07.lab.local_vSwitch0", "new-01", "00:50:56:aa:bb:09")
        ]
        self.sync_once()
        vm = VirtualMachine.objects.get(name="new-01")
        self.assertEqual((vm.cluster.name, vm.device), ("vc02", None))
        self.assertEqual(self.host().cluster.name, "vc01")
        _, _, workloads = self.fetch()
        self.assertEqual(workloads, [])
