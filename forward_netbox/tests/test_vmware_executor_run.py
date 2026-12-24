# The opt-in VMware sync through the real sync executor: fetch, branch plan, a
# provisioned branch, the apply engine and the auto-merge into main, with the device map
# enabled alongside.
#
# Only the Forward API is faked. It answers the shipped queries with rows shaped
# as their selects return them; the device map's rows are the device sync's
# per-switch ESXi devices (`<host>_<vswitch>`), which the VMware sync must leave
# to the device sync.
from unittest.mock import Mock
from unittest.mock import patch

from dcim.models import Device
from dcim.models import MACAddress
from django.apps import apps
from ipam.models import IPAddress
from virtualization.models import Cluster
from virtualization.models import VirtualMachine
from virtualization.models import VMInterface

from forward_netbox.choices import FORWARD_SUPPORTED_MODELS
from forward_netbox.choices import FORWARD_VMWARE_MODELS
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.tests.test_bulk_merge import CleanTransactionTestCase
from forward_netbox.utilities.forward_api import LATEST_PROCESSED_SNAPSHOT

SNAPSHOT = "snap-vmware"
VMWARE_MAP_NAMES = (
    "Forward VMware Clusters",
    "Forward VMware Virtual Machines",
    "Forward VMware VM Interfaces",
)
DEVICE_MAP_NAME = "Forward Devices"


def device_row(name, site="dc1"):
    """A row as forward_devices.nqe selects it."""
    return {
        "name": name,
        "manufacturer": "VMware",
        "device_type": "Unknown",
        "device_type_slug": "unknown",
        "site": site,
        "site_slug": site,
        "role": "HYPERVISOR",
        "role_slug": "hypervisor-switch",
        "role_color": "9e9e9e",
        "platform": "esxi",
        "platform_slug": "esxi",
        "platform_manufacturer_authoritative": False,
        "status": "active",
        "manufacturer_slug": "vmware",
    }


class FakeForward:
    def __init__(self):
        self.other_queries = []
        self.answers = {
            "devices": [device_row("esx07.lab.local_vSwitch0")],
            "clusters": [
                {"name": "vc01", "vendor": "VMWARE", "os": "OTHER", "collected": True}
            ],
            "hosts": [
                {
                    "name": "esx07.lab.local_vSwitch0",
                    "vendor": "VMWARE",
                    "os": "ESXI",
                    "hostNames": ["esx07.lab.local"],
                    "site": "dc1",
                    "site_slug": "dc1",
                    "collected": True,
                }
            ],
            "vms": [
                {
                    "device": "esx07.lab.local_vSwitch0",
                    "name": "app-01",
                    "macAddress": "00:50:56:aa:bb:01",
                    "addresses": ["10.0.0.5"],
                    "collected": True,
                },
                {
                    "device": "esx07.lab.local_vSwitch0",
                    "name": "app-02",
                    "macAddress": "00:50:56:aa:bb:02",
                    "addresses": ["10.0.0.6"],
                    "collected": True,
                },
            ],
        }

    def run_nqe_query(self, *, query=None, query_id=None, **kwargs):
        text = query or ""
        if "sync_generic_endpoints" in text:
            kind = "devices"
        elif "hostNames" in text:
            kind = "hosts"
        elif "device.hosts" in text:
            kind = "vms"
        elif '"OTHER"' in text:
            kind = "clusters"
        else:
            # Any other query a run asks (health, scope) finds nothing.
            self.other_queries.append(text[:80])
            return []
        return [dict(row) for row in self.answers[kind]]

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


class VmwareExecutorRunTest(CleanTransactionTestCase):
    def setUp(self):
        from django.contrib.auth import get_user_model

        from forward_netbox.models import ForwardNQEMap
        from forward_netbox.models import ForwardSource
        from forward_netbox.models import ForwardSync
        from forward_netbox.signals import seed_builtin_nqe_maps

        # A transaction test case flushes the database between tests; seed the
        # built-in maps as post_migrate does.
        seed_builtin_nqe_maps(sender=apps.get_app_config("forward_netbox"))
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
        self.user = get_user_model().objects.create_user(username="vmware-user")
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="vmware-exec-source",
            type="saas",
            url="https://fwd.app",
            parameters={"network_id": "net-1", "sync_vmware": True},
        )
        parameters = {
            model: model in FORWARD_VMWARE_MODELS or model == "dcim.device"
            for model in FORWARD_SUPPORTED_MODELS
        }
        parameters["snapshot_id"] = LATEST_PROCESSED_SNAPSHOT
        self.sync = ForwardSync.objects.create(
            name="vmware-exec-sync",
            source=source,
            user=self.user,
            auto_merge=True,
            parameters=parameters,
        )
        enabled = (*VMWARE_MAP_NAMES, DEVICE_MAP_NAME)
        ForwardNQEMap.objects.exclude(name__in=enabled).update(enabled=False)
        ForwardNQEMap.objects.filter(name__in=enabled).update(enabled=True)

    def run_sync(self):
        from forward_netbox.utilities.single_branch_executor import (
            ForwardSingleBranchExecutor,
        )
        from forward_netbox.utilities import tenant_scope
        from forward_netbox.utilities.validation import ForwardValidationRunner

        logger = Mock()
        logger.log_data = {}
        self.sync.logger = logger
        with patch.object(
            ForwardValidationRunner, "record_plan_validation", return_value=None
        ):
            executor = ForwardSingleBranchExecutor(
                self.sync, self.forward, logger, user=self.user
            )
            # As run_forward_sync runs it, so created rows take the tenant.
            with tenant_scope.active(self.sync):
                return executor.run()

    def test_a_run_stages_and_merges_the_vmware_objects_beside_the_device_sync(self):
        ingestions = self.run_sync()

        self.assertEqual(len(ingestions), 1)
        # The device sync's per-switch device and the VMware host are two devices.
        switch_device = Device.objects.get(name="esx07.lab.local_vSwitch0")
        host = Device.objects.get(name="esx07.lab.local")
        self.assertFalse(switch_device.tags.filter(slug="forward-vmware").exists())
        self.assertTrue(host.tags.filter(slug="forward-vmware").exists())
        self.assertIsNone(switch_device.cluster)
        cluster = Cluster.objects.get(name="vc01")
        self.assertEqual(host.cluster, cluster)
        vm = VirtualMachine.objects.get(name="app-01")
        self.assertEqual((vm.cluster, vm.device), (cluster, host))
        self.assertEqual(
            list(vm.interfaces.values_list("name", flat=True)), ["nic-005056aabb01"]
        )
        self.assertTrue(VirtualMachine.objects.filter(name="app-02").exists())
        self.assertEqual(ingestions[0].snapshot_info["vmware"]["result"], "complete")

    def test_every_branch_row_of_a_run_is_logged_under_the_ingestions_request(self):
        from core.models import ObjectChange
        from netbox_branching.utilities import activate_branch

        from forward_netbox.utilities import tenant_scope

        self.sync.auto_merge = False
        self.sync.parameters = {**self.sync.parameters, "auto_merge": False}
        self.sync.save()

        ingestion = self.run_sync()[0]

        ingestion.refresh_from_db()
        rows = ObjectChange.objects.using(ingestion.branch.connection_name)
        self.assertEqual(
            set(rows.values_list("request_id", flat=True)),
            {ingestion.change_request_id},
        )
        with activate_branch(ingestion.branch):
            vm = VirtualMachine.objects.get(name="app-01")
            self.assertTrue(tenant_scope.proven(self.sync, vm))

    def test_a_second_unchanged_run_stages_no_vmware_change(self):
        self.run_sync()
        before = {
            "vms": list(VirtualMachine.objects.values_list("pk", "cluster", "device")),
            "hosts": list(
                Device.objects.filter(tags__slug="forward-vmware").values_list(
                    "pk", "cluster", "site"
                )
            ),
        }
        ingestions = self.run_sync()
        after = {
            "vms": list(VirtualMachine.objects.values_list("pk", "cluster", "device")),
            "hosts": list(
                Device.objects.filter(tags__slug="forward-vmware").values_list(
                    "pk", "cluster", "site"
                )
            ),
        }
        self.assertEqual(before, after)
        summary = ingestions[0].snapshot_info["vmware"]
        for key in ("clusters_to_write", "hosts_to_write", "vms_to_write"):
            self.assertEqual(summary[key], 0, key)

    def test_a_vm_forward_stops_reporting_is_merged_away_with_its_children(self):
        # Live, release-blocking: the second run planned vms_to_remove=1 and the
        # merge died with "Cycle detected in dependency graph", and so did every
        # run after it. The removed VM's interface named its MAC as primary while
        # the MAC was assigned to the interface, and both were deleted.
        self.run_sync()
        gone = VirtualMachine.objects.get(name="app-01")
        interface = gone.interfaces.get()
        self.assertIsNotNone(interface.primary_mac_address_id)
        mac_pk = interface.primary_mac_address_id
        ip_pk = IPAddress.objects.get(address="10.0.0.5/32").pk
        doomed = {
            "vm": gone.pk,
            "interface": interface.pk,
            "mac": mac_pk,
            "ip": ip_pk,
        }

        self.forward.answers["vms"] = [
            row for row in self.forward.answers["vms"] if row["name"] != "app-01"
        ]
        ingestions = self.run_sync()

        self.assertEqual(len(ingestions), 1)
        ingestion = ingestions[0]
        ingestion.refresh_from_db()
        self.assertEqual(ingestion.snapshot_info["vmware"]["vms_to_remove"], 1)
        # The interface goes with its VM and is counted on the card.
        self.assertEqual(ingestion.snapshot_info["vmware"]["interfaces_to_remove"], 1)
        self.assertEqual(int(ingestion.failed_change_count or 0), 0)
        self.assertIsNotNone(ingestion.merge_applied_at)
        self.assertFalse(VirtualMachine.objects.filter(pk=doomed["vm"]).exists())
        self.assertFalse(VMInterface.objects.filter(pk=doomed["interface"]).exists())
        self.assertFalse(MACAddress.objects.filter(pk=doomed["mac"]).exists())
        self.assertFalse(IPAddress.objects.filter(pk=doomed["ip"]).exists())
        kept = VirtualMachine.objects.get(name="app-02")
        self.assertEqual(
            list(kept.interfaces.values_list("name", flat=True)), ["nic-005056aabb02"]
        )
        self.assertIsNotNone(kept.interfaces.get().primary_mac_address_id)

        # The run after it is clean too.
        later_runs = self.run_sync()
        self.assertEqual(len(later_runs), 1)
        for later in later_runs:
            later.refresh_from_db()
            self.assertEqual(int(later.failed_change_count or 0), 0)
        self.assertTrue(VirtualMachine.objects.filter(name="app-02").exists())

    def test_the_tenant_backfill_covers_what_a_run_made_and_its_delete_still_works(
        self,
    ):
        # An install that ran VMware before tenancy: the rows exist with no tenant.
        from forward_netbox.utilities import tenancy

        self.run_sync()
        vm = VirtualMachine.objects.get(name="app-01")
        ip = IPAddress.objects.get(address="10.0.0.5/32")
        for model in (VirtualMachine, IPAddress, Cluster, Device):
            model.objects.update(tenant=None)

        leftovers = tenancy.backfill_source(self.sync.source)

        self.assertNotIn("ipam.ipaddress", leftovers)
        ip.refresh_from_db()
        self.assertEqual(ip.tenant_id, self.sync.source.tenant_id)
        self.forward.answers["vms"] = [
            row for row in self.forward.answers["vms"] if row["name"] != "app-01"
        ]
        self.run_sync()
        self.assertFalse(VirtualMachine.objects.filter(pk=vm.pk).exists())
        self.assertFalse(IPAddress.objects.filter(pk=ip.pk).exists())

    def test_a_vm_removal_works_without_a_backfill_once_the_log_has_aged_out(self):
        from core.models import ObjectChange

        self.run_sync()
        vm = VirtualMachine.objects.get(name="app-01")
        ip_pk = IPAddress.objects.get(address="10.0.0.5/32").pk
        for model in (VirtualMachine, IPAddress, Cluster, Device):
            model.objects.update(tenant=None)
        ObjectChange.objects.all().delete()
        self.forward.answers["vms"] = [
            row for row in self.forward.answers["vms"] if row["name"] != "app-01"
        ]

        self.run_sync()

        self.assertFalse(VirtualMachine.objects.filter(pk=vm.pk).exists())
        self.assertFalse(IPAddress.objects.filter(pk=ip_pk).exists())

    def test_the_backfill_and_delete_work_after_the_change_log_has_aged_out(self):
        # NetBox prunes the change log, so an older install cannot prove its rows.
        from core.models import ObjectChange

        from forward_netbox.utilities import tenancy

        self.run_sync()
        vm = VirtualMachine.objects.get(name="app-01")
        ip = IPAddress.objects.get(address="10.0.0.5/32")
        for model in (VirtualMachine, IPAddress, Cluster, Device):
            model.objects.update(tenant=None)
        ObjectChange.objects.all().delete()

        tenancy.backfill_source(self.sync.source)
        self.forward.answers["vms"] = [
            row for row in self.forward.answers["vms"] if row["name"] != "app-01"
        ]
        self.run_sync()

        self.assertFalse(VirtualMachine.objects.filter(pk=vm.pk).exists())
        self.assertFalse(IPAddress.objects.filter(pk=ip.pk).exists())
