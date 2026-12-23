# Wiring tests for the VMware sync, written from the live row shape
# that the shipped virtual machine query returns. Not a sealed file: it extends
# S03-S08 with the shape the sealed tests do not cover (one VM per name across several
# NIC rows, the ESXi switch row each VM sits under, unnamed rows on the vCenter device).
import importlib.util
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
_LOADED = []


def _module():
    if _LOADED:
        return _LOADED[0]
    path = ROOT / "forward_netbox" / "utilities" / "sync_vmware.py"
    spec = importlib.util.spec_from_file_location("sync_vmware_wiring", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    _LOADED.append(module)
    return module


# Exact keys the shipped forward_vmware_virtual_machines.nqe select returns:
# device, name, macAddress, addresses. Names are None or "" when Forward has none.
def _vm_row(device, name, mac, addresses):
    return {"device": device, "name": name, "macAddress": mac, "addresses": addresses}


class VirtualMachineShapeTest(unittest.TestCase):
    def test_one_vm_per_name_across_several_nic_rows(self):
        module = _module()
        rows = [
            _vm_row(
                "esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01", ["10.0.0.5"]
            ),
            _vm_row(
                "esx07.lab.local_dvs-a",
                "app-01",
                "00:50:56:aa:bb:02",
                ["10.0.0.5", "10.0.1.5"],
            ),
            _vm_row("esx07.lab.local_dvs-a", "app-01", "00:50:56:aa:bb:03", []),
        ]
        vms, skipped = module.build_vms(rows)
        self.assertEqual(skipped, 0)
        self.assertEqual([vm["name"] for vm in vms], ["app-01"])
        self.assertEqual(
            vms[0]["macs"],
            ["00:50:56:aa:bb:01", "00:50:56:aa:bb:02", "00:50:56:aa:bb:03"],
        )
        self.assertEqual(vms[0]["addresses"], ["10.0.0.5", "10.0.1.5"])

    def test_each_vm_keeps_the_switch_row_it_sits_under(self):
        module = _module()
        rows = [
            _vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01", []),
            _vm_row("esx08.lab.local_vSwitch0", "db-01", "00:50:56:aa:bb:04", []),
        ]
        vms, _ = module.build_vms(rows)
        by_name = {vm["name"]: vm for vm in vms}
        self.assertEqual(by_name["app-01"]["devices"], ["esx07.lab.local_vSwitch0"])
        self.assertEqual(by_name["db-01"]["devices"], ["esx08.lab.local_vSwitch0"])

    def test_unnamed_rows_on_the_vcenter_device_are_counted_not_created(self):
        module = _module()
        rows = [
            _vm_row("vc01", None, "00:50:56:aa:bb:05", ["10.0.0.9"]),
            _vm_row("vc01", "", "00:50:56:aa:bb:06", []),
            _vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01", []),
        ]
        vms, skipped = module.build_vms(rows)
        self.assertEqual([vm["name"] for vm in vms], ["app-01"])
        self.assertEqual(skipped, 2)

    def test_a_name_seen_twice_is_not_counted_as_skipped(self):
        module = _module()
        rows = [
            _vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01", []),
            _vm_row("esx07.lab.local_dvs-a", "app-01", "00:50:56:aa:bb:02", []),
        ]
        _, skipped = module.build_vms(rows)
        self.assertEqual(skipped, 0)


class VirtualMachineQueryTest(unittest.TestCase):
    def test_the_vm_query_reads_only_esxi_switch_rows(self):
        source = (
            ROOT / "forward_netbox" / "queries" / "forward_vmware_virtual_machines.nqe"
        ).read_text(encoding="utf-8")
        self.assertIn("where device.platform.os == OS.ESXI", source)


# Live shape of the shipped hosts query: name, vendor, os and the ESXi host names
# Forward holds on the device (device.system.hostNames). The device name is
# `<host>_<vswitch>` with no vCenter prefix, so only hostNames can say where the
# split is. A row whose name matches no hostName is unmatched, never guessed.
class EsxHostMatchTest(unittest.TestCase):
    def _row(self, name, host_names):
        return {"name": name, "vendor": "VMWARE", "os": "ESXI", "hostNames": host_names}

    def test_the_host_is_the_host_name_the_row_starts_with(self):
        module = _module()
        rows = [self._row("esx07.lab.local_vSwitch0", ["esx07.lab.local"])]
        hosts, unmatched = module.match_esx_hosts(rows)
        self.assertEqual(unmatched, [])
        self.assertEqual(hosts, [{"host": "esx07.lab.local", "vswitch": "vSwitch0"}])

    def test_the_longest_matching_host_name_wins(self):
        module = _module()
        rows = [self._row("esx.lab_dvs-a", ["esx", "esx.lab"])]
        hosts, _ = module.match_esx_hosts(rows)
        self.assertEqual(hosts[0]["host"], "esx.lab")
        self.assertEqual(hosts[0]["vswitch"], "dvs-a")

    def test_a_name_with_underscores_in_the_host_is_still_split_by_host_name(self):
        module = _module()
        rows = [self._row("esx_07_vSwitch0", ["esx_07"])]
        hosts, unmatched = module.match_esx_hosts(rows)
        self.assertEqual(unmatched, [])
        self.assertEqual(hosts[0]["host"], "esx_07")

    def test_a_row_with_no_matching_host_name_is_unmatched_not_guessed(self):
        module = _module()
        rows = [self._row("odd_name", ["esx07.lab.local"])]
        hosts, unmatched = module.match_esx_hosts(rows)
        self.assertEqual(hosts, [])
        self.assertEqual(unmatched, ["odd_name"])

    def test_a_row_with_no_host_name_at_all_is_unmatched(self):
        module = _module()
        hosts, unmatched = module.match_esx_hosts([self._row("esx07_vSwitch0", None)])
        self.assertEqual(hosts, [])
        self.assertEqual(unmatched, ["esx07_vSwitch0"])

    def test_switch_rows_of_one_host_group_to_one_host(self):
        module = _module()
        rows = [
            self._row("esx07.lab.local_vSwitch0", ["esx07.lab.local"]),
            self._row("esx07.lab.local_dvs-a", ["esx07.lab.local"]),
        ]
        hosts, _ = module.match_esx_hosts(rows)
        self.assertEqual([h["host"] for h in hosts], ["esx07.lab.local"])


class ClusterMembershipTest(unittest.TestCase):
    def test_hosts_join_the_cluster_only_when_there_is_exactly_one_vcenter(self):
        module = _module()
        hosts = [{"host": "esx07.lab.local", "vswitch": "vSwitch0"}]
        self.assertEqual(module.cluster_for_hosts([{"name": "vc01"}]), "vc01")
        self.assertIsNone(
            module.cluster_for_hosts([{"name": "vc01"}, {"name": "vc02"}])
        )
        self.assertIsNone(module.cluster_for_hosts([]))
        self.assertEqual(hosts[0]["host"], "esx07.lab.local")


# The planning layer: real NQE-shaped rows in, the plan out. Writes nothing.
def _cluster_row(name):
    return {"name": name, "vendor": "VMWARE", "os": "OTHER"}


class PlanTest(unittest.TestCase):
    def test_vms_join_the_cluster_only_when_there_is_exactly_one_vcenter(self):
        module = _module()
        vm_rows = [
            _vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01", [])
        ]
        host_rows = [
            {
                "name": "esx07.lab.local_vSwitch0",
                "vendor": "VMWARE",
                "os": "ESXI",
                "hostNames": ["esx07.lab.local"],
            }
        ]
        one = module.plan_vmware(
            enabled=True,
            cluster_rows=[_cluster_row("vc01")],
            host_rows=host_rows,
            vm_rows=vm_rows,
        )
        self.assertEqual([vm["cluster"] for vm in one["vms"]], ["vc01"])
        two = module.plan_vmware(
            enabled=True,
            cluster_rows=[_cluster_row("vc01"), _cluster_row("vc02")],
            host_rows=host_rows,
            vm_rows=vm_rows,
        )
        self.assertEqual(two["vms"], [])
        self.assertEqual(two["counts"]["vms_without_cluster"], 1)

    def test_unnamed_rows_are_counted_and_no_vm_is_created_for_them(self):
        module = _module()
        vm_rows = [
            _vm_row("vc01", None, "00:50:56:aa:bb:05", ["10.0.0.9"]),
            _vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01", []),
        ]
        plan = module.plan_vmware(
            enabled=True,
            cluster_rows=[_cluster_row("vc01")],
            host_rows=[],
            vm_rows=vm_rows,
        )
        self.assertEqual([vm["name"] for vm in plan["vms"]], ["app-01"])
        self.assertEqual(plan["counts"]["unnamed_vm_rows"], 1)

    def test_unmatched_and_unassigned_hosts_are_counted(self):
        module = _module()
        host_rows = [
            {
                "name": "esx07.lab.local_vSwitch0",
                "vendor": "VMWARE",
                "os": "ESXI",
                "hostNames": ["esx07.lab.local"],
            },
            {
                "name": "orphan_vSwitch0",
                "vendor": "VMWARE",
                "os": "ESXI",
                "hostNames": [],
            },
        ]
        plan = module.plan_vmware(
            enabled=True,
            cluster_rows=[_cluster_row("vc01"), _cluster_row("vc02")],
            host_rows=host_rows,
            vm_rows=[],
        )
        self.assertEqual(plan["counts"]["unmatched_esx_rows"], 1)
        self.assertEqual(plan["counts"]["unassigned_hosts"], 1)

    def test_an_interface_is_named_from_its_mac_and_keyed_by_vm_and_mac(self):
        # Forward gives no interface name: the interface is `nic-<mac>`, the MAC
        # without separators, lowercase, one per virtual machine and MAC.
        module = _module()
        vm_rows = [
            _vm_row(
                "esx07.lab.local_vSwitch0", "app-01", "00:50:56:AA:BB:01", ["10.0.0.5"]
            ),
            _vm_row(
                "esx07.lab.local_dvs-a", "app-01", "00:50:56:aa:bb:01", ["10.0.1.5"]
            ),
            _vm_row("esx07.lab.local_dvs-a", "app-01", "0050.56aa.bb02", []),
        ]
        plan = module.plan_vmware(
            enabled=True,
            cluster_rows=[_cluster_row("vc01")],
            host_rows=[],
            vm_rows=vm_rows,
        )
        by_name = {
            interface["interface"]: interface for interface in plan["interfaces"]
        }
        self.assertEqual(sorted(by_name), ["nic-005056aabb01", "nic-005056aabb02"])
        self.assertEqual(by_name["nic-005056aabb01"]["name"], "app-01")
        self.assertEqual(by_name["nic-005056aabb01"]["macAddress"], "00:50:56:aa:bb:01")
        self.assertEqual(
            by_name["nic-005056aabb01"]["addresses"], ["10.0.0.5", "10.0.1.5"]
        )
        self.assertEqual(by_name["nic-005056aabb01"]["cluster"], "vc01")

    def test_a_nic_without_a_usable_mac_gets_no_interface_and_is_counted(self):
        module = _module()
        vm_rows = [
            _vm_row("esx07.lab.local_vSwitch0", "app-01", None, ["10.0.0.5"]),
            _vm_row("esx07.lab.local_vSwitch0", "app-01", "not-a-mac", []),
            _vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01", []),
        ]
        plan = module.plan_vmware(
            enabled=True,
            cluster_rows=[_cluster_row("vc01")],
            host_rows=[],
            vm_rows=vm_rows,
        )
        self.assertEqual(
            [i["interface"] for i in plan["interfaces"]], ["nic-005056aabb01"]
        )
        self.assertEqual(plan["counts"]["vm_nics_without_mac"], 2)

    def test_no_interface_for_a_vm_that_cannot_be_placed_but_it_stays_seen(self):
        # Two vCenters: no VM or interface is created, and none is a removal.
        module = _module()
        vm_rows = [
            _vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01", [])
        ]
        plan = module.plan_vmware(
            enabled=True,
            cluster_rows=[_cluster_row("vc01"), _cluster_row("vc02")],
            host_rows=[],
            vm_rows=vm_rows,
        )
        self.assertEqual(plan["interfaces"], [])
        self.assertEqual(plan["seen_vms"], ["app-01"])
        self.assertIn(
            ("app-01", "nic-005056aabb01"), set(map(tuple, plan["seen_interfaces"]))
        )

    def test_switch_off_plans_nothing_even_with_rows_present(self):
        module = _module()
        plan = module.plan_vmware(
            enabled=False,
            cluster_rows=[_cluster_row("vc01")],
            host_rows=[],
            vm_rows=[
                _vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01", [])
            ],
        )
        self.assertEqual(plan["clusters"], [])
        self.assertEqual(plan["vms"], [])


# ESXi hosts become NetBox devices (owner, 2026-12-08: "whatever is native to the
# NetBox model"). The hosts query row as the shipped select returns it: name,
# vendor, os, hostNames, and the site the device sync derives for that device
# (site, site_slug, through the same site rules).
def _esx_row(name, host_names, site="dc1", site_slug=None):
    return {
        "name": name,
        "vendor": "VMWARE",
        "os": "ESXI",
        "hostNames": host_names,
        "site": site,
        "site_slug": site_slug if site_slug is not None else site,
    }


class HostPlanTest(unittest.TestCase):
    def _plan(self, host_rows, clusters=("vc01",), vm_rows=()):
        return _module().plan_vmware(
            enabled=True,
            cluster_rows=[_cluster_row(name) for name in clusters],
            host_rows=host_rows,
            vm_rows=list(vm_rows),
        )

    def test_one_host_per_physical_host_with_its_site_and_the_single_vcenter(self):
        plan = self._plan(
            [
                _esx_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"]),
                _esx_row("esx07.lab.local_dvs-a", ["esx07.lab.local"]),
                _esx_row("esx08.lab.local_vSwitch0", ["esx08.lab.local"], site="dc2"),
            ]
        )
        self.assertEqual(
            plan["hosts"],
            [
                {
                    "name": "esx07.lab.local",
                    "site": "dc1",
                    "site_slug": "dc1",
                    "cluster": "vc01",
                },
                {
                    "name": "esx08.lab.local",
                    "site": "dc2",
                    "site_slug": "dc2",
                    "cluster": "vc01",
                },
            ],
        )
        self.assertEqual(plan["seen_hosts"], ["esx07.lab.local", "esx08.lab.local"])

    def test_with_two_vcenters_or_none_a_host_has_no_cluster(self):
        rows = [_esx_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"])]
        for clusters in ((), ("vc01", "vc02")):
            plan = self._plan(rows, clusters=clusters)
            self.assertEqual([h["cluster"] for h in plan["hosts"]], [None])

    def test_a_host_seen_under_two_sites_is_held_not_guessed(self):
        plan = self._plan(
            [
                _esx_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"], site="dc1"),
                _esx_row("esx07.lab.local_dvs-a", ["esx07.lab.local"], site="dc2"),
            ]
        )
        self.assertEqual(plan["hosts"], [])
        self.assertEqual(plan["counts"]["hosts_conflicting"], 1)
        # Still in Forward: held, never a removal.
        self.assertEqual(plan["seen_hosts"], ["esx07.lab.local"])

    def test_a_host_without_a_site_is_held(self):
        plan = self._plan(
            [
                _esx_row(
                    "esx07.lab.local_vSwitch0",
                    ["esx07.lab.local"],
                    site="",
                    site_slug="",
                )
            ]
        )
        self.assertEqual(plan["hosts"], [])
        self.assertEqual(plan["counts"]["hosts_conflicting"], 1)

    def test_a_vm_names_its_host_only_when_its_rows_sit_on_one_host(self):
        host_rows = [
            _esx_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"]),
            _esx_row("esx08.lab.local_vSwitch0", ["esx08.lab.local"]),
        ]
        vm_rows = [
            _vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01", []),
            _vm_row("esx07.lab.local_vSwitch0", "db-01", "00:50:56:aa:bb:02", []),
            _vm_row("esx08.lab.local_vSwitch0", "db-01", "00:50:56:aa:bb:03", []),
            _vm_row("unknown_vSwitch0", "web-01", "00:50:56:aa:bb:04", []),
        ]
        plan = self._plan(host_rows, vm_rows=vm_rows)
        hosts = {vm["name"]: vm["host"] for vm in plan["vms"]}
        self.assertEqual(
            hosts, {"app-01": "esx07.lab.local", "db-01": None, "web-01": None}
        )

    def test_a_vm_on_a_held_host_names_no_host(self):
        host_rows = [
            _esx_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"], site="dc1"),
            _esx_row("esx07.lab.local_dvs-a", ["esx07.lab.local"], site="dc2"),
        ]
        vm_rows = [
            _vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01", [])
        ]
        plan = self._plan(host_rows, vm_rows=vm_rows)
        self.assertEqual([vm["host"] for vm in plan["vms"]], [None])

    def test_the_hosts_query_returns_the_device_sync_site(self):
        source = (
            ROOT / "forward_netbox" / "queries" / "forward_vmware_hosts.nqe"
        ).read_text(encoding="utf-8")
        devices = (
            ROOT / "forward_netbox" / "queries" / "forward_devices.nqe"
        ).read_text(encoding="utf-8")
        self.assertIn("deviceSiteNameRules(device, site_rules)", devices)
        self.assertIn("deviceSiteNameRules(device, site_rules)", source)
        self.assertIn("site_slug: slugify(site_name)", source)


class RemovalGateTest(unittest.TestCase):
    EXISTING = [
        {"name": "a", "owned": True},
        {"name": "b", "owned": True},
        {"name": "p", "owned": False},
    ]

    def test_a_complete_result_with_the_switch_on_removes_only_owned_missing(self):
        module = _module()
        self.assertEqual(
            module.plan_vmware_removals(
                self.EXISTING, seen_names={"a"}, complete=True, enabled=True
            ),
            ["b"],
        )

    def test_a_partial_or_unmeasured_result_removes_nothing(self):
        module = _module()
        for complete in (False, None):
            self.assertEqual(
                module.plan_vmware_removals(
                    self.EXISTING, seen_names=set(), complete=complete, enabled=True
                ),
                [],
            )

    def test_the_switch_off_removes_nothing_even_on_a_complete_result(self):
        module = _module()
        self.assertEqual(
            module.plan_vmware_removals(
                self.EXISTING, seen_names=set(), complete=True, enabled=False
            ),
            [],
        )

    def test_only_the_vmware_models_on_a_complete_result_with_the_switch_on(self):
        module = _module()
        for model in (
            "virtualization.cluster",
            "virtualization.virtualmachine",
            "virtualization.vminterface",
        ):
            self.assertTrue(
                module.vmware_removals_allowed(model, enabled=True, complete=True)
            )
            self.assertFalse(
                module.vmware_removals_allowed(model, enabled=False, complete=True)
            )
            for complete in (False, None, "yes"):
                self.assertFalse(
                    module.vmware_removals_allowed(
                        model, enabled=True, complete=complete
                    )
                )
        self.assertFalse(
            module.vmware_removals_allowed("dcim.device", enabled=True, complete=True)
        )


class MacTest(unittest.TestCase):
    def test_mac_forms_normalize_to_twelve_lowercase_digits(self):
        module = _module()
        for value in (
            "00:50:56:AA:BB:01",
            "00-50-56-aa-bb-01",
            "0050.56aa.bb01",
            "005056aabb01",
        ):
            self.assertEqual(module.normalize_mac(value), "005056aabb01")

    def test_anything_else_is_not_a_mac(self):
        module = _module()
        for value in (
            None,
            "",
            "00:50:56:aa:bb",
            "00:50:56:aa:bb:01:02",
            "zz:50:56:aa:bb:01",
        ):
            self.assertIsNone(module.normalize_mac(value))


class VmwareSourcesAgreeTest(unittest.TestCase):
    def test_the_apply_module_names_the_context_copy_tag_the_copies_use(self):
        # sync_vmware_apply names the slug instead of importing it (import cycle);
        # the two must stay equal or the VM address lookup would see copies.
        import re

        utilities = ROOT / "forward_netbox" / "utilities"
        pattern = r'^{}\s*=\s*"([^"]+)"'
        copies = re.search(
            pattern.format("CONTEXT_COPY_TAG_SLUG"),
            (utilities / "context_ip_copies.py").read_text(),
            re.M,
        )
        apply = re.search(
            pattern.format("_CONTEXT_COPY_TAG_SLUG"),
            (utilities / "sync_vmware_apply.py").read_text(),
            re.M,
        )
        self.assertIsNotNone(copies)
        self.assertIsNotNone(apply)
        self.assertEqual(copies.group(1), apply.group(1))

    def test_the_device_adapter_names_the_vmware_tag_choices_defines(self):
        import re

        choices = re.search(
            r'^FORWARD_VMWARE_TAG_SLUG\s*=\s*"([^"]+)"',
            (ROOT / "forward_netbox" / "choices.py").read_text(),
            re.M,
        )
        adapter = re.search(
            r'^_VMWARE_TAG_SLUG\s*=\s*"([^"]+)"',
            (ROOT / "forward_netbox" / "utilities" / "sync_device.py").read_text(),
            re.M,
        )
        self.assertIsNotNone(choices)
        self.assertIsNotNone(adapter)
        self.assertEqual(choices.group(1), adapter.group(1))


class MeasuredResultTest(unittest.TestCase):
    """B2: only a result from completely collected devices removes anything."""

    def _plan(self, collected=(True, True, True)):
        cluster = dict(_cluster_row("vc01"), collected=collected[0])
        host = dict(
            _esx_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"]),
            collected=collected[1],
        )
        vm = dict(
            _vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01", []),
            collected=collected[2],
        )
        return _module().plan_vmware(
            enabled=True, cluster_rows=[cluster], host_rows=[host], vm_rows=[vm]
        )

    def test_every_row_collected_and_every_query_answered_is_measured(self):
        module = _module()
        plan = self._plan()
        self.assertEqual(plan["counts"]["uncollected_rows"], 0)
        self.assertTrue(module.vmware_result_measured(plan, queries_answered=True))
        self.assertFalse(module.vmware_result_measured(plan, queries_answered=False))

    def test_one_uncollected_vcenter_host_or_vm_row_unmeasures_the_result(self):
        module = _module()
        for index in range(3):
            collected = [True, True, True]
            collected[index] = False
            plan = self._plan(tuple(collected))
            self.assertEqual(plan["counts"]["uncollected_rows"], 1)
            self.assertFalse(module.vmware_result_measured(plan, queries_answered=True))

    def test_a_row_without_the_collected_field_counts_as_uncollected(self):
        plan = _module().plan_vmware(
            enabled=True,
            cluster_rows=[_cluster_row("vc01")],
            host_rows=[],
            vm_rows=[],
        )
        self.assertEqual(plan["counts"]["uncollected_rows"], 1)

    def test_an_uncollected_row_of_a_separately_queried_interface_map_counts(self):
        # When the VM interface map runs a query of its own, its rows say what
        # is gone for interfaces; an uncollected one must unmeasure the result.
        module = _module()
        interface = dict(
            _vm_row("esx07.lab.local_vSwitch0", "app-01", "00:50:56:aa:bb:01", []),
            collected=False,
        )
        plan = module.plan_vmware(
            enabled=True,
            cluster_rows=[dict(_cluster_row("vc01"), collected=True)],
            host_rows=[
                dict(
                    _esx_row("esx07.lab.local_vSwitch0", ["esx07.lab.local"]),
                    collected=True,
                )
            ],
            vm_rows=[dict(interface, collected=True)],
            interface_rows=[interface],
        )
        self.assertEqual(plan["counts"]["uncollected_rows"], 1)
        self.assertFalse(module.vmware_result_measured(plan, queries_answered=True))

    def test_the_queries_return_the_collection_status(self):
        queries = ROOT / "forward_netbox" / "queries"
        for name in (
            "forward_vmware_clusters.nqe",
            "forward_vmware_hosts.nqe",
            "forward_vmware_virtual_machines.nqe",
        ):
            source = (queries / name).read_text(encoding="utf-8")
            self.assertIn(
                "collected: device.snapshotInfo.result == "
                "DeviceSnapshotResult.completed",
                source,
                name,
            )


class RemovalBrakeTest(unittest.TestCase):
    def test_an_empty_result_removes_nothing(self):
        self.assertEqual(
            _module().bounded_removals(["a"], owned_count=1, seen_count=0),
            ([], "empty"),
        )

    def test_a_large_share_missing_at_once_is_refused(self):
        missing = [f"vm-{i}" for i in range(20)]
        self.assertEqual(
            _module().bounded_removals(missing, owned_count=40, seen_count=20),
            ([], "brake"),
        )

    def test_below_the_row_floor_or_the_share_removals_go_ahead(self):
        module = _module()
        few = [f"vm-{i}" for i in range(19)]
        self.assertEqual(
            module.bounded_removals(few, owned_count=19, seen_count=1), (few, None)
        )
        many = [f"vm-{i}" for i in range(20)]
        self.assertEqual(
            module.bounded_removals(many, owned_count=100, seen_count=80),
            (many, None),
        )

    def test_the_brake_matches_the_other_removal_producers(self):
        import re

        utilities = ROOT / "forward_netbox" / "utilities"
        shared = (utilities / "full_removal_reconciliation.py").read_text()
        own = (utilities / "sync_vmware.py").read_text()
        for name in ("MAX_REMOVAL_PERCENT", "MIN_REMOVAL_ROWS"):
            theirs = re.search(rf"^{name}\s*=\s*(\d+)", shared, re.M)
            mine = re.search(rf"^_{name}\s*=\s*(\d+)", own, re.M)
            self.assertIsNotNone(theirs, name)
            self.assertIsNotNone(mine, name)
            self.assertEqual(theirs.group(1), mine.group(1), name)


class HostTagPinTest(unittest.TestCase):
    def test_the_device_name_lookup_names_the_vmware_tag_choices_defines(self):
        import re

        choices = re.search(
            r'^FORWARD_VMWARE_TAG_SLUG\s*=\s*"([^"]+)"',
            (ROOT / "forward_netbox" / "choices.py").read_text(),
            re.M,
        )
        primitives = re.search(
            r'^VMWARE_HOST_TAG_SLUG\s*=\s*"([^"]+)"',
            (ROOT / "forward_netbox" / "utilities" / "sync_primitives.py").read_text(),
            re.M,
        )
        self.assertIsNotNone(choices)
        self.assertIsNotNone(primitives)
        self.assertEqual(choices.group(1), primitives.group(1))

    def test_the_literal_host_tag_in_other_device_paths_is_the_vmware_tag(self):
        import re

        choices = re.search(
            r'^FORWARD_VMWARE_TAG_SLUG\s*=\s*"([^"]+)"',
            (ROOT / "forward_netbox" / "choices.py").read_text(),
            re.M,
        ).group(1)
        utilities = ROOT / "forward_netbox" / "utilities"
        for name in ("fast_baseline_models.py", "stale_row_cleanup.py"):
            found = re.findall(
                r'exclude\(\s*tags__slug="([^"]+)"', (utilities / name).read_text()
            )
            self.assertIn(choices, found, name)

    def test_the_apply_module_owner_prefix_matches_the_owner_tag(self):
        import re

        prefix = re.search(
            r'^_OWNER_TAG_PREFIX\s*=\s*"([^"]+)"',
            (
                ROOT / "forward_netbox" / "utilities" / "sync_vmware_apply.py"
            ).read_text(),
            re.M,
        )
        self.assertIsNotNone(prefix)
        self.assertEqual(_module().vmware_owner_tag_slug(12), f"{prefix.group(1)}12")


class OwnerTagTest(unittest.TestCase):
    def test_each_sync_has_its_own_owner_tag(self):
        module = _module()
        self.assertEqual(module.vmware_owner_tag_slug(7), "forward-vmware-sync-7")
        self.assertNotEqual(
            module.vmware_owner_tag_slug(7), module.vmware_owner_tag_slug(8)
        )


class PrefixedHostShapeTest(unittest.TestCase):
    """A second name shape, seen on a Forward 26.12 server with a simulated
    vCenter: `<vcenter>_<host>_<vswitch>`, with V exactly a vCenter row's name
    and H one of the row's host names. Never split on `_`, never guessed."""

    def _row(self, name, host_names):
        return {"name": name, "vendor": "VMWARE", "os": "ESXI", "hostNames": host_names}

    def test_a_prefixed_row_matches_its_vcenter_and_host(self):
        rows = [self._row("vc-a_esx1_vSwitch0", ["esx1", "esx1.netlab"])]
        hosts, unmatched = _module().match_esx_rows(rows, vcenters=["vc-a"])
        self.assertEqual(unmatched, [])
        self.assertEqual(
            hosts,
            [{"host": "esx1.netlab", "vcenter": "vc-a", "vswitch": "vSwitch0"}],
        )

    def test_one_physical_host_is_one_device_name_in_both_shapes(self):
        module = _module()
        for host_names in (["esx1", "esx1.netlab"], ["esx1.netlab", "esx1"]):
            rows = [
                self._row("esx1.netlab_vSwitch0", host_names),
                self._row("vc-a_esx1_vSwitch1", host_names),
                self._row("esx1_vSwitch2", host_names),
            ]
            hosts, unmatched = module.match_esx_rows(rows, vcenters=["vc-a"])
            self.assertEqual(unmatched, [])
            self.assertEqual({h["host"] for h in hosts}, {"esx1.netlab"})

    def test_underscores_in_the_vcenter_and_the_host_are_not_split(self):
        rows = [self._row("vc_east_esx_1_vs0", ["esx_1"])]
        hosts, unmatched = _module().match_esx_rows(rows, vcenters=["vc_east"])
        self.assertEqual(unmatched, [])
        self.assertEqual(
            hosts, [{"host": "esx_1", "vcenter": "vc_east", "vswitch": "vs0"}]
        )

    def test_a_row_read_two_ways_is_unmatched(self):
        # `vc_esx1` as a host name (no prefix) or vCenter `vc` + host `esx1`.
        rows = [self._row("vc_esx1_vs0", ["vc_esx1", "esx1"])]
        hosts, unmatched = _module().match_esx_rows(rows, vcenters=["vc"])
        self.assertEqual(hosts, [])
        self.assertEqual(unmatched, ["vc_esx1_vs0"])

    def test_a_prefix_that_is_not_a_vcenter_row_is_unmatched(self):
        rows = [self._row("vc-z_esx1_vs0", ["esx1"])]
        hosts, unmatched = _module().match_esx_rows(rows, vcenters=["vc-a"])
        self.assertEqual(hosts, [])
        self.assertEqual(unmatched, ["vc-z_esx1_vs0"])

    def test_a_shared_alias_never_merges_two_hosts(self):
        rows = [
            self._row("esx1_vSwitch0", ["esx1", "localhost.localdomain"]),
            self._row("esx2_vSwitch0", ["esx2", "localhost.localdomain"]),
        ]
        hosts, unmatched = _module().match_esx_rows(rows)
        self.assertEqual(unmatched, [])
        self.assertEqual(sorted(h["host"] for h in hosts), ["esx1", "esx2"])

    def test_a_host_in_both_shapes_reports_its_prefixed_vcenter(self):
        names = ["esx1", "esx1.netlab"]
        for rows in (
            [
                self._row("esx1.netlab_vSwitch0", names),
                self._row("vc-a_esx1_vSwitch1", names),
            ],
            [
                self._row("vc-a_esx1_vSwitch1", names),
                self._row("esx1.netlab_vSwitch0", names),
            ],
        ):
            hosts, _ = _module().match_esx_rows(rows, vcenters=["vc-a"])
            self.assertEqual(
                [(h["host"], h["vcenter"]) for h in hosts], [("esx1.netlab", "vc-a")]
            )

    def test_only_the_reading_that_fits_counts(self):
        rows = [self._row("vc_a_esx1_vs0", ["esx1"])]
        hosts, unmatched = _module().match_esx_rows(rows, vcenters=["vc", "vc_a"])
        # `vc` + host `a_esx1`? not a host name; `vc_a` + `esx1` is the only
        # reading, so it matches.
        self.assertEqual(unmatched, [])
        self.assertEqual(hosts[0]["vcenter"], "vc_a")


def _prefixed(name, host_names, site="dc1"):
    return dict(_esx_row(name, host_names, site=site), collected=True)


class PrefixedPlacementTest(unittest.TestCase):
    def _plan(self, host_rows, clusters, vm_rows=()):
        return _module().plan_vmware(
            enabled=True,
            cluster_rows=[_cluster_row(name) for name in clusters],
            host_rows=host_rows,
            vm_rows=list(vm_rows),
        )

    def test_with_several_vcenters_a_prefixed_host_joins_its_vcenter(self):
        plan = self._plan(
            [
                _prefixed("vc-a_esx1_vSwitch0", ["esx1"]),
                _prefixed("vc-b_esx2_vSwitch0", ["esx2"]),
                _prefixed("esx3_vSwitch0", ["esx3"]),
            ],
            clusters=("vc-a", "vc-b"),
        )
        clusters = {host["name"]: host["cluster"] for host in plan["hosts"]}
        self.assertEqual(clusters, {"esx1": "vc-a", "esx2": "vc-b", "esx3": None})
        self.assertEqual(plan["counts"]["unassigned_hosts"], 1)
        self.assertEqual(plan["counts"]["unmatched_esx_rows"], 0)

    def test_a_vm_on_a_prefixed_host_joins_that_vcenter(self):
        plan = self._plan(
            [
                _prefixed("vc-a_esx1_vSwitch0", ["esx1"]),
                _prefixed("vc-b_esx2_vSwitch0", ["esx2"]),
            ],
            clusters=("vc-a", "vc-b"),
            vm_rows=[
                _vm_row("vc-a_esx1_vSwitch0", "app-01", "00:50:56:aa:bb:01", []),
                _vm_row("vc-b_esx2_vSwitch0", "db-01", "00:50:56:aa:bb:02", []),
            ],
        )
        placed = {vm["name"]: (vm["cluster"], vm["host"]) for vm in plan["vms"]}
        self.assertEqual(
            placed, {"app-01": ("vc-a", "esx1"), "db-01": ("vc-b", "esx2")}
        )
        self.assertEqual(
            {i["name"]: i["cluster"] for i in plan["interfaces"]},
            {"app-01": "vc-a", "db-01": "vc-b"},
        )
        self.assertEqual(plan["counts"]["vms_without_cluster"], 0)

    def test_a_vm_on_an_unprefixed_row_of_a_prefixed_host_joins_its_vcenter(self):
        names = ["esx1", "esx1.netlab"]
        plan = self._plan(
            [
                _prefixed("vc-a_esx1_vSwitch0", names),
                _prefixed("esx1.netlab_vSwitch1", names),
            ],
            clusters=("vc-a", "vc-b"),
            vm_rows=[
                _vm_row("esx1.netlab_vSwitch1", "app-01", "00:50:56:aa:bb:01", [])
            ],
        )
        self.assertEqual(
            [(vm["cluster"], vm["host"]) for vm in plan["vms"]],
            [("vc-a", "esx1.netlab")],
        )

    def test_a_host_prefixed_by_two_vcenters_joins_neither(self):
        plan = self._plan(
            [
                _prefixed("vc-a_esx1_vSwitch0", ["esx1"]),
                _prefixed("vc-b_esx1_vSwitch1", ["esx1"]),
            ],
            clusters=("vc-a", "vc-b"),
        )
        self.assertEqual([h["cluster"] for h in plan["hosts"]], [None])
        self.assertEqual(plan["counts"]["unassigned_hosts"], 1)

    def test_an_unprefixed_host_keeps_the_exactly_one_vcenter_rule(self):
        plan = self._plan([_prefixed("esx3_vSwitch0", ["esx3"])], clusters=("vc-a",))
        self.assertEqual([h["cluster"] for h in plan["hosts"]], ["vc-a"])


class ShownParametersTest(unittest.TestCase):
    """The VMware switch shows on the source page and in the API, beside the
    masked parameters, without changing the model method a sealed test holds."""

    def test_the_switch_is_shown_as_set_and_absent_when_unset(self):
        module = _module()
        self.assertEqual(
            module.shown_vmware_parameters({"sync_vmware": True, "password": "x"}),
            {"sync_vmware": True},
        )
        self.assertEqual(
            module.shown_vmware_parameters({"sync_vmware": False}),
            {"sync_vmware": False},
        )
        self.assertEqual(module.shown_vmware_parameters({"password": "x"}), {})
        self.assertEqual(module.shown_vmware_parameters(None), {})

    def test_the_source_page_and_the_api_merge_it_into_the_masked_parameters(self):
        import re

        for path in ("forward_netbox/views.py", "forward_netbox/api/serializers.py"):
            text = (ROOT / path).read_text()
            self.assertRegex(
                text,
                re.compile(
                    r"\*\*instance\.get_masked_parameters\(\),\s*"
                    r"\*\*shown_vmware_parameters\(instance\.parameters\),"
                ),
                path,
            )


if __name__ == "__main__":
    unittest.main()
