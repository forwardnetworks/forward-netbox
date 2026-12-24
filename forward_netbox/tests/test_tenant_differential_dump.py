# What a single-tenant sync leaves behind, printed as one JSON line.
# `scripts/tenant_differential.py` runs this file on the tree before the change and on the
# tree after it and compares the two, so it must import nothing that only one of them has.
import json
import re

from django.apps import apps

from forward_netbox.tests import test_vmware_executor_run as scenario

MARK = "TENANT-DUMP:"
# Every field that identifies a row without a primary key, a timestamp or a tenant.
ROWS = {
    "dcim.site": ("name", "slug"),
    "dcim.device": (
        "name",
        "site__slug",
        "device_type__slug",
        "role__slug",
        "platform__slug",
        "status",
        "cluster__name",
    ),
    "dcim.interface": ("device__name", "name", "type"),
    "dcim.macaddress": ("mac_address",),
    "ipam.ipaddress": ("address", "status"),
    "virtualization.cluster": ("name", "type__slug"),
    "virtualization.virtualmachine": ("name", "cluster__name", "device__name"),
    "virtualization.vminterface": ("virtual_machine__name", "name"),
    "extras.tag": ("name", "slug"),
    "forward_netbox.forwardingestionissue": ("phase", "model", "message"),
    "forward_netbox.forwardadoptedrow": ("kind", "object_id"),
}


def snapshot():
    from core.models import ObjectChange

    rows = {}
    for label, fields in ROWS.items():
        try:
            model = apps.get_model(label)
        except LookupError:
            rows[label] = []
            continue
        rows[label] = sorted(
            re.sub(r"\d{5,}", "N", json.dumps(row, default=str))
            for row in model.objects.values_list(*fields)
        )
    changes = {}
    for app, model, action in ObjectChange.objects.values_list(
        "changed_object_type__app_label", "changed_object_type__model", "action"
    ):
        key = f"{app}.{model} {action}"
        changes[key] = changes.get(key, 0) + 1
    return {"rows": rows, "object_changes": changes}


class TenantDifferentialDumpTest(scenario.VmwareExecutorRunTest):
    def test_dump(self):
        self.run_sync()
        first = snapshot()
        self.forward.answers["vms"] = [
            row for row in self.forward.answers["vms"] if row["name"] != "app-01"
        ]
        self.run_sync()
        second = snapshot()
        self.assertTrue(first["rows"]["dcim.device"])
        self.assertNotEqual(first["rows"], second["rows"])
        print(MARK + json.dumps({"first": first, "second": second}, sort_keys=True))


# The scenario's own tests run from their own module.
for _name in dir(scenario.VmwareExecutorRunTest):
    if _name.startswith("test_") and _name != "test_dump":
        setattr(TenantDifferentialDumpTest, _name, None)
