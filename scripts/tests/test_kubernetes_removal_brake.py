# The Kubernetes removal brake holds sync-wide as well as per (cluster, model)
# (amended 2026-12-12). Pure module, no Django.
import importlib.util
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _module():
    path = ROOT / "forward_netbox/utilities/sync_kubernetes.py"
    spec = importlib.util.spec_from_file_location("sync_kubernetes_brake", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _estate(clusters, owned_each, kept_each):
    owned, addresses, measured = [], [], {}
    for c in range(clusters):
        cluster = f"k{c}"
        measured[cluster] = {"ipam.ipaddress": True}
        for n in range(owned_each):
            ip = f"10.{c}.0.{n + 1}"
            owned.append({"model": "ipam.ipaddress", "cluster": cluster, "key": ip})
            if n < kept_each:
                addresses.append({"cluster": cluster, "address": f"{ip}/32"})
    return owned, {"addresses": addresses, "measured": measured}


class SyncWideBrakeTest(unittest.TestCase):
    def test_many_small_clusters_cannot_remove_most_of_the_estate(self):
        # 10 clusters x 19 owned, each keeps 1: every cluster loses 18 (< 20),
        # but 180 of 190 measured objects (95%) would go. Refused whole.
        owned, plan = _estate(clusters=10, owned_each=19, kept_each=1)
        result = _module().plan_kubernetes_removals(owned, plan=plan)
        self.assertEqual(result["remove"], [])
        self.assertEqual(result["refused"], 180)

    def test_a_small_spread_removal_still_goes_through(self):
        # Each cluster loses 2 of 19: 20 of 190 (about 10.5%), under 30%.
        owned, plan = _estate(clusters=10, owned_each=19, kept_each=17)
        result = _module().plan_kubernetes_removals(owned, plan=plan)
        self.assertEqual(len(result["remove"]), 20)
        self.assertEqual(result["refused"], 0)


if __name__ == "__main__":
    unittest.main()
