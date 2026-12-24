# Guards on Kubernetes removals, driven through the code a sync runs. The removal brake
# also runs sync-wide, over every measured object the sync owns. These tests drive it
# through kubernetes_changes, the path a sync takes, with NetBox objects: the brake must
# see every cluster and model at once, and each removal must reach its own object (the
# same address may live in many clusters' VRFs).
from django.test import TestCase
from extras.models import Tag
from ipam.models import IPAddress
from ipam.models import VRF

from forward_netbox.tests import kubernetes_lab_fixtures as fx
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.utilities.sync_kubernetes import ADDRESS_MODEL
from forward_netbox.utilities.sync_kubernetes import PREFIX_MODEL
from forward_netbox.utilities.sync_kubernetes_fetch import kubernetes_changes

SYNC_ID = 4242
CLUSTERS = [f"lab{i}" for i in range(10)]
PER_CLUSTER = 19


def _owner_tags():
    tag, _ = Tag.objects.get_or_create(
        slug=fx.OWNER_TAG, defaults={"name": "Forward Kubernetes"}
    )
    owner, _ = Tag.objects.get_or_create(
        slug=fx.owner_tag_for(SYNC_ID),
        defaults={"name": f"Forward Kubernetes sync {SYNC_ID}"},
    )
    return tag, owner


def _address(i):
    return f"10.43.0.{i + 1}/32"


class SyncWideBrakeThroughChangesTest(TestCase):
    def setUp(self):
        tags = _owner_tags()
        for cluster in CLUSTERS:
            vrf = VRF.objects.create(name=f"k8s-{cluster}")
            vrf.tags.add(*tags)
            # The same addresses in every cluster's VRF, as k3s defaults give.
            for i in range(PER_CLUSTER):
                address = IPAddress.objects.create(address=_address(i), vrf=vrf)
                address.tags.add(*tags)

    def plan(self, kept_per_cluster):
        return {
            "clusters": list(CLUSTERS),
            "vrfs": [f"k8s-{cluster}" for cluster in CLUSTERS],
            "nodes": {},
            "prefixes": [],
            "addresses": [
                {
                    "cluster": cluster,
                    "vrf": f"k8s-{cluster}",
                    "address": _address(i),
                    "description": "",
                }
                for cluster in CLUSTERS
                for i in range(kept_per_cluster)
            ],
            "measured": {
                cluster: {PREFIX_MODEL: True, ADDRESS_MODEL: True}
                for cluster in CLUSTERS
            },
            "unmeasured": [],
            "counts": {"load_balancer_on_node_address": 0, "file_failures": 0},
        }

    def test_many_small_clusters_cannot_together_remove_most_of_the_estate(self):
        # Each cluster loses 18 of 19: under the 20-row minimum per group, but
        # 180 of 190 sync-wide, so the sync-wide brake refuses them all.
        _, deletes, counts = kubernetes_changes(self.plan(1), sync_id=SYNC_ID)
        self.assertEqual(deletes, [])
        self.assertEqual(counts["removals"], 0)
        self.assertGreaterEqual(counts["removals_held"], 180)

    def test_a_small_removal_reaches_each_clusters_own_object(self):
        # Each cluster loses its last address: 10 of 190, under every brake.
        _, deletes, counts = kubernetes_changes(
            self.plan(PER_CLUSTER - 1), sync_id=SYNC_ID
        )
        last = _address(PER_CLUSTER - 1)
        self.assertEqual(counts["removals"], len(CLUSTERS))
        self.assertEqual(
            sorted((d["vrf"], d["name"]) for d in deletes),
            sorted((f"k8s-{cluster}", last) for cluster in CLUSTERS),
        )


class PruneSparesKubernetesDevicesTest(TestCase):
    # The generic producers, scope prune included, refuse what carries
    # `forward-kubernetes`; only the Kubernetes step removes it.
    def setUp(self):
        from dcim.models import DeviceRole
        from dcim.models import DeviceType
        from dcim.models import Manufacturer
        from dcim.models import Site

        from forward_netbox.models import ForwardSource
        from forward_netbox.models import ForwardSync

        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="k8s-prune",
            type="saas",
            url="https://fwd.app",
            status="ready",
            parameters={"network_id": "net-1", "sync_kubernetes": True},
        )
        self.sync = ForwardSync.objects.create(
            name="k8s-prune-sync", source=source, parameters={}
        )
        self.site = Site.objects.create(name="lab", slug="lab")
        maker = Manufacturer.objects.create(name="Unknown", slug="unknown")
        self.type = DeviceType.objects.create(
            manufacturer=maker, model="K3s node", slug="k3s-node"
        )
        self.role = DeviceRole.objects.create(name="Node", slug="node")

    def device(self, name):
        from dcim.models import Device

        return Device.objects.create(
            name=name, site=self.site, device_type=self.type, role=self.role
        )

    def test_no_prune_deletes_a_device_the_kubernetes_step_tagged(self):
        from dcim.models import Device

        from forward_netbox.utilities.scope_reconciliation import (
            _delete_prunable_devices,
        )

        node = self.device("k8s2_k3s-server")
        node.tags.add(_owner_tags()[0])
        other = self.device("by-hand")
        deleted, _total, _tally, _blocked = _delete_prunable_devices(
            self.sync, [node.pk, other.pk]
        )
        self.assertNotIn(node.pk, deleted)
        self.assertTrue(Device.objects.filter(pk=node.pk).exists())
        # The backstop spares only the tagged device: the other one goes.
        self.assertIn(other.pk, deleted)
