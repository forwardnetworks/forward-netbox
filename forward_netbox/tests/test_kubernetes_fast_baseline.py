# The first sync into an empty NetBox (the fast baseline) applies rows through direct
# loaders that do not pass `ForwardApplyEngine`. The rule is that pods are never written
# on ANY apply path, so the fast baseline must skip and count flagged rows itself, and
# its row-shape contract must prove only the rows it will apply.
import re
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import SimpleTestCase
from django.test import TestCase

from forward_netbox.choices import FORWARD_SUPPORTED_MODELS
from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.utilities.branch_budget import BranchPlanItem
from forward_netbox.utilities.branch_budget import BranchWorkload
from forward_netbox.utilities.executor_base import ForwardExecutorBase
from forward_netbox.utilities.fast_baseline_models import (
    fast_baseline_workload_contract,
)
from forward_netbox.utilities.logging import SyncLogging
from forward_netbox.utilities.plan_item_apply import run_item_direct_to_main
from forward_netbox.utilities.query_registry import read_builtin_query_source

NODE = "k8s_node-1"
POD = "k8s_default_web-0"
POD_LINK = "default_web-0"


def _interface(device, name, *, pod):
    return {
        "kubernetes_pod": pod,
        "device": device,
        "name": name,
        "type": "other",
        "enabled": True,
    }


class KubernetesFastBaselineTest(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_user(username="k8s-fast-baseline")
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="k8s-fast-baseline-source",
            type="saas",
            url="https://fwd.app",
            parameters={"network_id": "net-1"},
        )
        parameters = {model: False for model in FORWARD_SUPPORTED_MODELS}
        parameters["dcim.interface"] = True
        self.sync = ForwardSync.objects.create(
            name="k8s-fast-baseline-sync",
            source=source,
            user=self.user,
            parameters={
                **parameters,
                "snapshot_id": "latestProcessed",
                "enable_bulk_orm": True,
                "enable_fast_baseline_load": True,
            },
        )

    def test_contract_proves_only_the_rows_the_fast_baseline_applies(self):
        # The pod's device row is flagged; its interface rows are flagged too.
        # A contract that read the flagged interface rows would find a device
        # the load never creates and turn the fast baseline off (or, worse,
        # prove rows the loader then fails on).
        workloads = [
            BranchWorkload(
                model_string="dcim.device",
                label="devices",
                upsert_rows=[{"name": NODE}],
            ),
            BranchWorkload(
                model_string="dcim.interface",
                label="interfaces",
                upsert_rows=[
                    _interface(NODE, "eth0", pod=False),
                    _interface(NODE, POD_LINK, pod=True),
                    _interface(POD, "node_port", pod=True),
                    _interface(POD, "containers_port", pod=True),
                ],
            ),
        ]

        enabled, reason, context = fast_baseline_workload_contract(self.sync, workloads)

        self.assertTrue(enabled, (reason, context))

        # Control: the same contract still refuses an UNFLAGGED row on a
        # device the load does not create, so this test is not passing
        # because the interface check stopped running.
        broken = [
            BranchWorkload(
                model_string="dcim.device",
                label="devices",
                upsert_rows=[{"name": NODE}],
            ),
            BranchWorkload(
                model_string="dcim.interface",
                label="interfaces",
                upsert_rows=[_interface(POD, "node_port", pod=False)],
            ),
        ]
        enabled, _reason, _context = fast_baseline_workload_contract(self.sync, broken)
        self.assertFalse(enabled)

    def test_direct_load_skips_and_counts_pod_rows(self):
        rows = [
            _interface(NODE, "eth0", pod=False),
            _interface(NODE, POD_LINK, pod=True),
            _interface(POD, "node_port", pod=True),
        ]
        item = BranchPlanItem(
            index=1,
            model_string="dcim.interface",
            label="interfaces",
            estimated_changes=len(rows),
            upsert_rows=rows,
            delete_rows=[],
            sync_mode="full",
        )
        executor = ForwardExecutorBase(
            self.sync, client=None, logger_=SyncLogging(), user=self.user
        )
        ingestion = ForwardIngestion.objects.create(sync=self.sync)
        seen = {}

        def direct_loader(runner, model_string, applied_rows):
            seen["runner"] = runner
            seen["rows"] = list(applied_rows)
            return True

        with patch(
            "forward_netbox.utilities.fast_baseline_models.fast_baseline_apply_upserts",
            side_effect=direct_loader,
        ):
            run_item_direct_to_main(
                executor,
                item,
                {"snapshot_id": "snap-1", "scoped_matched_tags": {}},
                ingestion,
                total_plan_items=1,
            )

        self.assertEqual(
            [(row["device"], row["name"]) for row in seen["rows"]],
            [(NODE, "eth0")],
        )
        self.assertNotIn("kubernetes_pod", seen["rows"][0])
        counts = {
            reason: count
            for (model, reason), count in (
                seen["runner"]._aggregated_skip_warning_counts.items()
            )
            if model == "dcim.interface"
        }
        self.assertEqual(counts, {"kubernetes-pod": 2})
        # The item's own rows are left as fetched: a flagged row is never dropped from
        # what the run measured.
        self.assertEqual(len(item.upsert_rows), 3)


class KubernetesCableFlagQueryTest(SimpleTestCase):
    # A cable is emitted once from each end and merged by `select distinct`. The query
    # flags a cable when EITHER end is a pod or a pod link, so both emitted rows must
    # compute the flag from both ends; a flag read from the emitting end only splits the
    # two rows and applies one of them.
    def test_cable_flag_reads_the_remote_end(self):
        source = read_builtin_query_source("forward_inferred_interface_cables.nqe")
        flag = re.search(r"kubernetes_pod:\s*(.+),\n", source)
        self.assertIsNotNone(flag)
        self.assertIn("remote_end_is_pod", flag.group(1))
        self.assertIn("isKubernetesPod(remote_device)", source)
        self.assertIn("isKubernetesPodLink(remote_device, remote_interface)", source)
