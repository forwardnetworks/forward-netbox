# A real sync that merges, then what reads Forward after it.
#
# Only the Forward API is faked (the fake of complete_result_fixtures).
# The sync is the real single-branch executor: the real fetch and its saved workload
# state, a real branch and its merge. The Scope Reconciliation job's work then runs
# through the same fetcher a sync uses, and the site-move report reads the job it
# stored.
#
# Requirements, from a live run on 2026-12-08:
#   - However many syncs merged before it, the Scope Reconciliation reads every row
#     of the sync's device map, so the site-move report names exactly the sites the
#     device map does not use. (The fetch narrowed to what changed since the last
#     merge returned 0 rows after any merged sync, and the report named no site.)
#   - One Forward VLAN row whose id NetBox cannot store (it accepts 1-4094) does not
#     fail the run: the row is skipped and counted, the others merge, and no VLAN
#     NetBox holds is deleted because of it, on the bulk and the adapter path.
import uuid
from unittest.mock import patch

from core.models import Job
from dcim.models import Device
from dcim.models import DeviceRole
from dcim.models import DeviceType
from dcim.models import Manufacturer
from dcim.models import Site
from django.contrib.auth import get_user_model
from django.contrib.contenttypes.models import ContentType
from django.utils import timezone
from ipam.models import VLAN

from forward_netbox.choices import FORWARD_SUPPORTED_MODELS
from forward_netbox.models import ForwardIngestionIssue
from forward_netbox.models import ForwardNQEMap
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.complete_result_fixtures import (
    BASELINE_SNAPSHOT,
)
from forward_netbox.tests.complete_result_fixtures import (
    CURRENT_SNAPSHOT,
)
from forward_netbox.tests.complete_result_fixtures import FakeForward
from forward_netbox.tests.complete_result_fixtures import (
    FORWARDED_CALLS,
)
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.tests.test_bulk_merge import CleanTransactionTestCase
from forward_netbox.utilities import site_move_leftovers as leftovers
from forward_netbox.utilities.forward_api import LATEST_PROCESSED_SNAPSHOT
from forward_netbox.utilities.ingestion_issues import blocking_issues_queryset
from forward_netbox.utilities.logging import SyncLogging
from forward_netbox.utilities.operator_payloads import ingestion_issue_summary

SCOPE_MODULE = "forward_netbox.utilities.scope_reconciliation"
# Where the devices are in Forward. No NetBox site has this slug: the sites come
# from the sync's device map (as with site mapping rules), not from the location.
LOCATION = "Campus North"


class _Forward(FakeForward):
    """The fake Forward, also answering the Scope Reconciliation's device query."""

    def __init__(self):
        super().__init__()
        self.located = []

    def run_nqe_query(self, *, query=None, query_id=None, **kwargs):
        if not query_id and "// map:" not in (query or ""):
            return [dict(row) for row in self.located]
        return super().run_nqe_query(query=query, query_id=query_id, **kwargs)

    def get_configured_device_tags(self, network_id):
        return {}

    def get_classic_device_collection(self, network_id):
        return {}


def device_row(name, site, status="active"):
    return {
        "name": name,
        "site": site.name,
        "site_slug": site.slug,
        "role": "mr-role",
        "role_slug": "mr-role",
        "role_color": "9e9e9e",
        "manufacturer": "MR",
        "manufacturer_slug": "mr",
        "device_type": "mr-model",
        "device_type_slug": "mr-model",
        "platform": "",
        "platform_slug": "",
        "status": status,
    }


def vlan_row(site, vid):
    return {
        "site": site.name,
        "site_slug": site.slug,
        "vid": vid,
        "name": f"VLAN {vid}",
        "status": "active",
    }


class MergedSyncFixture(CleanTransactionTestCase):
    MODELS = ("dcim.device",)
    EXTRA_PARAMETERS = {}

    def setUp(self):
        super().setUp()
        self.forward = _Forward()
        for module, names in FORWARDED_CALLS.items():
            for name in names:
                self._route(f"{module}.{name}", name)
        for name in (
            "run_nqe_query",
            "get_configured_device_tags",
            "get_classic_device_collection",
        ):
            self._route(f"{SCOPE_MODULE}.{name}", name)
        for patcher in (
            patch.object(ForwardSource, "get_client", return_value=self.forward),
            # The run-size guard compares with earlier runs; not what is tested.
            patch(
                "forward_netbox.utilities.single_branch_executor.decide_run_size_hold",
                return_value=[],
            ),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

        self.user = get_user_model().objects.create_user(username="merged-sync-user")
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="merged-sync-source",
            type="saas",
            url="https://fwd.app",
            parameters={
                "network_id": "network",
                "device_tag_prune_absence_runs": 0,
                "device_tag_prune_absence_hours": 0,
            },
        )
        parameters = {model: model in self.MODELS for model in FORWARD_SUPPORTED_MODELS}
        parameters.update(
            {
                "snapshot_id": LATEST_PROCESSED_SNAPSHOT,
                "set_primary_ip_from_mgmt_tag": False,
                "set_primary_ip_from_forward_management_ip": False,
                **self.EXTRA_PARAMETERS,
            }
        )
        self.sync = ForwardSync.objects.create(
            name="merged-sync",
            source=source,
            user=self.user,
            auto_merge=True,
            parameters=parameters,
        )
        ForwardNQEMap.objects.all().update(enabled=False)
        maker = Manufacturer.objects.create(name="MR", slug="mr")
        DeviceType.objects.create(manufacturer=maker, model="mr-model", slug="mr-model")
        DeviceRole.objects.create(name="mr-role", slug="mr-role", color="9e9e9e")
        self.hall_a = Site.objects.create(name="Hall A", slug="hall-a")
        self.hall_b = Site.objects.create(name="Hall B", slug="hall-b")

    def _route(self, target, name):
        patcher = patch(
            target,
            side_effect=lambda client, *args, __name=name, **kwargs: getattr(
                client, __name
            )(*args, **kwargs),
        )
        patcher.start()
        self.addCleanup(patcher.stop)

    def add_map(self, model, key, rows):
        app_label, model_name = model.split(".")
        self.forward.full[key] = list(rows)
        ForwardNQEMap.objects.create(
            name=f"map-{key}",
            netbox_model=ContentType.objects.get(app_label=app_label, model=model_name),
            query=(
                f"// map:{key}\n@query\n"
                "f(forward_netbox_shard_keys: List<String>) =\n"
                'select {name: "x"}'
            ),
            parameters={"forward_netbox_shard_keys": []},
        )

    def run_sync(self, snapshot_id):
        """One run of the real single-branch executor on ``snapshot_id``; it merges."""
        from forward_netbox.utilities.single_branch_executor import (
            ForwardSingleBranchExecutor,
        )
        from forward_netbox.utilities.validation import ForwardValidationRunner

        self.forward.latest = snapshot_id
        logger = SyncLogging()
        self.sync.refresh_from_db()
        self.sync.logger = logger
        with patch.object(
            ForwardValidationRunner, "record_plan_validation", return_value=None
        ):
            executor = ForwardSingleBranchExecutor(
                self.sync, self.forward, logger, user=self.user
            )
            [ingestion] = executor.run()
        ingestion.refresh_from_db()
        return ingestion, logger

    def assertMerged(self, ingestion):
        self.assertTrue(ingestion.baseline_ready, "the run did not merge")


class SiteMoveReportAfterAMergedSyncTest(MergedSyncFixture):
    def setUp(self):
        super().setUp()
        # What a site move left: a site no device map row uses, still holding a VLAN.
        self.old_site = Site.objects.create(name="Old Hall", slug="old-hall")
        VLAN.objects.create(site=self.old_site, vid=300, name="left-behind")
        self.devices = {
            "sw-1": self.hall_a,
            "sw-2": self.hall_a,
            "sw-3": self.hall_b,
        }
        self.forward.located = [
            {"name": name, "completed": True, "location": LOCATION}
            for name in self.devices
        ]
        self.add_map(
            "dcim.device",
            "device",
            [device_row(name, site) for name, site in self.devices.items()],
        )

    def store_scope_report(self, snapshot_id):
        """The Scope Reconciliation job's work on ``snapshot_id``, stored as it runs."""
        from forward_netbox.jobs import _scope_reconciliation_work

        self.forward.latest = snapshot_id
        job = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=self.sync.pk,
            name=f"{self.sync.name} - scope reconciliation",
            status="running",
            job_id=uuid.uuid4(),
            user=self.user,
        )
        _scope_reconciliation_work(job)
        job.refresh_from_db()
        job.status = "completed"
        job.completed = timezone.now()
        job.save()
        return job

    def reported_site_pks(self):
        from forward_netbox.utilities.scope_reconciliation import (
            site_move_scope_report,
        )

        report = site_move_scope_report(self.sync)
        built = leftovers.build_report(self.sync, report=report)
        return report, [site["pk"] for site in built["sites"]]

    def test_after_a_merged_sync_the_report_names_the_site_the_move_left(self):
        ingestion, _ = self.run_sync(BASELINE_SNAPSHOT)
        self.assertMerged(ingestion)
        self.assertEqual(
            set(Device.objects.values_list("name", "site_id")),
            {(name, site.pk) for name, site in self.devices.items()},
        )

        job = self.store_scope_report(CURRENT_SNAPSHOT)

        source = job.data["forward_site_source"]
        self.assertTrue(source["available"], source)
        self.assertEqual(source["rows"], len(self.devices))
        self.assertEqual(
            set(job.data["forward_site_ids"]), {self.hall_a.pk, self.hall_b.pk}
        )
        report, reported = self.reported_site_pks()
        self.assertFalse(report["_refresh_needed"])
        self.assertEqual(reported, [self.old_site.pk])
        self.assertEqual(leftovers.candidate_site_pks(report), {self.old_site.pk})

    def test_a_snapshot_changing_one_device_leaves_every_used_site_named(self):
        ingestion, _ = self.run_sync(BASELINE_SNAPSHOT)
        self.assertMerged(ingestion)
        # Forward's next snapshot changes one device at Hall B; Hall A's are as merged.
        self.forward.full["device"] = [
            device_row(name, site, status="offline" if name == "sw-3" else "active")
            for name, site in self.devices.items()
        ]

        job = self.store_scope_report(CURRENT_SNAPSHOT)

        self.assertEqual(job.data["forward_site_source"]["rows"], len(self.devices))
        self.assertEqual(
            set(job.data["forward_site_ids"]), {self.hall_a.pk, self.hall_b.pk}
        )
        _report, reported = self.reported_site_pks()
        self.assertNotIn(self.hall_a.pk, reported)
        self.assertEqual(reported, [self.old_site.pk])

    def split_device_maps(self):
        """Two device maps, Hall A's devices in one and Hall B's in the other, as
        a sync with one map per region has; a sync with both merges."""
        self.forward.full["device"] = [
            device_row(name, site)
            for name, site in self.devices.items()
            if site == self.hall_a
        ]
        self.add_map(
            "dcim.device",
            "device-b",
            [
                device_row(name, site)
                for name, site in self.devices.items()
                if site == self.hall_b
            ],
        )
        ingestion, _ = self.run_sync(BASELINE_SNAPSHOT)
        self.assertMerged(ingestion)

    def test_one_failed_device_map_of_two_names_no_site(self):
        self.split_device_maps()
        # The other map still answers, so the rows are there but not all of them.
        self.forward.full["device-b"] = "fail"

        job = self.store_scope_report(CURRENT_SNAPSHOT)

        source = job.data["forward_site_source"]
        self.assertFalse(source["available"], source)
        report, reported = self.reported_site_pks()
        self.assertTrue(report["_refresh_needed"])
        self.assertEqual(reported, [])
        self.assertEqual(leftovers.candidate_site_pks(report), set())

    def prune_sites(self):
        from forward_netbox.utilities.scope_reconciliation import (
            compute_scope_reconciliation,
        )
        from forward_netbox.utilities.scope_reconciliation import prune_orphan_sites

        self.forward.latest = CURRENT_SNAPSHOT
        report = compute_scope_reconciliation(self.sync)
        return prune_orphan_sites(self.sync, report=report)

    def test_prune_orphans_deletes_no_site_while_a_device_map_failed(self):
        self.split_device_maps()
        spare = Site.objects.create(name="Spare Hall", slug="spare-hall")
        self.forward.full["device-b"] = "fail"

        result = self.prune_sites()

        self.assertTrue(Site.objects.filter(pk=spare.pk).exists())
        self.assertEqual(result["pruned_site_count"], 0)
        # Said, not silent: the job stores why no site was looked at.
        self.assertTrue(result.get("site_prune_refused"), result)

    def test_prune_orphans_deletes_an_unused_site_when_every_map_answered(self):
        self.split_device_maps()
        spare = Site.objects.create(name="Spare Hall", slug="spare-hall")

        result = self.prune_sites()

        self.assertFalse(Site.objects.filter(pk=spare.pk).exists())
        self.assertEqual(result["pruned_site_count"], 1)
        self.assertNotIn("site_prune_refused", result)
        # Sites Forward uses, and the one a VLAN still holds, stay.
        self.assertEqual(
            set(
                Site.objects.filter(
                    pk__in=[self.hall_a.pk, self.hall_b.pk, self.old_site.pk]
                ).values_list("pk", flat=True)
            ),
            {self.hall_a.pk, self.hall_b.pk, self.old_site.pk},
        )


class VlanIdOutOfRangeBulkTest(MergedSyncFixture):
    """The default apply path (bulk) for `ipam.vlan`."""

    MODELS = ("ipam.vlan",)

    def vids(self):
        return set(VLAN.objects.values_list("site_id", "vid"))

    def test_an_out_of_range_vlan_id_is_skipped_and_the_run_merges(self):
        self.add_map(
            "ipam.vlan",
            "vlan",
            [
                vlan_row(self.hall_a, 10),
                vlan_row(self.hall_a, 4096),
                vlan_row(self.hall_b, 0),
            ],
        )

        ingestion, logger = self.run_sync(BASELINE_SNAPSHOT)

        self.assertMerged(ingestion)
        self.assertEqual(self.vids(), {(self.hall_a.pk, 10)})
        # Where a person sees the skips once the run has merged: the run's
        # per-model statistics are not it, because the auto-merge resets them
        # to the merge's own counts (merge.py, `init_statistics`). The ingestion's
        # issues are, counted by reason on the Issues tab and in the bundle; and
        # the log names the id.
        summary = ingestion_issue_summary(
            ForwardIngestionIssue.objects.filter(ingestion=ingestion)
        )
        self.assertIn(
            {"model": "ipam.vlan", "reason": "vlan-id-out-of-range", "count": 2},
            summary["by_skip_reason"],
        )
        self.assertFalse(blocking_issues_queryset(ingestion).exists())
        logs = repr(logger.log_data.get("logs"))
        self.assertIn("VLAN ID `4096`", logs)
        self.assertIn("VLAN ID `0`", logs)

    def test_a_skipped_row_never_removes_a_vlan_netbox_holds(self):
        self.add_map(
            "ipam.vlan", "vlan", [vlan_row(self.hall_a, 10), vlan_row(self.hall_a, 20)]
        )
        ingestion, _ = self.run_sync(BASELINE_SNAPSHOT)
        self.assertMerged(ingestion)
        held = self.vids()
        self.assertEqual(held, {(self.hall_a.pk, 10), (self.hall_a.pk, 20)})

        # The next snapshot adds an id NetBox cannot store; the one after drops it.
        self.forward.full["vlan"] = [
            vlan_row(self.hall_a, 10),
            vlan_row(self.hall_a, 20),
            vlan_row(self.hall_a, 4096),
        ]
        ingestion, logger = self.run_sync(CURRENT_SNAPSHOT)
        self.assertMerged(ingestion)
        self.assertEqual(self.vids(), held)
        # The skip is recorded and holds nothing back (the per-model statistics
        # are the merge's after an auto-merge; see the test above).
        summary = ingestion_issue_summary(
            ForwardIngestionIssue.objects.filter(ingestion=ingestion)
        )
        self.assertIn(
            {"model": "ipam.vlan", "reason": "vlan-id-out-of-range", "count": 1},
            summary["by_skip_reason"],
        )
        self.assertFalse(blocking_issues_queryset(ingestion).exists())
        self.assertIn("VLAN ID `4096`", repr(logger.log_data.get("logs")))

        self.forward.full["vlan"] = [
            vlan_row(self.hall_a, 10),
            vlan_row(self.hall_a, 20),
        ]
        ingestion, _ = self.run_sync("snapshot-3")
        self.assertMerged(ingestion)
        self.assertEqual(self.vids(), held)


class VlanIdOutOfRangeAdapterTest(VlanIdOutOfRangeBulkTest):
    """The same, with the bulk path turned off: the adapter applies each row."""

    EXTRA_PARAMETERS = {"enable_bulk_orm": False}
