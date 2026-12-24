# The site-move candidate sites come from the scope report as the Refresh job really
# stores it.
#
# Every earlier test handed the site-move code a report built by hand. Here the
# report is made by the real producer: the Scope Reconciliation job's work runs
# compute_scope_reconciliation with Forward faked only at the client and the
# fetch, and stores public_scope_report on the job. The site-move code then reads
# that stored job, as the page and both jobs do.
#
# A candidate site is one the newest stored report says Forward does not use. A
# site Forward uses, whether the device map names it or only a device location's
# slug does, must never be one: its VLANs could be offered and deleted.
import random
import uuid
from contextlib import contextmanager
from unittest.mock import Mock
from unittest.mock import patch

from core.models import Job
from dcim.models import Device
from dcim.models import DeviceRole
from dcim.models import DeviceType
from dcim.models import Manufacturer
from dcim.models import Site
from django.urls import reverse
from django.utils import timezone

from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.site_move_fixtures import CLIENT
from forward_netbox.tests.site_move_fixtures import FETCH
from forward_netbox.tests.site_move_fixtures import PREVIEW
from forward_netbox.tests.site_move_fixtures import SiteMoveJobFixture
from forward_netbox.tests.test_scope_reconciliation_site_aware import _fake_fetcher
from forward_netbox.utilities import site_move_leftovers as leftovers

SCOPE_MODULE = "forward_netbox.utilities.scope_reconciliation"
REFRESH = "Run Scope Reconciliation"


class StoredScopeReportFixture(SiteMoveJobFixture):
    def setUp(self):
        super().setUp()
        source = self.sync.source
        source.parameters = {
            **(source.parameters or {}),
            "device_tag_include_tags": ["Prod_Core"],
            "device_tag_include_match": "any",
            "device_tag_prune_absence_runs": 0,
            "device_tag_prune_absence_hours": 0,
        }
        source.save()
        manufacturer = Manufacturer.objects.create(name="SR", slug="sr")
        self.device_type = DeviceType.objects.create(
            manufacturer=manufacturer, model="SR", slug="sr"
        )
        self.role = DeviceRole.objects.create(name="sr", slug="sr")
        # The reconciliation reads Forward through these module-level helpers;
        # each is routed to the faked client, as the producer's own tests do.
        for name in (
            "run_nqe_query",
            "get_configured_device_tags",
            "get_classic_device_collection",
        ):
            patcher = patch(
                f"{SCOPE_MODULE}.{name}",
                side_effect=lambda c, *a, _name=name, **kw: getattr(c, _name)(*a, **kw),
            )
            patcher.start()
            self.addCleanup(patcher.stop)

    def device(self, name, site):
        return Device.objects.create(
            name=name, site=site, role=self.role, device_type=self.device_type
        )

    @contextmanager
    def forward_faked(self, located, mapped, *, map_fails=False):
        """Forward faked at the client and the fetch only.

        ``located``: (device name, Forward location) for the scope query.
        ``mapped``: (device name, NetBox site) for the sync's device map.
        """
        client = Mock()
        client.run_nqe_query = Mock(
            return_value=[
                {"name": name, "completed": True, "location": location}
                for name, location in located
            ]
        )
        rows = [
            {"name": name, "site": site.name, "site_slug": site.slug}
            for name, site in mapped
        ]
        with patch.object(
            ForwardSource, "get_client", return_value=client
        ), patch.object(
            ForwardSync, "resolve_snapshot_id", return_value="snap-1"
        ), patch(
            "forward_netbox.utilities.query_fetch.ForwardQueryFetcher",
            _fake_fetcher(rows, error=RuntimeError("map") if map_fails else None),
        ):
            yield

    def store_report(self, located, mapped, *, map_fails=False, drop_new_keys=()):
        """Run the Scope Reconciliation job's work and store its report."""
        from forward_netbox.jobs import _scope_reconciliation_work

        job = Job.objects.create(
            object_type=self.sync_ct,
            object_id=self.sync.pk,
            name=f"{self.sync.name} - scope reconciliation",
            status="running",
            job_id=uuid.uuid4(),
            user=self.admin,
        )
        with self.forward_faked(located, mapped, map_fails=map_fails):
            _scope_reconciliation_work(job)
        job.refresh_from_db()
        data = dict(job.data)
        for key in drop_new_keys:
            data.pop(key, None)
        job.data = data
        job.status = "completed"
        job.completed = timezone.now()
        job.save()
        return job

    def candidates(self):
        from forward_netbox.utilities.scope_reconciliation import (
            site_move_scope_report,
        )

        return leftovers.candidate_site_pks(site_move_scope_report(self.sync))


class NoDuplicateNamesTest(StoredScopeReportFixture):
    def test_with_no_duplicate_device_names_the_unused_site_is_a_candidate(self):
        self.device("sw-1", self.live_site)
        self.store_report([("sw-1", "Live Site")], [("sw-1", self.live_site)])

        self.assertEqual(self.candidates(), {self.old_site.pk})


class OneDuplicatePairTest(StoredScopeReportFixture):
    def test_a_duplicate_pair_does_not_make_every_other_live_site_a_candidate(self):
        stale = Site.objects.create(name="Stale Copy", slug="stale-copy")
        current = Site.objects.create(name="Current Copy", slug="current-copy")
        self.device("core-1", stale)
        self.device("core-1", current)
        self.device("sw-1", self.live_site)
        self.store_report(
            [("core-1", "Current Copy"), ("sw-1", "Live Site")],
            [("core-1", current), ("sw-1", self.live_site)],
        )

        # The stale copy's site still holds a NetBox device, so it is not a
        # candidate either (a site with any device never is).
        self.assertEqual(self.candidates(), {self.old_site.pk})

    def test_a_vlan_on_a_live_site_is_not_offered_by_the_preview(self):
        from forward_netbox.jobs import _site_move_preview_work

        stale = Site.objects.create(name="Stale Copy", slug="stale-copy")
        current = Site.objects.create(name="Current Copy", slug="current-copy")
        self.device("core-1", stale)
        self.device("core-1", current)
        self.device("sw-1", self.live_site)
        on_live = self.vlan(self.live_site, 200)
        leftover = self.vlan(self.old_site, 100)
        self.store_report(
            [("core-1", "Current Copy"), ("sw-1", "Live Site")],
            [("core-1", current), ("sw-1", self.live_site)],
        )
        job = self.job(PREVIEW)

        # Only Forward is faked here: the stored scope report is read for real.
        with patch(FETCH, side_effect=lambda *a, **k: list(self.forward)), patch(
            CLIENT, return_value=Mock()
        ):
            _site_move_preview_work(job)
        job.refresh_from_db()

        offered = {entry["pk"] for entry in job.data["removable"]}
        self.assertNotIn(on_live.pk, offered)
        self.assertIn(leftover.pk, offered)


class ALiveForwardSiteIsNeverACandidateTest(StoredScopeReportFixture):
    """Over generated estates: some sites used by devices the device map places,
    some known to Forward only by a device location's slug, some duplicate names,
    and with the device map available or failing."""

    TRIALS = 12

    def test_no_site_forward_uses_is_a_candidate(self):
        checked = 0
        for seed in range(self.TRIALS):
            rng = random.Random(seed)
            with self.subTest(seed=seed):
                sites = [
                    Site.objects.create(name=f"S{seed}-{i}", slug=f"s{seed}-{i}")
                    for i in range(6)
                ]
                used_by_map = rng.sample(sites, 2)
                used_by_location_only = [
                    site for site in sites if site not in used_by_map
                ][:1]
                located, mapped = [], []
                for index, site in enumerate(used_by_map):
                    name = f"d{seed}-{index}"
                    self.device(name, site)
                    located.append((name, site.name))
                    mapped.append((name, site))
                for site in used_by_location_only:
                    name = f"loc{seed}"
                    self.device(name, site)
                    # Forward places it by location; the device map has no row.
                    located.append((name, site.name))
                if seed % 2:
                    dup = f"dup{seed}"
                    self.device(dup, sites[-1])
                    self.device(dup, used_by_map[0])
                    mapped.append((dup, used_by_map[0]))
                map_fails = seed % 3 == 0
                self.store_report(located, mapped, map_fails=map_fails)

                live = {site.pk for site in used_by_map + used_by_location_only}
                candidates = self.candidates()
                self.assertFalse(candidates & live)
                if map_fails:
                    # Without the device map the stored report names no site.
                    self.assertEqual(candidates, set())
                else:
                    # Not vacuous: the sites no device uses are candidates.
                    self.assertIn(self.old_site.pk, candidates)
                checked += 1
                Job.objects.filter(name__endswith="scope reconciliation").delete()
                Device.objects.all().delete()
        self.assertEqual(checked, self.TRIALS)


class AReportFromBeforeThisChangeTest(StoredScopeReportFixture):
    """A report stored before it carried the site lists names no site, and the page
    says to refresh Scope Reconciliation."""

    def store_old_report(self):
        stale = Site.objects.create(name="Stale Copy", slug="stale-copy")
        current = Site.objects.create(name="Current Copy", slug="current-copy")
        self.device("core-1", stale)
        self.device("core-1", current)
        self.device("sw-1", self.live_site)
        self.store_report(
            [("core-1", "Current Copy"), ("sw-1", "Live Site")],
            [("core-1", current), ("sw-1", self.live_site)],
            drop_new_keys=("forward_site_ids", "forward_site_slugs"),
        )

    def test_an_old_report_names_no_candidate_site(self):
        self.store_old_report()

        self.assertEqual(self.candidates(), set())

    def test_the_page_says_to_refresh_scope_reconciliation(self):
        self.store_old_report()
        self.client.force_login(self.admin)
        url = reverse(
            "plugins:forward_netbox:forwardsync_site_move", kwargs={"pk": self.sync.pk}
        )

        with patch(FETCH, side_effect=AssertionError("the page called Forward")):
            response = self.client.get(url)

        self.assertContains(response, REFRESH)
