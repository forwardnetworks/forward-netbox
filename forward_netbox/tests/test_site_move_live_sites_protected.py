# A site Forward still uses is never a site-move candidate, and its VLANs are never
# offered or deleted. The report is made by the real producer (the Scope Reconciliation
# job's work), with Forward faked only at the client and the fetch, as in
# test_site_move_stored_scope_report.
#
# The NetBox site a sync makes for a Forward location is named with the location
# lowercased and slugged by the shared NQE `slugify` (`site_tag.site_slug`). A site
# whose devices all failed collection is missing from the device map, which
# carries only completed devices, so only the location's slug protects it. Names
# here hold `_`, `.`, `&`, spaces and non-ASCII letters, where that slug and
# Django's `slugify` differ.
import random
import uuid
from datetime import timedelta
from unittest.mock import Mock
from unittest.mock import patch

from dcim.models import Device
from dcim.models import Site
from django.urls import reverse
from django.utils import timezone
from ipam.models import VLAN

from forward_netbox.models import ForwardIngestion
from forward_netbox.tests.site_move_fixtures import CLIENT
from forward_netbox.tests.site_move_fixtures import FETCH
from forward_netbox.tests.site_move_fixtures import PREVIEW
from forward_netbox.tests.site_move_fixtures import REMOVAL
from forward_netbox.tests.test_site_move_stored_scope_report import REFRESH
from forward_netbox.tests.test_site_move_stored_scope_report import (
    StoredScopeReportFixture,
)
from forward_netbox.utilities import site_move_leftovers as leftovers
from forward_netbox.utilities.site_tag import site_slug

PARTS = ("atl", "Colo", "Zürich", "São", "Køben", "dc", "R&D", "lab")
JOINS = ("_", ".", " & ", " ", "-")


def generated_location(rng, number):
    words = [rng.choice(PARTS) for _ in range(rng.randint(2, 3))]
    text = words[0]
    for word in words[1:]:
        text += rng.choice(JOINS) + word
    return f"{text}{rng.choice(JOINS)}{number}"


class LiveSiteFixture(StoredScopeReportFixture):
    def site_for_location(self, location):
        """The site a sync makes for a Forward location."""
        name = location.lower()
        return Site.objects.create(name=name, slug=site_slug(name))

    def preview(self):
        """The preview job, reading the stored scope report for real."""
        from forward_netbox.jobs import _site_move_preview_work

        job = self.job(PREVIEW)
        with patch(FETCH, side_effect=lambda *a, **k: list(self.forward)), patch(
            CLIENT, return_value=Mock()
        ):
            _site_move_preview_work(job)
        job.refresh_from_db()
        job.status = "completed"
        job.save(update_fields=["status"])
        return job

    def removal(self, preview_job_pk):
        from forward_netbox.jobs import _site_move_remove_vlans_work

        job = self.job(REMOVAL)
        with patch(FETCH, side_effect=lambda *a, **k: list(self.forward)), patch(
            CLIENT, return_value=Mock()
        ):
            _site_move_remove_vlans_work(job, preview_job_pk=preview_job_pk)
        job.refresh_from_db()
        return job

    def offered(self, job):
        return {entry["pk"] for entry in job.data["removable"]}


class ALocationOnlySiteIsProtectedTest(LiveSiteFixture):
    """(1) Devices that all failed collection: no device-map row, only a location."""

    TRIALS = 10

    def test_a_site_known_only_by_its_location_is_never_a_candidate(self):
        rng = random.Random(1203)
        checked = 0
        for trial in range(self.TRIALS):
            location = generated_location(rng, trial)
            with self.subTest(location=location):
                site = self.site_for_location(location)
                self.device(f"mapped-{trial}", self.live_site)
                self.store_report(
                    [(f"mapped-{trial}", "Live Site"), (f"failed-{trial}", location)],
                    [(f"mapped-{trial}", self.live_site)],
                )

                candidates = self.candidates()
                self.assertNotIn(site.pk, candidates)
                self.assertIn(self.old_site.pk, candidates)
                checked += 1
                Device.objects.all().delete()
        self.assertEqual(checked, self.TRIALS)

    def test_its_vlan_is_not_offered(self):
        location = "Zürich_Lab.2 & Core"
        site = self.site_for_location(location)
        on_site = self.vlan(site, 300)
        leftover = self.vlan(self.old_site, 100)
        self.device("sw-1", self.live_site)
        self.store_report(
            [("sw-1", "Live Site"), ("failed-1", location)],
            [("sw-1", self.live_site)],
        )

        offered = self.offered(self.preview())

        self.assertNotIn(on_site.pk, offered)
        self.assertIn(leftover.pk, offered)


class AnUnavailableDeviceMapNamesNoSitesTest(LiveSiteFixture):
    """(2) The device-map call failed: the stored location slugs alone are not
    trusted, so the report names no site and the page says to refresh."""

    def store(self):
        self.device("sw-1", self.live_site)
        self.vlan(self.old_site, 100)
        self.store_report([("sw-1", "Live Site")], [], map_fails=True)

    def test_no_site_is_a_candidate(self):
        self.store()

        self.assertEqual(self.candidates(), set())

    def test_the_page_says_to_refresh(self):
        self.store()
        self.client.force_login(self.admin)

        response = self.client.get(
            reverse(
                "plugins:forward_netbox:forwardsync_site_move",
                kwargs={"pk": self.sync.pk},
            )
        )

        self.assertContains(response, REFRESH)


class ASiteWithADeviceIsNeverACandidateTest(LiveSiteFixture):
    """(3) A site that holds any NetBox device keeps its VLANs, whatever the
    stored report says."""

    def setUp(self):
        super().setUp()
        self.unmanaged = Site.objects.create(name="Not In Forward", slug="nif")
        self.device("sw-1", self.live_site)

    def store(self):
        self.store_report([("sw-1", "Live Site")], [("sw-1", self.live_site)])

    def test_the_report_lists_it_and_the_candidates_leave_it_out(self):
        self.device("someone-elses-box", self.unmanaged)
        self.vlan(self.unmanaged, 400)
        self.store()

        self.assertNotIn(self.unmanaged.pk, self.candidates())
        from forward_netbox.utilities.scope_reconciliation import (
            site_move_scope_report,
        )

        built = leftovers.build_report(
            self.sync, report=site_move_scope_report(self.sync)
        )
        # The report lists everything still pointing at a site Forward does not use, the
        # device included; only removal skips it.
        self.assertIn(self.unmanaged.pk, {site["pk"] for site in built["sites"]})

    def test_the_preview_does_not_offer_its_vlan(self):
        self.device("someone-elses-box", self.unmanaged)
        on_site = self.vlan(self.unmanaged, 400)
        self.store()

        self.assertNotIn(on_site.pk, self.offered(self.preview()))

    def test_a_device_that_arrives_after_the_preview_keeps_the_vlan(self):
        on_site = self.vlan(self.unmanaged, 400)
        self.store()
        preview = self.preview()
        self.assertIn(on_site.pk, self.offered(preview))

        self.device("arrived-later", self.unmanaged)
        job = self.removal(preview.pk)

        self.assertTrue(VLAN.objects.filter(pk=on_site.pk).exists())
        self.assertNotIn(on_site.pk, job.data["deleted"])
        kept = {entry["pk"] for entry in job.data["kept"]}
        self.assertIn(on_site.pk, kept)

    def test_a_device_that_arrives_during_the_removal_keeps_the_next_vlan(self):
        from django.db.models.signals import post_delete

        second_site = Site.objects.create(name="Also Not In Forward", slug="nif-2")
        first = self.vlan(self.unmanaged, 400)
        second = self.vlan(second_site, 401)
        self.store()
        preview = self.preview()
        self.assertEqual(
            {first.pk, second.pk} & self.offered(preview), {first.pk, second.pk}
        )
        arrived = []

        def a_device_arrives(sender, instance, **kwargs):
            if not arrived:
                other = second_site if instance.pk == first.pk else self.unmanaged
                arrived.append(self.device("arrived-mid-removal", other))

        post_delete.connect(a_device_arrives, sender=VLAN, weak=False)
        try:
            job = self.removal(preview.pk)
        finally:
            post_delete.disconnect(a_device_arrives, sender=VLAN)

        self.assertEqual(len(job.data["deleted"]), 1)
        [kept] = [entry for entry in job.data["kept"]]
        self.assertTrue(VLAN.objects.filter(pk=kept["pk"]).exists())
        self.assertIn("device", kept["reason"])


class AStaleScopeReportRefusesTheRemovalTest(LiveSiteFixture):
    """(4) A run merged after the stored scope report: the sites it names may be
    out of date, so the removal is refused and deletes nothing."""

    def test_a_scope_report_older_than_the_latest_merge_refuses(self):
        self.device("sw-1", self.live_site)
        vlan = self.vlan(self.old_site, 100)
        report_job = self.store_report(
            [("sw-1", "Live Site")], [("sw-1", self.live_site)]
        )
        report_job.completed = timezone.now() - timedelta(minutes=10)
        report_job.save(update_fields=["completed"])
        ForwardIngestion.objects.create(
            sync=self.sync,
            change_request_id=uuid.uuid4(),
            merge_finalized_at=timezone.now() - timedelta(minutes=5),
        )
        preview = self.preview()
        self.assertIn(vlan.pk, self.offered(preview))

        with self.assertRaises(leftovers.RemovalRefused) as caught:
            self.removal(preview.pk)

        self.assertEqual(
            caught.exception.reason, "scope_report_older_than_the_latest_run"
        )
        self.assertTrue(VLAN.objects.filter(pk=vlan.pk).exists())


class TheReportAndPruneAgreeTest(LiveSiteFixture):
    """(5) From one reconciliation: the sites the site-move report offers and the
    sites Prune orphans may remove follow one rule. A site Prune removes is a
    candidate the report lists nothing for, and every candidate the report lists
    nothing for is one Prune removes."""

    def test_the_candidate_rule_and_the_orphan_rule_agree(self):
        from forward_netbox.utilities.scope_reconciliation import (
            compute_scope_reconciliation,
        )
        from forward_netbox.utilities.scope_reconciliation import (
            prune_orphan_sites,
        )
        from forward_netbox.utilities.scope_reconciliation import (
            site_move_scope_report,
        )

        location_only = self.site_for_location("São_Paulo.1 & R&D")
        empty = Site.objects.create(name="Empty Unused", slug="empty-unused")
        holds_vlan = Site.objects.create(name="Holds A Vlan", slug="holds-a-vlan")
        holds_device = Site.objects.create(name="Holds A Box", slug="holds-a-box")
        self.vlan(holds_vlan, 500)
        self.device("sw-1", self.live_site)
        self.device("box-1", holds_device)
        located = [("sw-1", "Live Site"), ("failed-1", "São_Paulo.1 & R&D")]
        mapped = [("sw-1", self.live_site)]
        self.store_report(located, mapped)

        stored = site_move_scope_report(self.sync)
        candidates = leftovers.candidate_site_pks(stored)
        listed = {
            site["pk"]
            for site in leftovers.build_report(self.sync, report=stored)["sites"]
        }
        with self.forward_faked(located, mapped):
            report = compute_scope_reconciliation(self.sync)
        before = set(Site.objects.values_list("pk", flat=True))
        prune_orphan_sites(self.sync, report=report)
        pruned = before - set(Site.objects.values_list("pk", flat=True))

        self.assertEqual(pruned, candidates - listed)
        # Not vacuous: each kind of site is where it belongs.
        self.assertIn(empty.pk, pruned)
        self.assertIn(self.old_site.pk, pruned)
        self.assertIn(holds_vlan.pk, listed)
        self.assertIn(holds_device.pk, listed)
        for kept in (location_only, holds_device, self.live_site):
            self.assertNotIn(kept.pk, candidates)
            self.assertNotIn(kept.pk, pruned)
