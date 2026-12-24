# A site Forward no longer uses that still holds a NetBox device stays in the site-move
# report (the report lists everything still pointing at such a site), with its device
# count, and the preview shows its VLANs as kept because the site holds a device.
# Nothing removes them: not the preview's removable list, not the removal, not Prune
# orphans. The report is made by the real producer, as in
# test_site_move_live_sites_protected.
from dcim.models import Site
from ipam.models import VLAN

from forward_netbox.tests.test_site_move_live_sites_protected import LiveSiteFixture
from forward_netbox.utilities import site_move_leftovers as leftovers

HOLDS_A_DEVICE = "its site holds a device"


class ADeviceSiteStaysInTheReportTest(LiveSiteFixture):
    def setUp(self):
        super().setUp()
        self.device("sw-1", self.live_site)
        self.unmanaged = Site.objects.create(name="Not In Forward", slug="nif")
        self.device("someone-elses-box", self.unmanaged)
        self.on_site = self.vlan(self.unmanaged, 400)
        self.leftover = self.vlan(self.old_site, 100)
        self.store_report([("sw-1", "Live Site")], [("sw-1", self.live_site)])

    def built(self):
        from forward_netbox.utilities.scope_reconciliation import (
            site_move_scope_report,
        )

        return leftovers.build_report(
            self.sync, report=site_move_scope_report(self.sync)
        )

    def test_the_report_lists_the_site_with_its_device_and_its_vlan(self):
        [site] = [s for s in self.built()["sites"] if s["pk"] == self.unmanaged.pk]

        self.assertEqual(site["kinds"]["dcim.device"]["count"], 1)
        self.assertEqual(site["kinds"]["ipam.vlan"]["count"], 1)

    def test_the_preview_shows_its_vlan_kept_because_the_site_holds_a_device(self):
        preview = self.preview()

        kept = {entry["pk"]: entry["reason"] for entry in preview.data["kept"]}
        self.assertIn(self.on_site.pk, kept)
        self.assertIn(HOLDS_A_DEVICE, kept[self.on_site.pk])
        self.assertNotIn(self.on_site.pk, self.offered(preview))
        # Not vacuous: the old site's leftover is still offered.
        self.assertIn(self.leftover.pk, self.offered(preview))

    def test_the_removal_and_prune_keep_it(self):
        from forward_netbox.utilities.scope_reconciliation import prune_orphan_sites

        preview = self.preview()
        job = self.removal(preview.pk)
        with self.forward_faked([("sw-1", "Live Site")], [("sw-1", self.live_site)]):
            prune_orphan_sites(self.sync)

        self.assertIn(self.leftover.pk, job.data["deleted"])
        self.assertTrue(VLAN.objects.filter(pk=self.on_site.pk).exists())
        self.assertTrue(Site.objects.filter(pk=self.unmanaged.pk).exists())
