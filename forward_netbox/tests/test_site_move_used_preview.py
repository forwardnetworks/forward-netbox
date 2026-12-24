# Once a removal has acted on a preview, the site-move page no longer offers to
# delete what that preview listed: it marks the preview and drops the button
# (live run, 2026-12-08: after a completed removal the page still showed the old
# list and "Delete the N VLANs this preview lists").
#
# The preview and the removal are the real job work functions, with Forward faked
# at the fetch as in site_move_fixtures; the page is a real GET. The page and the
# support bundle say which removal used the preview, under the same label. A
# removal that was refused did not use it, and the page still offers it.
from unittest.mock import patch

from django.urls import reverse
from ipam.models import VLAN

from forward_netbox.choices import ForwardSyncStatusChoices
from forward_netbox.models import ForwardSync
from forward_netbox.tests.site_move_fixtures import SCOPE
from forward_netbox.tests.site_move_fixtures import SiteMoveJobFixture

CONFIRM_FORM = 'id="site-move-confirm"'
# The button's own words. "VLANs this preview lists" stays on the page as the
# list's heading: the sealed S03 test wants every bundle label on the page.
DELETE_OFFER = "Delete the 1 VLAN this preview lists"
USED_LABEL = "Used by removal job"


class UsedPreviewTest(SiteMoveJobFixture):
    def page(self):
        self.client.force_login(self.admin)
        url = reverse(
            "plugins:forward_netbox:forwardsync_site_move", kwargs={"pk": self.sync.pk}
        )
        with patch(SCOPE, side_effect=lambda sync: dict(self.stored)):
            return self.client.get(url)

    def finished(self, job, status="completed"):
        job.status = status
        job.save(update_fields=["status"])
        return job

    def bundle_preview(self):
        from forward_netbox.utilities.bundle_diagnostics import bundle_diagnostics

        with patch(SCOPE, side_effect=lambda sync: dict(self.stored)):
            return bundle_diagnostics(self.sync)["site_move_leftovers"]["last_preview"]

    def test_after_the_removal_the_preview_is_marked_and_not_offered_again(self):
        listed = self.vlan(self.old_site, 100)
        preview = self.run_preview()
        before = self.page()
        self.assertContains(before, CONFIRM_FORM)
        self.assertContains(before, DELETE_OFFER)
        self.assertNotContains(before, USED_LABEL)

        removal = self.finished(self.run_removal(preview.pk))
        self.assertFalse(VLAN.objects.filter(pk=listed.pk).exists())

        after = self.page()
        self.assertNotContains(after, CONFIRM_FORM)
        self.assertNotContains(after, DELETE_OFFER)
        self.assertContains(after, f"{USED_LABEL} #{removal.pk}")

        carried = self.bundle_preview()
        self.assertEqual(carried["job_id"], preview.pk)
        self.assertEqual(carried["used_by_removal"]["label"], USED_LABEL)
        self.assertEqual(carried["used_by_removal"]["value"], removal.pk)

    def test_a_refused_removal_leaves_the_preview_offered(self):
        self.vlan(self.old_site, 100)
        preview = self.run_preview()
        ForwardSync.objects.filter(pk=self.sync.pk).update(
            status=ForwardSyncStatusChoices.SYNCING
        )
        self.removal_refused(preview.pk)
        ForwardSync.objects.filter(pk=self.sync.pk).update(
            status=ForwardSyncStatusChoices.COMPLETED
        )

        response = self.page()

        self.assertContains(response, CONFIRM_FORM)
        self.assertContains(response, DELETE_OFFER)
        self.assertNotContains(response, USED_LABEL)
        self.assertNotIn("used_by_removal", self.bundle_preview())

    def test_a_new_preview_after_the_removal_is_offered(self):
        self.vlan(self.old_site, 100)
        first = self.run_preview()
        self.finished(self.run_removal(first.pk))
        self.vlan(self.old_site, 101)
        second = self.run_preview()

        response = self.page()

        self.assertContains(response, CONFIRM_FORM)
        self.assertContains(response, f'name="preview_job" value="{second.pk}"')
        self.assertNotContains(response, USED_LABEL)
