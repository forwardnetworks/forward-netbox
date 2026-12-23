# Nothing is removed while a sync run or merge of this sync is queued or running. A run
# can also start and finish between two of the removal's checks during a long removal.
# The Forward result and the site list the removal read at its start then describe a
# NetBox the sync has since changed, so once the sync has written since the removal
# started, no further VLAN is deleted, and the job says why each one not reached was
# kept.
import uuid

from django.db.models.signals import post_delete
from django.utils import timezone
from ipam.models import VLAN

from forward_netbox.models import ForwardIngestion
from forward_netbox.tests.site_move_fixtures import SiteMoveJobFixture

AFTER_START = "after the removal started"


class TheSyncWroteDuringTheRemovalTest(SiteMoveJobFixture):
    def removal_while(self, happens):
        """Run a removal of three listed VLANs; ``happens`` runs once, right after
        the first VLAN is deleted."""
        vlans = [self.vlan(self.old_site, vid) for vid in (100, 101, 102)]
        preview = self.run_preview()
        done = []

        def after_first_delete(sender, instance, **kwargs):
            if not done:
                done.append(happens())

        post_delete.connect(after_first_delete, sender=VLAN, weak=False)
        try:
            job = self.run_removal(preview.pk)
        finally:
            post_delete.disconnect(after_first_delete, sender=VLAN)
        return vlans, job

    def assert_stopped_after_the_first(self, vlans, job):
        first, *rest = vlans
        self.assertEqual(job.data["deleted"], [first.pk])
        kept = {entry["pk"]: entry["reason"] for entry in job.data["kept"]}
        for vlan in rest:
            self.assertTrue(VLAN.objects.filter(pk=vlan.pk).exists())
            self.assertIn(AFTER_START, kept[vlan.pk])

    def test_a_run_that_started_and_finished_stops_the_removal(self):
        vlans, job = self.removal_while(lambda: self.job("adhoc", status="completed"))

        self.assert_stopped_after_the_first(vlans, job)

    def test_a_merge_that_finished_stops_the_removal(self):
        def a_merge_finishes():
            return ForwardIngestion.objects.create(
                sync=self.sync,
                change_request_id=uuid.uuid4(),
                merge_finalized_at=timezone.now(),
            )

        vlans, job = self.removal_while(a_merge_finishes)

        self.assert_stopped_after_the_first(vlans, job)

    def test_another_syncs_finished_run_does_not_stop_it(self):
        from forward_netbox.models import ForwardSync

        other = ForwardSync.objects.create(
            name="other-sync", source=self.sync.source, parameters={}
        )

        def another_sync_runs():
            return self.job_for(other, "adhoc")

        vlans, job = self.removal_while(another_sync_runs)

        self.assertEqual(sorted(job.data["deleted"]), sorted(v.pk for v in vlans))

    def job_for(self, sync, suffix):
        from core.models import Job

        return Job.objects.create(
            object_type=self.sync_ct,
            object_id=sync.pk,
            name=f"{sync.name} - {suffix}",
            status="completed",
            job_id=uuid.uuid4(),
            user=self.admin,
        )
