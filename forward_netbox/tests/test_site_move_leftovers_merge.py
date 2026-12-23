# S08: a VLAN created through a branch that was then merged keeps a creation record in
# the change log that `vlan_created_by_run` matches to its run. The ADR conditioned
# acceptance on this holding; this runs a real netbox_branching branch and the plugin's
# own bulk merge.
import logging
import uuid

from dcim.models import Site
from django.contrib.auth import get_user_model
from django.db import DEFAULT_DB_ALIAS
from django.db import transaction
from django.test import RequestFactory
from django.urls import reverse
from ipam.models import VLAN
from netbox.context_managers import event_tracking
from netbox_branching.utilities import activate_branch

from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.site_move_fixtures import fetcher
from forward_netbox.tests.site_move_fixtures import forward_rows
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.tests.test_bulk_merge import CleanTransactionTestCase
from forward_netbox.tests.test_bulk_merge import provision_branch
from forward_netbox.utilities import site_move_leftovers as leftovers
from forward_netbox.utilities.bulk_merge import bulk_merge_changes
from forward_netbox.utilities.scope_ipam_audit import site_move_audit


class MergedBranchCreationRecordTest(CleanTransactionTestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_user(username="merge-user")
        self.request = RequestFactory().get(reverse("home"))
        self.request.user = self.user
        self.logger = logging.getLogger("forward_netbox.tests.site_move_merge")
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="merge-src",
            type="saas",
            url="https://fwd.app",
            parameters={
                "username": "u@example.com",
                "password": "p",
                "verify": True,
                "network_id": "net-1",
            },
        )
        self.sync = ForwardSync.objects.create(
            name="merge-sync",
            source=source,
            parameters={"snapshot_id": "latestProcessed"},
        )

    def _apply_one(self, branch):
        from core.models import ObjectChange
        from django.db.models.signals import post_save
        from netbox_branching.utilities import record_applied_change

        def apply_one(collapsed):
            dummy = collapsed.generate_object_change()
            last = collapsed.last_change

            def handler(instance, **kwargs):
                record_applied_change(instance, branch)

            post_save.connect(handler, sender=ObjectChange, weak=False)
            try:
                with transaction.atomic():
                    with event_tracking(self.request):
                        self.request.id = getattr(last, "request_id", None)
                        self.request.user = self.user
                        dummy.apply(branch, using=DEFAULT_DB_ALIAS, logger=self.logger)
                return True
            except Exception:
                return False
            finally:
                post_save.disconnect(handler, sender=ObjectChange)

        return apply_one

    def test_a_vlan_made_through_a_merged_branch_matches_its_run(self):
        site = Site.objects.create(name="Old Site", slug="old-site")
        request_id = uuid.uuid4()
        run = ForwardIngestion.objects.create(
            sync=self.sync, change_request_id=request_id
        )
        other_run = ForwardIngestion.objects.create(
            sync=self.sync, change_request_id=uuid.uuid4()
        )
        branch = provision_branch(user=self.user, name="Site Move Merge")
        with activate_branch(branch), event_tracking(self.request):
            self.request.id = request_id
            self.request.user = self.user
            VLAN.objects.create(site=site, vid=100, name="v100")
        self.assertFalse(VLAN.objects.filter(vid=100).exists())

        applied, failed, _models = bulk_merge_changes(
            branch,
            branch.get_unmerged_changes().order_by("time"),
            self.request,
            self.user,
            self.logger,
            apply_one=self._apply_one(branch),
        )

        self.assertEqual((applied, failed), (1, 0))
        # bulk_merge_changes is the merge's inner step; the branch's own merge() then
        # marks it merged, so do that last step here. This queryset update stands in
        # for the plugin's own merge() last step (netbox_branching 1.2.4 sets
        # status merged on the branch after bulk_merge_changes); it is not a full merge().
        branch.refresh_from_db()
        type(branch).objects.filter(pk=branch.pk).update(status="merged")
        vlan = VLAN.objects.get(vid=100)
        self.assertTrue(leftovers.vlan_created_by_run(vlan, run))
        self.assertFalse(leftovers.vlan_created_by_run(vlan, other_run))

        # Same shape, made on main by a request that is no run of this sync.
        other_request = RequestFactory().get(reverse("home"))
        other_request.user = self.user
        other_request.id = uuid.uuid4()
        with event_tracking(other_request):
            VLAN.objects.create(site=site, vid=101, name="v101")

        # What the delete path actually uses: after a real merge, the VLAN a run of
        # this sync made is listed, and the same-shape VLAN another request made is not.
        result = leftovers.removable_vlans(
            self.sync,
            audit=site_move_audit(),
            fetch_rows=fetcher(forward_rows(("live-site", 1))),
        )
        self.assertEqual([entry["vid"] for entry in result["removable"]], [100], result)
        kept = {entry["vid"]: entry["reason"] for entry in result["kept"]}
        self.assertIn("not by a run of this sync", kept[101])
