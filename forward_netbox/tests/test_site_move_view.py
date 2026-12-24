# The operator view for a site move: it shows the report and the newest preview job's
# exact VLANs; its buttons only queue the preview and removal jobs. A GET never calls
# Forward.
import uuid
from unittest.mock import patch

from core.models import ObjectChange
from core.models import ObjectType
from dcim.models import Site
from django.contrib.auth import get_user_model
from django.test import Client
from django.test import TestCase
from django.urls import reverse
from ipam.models import VLAN
from users.models import ObjectPermission

from forward_netbox.choices import ForwardSyncStatusChoices
from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.tenancy_fixtures import default_tenant

FETCH = "forward_netbox.utilities.scope_ipam_audit._default_fetch_rows"


class SiteMoveViewTest(TestCase):
    def setUp(self):
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="view-src",
            type="saas",
            url="https://fwd.app",
            status="ready",
            parameters={
                "username": "u@example.com",
                "password": "p",
                "verify": True,
                "network_id": "net-1",
            },
        )
        self.sync = ForwardSync.objects.create(
            name="view-sync",
            source=source,
            status=ForwardSyncStatusChoices.COMPLETED,
            parameters={"snapshot_id": "latestProcessed"},
        )
        self.run = ForwardIngestion.objects.create(
            sync=self.sync, change_request_id=uuid.uuid4()
        )
        self.creator = get_user_model().objects.create_user(username="sync-creator")
        self.old_site = Site.objects.create(name="Old Site", slug="old-site")
        self.live_site = Site.objects.create(name="Live Site", slug="live-site")
        self.url = reverse(
            "plugins:forward_netbox:forwardsync_site_move", kwargs={"pk": self.sync.pk}
        )

    def vlan(self, vid):
        vlan = VLAN.objects.create(site=self.old_site, vid=vid, name=f"v{vid}")
        ObjectChange.objects.create(
            request_id=self.run.change_request_id,
            user=self.creator,
            changed_object_type=ObjectType.objects.get_for_model(VLAN),
            changed_object_id=vlan.pk,
            object_repr=str(vlan),
            action="create",
            postchange_data={},
        )
        return vlan

    def superuser_client(self, username="confirmer"):
        user = get_user_model().objects.create_user(
            username=username, password="x", is_superuser=True
        )
        user.is_staff = True
        user.save()
        client = Client()
        client.force_login(user)
        return client, user

    def viewer_client(self):
        user = get_user_model().objects.create_user(username="viewer", password="x")
        permission = ObjectPermission.objects.create(name="view sync", actions=["view"])
        permission.object_types.add(ObjectType.objects.get_for_model(ForwardSync))
        permission.users.add(user)
        client = Client()
        client.force_login(user)
        return client

    def test_a_get_shows_the_report_and_never_calls_forward(self):
        self.vlan(10)
        client, _user = self.superuser_client()
        # The page reads the newest stored scope report: no Forward call, no guessing.
        # The report's shape is what compute_scope_reconciliation stores: every site
        # Forward uses, by pk and by location slug.
        stored = (
            None,
            {
                "forward_site_ids": [self.live_site.pk],
                "forward_site_slugs": [self.live_site.slug],
            },
            None,
            None,
        )
        with patch(FETCH, side_effect=AssertionError("GET called Forward")), patch(
            "forward_netbox.utilities.scope_reconciliation.latest_scope_report",
            return_value=stored,
        ):
            response = client.get(self.url)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.context["report"]["kinds"]["ipam.vlan"]["count"], 1)
        self.assertIsNone(response.context["preview"])
        self.assertEqual(VLAN.objects.count(), 1)

    def test_a_viewer_sees_the_report_but_cannot_preview_or_confirm(self):
        vlan = self.vlan(10)
        client = self.viewer_client()

        self.assertEqual(client.get(self.url).status_code, 200)
        for action, extra in (("preview", {}), ("confirm", {"vlan": [vlan.pk]})):
            response = client.post(self.url, {"action": action, **extra})
            self.assertEqual(response.status_code, 403, action)
        self.assertTrue(VLAN.objects.filter(pk=vlan.pk).exists())

    # A later change moved the preview and the removal into jobs; what these view tests
    # asserted of the in-request flow now holds of the jobs (the job tests: the
    # preview lists the exact VLANs; the removal deletes only what the preview listed,
    # under the confirmer, rechecking each). Here: the page shows a preview job's list,
    # and confirming only queues the removal.

    def preview_job(self, removable, kept):
        from core.models import Job
        from django.contrib.contenttypes.models import ContentType
        from django.utils import timezone

        def entry(vlan):
            return {"pk": vlan.pk, "vid": vlan.vid, "site_id": vlan.site_id}

        return Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=self.sync.pk,
            name=f"{self.sync.name} - site move VLAN preview",
            status="completed",
            job_id=uuid.uuid4(),
            data={
                "generated_at": timezone.now().isoformat(),
                "complete": True,
                "reason": "",
                "removable": [entry(vlan) for vlan in removable],
                "kept": [{**entry(vlan), "reason": "kept-reason"} for vlan in kept],
            },
        )

    def test_the_page_shows_the_preview_jobs_list_and_deletes_nothing(self):
        removable = self.vlan(10)
        kept = VLAN.objects.create(site=self.old_site, vid=11, name="by-person")
        preview = self.preview_job([removable], [kept])
        client, _user = self.superuser_client()

        with patch(FETCH, side_effect=AssertionError("GET called Forward")):
            response = client.get(self.url)

        self.assertEqual(response.status_code, 200)
        shown = response.context["preview"]
        self.assertEqual([entry["pk"] for entry in shown["removable"]], [removable.pk])
        self.assertEqual([entry["pk"] for entry in shown["kept"]], [kept.pk])
        self.assertEqual(shown["removable"][0]["site_name"], "Old Site")
        self.assertContains(response, "kept-reason")
        self.assertContains(response, f'name="preview_job" value="{preview.pk}"')
        self.assertEqual(VLAN.objects.count(), 2)

    def test_confirming_only_queues_the_removal_of_the_named_preview(self):
        named = self.vlan(10)
        preview = self.preview_job([named], [])
        client, _user = self.superuser_client()

        with patch(FETCH, side_effect=AssertionError("POST called Forward")), patch(
            "forward_netbox.jobs.enqueue_forward_job", return_value=preview
        ) as enqueue:
            response = client.post(
                self.url, {"action": "confirm", "preview_job": str(preview.pk)}
            )

        self.assertEqual(response.status_code, 302)
        enqueue.assert_called_once()
        self.assertEqual(enqueue.call_args.kwargs["preview_job_pk"], preview.pk)
        self.assertTrue(VLAN.objects.filter(pk=named.pk).exists())

    def test_confirming_a_list_of_vlans_without_a_preview_deletes_nothing(self):
        vlan = self.vlan(10)
        client, _user = self.superuser_client()

        with patch("forward_netbox.jobs.enqueue_forward_job") as enqueue:
            client.post(self.url, {"action": "confirm", "vlan": [vlan.pk]})

        enqueue.assert_not_called()
        self.assertEqual(VLAN.objects.count(), 1)
