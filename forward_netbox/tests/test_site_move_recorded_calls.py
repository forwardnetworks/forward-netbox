# The calls the VLAN removal records, rewritten after a reader found that the first
# versions of these tests could not fail on the tree before the fix.
#
# S06: the earlier test made Forward and the client raise AssertionError when
# called. The view before the fix caught every Exception, so a call to Forward
# was swallowed and the test still passed. Here the fakes answer normally and
# record each call, and the test asserts afterwards that none was made.
#
# S22: its own test. The earlier one was shared with S23.
import itertools
from unittest.mock import Mock
from unittest.mock import patch

from dcim.models import Site
from django.contrib import messages as message_levels
from django.contrib.messages import get_messages
from django.test import override_settings
from django.utils import timezone
from ipam.models import VLAN

from forward_netbox.choices import ForwardSyncStatusChoices
from forward_netbox.models import ForwardSync
from forward_netbox.tests.site_move_fixtures import _form_fields
from forward_netbox.tests.site_move_fixtures import ACTIONS
from forward_netbox.tests.site_move_fixtures import CLIENT
from forward_netbox.tests.site_move_fixtures import ENQUEUE
from forward_netbox.tests.site_move_fixtures import FETCH
from forward_netbox.tests.site_move_fixtures import PREVIEW
from forward_netbox.tests.site_move_fixtures import ScenarioFixture
from forward_netbox.tests.site_move_fixtures import SCOPE


class NoRequestCallsForwardTest(ScenarioFixture):
    """S06, over 33 old sites holding 3,105 VLANs and every combination of preview
    state, run state and merge state, through the page and the REST API."""

    SITES = 33
    VLANS = 3105

    def setUp(self):
        super().setUp()
        sites = Site.objects.bulk_create(
            Site(name=f"Moved {index}", slug=f"moved-{index}")
            for index in range(self.SITES)
        )
        VLAN.objects.bulk_create(
            VLAN(site=sites[index % self.SITES], vid=index // self.SITES + 1, name="x")
            for index in range(self.VLANS)
        )
        self.assertEqual(VLAN.objects.count(), self.VLANS)
        self.listing = [
            {"pk": pk, "vid": vid, "site_id": site_id}
            for pk, vid, site_id in VLAN.objects.values_list("pk", "vid", "site_id")
        ]

    def completed_preview(self):
        return self.job(
            PREVIEW,
            status="completed",
            data={
                "generated_at": timezone.now().isoformat(),
                "complete": True,
                "reason": "",
                "removable": self.listing,
                "kept": [],
            },
        )

    def arrange(self, previews, writing):
        """Rows for one state; returns the preview a confirm names, or None."""
        named = None
        if previews in ("completed", "completed and another running"):
            named = self.completed_preview()
        if previews in ("running", "completed and another running"):
            self.job(PREVIEW, status="running")
        if writing == "run queued":
            self.job("adhoc", status="pending")
        elif writing == "run running":
            self.job("adhoc", status="running")
        elif writing == "sync merging":
            ForwardSync.objects.filter(pk=self.sync.pk).update(
                status=ForwardSyncStatusChoices.MERGING
            )
        return named

    def reset(self):
        self.sync.jobs.all().delete()
        ForwardSync.objects.filter(pk=self.sync.pk).update(
            status=ForwardSyncStatusChoices.COMPLETED
        )

    def recording_forward(self):
        """Fakes that answer as Forward would and record every call: nothing a
        view catches can hide that it called them."""
        fetch = Mock(side_effect=lambda *args, **kwargs: list(self.forward))
        client = Mock(return_value=Mock())
        scope = Mock(side_effect=lambda sync: dict(self.stored))
        return fetch, client, scope

    @override_settings(DATA_UPLOAD_MAX_NUMBER_FIELDS=1000)
    def test_no_request_calls_forward_deletes_or_queues_more_than_one_job(self):
        previews = ("none", "completed", "running", "completed and another running")
        writing = ("idle", "run queued", "run running", "sync merging")
        accepted = refused = 0
        for state, action, channel in itertools.product(
            itertools.product(previews, writing), ACTIONS, ("page", "api")
        ):
            with self.subTest(state=state, action=action, channel=channel):
                named = self.arrange(*state)
                data = {"preview_job": named.pk if named else 0}
                fetch, client, scope = self.recording_forward()
                with patch(FETCH, fetch), patch(CLIENT, client), patch(
                    SCOPE, scope
                ), patch(ENQUEUE, return_value=self.finished_job()) as enqueue:
                    if channel == "page":
                        response = self.page_post(
                            self.admin,
                            {"action": action, **(data if action == "confirm" else {})},
                        )
                        ok = any(
                            message.level == message_levels.SUCCESS
                            for message in get_messages(response.wsgi_request)
                        )
                    else:
                        response = self.api_post(
                            self.admin,
                            ACTIONS[action],
                            data if action == "confirm" else {},
                        )
                        ok = response.status_code == 201
                self.assertEqual(
                    fetch.call_count, 0, "the request fetched from Forward"
                )
                self.assertEqual(client.call_count, 0, "the request built a client")
                self.assertEqual(enqueue.call_count, 1 if ok else 0)
                self.assertEqual(VLAN.objects.count(), self.VLANS)
                accepted += ok
                refused += not ok
                self.reset()
        # Both outcomes occurred, over all 64 cases.
        self.assertEqual(accepted + refused, 64)
        self.assertGreater(accepted, 0)
        self.assertGreater(refused, 0)

    @override_settings(DATA_UPLOAD_MAX_NUMBER_FIELDS=1000)
    def test_the_confirm_form_carries_one_preview_field_for_3105_vlans(self):
        preview = self.completed_preview()
        fetch, client, scope = self.recording_forward()
        self.client.force_login(self.admin)

        with patch(FETCH, fetch), patch(CLIENT, client), patch(SCOPE, scope):
            response = self.client.get(self.url)

        self.assertEqual(fetch.call_count, 0, "the page fetched from Forward")
        self.assertEqual(client.call_count, 0, "the page built a client")
        fields = _form_fields(response.content.decode(), "site-move-confirm")
        self.assertEqual(
            sorted(name for name, _value in fields),
            ["action", "csrfmiddlewaretoken", "preview_job"],
        )
        self.assertIn(("preview_job", str(preview.pk)), fields)


class ALeftoverIsOfferedTest(ScenarioFixture):
    """S22: a VLAN the sync made, absent from Forward's complete result, unused,
    on a site the newest stored report leaves out, is listed as removable."""

    def test_the_leftover_on_an_unnamed_site_is_listed_as_removable(self):
        leftover = self.vlan(self.old_site, 100)

        job = self.run_preview()

        self.assertTrue(job.data["complete"])
        [entry] = [e for e in job.data["removable"] if e["pk"] == leftover.pk]
        self.assertEqual(
            entry, {"pk": leftover.pk, "vid": 100, "site_id": self.old_site.pk}
        )
        self.assertNotIn(leftover.pk, {e["pk"] for e in job.data["kept"]})
