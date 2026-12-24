# Shared fixtures for the public site-move tests: the old and new sites, the faked
# Forward fetch, and the preview and removal jobs driven through the page.
import uuid
from html.parser import HTMLParser
from unittest.mock import Mock
from unittest.mock import patch

from core.choices import JobStatusChoices
from core.models import Job
from core.models import ObjectChange
from core.models import ObjectType
from dcim.models import Device
from dcim.models import DeviceRole
from dcim.models import DeviceType
from dcim.models import Interface
from dcim.models import Manufacturer
from dcim.models import Site
from django.contrib.auth import get_user_model
from django.contrib.contenttypes.models import ContentType
from django.test import TestCase
from django.urls import reverse
from ipam.models import VLAN
from users.models import ObjectPermission
from users.models import User

from forward_netbox.choices import ForwardSyncStatusChoices
from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.utilities import site_move_leftovers as leftovers


def forward_rows(*pairs):
    """Forward's complete VLAN result, as (site slug, vlan number) pairs."""
    return [{"site": slug, "site_slug": slug, "vid": vid} for slug, vid in pairs]


def fetcher(rows):
    def fetch(sync, client, logger, model_string):
        return list(rows)

    return fetch


class SiteMoveFixture(TestCase):
    def setUp(self):
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="move-src",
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
            name="move-sync",
            source=source,
            status=ForwardSyncStatusChoices.COMPLETED,
            parameters={"snapshot_id": "latestProcessed"},
        )
        self.run = ForwardIngestion.objects.create(
            sync=self.sync, change_request_id=uuid.uuid4()
        )
        self.alice = User.objects.create(username="alice")
        self.old_site = Site.objects.create(name="Old Site", slug="old-site")
        self.live_site = Site.objects.create(name="Live Site", slug="live-site")
        # The Forward result still uses `live-site`; `old-site` is what a move left.
        self.scope_report = {
            "_tagged_names": {"dev-x"},
            "_forward_site_slugs": {"live-site"},
        }

    def vlan(self, site, vid, *, created_by="run", name=None):
        vlan = VLAN.objects.create(site=site, vid=vid, name=name or f"v{vid}")
        if created_by == "run":
            self.record_creation(vlan, self.run.change_request_id)
        elif created_by == "person":
            self.record_creation(vlan, uuid.uuid4())
        return vlan

    def record_creation(self, obj, request_id):
        ObjectChange.objects.create(
            request_id=request_id,
            user=self.alice,
            changed_object_type=ObjectType.objects.get_for_model(obj),
            changed_object_id=obj.pk,
            object_repr=str(obj),
            action="create",
            postchange_data={},
        )

    def removable_pks(self, result):
        return {entry["pk"] for entry in result["removable"]}

    def kept(self, result):
        return {entry["pk"]: entry["reason"] for entry in result["kept"]}


FETCH = "forward_netbox.utilities.scope_ipam_audit._default_fetch_rows"


CLIENT = "forward_netbox.models.ForwardSource.get_client"


SCOPE = "forward_netbox.utilities.scope_reconciliation.site_move_scope_report"


ENQUEUE = "forward_netbox.jobs.enqueue_forward_job"


PREVIEW = "site move VLAN preview"


REMOVAL = "site move VLAN removal"


class SiteMoveJobFixture(SiteMoveFixture):
    def setUp(self):
        super().setUp()
        self.admin = get_user_model().objects.create_superuser(
            username="site-move-admin", password="TestPassword123!", email="a@b.c"
        )
        self.sync_ct = ContentType.objects.get_for_model(ForwardSync)
        # The newest stored Forward report names only `live-site`.
        self.stored = {
            "_forward_site_pks": {self.live_site.pk},
            "_generated_at": "2026-12-07T09:00:00+00:00",
        }
        self.forward = [{"site": "live-site", "site_slug": "live-site", "vid": 1}]

    def job(self, suffix, *, status="running", data=None, user=None):
        return Job.objects.create(
            object_type=self.sync_ct,
            object_id=self.sync.pk,
            name=f"{self.sync.name} - {suffix}",
            status=status,
            job_id=uuid.uuid4(),
            user=user or self.admin,
            data=data,
        )

    def forward_and_report(self):
        """Patches for the stored report and Forward's complete VLAN result."""
        return (
            patch(SCOPE, side_effect=lambda sync: dict(self.stored)),
            patch(FETCH, side_effect=lambda *args, **kwargs: list(self.forward)),
            patch(CLIENT, return_value=Mock()),
        )

    def run_preview(self, *, branch=None):
        from netbox_branching.utilities import activate_branch

        from forward_netbox.jobs import _site_move_preview_work

        job = self.job(PREVIEW)
        scope, fetch, client = self.forward_and_report()
        with scope, fetch, client:
            if branch is None:
                _site_move_preview_work(job)
            else:
                # Only the work runs with the branch active, as it would if the
                # person's selected branch reached the worker.
                with activate_branch(branch):
                    _site_move_preview_work(job)
        job.refresh_from_db()
        job.status = JobStatusChoices.STATUS_COMPLETED
        job.save(update_fields=["status"])
        return job

    def run_removal(self, preview_job_pk, *, user=None):
        from forward_netbox.jobs import _site_move_remove_vlans_work

        job = self.job(REMOVAL, user=user)
        scope, fetch, client = self.forward_and_report()
        with scope, fetch, client:
            if preview_job_pk is None:
                _site_move_remove_vlans_work(job)
            else:
                _site_move_remove_vlans_work(job, preview_job_pk=preview_job_pk)
        job.refresh_from_db()
        return job

    def removal_refused(self, preview_job_pk):
        with self.assertRaises(leftovers.RemovalRefused) as caught:
            self.run_removal(preview_job_pk)
        return caught.exception.reason

    def interface_on(self, vlan):
        manufacturer = Manufacturer.objects.create(name="M", slug="m")
        device_type = DeviceType.objects.create(
            manufacturer=manufacturer, model="T", slug="t"
        )
        role = DeviceRole.objects.create(name="r", slug="r")
        device = Device.objects.create(
            name="dev-1", site=self.live_site, device_type=device_type, role=role
        )
        return Interface.objects.create(
            device=device,
            name="eth0",
            type="1000base-t",
            mode="access",
            untagged_vlan=vlan,
        )


ACTIONS = {"preview": "site_move_preview", "confirm": "site_move_remove_vlans"}


class _FormFields(HTMLParser):
    """Every ``name=`` attribute inside the form with the given id."""

    def __init__(self, form_id):
        super().__init__()
        self.form_id = form_id
        self.depth = 0
        self.found = False
        self.fields = []

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if self.depth:
            if tag == "form":
                self.depth += 1
            if "name" in attrs:
                self.fields.append((attrs["name"], attrs.get("value")))
        elif tag == "form" and attrs.get("id") == self.form_id:
            self.depth = 1
            self.found = True

    def handle_endtag(self, tag):
        if self.depth and tag == "form":
            self.depth -= 1


def _form_fields(content, form_id):
    parser = _FormFields(form_id)
    parser.feed(content)
    assert parser.found, f"no form#{form_id} on the page"
    return parser.fields


class ScenarioFixture(SiteMoveJobFixture):
    def setUp(self):
        super().setUp()
        self.url = reverse(
            "plugins:forward_netbox:forwardsync_site_move", kwargs={"pk": self.sync.pk}
        )
        self._device = None
        self._interfaces = 0

    def use(self, vlan):
        """Something starts using ``vlan``: an access interface carries it."""
        if self._device is None:
            # get_or_create: a provisioned branch starts with main's copies.
            manufacturer, _ = Manufacturer.objects.get_or_create(
                slug="sm", defaults={"name": "SM"}
            )
            device_type, _ = DeviceType.objects.get_or_create(
                slug="smt", defaults={"manufacturer": manufacturer, "model": "SMT"}
            )
            role, _ = DeviceRole.objects.get_or_create(
                slug="smr", defaults={"name": "smr"}
            )
            self._device, _ = Device.objects.get_or_create(
                name="sm-dev",
                site=self.live_site,
                defaults={"device_type": device_type, "role": role},
            )
        self._interfaces += 1
        return Interface.objects.create(
            device=self._device,
            name=f"eth{self._interfaces}-{uuid.uuid4().hex[:6]}",
            type="1000base-t",
            mode="access",
            untagged_vlan=vlan,
        )

    def api_post(self, user, kind, data=None):
        from rest_framework.test import APIRequestFactory
        from rest_framework.test import force_authenticate

        from forward_netbox.api.views import ForwardSyncViewSet

        request = APIRequestFactory().post(
            f"/api/plugins/forward/sync/{self.sync.pk}/x/",
            data=data or {},
            format="json",
        )
        force_authenticate(request, user=user)
        return ForwardSyncViewSet.as_view({"post": kind})(request, pk=self.sync.pk)

    def page_post(self, user, data):
        # A fresh client each time: Django keeps messages nobody has displayed in
        # the client's cookie or session, so a success message left by an earlier
        # POST would otherwise be read as this POST's outcome.
        self.client = self.client_class()
        self.client.force_login(user)
        return self.client.post(self.url, data)

    def page_get(self, user):
        self.client.force_login(user)
        scope, _fetch, _client = self.forward_and_report()
        with scope, patch(FETCH, side_effect=AssertionError("the page called Forward")):
            return self.client.get(self.url)

    def user_with(self, username, *grants):
        user = User.objects.create(username=username)
        for index, (model, actions) in enumerate(grants):
            permission = ObjectPermission.objects.create(
                name=f"{username}-{index}", actions=actions
            )
            permission.object_types.add(ObjectType.objects.get_for_model(model))
            permission.users.add(user)
        return user

    def finished_job(self):
        """What the faked queue hands back: finished, so no overlap guard sees it."""
        return self.job("handed back by the fake", status="completed")
