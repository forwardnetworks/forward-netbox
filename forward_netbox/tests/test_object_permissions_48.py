# Permissions as a user who is not a superuser (NetBox 4.8). Every test here
# signs in as an ordinary user with exactly the object permissions it names,
# because a superuser passes every check these cover.
import unittest
import uuid
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import patch

from core.choices import JobStatusChoices
from core.choices import ObjectChangeActionChoices
from core.models import Job
from core.models import ObjectType
from dcim.models import Device
from dcim.models import DeviceRole
from dcim.models import DeviceType
from dcim.models import Manufacturer
from dcim.models import Platform
from dcim.models import Site
from django.apps import apps
from django.contrib.auth import get_user_model
from django.contrib.contenttypes.models import ContentType
from django.core.exceptions import PermissionDenied
from django.test import Client
from django.test import TestCase
from django.urls import reverse
from django.utils import timezone
from netbox_branching.models import Branch
from netbox_branching.models import ChangeDiff
from rest_framework.test import APIClient
from users.models import ObjectPermission

from forward_netbox.jobs import _merge_site_relabel_duplicates_work
from forward_netbox.jobs import _prune_forward_orphans_work
from forward_netbox.jobs import _prune_uncovered_devices_work
from forward_netbox.jobs import ChangeValidationJob
from forward_netbox.jobs import ChangeVerifyJob
from forward_netbox.jobs import ScopeReconciliationJob
from forward_netbox.models import ForwardChange
from forward_netbox.models import ForwardDeviceAnalysis
from forward_netbox.models import ForwardDeviceIdentity
from forward_netbox.models import ForwardDriftPolicy
from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardIngestionIssue
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.models import ForwardValidationRun
from forward_netbox.template_content import ForwardDeviceAnalysisPanel
from forward_netbox.template_content import ForwardDeviceOwnershipPanel
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.utilities import tenant_scope
from forward_netbox.utilities.scope_reconciliation import prune_orphan_sites

COMPUTE = "forward_netbox.utilities.scope_reconciliation.compute_scope_reconciliation"

HAS_JOB_ACCESS = any(field.name == "access" for field in Job._meta.get_fields())


# netbox-dlm declares no support for this NetBox, so its cases skip as the
# other DLM tests do.
DLM_INSTALLED = apps.is_installed("netbox_dlm")


def grant(user, model, *actions, constraints=None):
    permission = ObjectPermission.objects.create(
        name=f"{user.username}-{model._meta.label_lower}-{uuid.uuid4().hex[:8]}",
        actions=list(actions),
        constraints=constraints,
    )
    permission.object_types.add(ObjectType.objects.get_for_model(model))
    permission.users.add(user)


def make_user(name):
    return get_user_model().objects.create_user(username=name, password="x")


def reloaded(user):
    """The user without the permission cache of an earlier check."""
    return get_user_model().objects.get(pk=user.pk)


class Fixture(TestCase):
    def setUp(self):
        self.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="op-src",
            type="saas",
            url="https://forward.example.com",
            status="ready",
            parameters={"network_id": "net-1", "username": "u", "password": "p"},
        )
        self.sync = self.make_sync("op-sync")
        self.other_sync = self.make_sync("op-other-sync")
        # Rows made here stand for rows an earlier run wrote, so they carry the tenant.
        self.enterContext(tenant_scope.active(self.sync))

    def make_sync(self, name):
        return ForwardSync.objects.create(
            name=name,
            source=self.source,
            parameters={"snapshot_id": "latestProcessed"},
        )

    def web(self, user):
        client = Client()
        client.force_login(user)
        return client

    def api(self, user):
        client = APIClient()
        client.force_authenticate(user)
        return client

    def devices(self, count=2, prefix="op-dev"):
        site = Site.objects.create(name=f"{prefix}-site", slug=f"{prefix}-site")
        manufacturer = Manufacturer.objects.create(
            name=f"{prefix}-mfr", slug=f"{prefix}-mfr"
        )
        device_type = DeviceType.objects.create(
            manufacturer=manufacturer, model=prefix, slug=prefix
        )
        role = DeviceRole.objects.create(name=prefix, slug=prefix)
        return [
            Device.objects.create(
                name=f"{prefix}-{index}",
                site=site,
                device_type=device_type,
                role=role,
            )
            for index in range(count)
        ]


class ChangeCanEnqueueItsJobsTest(Fixture):
    def test_validate_and_verify_jobs_are_created_on_the_change(self):
        change = ForwardChange.objects.create(source=self.source, title="c")
        user = make_user("changer")
        viewer = make_user("viewer")
        grant(viewer, ForwardChange, "view")
        grant(viewer, Job, "view")
        stranger = make_user("stranger")
        grant(stranger, Job, "view")

        jobs = [
            ChangeValidationJob.enqueue(instance=change, user=user, run_id=0),
            ChangeVerifyJob.enqueue(instance=change, user=user),
        ]

        for job in jobs:
            self.assertEqual(job.object, change)
            self.assertIn(job, Job.objects.restrict(viewer, "view"))
            if HAS_JOB_ACCESS:
                self.assertEqual(job.access, "object")
                self.assertNotIn(job, Job.objects.restrict(stranger, "view"))
            else:
                # NetBox 4.7: permissions on Job alone decide who reads a job.
                self.assertIn(job, Job.objects.restrict(stranger, "view"))
        self.assertEqual(change.jobs.count(), 2)


class SyncJobAccessTest(Fixture):
    def test_jobs_bound_to_a_sync_are_readable_only_with_the_sync(self):
        viewer = make_user("viewer")
        grant(viewer, ForwardSync, "view", constraints={"pk": self.sync.pk})
        grant(viewer, Job, "view")

        jobs = [
            self.sync.enqueue_sync_job(user=viewer, adhoc=True),
            ScopeReconciliationJob.enqueue(instance=self.other_sync, user=viewer),
        ]

        visible = set(Job.objects.restrict(viewer, "view"))
        self.assertIn(jobs[0], visible)
        if HAS_JOB_ACCESS:
            self.assertEqual([job.access for job in jobs], ["object", "object"])
            self.assertNotIn(jobs[1], visible)
        else:
            # NetBox 4.7: permissions on Job alone decide who reads a job.
            self.assertIn(jobs[1], visible)


class ButtonViewsWorkForNonSuperusersTest(Fixture):
    VIEWS = (
        ("tag_backfilled", "dcim.device", "change"),
        ("tag_delete_eligible_ipam", "ipam.prefix", "change"),
        ("tag_bgp_neighbour_ips", "ipam.ipaddress", "change"),
        ("prune_stale_hardware_notices", "netbox_dlm.hardwarenotice", "delete"),
        ("prune_uncovered", "dcim.device", "delete"),
        ("prune_out_of_scope_catalogue", "netbox_routing.prefixlist", "delete"),
        ("remove_stale_device_rows", None, "delete"),
        ("restore_platforms", "dcim.device", "change"),
        ("merge_site_relabel_duplicates", "dcim.device", "delete"),
        ("release_foreign_delete_blockers", "dcim.device", "delete"),
        ("prune_uncovered_device", "dcim.device", "delete"),
        ("prune_orphans", "dcim.device", "delete"),
        ("resolve_query_ids", "forward_netbox.forwardnqemap", "change"),
        ("publish_bundled_queries", "forward_netbox.forwardnqemap", "change"),
    )

    def _views(self):
        return [
            row
            for row in self.VIEWS
            if DLM_INSTALLED or not (row[1] or "").startswith("netbox_dlm.")
        ]

    def _grant_model(self, user, label, action):
        from forward_netbox.utilities.stale_row_cleanup import (
            STALE_ROW_CLEANUP_MODELS,
        )

        labels = STALE_ROW_CLEANUP_MODELS if label is None else (label,)
        for each in labels:
            grant(user, apps.get_model(each), action)
        if label == "dcim.device" and action == "change":
            grant(user, apps.get_model("virtualization.virtualmachine"), "change")
            grant(user, apps.get_model("extras.configcontext"), "change")

    def _post(self, user, name):
        url = reverse(
            f"plugins:forward_netbox:forwardsync_{name}", kwargs={"pk": self.sync.pk}
        )
        with patch(
            "forward_netbox.views.publish_builtin_nqe_map_queries", return_value=[]
        ), patch("forward_netbox.views.resolve_nqe_map_query_ids", return_value=[]):
            return self.web(user).post(url, {})

    def test_the_sync_and_model_permissions_are_enough(self):
        for name, label, action in self._views():
            with self.subTest(view=name):
                user = make_user(f"ok-{name}")
                grant(user, ForwardSync, "view", "run")
                self._grant_model(user, label, action)

                self.assertEqual(self._post(user, name).status_code, 302)

    def test_the_model_permission_alone_is_refused(self):
        for name, label, action in self._views():
            with self.subTest(view=name):
                user = make_user(f"no-{name}")
                grant(user, ForwardSync, "view", "change", "delete")
                self._grant_model(user, label, action)

                self.assertEqual(self._post(user, name).status_code, 403)

    def test_the_sync_permission_alone_is_refused(self):
        for name, _label, _action in self._views():
            with self.subTest(view=name):
                user = make_user(f"only-{name}")
                grant(user, ForwardSync, "view", "run")

                self.assertEqual(self._post(user, name).status_code, 403)


class SyncActionApiTest(Fixture):
    def _url(self, sync, action):
        return reverse(
            f"plugins-api:forward_netbox-api:forwardsync-{action}",
            kwargs={"pk": sync.pk},
        )

    def test_run_is_enough_and_is_limited_to_the_permitted_syncs(self):
        user = make_user("runner")
        grant(user, ForwardSync, "view", "run", constraints={"pk": self.sync.pk})
        client = self.api(user)

        for action in ("sync", "validate", "recover-stuck-sync"):
            with self.subTest(action=action):
                refused = client.post(self._url(self.other_sync, action), {})
                self.assertEqual(refused.status_code, 404)
        self.assertFalse(self.other_sync.jobs.exists())

        self.assertEqual(
            client.post(self._url(self.sync, "validate"), {}).status_code, 201
        )

    def test_add_is_not_run(self):
        user = make_user("adder")
        grant(user, ForwardSync, "view", "add")
        grant(user, Device, "delete")

        response = self.api(user).post(self._url(self.sync, "prune-orphans"), {})

        self.assertEqual(response.status_code, 403)
        self.assertFalse(self.sync.jobs.exists())

    def test_the_sync_user_cannot_be_written(self):
        user = make_user("editor")
        victim = make_user("victim")
        grant(user, ForwardSync, "view", "change")
        grant(user, ForwardSource, "view")
        self.sync.user = user
        self.sync.save()
        url = reverse(
            "plugins-api:forward_netbox-api:forwardsync-detail",
            kwargs={"pk": self.sync.pk},
        )

        response = self.api(user).patch(url, {"user": victim.pk}, format="json")

        self.assertEqual(response.status_code, 200)
        self.sync.refresh_from_db()
        self.assertEqual(self.sync.user, user)


class ForceAllowApiTest(Fixture):
    def _run(self):
        return ForwardValidationRun.objects.create(
            sync=self.sync,
            policy=ForwardDriftPolicy.objects.get_or_create(name="op-policy")[0],
            status="blocked",
            allowed=False,
            snapshot_selector="latestProcessed",
            snapshot_id="snapshot-1",
            blocking_reasons=["x"],
        )

    def _post(self, user, run):
        url = reverse(
            "plugins-api:forward_netbox-api:forwardvalidationrun-force-allow",
            kwargs={"pk": run.pk},
        )
        return self.api(user).post(url, {"reason": "reviewed"}, format="json")

    def test_change_is_enough_and_is_limited_to_the_permitted_runs(self):
        allowed, other = self._run(), self._run()
        user = make_user("forcer")
        grant(
            user,
            ForwardValidationRun,
            "view",
            "change",
            constraints={"pk": allowed.pk},
        )

        self.assertEqual(self._post(user, other).status_code, 404)
        self.assertEqual(self._post(user, allowed).status_code, 200)
        other.refresh_from_db()
        self.assertFalse(other.allowed)

    def test_add_is_not_change(self):
        run = self._run()
        user = make_user("adder")
        grant(user, ForwardValidationRun, "view", "add")

        self.assertEqual(self._post(user, run).status_code, 403)


class SourceLookupApiTest(Fixture):
    def test_a_source_the_user_may_not_view_is_never_contacted(self):
        user = make_user("mapper")
        grant(user, apps.get_model("forward_netbox.forwardnqemap"), "view")
        grant(user, ForwardSync, "view")
        cases = (
            ("forwardnqemap-available-query-folders", {}),
            ("forwardnqemap-available-queries", {}),
            ("forwardnqemap-available-query-commits", {"query_id": "Q_1"}),
            ("forwardsync-available-snapshots", {}),
        )
        for name, extra in cases:
            with self.subTest(endpoint=name), patch.object(
                ForwardSource, "get_client"
            ) as get_client:
                response = self.api(user).get(
                    reverse(f"plugins-api:forward_netbox-api:{name}"),
                    {"source_id": self.source.pk, **extra},
                )

                self.assertEqual(response.status_code, 200)
                get_client.assert_not_called()


class DeleteJobsFollowDevicePermissionsTest(Fixture):
    def _job(self, user, name):
        return Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=self.sync.pk,
            name=name,
            user=user,
            job_id=uuid.uuid4(),
        )

    def _deleter(self, *devices):
        user = make_user("deleter")
        pks = [device.pk for device in devices]
        grant(user, Device, "delete", "change", constraints={"pk__in": pks})
        return user

    def test_orphan_prune_keeps_the_devices_the_user_may_not_delete(self):
        mine, theirs = self.devices()
        names = {mine.name, theirs.name}
        report = {
            "_out_of_scope": names,
            "_out_of_scope_pks": [mine.pk, theirs.pk],
            "_tagged_names": {"still-here"},
            "_device_tagged_names": {"still-here"},
            "_absence_kinds": {name: "absent" for name in names},
            "netbox_out_of_scope": 2,
            "forward_previously_managed": 10000,
        }
        job = self._job(self._deleter(mine), "prune orphans")

        with patch(COMPUTE, return_value=report), patch(
            "forward_netbox.utilities.scope_reconciliation.prune_orphan_sites",
            return_value={"pruned_site_count": 0},
        ):
            _prune_forward_orphans_work(job, include_quarantined=True)

        self.assertFalse(Device.objects.filter(pk=mine.pk).exists())
        self.assertTrue(Device.objects.filter(pk=theirs.pk).exists())
        self.assertEqual(job.data["permission_refused_device_count"], 1)

    def test_uncovered_prune_keeps_the_devices_the_user_may_not_delete(self):
        mine, theirs = self.devices()
        names = {mine.name, theirs.name}
        report = {
            "_owned_untagged": names,
            "_owned_untagged_pks": [mine.pk, theirs.pk],
            "_tagged_names": {"still-here"},
            "_device_tagged_names": {"still-here"},
            "_absence_kinds": {name: "absent" for name in names},
            "netbox_out_of_scope": 0,
            "forward_previously_managed": 10000,
        }
        job = self._job(self._deleter(mine), "prune uncovered devices")

        with patch(COMPUTE, return_value=report):
            _prune_uncovered_devices_work(job, include_quarantined=True)

        self.assertFalse(Device.objects.filter(pk=mine.pk).exists())
        self.assertTrue(Device.objects.filter(pk=theirs.pk).exists())
        self.assertEqual(job.data["permission_refused_device_count"], 1)

    def test_relabel_merge_keeps_the_pair_the_user_may_not_delete(self):
        old_site = Site.objects.create(name="old", slug="old")
        new_site = Site.objects.create(name="new", slug="new")
        template = self.devices(1, prefix="tmpl")[0]
        pairs = []
        for name in ("core-1", "core-2"):
            older, newer = (
                Device.objects.create(
                    name=name,
                    site=site,
                    device_type=template.device_type,
                    role=template.role,
                )
                for site in (old_site, new_site)
            )
            ForwardDeviceIdentity.objects.create(
                sync=self.sync, source_device_key=name, device=older
            )
            pairs.append((older, newer))
        Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=self.sync.pk,
            name=f"{self.sync.name} - scope reconciliation",
            status=JobStatusChoices.STATUS_COMPLETED,
            completed=timezone.now() + timedelta(seconds=1),
            job_id=uuid.uuid4(),
            data={
                "forward_site_id_by_device_pk": {
                    str(device.pk): new_site.pk for pair in pairs for device in pair
                },
                "forward_site_ambiguous_device_ids": [],
                "forward_site_source": {"available": True, "error": "", "rows": 1},
            },
        )
        job = self._job(self._deleter(*pairs[0]), "merge site-relabel duplicates")

        _merge_site_relabel_duplicates_work(job)

        self.assertFalse(Device.objects.filter(pk=pairs[0][1].pk).exists())
        self.assertTrue(Device.objects.filter(pk=pairs[1][1].pk).exists())
        self.assertEqual(job.data["merged_count"], 1)
        self.assertEqual(
            [row["reason"] for row in job.data["failed_pairs"]], ["not_permitted"]
        )


class DeleteNeedsItsOwnRightsTest(Fixture):
    def test_a_job_whose_user_was_deleted_deletes_nothing(self):
        device = self.devices(1)[0]
        job = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=self.sync.pk,
            name="prune orphans",
            job_id=uuid.uuid4(),
        )
        report = {
            "_out_of_scope": {device.name},
            "_out_of_scope_pks": [device.pk],
            "_tagged_names": {"still-here"},
            "_device_tagged_names": {"still-here"},
            "_absence_kinds": {device.name: "absent"},
            "netbox_out_of_scope": 1,
            "forward_previously_managed": 10000,
        }

        with patch(COMPUTE, return_value=report), self.assertRaises(PermissionDenied):
            _prune_forward_orphans_work(job, include_quarantined=True)

        self.assertTrue(Device.objects.filter(pk=device.pk).exists())

    def test_unused_sites_need_the_right_to_delete_them(self):
        mine = Site.objects.create(name="mine", slug="mine")
        theirs = Site.objects.create(name="theirs", slug="theirs")
        user = make_user("sites")
        grant(user, Site, "delete", constraints={"pk": mine.pk})
        report = {
            "_tagged_names": {"still-here"},
            "_device_tagged_names": {"still-here"},
            "_forward_site_slugs": {"elsewhere"},
        }

        prune_orphan_sites(self.sync, report=report, user=user)

        self.assertFalse(Site.objects.filter(pk=mine.pk).exists())
        self.assertTrue(Site.objects.filter(pk=theirs.pk).exists())

    def test_the_unmanaged_prune_button_needs_run_on_the_sync(self):
        device = self.devices(1)[0]
        url = reverse("plugins:forward_netbox:device_list_prune_unmanaged")
        data = {"pk": [device.pk], "_confirm": "1", "confirm_count": "1"}
        for name, actions, queued in (("no", ("view",), 0), ("yes", ("run",), 1)):
            with self.subTest(user=name), patch(
                "forward_netbox.utilities.sync_facade.enqueue_button_job"
            ) as enqueue:
                enqueue.return_value = SimpleNamespace(pk=1)
                user = make_user(name)
                grant(user, ForwardSync, *actions)
                grant(user, Device, "delete")

                self.web(user).post(f"{url}?forward_sync={self.sync.pk}", data)

                self.assertEqual(enqueue.call_count, queued)


class ListedRowsAreRestrictedTest(Fixture):
    def _rows(self, user, name, pk):
        response = self.web(user).get(
            reverse(f"plugins:forward_netbox:{name}", kwargs={"pk": pk})
        )
        self.assertEqual(response.status_code, 200)
        return [row.record.pk for row in response.context["table"].rows]

    def test_a_syncs_ingestions(self):
        mine = ForwardIngestion.objects.create(sync=self.sync)
        ForwardIngestion.objects.create(sync=self.sync)
        user = make_user("lister")
        grant(user, ForwardSync, "view")
        grant(user, ForwardIngestion, "view", constraints={"pk": mine.pk})

        self.assertEqual(
            self._rows(user, "forwardsync_ingestions", self.sync.pk), [mine.pk]
        )

    def test_an_ingestions_issues(self):
        ingestion = ForwardIngestion.objects.create(sync=self.sync)
        mine, _other = (
            ForwardIngestionIssue.objects.create(
                ingestion=ingestion, message=name, exception="E"
            )
            for name in ("a", "b")
        )
        user = make_user("lister")
        grant(user, ForwardIngestion, "view")
        grant(user, ForwardIngestionIssue, "view", constraints={"pk": mine.pk})

        self.assertEqual(
            self._rows(user, "forwardingestion_issues", ingestion.pk), [mine.pk]
        )

    def test_an_ingestions_changes_and_one_change(self):
        branch = Branch.objects.create(name="op-branch")
        ingestion = ForwardIngestion.objects.create(sync=self.sync, branch=branch)
        mine, other = (
            ChangeDiff.objects.create(
                branch=branch,
                object_type=ObjectType.objects.get(app_label="dcim", model="site"),
                object_id=object_id,
                object_repr=f"site-{object_id}",
                action=ObjectChangeActionChoices.ACTION_CREATE,
                modified={"name": "x"},
            )
            for object_id in (1, 2)
        )
        user = make_user("lister")
        grant(user, ForwardIngestion, "view")
        grant(user, ChangeDiff, "view", constraints={"pk": mine.pk})

        self.assertEqual(
            self._rows(user, "forwardingestion_change", ingestion.pk), [mine.pk]
        )
        client = self.web(user)
        for diff, status in ((mine, 200), (other, 404)):
            url = reverse(
                "plugins:forward_netbox:forwardingestion_change_diff",
                kwargs={"pk": ingestion.pk, "change_pk": diff.pk},
            )
            self.assertEqual(
                client.get(url, HTTP_HX_REQUEST="true").status_code, status
            )

    @unittest.skipUnless(DLM_INSTALLED, "netbox-dlm is not installed")
    def test_a_devices_cves(self):
        device = self.devices(1)[0]
        cve_model = apps.get_model("netbox_dlm", "cve")
        version = apps.get_model("netbox_dlm", "softwareversion").objects.create(
            platform=Platform.objects.create(name="p", slug="p"), version="1.0"
        )
        mine, _other = (
            apps.get_model("netbox_dlm", "vulnerability").objects.create(
                device=device,
                software_version=version,
                cve=cve_model.objects.create(cve_id=cve_id, severity="high"),
            )
            for cve_id in ("CVE-2026-0001", "CVE-2026-0002")
        )
        user = make_user("lister")
        grant(user, Device, "view")
        grant(
            user,
            apps.get_model("netbox_dlm", "vulnerability"),
            "view",
            constraints={"pk": mine.pk},
        )

        response = self.web(user).get(f"/dcim/devices/{device.pk}/forward-cves/")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(list(response.context["vulnerabilities"]), [mine])

    def _panel(self, panel, device, user):
        request = SimpleNamespace(user=reloaded(user))
        return panel(context={"object": device, "request": request}).right_page()

    def test_the_analysis_panel(self):
        device = self.devices(1)[0]
        ForwardDeviceAnalysis.objects.create(sync=self.sync, device=device)
        stranger = make_user("stranger")
        viewer = make_user("viewer")
        grant(viewer, ForwardDeviceAnalysis, "view")

        self.assertEqual(self._panel(ForwardDeviceAnalysisPanel, device, stranger), "")
        self.assertIn(
            "Forward Analysis",
            self._panel(ForwardDeviceAnalysisPanel, device, viewer),
        )

    def test_the_ownership_panel_names_only_viewable_syncs(self):
        device = self.devices(1)[0]
        for sync in (self.sync, self.other_sync):
            ForwardDeviceIdentity.objects.create(
                sync=sync, source_device_key=device.name, device=device
            )
        stranger = make_user("stranger")
        viewer = make_user("viewer")
        grant(viewer, ForwardSync, "view", constraints={"pk": self.sync.pk})

        self.assertEqual(self._panel(ForwardDeviceOwnershipPanel, device, stranger), "")
        rendered = self._panel(ForwardDeviceOwnershipPanel, device, viewer)
        self.assertIn("op-sync", rendered)
        self.assertNotIn("op-other-sync", rendered)
