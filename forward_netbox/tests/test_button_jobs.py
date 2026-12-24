# Shared overlap-guard/enqueue path for the operator "button jobs"
# (dependency preview, prune orphans, and delete-eligible IPAM tagging). The
# HTML buttons and REST API actions must produce
# byte-identical job names (several lookups match on these strings) and refuse
# to stack duplicates.
from unittest.mock import Mock
from unittest.mock import patch

from core.choices import JobStatusChoices
from core.models import Job
from django.contrib.contenttypes.models import ContentType
from django.test import TestCase

from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.utilities.sync_facade import BUTTON_JOB_SPECS
from forward_netbox.utilities.sync_facade import enqueue_button_job
from forward_netbox.utilities.sync_facade import JobAlreadyActive


class ButtonJobEnqueueTest(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="button-src",
            type="saas",
            url="https://fwd.app",
            status="ready",
            parameters={
                "username": "user@example.com",
                "password": "secret",
                "verify": True,
                "network_id": "net-1",
            },
        )
        cls.sync = ForwardSync.objects.create(
            name="button-sync",
            source=cls.source,
            parameters={"snapshot_id": "latestProcessed"},
        )

    def _job(self, name, status=JobStatusChoices.STATUS_PENDING, job_id_suffix="0"):
        return Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=self.sync.pk,
            name=name,
            status=status,
            job_id=f"123e4567-e89b-12d3-a456-42661417400{job_id_suffix}",
        )

    def test_job_names_match_supported_operator_actions(self):
        # Several lookups couple to these strings (drift report + preview GET
        # use icontains "dependency preview"; the webhook checks "- adhoc"/
        # "- scheduled"; auto-prune appends " (auto)"). Renaming breaks them.
        expected = {
            "dependency_preview": "dependency preview",
            "prune_orphans": "prune orphans",
            "tag_delete_eligible_ipam": "tag delete-eligible IPAM",
            "tag_bgp_neighbour_ips": "tag BGP neighbour addresses",
        }
        for kind, suffix in expected.items():
            self.assertEqual(BUTTON_JOB_SPECS[kind][1], suffix, kind)

    def test_every_kind_is_fully_specified(self):
        # The pinned names above cover only the kinds other code matches on.
        # Everything in the registry still needs a whole spec, because a kind
        # missing a suffix enqueues "sync - " and a kind missing a permission
        # would be checked against the empty string.
        for kind, spec in BUTTON_JOB_SPECS.items():
            with self.subTest(kind=kind):
                path, suffix, permission = spec
                self.assertRegex(path, r"^forward_netbox\.jobs\.\w+Job$", kind)
                self.assertTrue(suffix.strip(), kind)
                self.assertIn(".", permission, kind)

    def test_enqueue_uses_spec_path_and_name(self):
        with patch(
            "forward_netbox.jobs.enqueue_forward_job",
            return_value=Mock(pk=1),
        ) as enqueue:
            enqueue_button_job(self.sync, "dependency_preview", None)
        kwargs = enqueue.call_args.kwargs
        self.assertEqual(kwargs["name"], "button-sync - dependency preview")
        self.assertIs(kwargs["instance"], self.sync)

    def test_enqueue_forwards_explicit_job_kwargs(self):
        with patch(
            "forward_netbox.jobs.enqueue_forward_job",
            return_value=Mock(pk=1),
        ) as enqueue:
            enqueue_button_job(
                self.sync,
                "prune_orphans",
                None,
                job_kwargs={"snapshot_id": "snapshot-1"},
            )

        self.assertEqual(enqueue.call_args.kwargs["snapshot_id"], "snapshot-1")

    def test_pending_duplicate_raises(self):
        self._job("button-sync - dependency preview")
        with patch("forward_netbox.jobs.enqueue_forward_job") as enqueue:
            with self.assertRaises(JobAlreadyActive):
                enqueue_button_job(self.sync, "dependency_preview", None)
        enqueue.assert_not_called()

    def test_completed_job_does_not_block(self):
        self._job(
            "button-sync - dependency preview",
            status=JobStatusChoices.STATUS_COMPLETED,
        )
        with patch(
            "forward_netbox.jobs.enqueue_forward_job",
            return_value=Mock(pk=2),
        ) as enqueue:
            enqueue_button_job(self.sync, "dependency_preview", None)
        enqueue.assert_called_once()

    def test_active_sync_blocks_prune_but_not_other_kinds(self):
        self._job("button-sync - adhoc", status=JobStatusChoices.STATUS_RUNNING)
        with self.assertRaises(JobAlreadyActive):
            enqueue_button_job(self.sync, "prune_orphans", None)
        with patch(
            "forward_netbox.jobs.enqueue_forward_job",
            return_value=Mock(pk=3),
        ) as enqueue:
            enqueue_button_job(self.sync, "dependency_preview", None)
        enqueue.assert_called_once()


class ButtonJobAPIActionTest(TestCase):
    """REST parity for the supported button jobs: per-action permission, 201 +
    JobSerializer on success, 202 already_running when an equivalent job is
    active (idempotent for retry-blind schedulers)."""

    # Derived, not listed: a hardcoded three left prune_uncovered and
    # prune_stale_hardware_notices with no REST parity and nothing noticed.
    # The action method is named after the kind, which is what makes this
    # enumerable at all.
    KINDS = tuple((kind, spec[1]) for kind, spec in BUTTON_JOB_SPECS.items())

    # release_foreign_delete_blockers has no whole-set meaning, so an empty
    # POST is a 400 from its own validation, not a bare-button success -
    # every other kind must still accept an empty body, which is what this
    # test enforces for them.
    EXTRA_POST_DATA = {
        "prune_unmanaged": {"device_pks": [1]},
        "release_foreign_delete_blockers": {
            "device": "1",
            "expected_blockers": {"netbox_routing.OSPFInstance": 1},
        },
    }

    @classmethod
    def setUpTestData(cls):
        from django.contrib.auth import get_user_model

        User = get_user_model()
        cls.admin = User.objects.create_superuser(
            username="btn_admin",
            password="TestPassword123!",
            email="btn_admin@example.com",
        )
        cls.plain_user = User.objects.create_user(
            username="btn_plain", password="TestPassword123!"
        )
        cls.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="btn-api-src",
            type="saas",
            url="https://fwd.app",
            status="ready",
            parameters={
                "username": "user@example.com",
                "password": "secret",
                "verify": True,
                "network_id": "net-1",
            },
        )
        cls.sync = ForwardSync.objects.create(
            name="btn-api-sync",
            source=cls.source,
            parameters={"snapshot_id": "latestProcessed"},
        )
        from dcim.models import Device, DeviceRole, DeviceType, Manufacturer, Site

        maker = Manufacturer.objects.create(name="btn-mfr", slug="btn-mfr")
        cls.sample_device = Device.objects.create(
            name="btn-dev",
            device_type=DeviceType.objects.create(
                manufacturer=maker, model="btn", slug="btn"
            ),
            role=DeviceRole.objects.create(name="btn-role", slug="btn-role"),
            site=Site.objects.create(name="btn-site", slug="btn-site"),
        )

    def _post(self, user, action_name, data=None):
        from rest_framework.test import APIRequestFactory
        from rest_framework.test import force_authenticate

        from forward_netbox.api.views import ForwardSyncViewSet

        factory = APIRequestFactory()
        request = factory.post(
            f"/api/plugins/forward/sync/{self.sync.pk}/x/",
            data=data or {},
            format="json",
        )
        force_authenticate(request, user=user)
        view = ForwardSyncViewSet.as_view({"post": action_name})
        return view(request, pk=self.sync.pk)

    def test_actions_enqueue_with_permission(self):
        for index, (kind, suffix) in enumerate(self.KINDS):
            with self.subTest(kind=kind):
                real_job = Job.objects.create(
                    object_type=ContentType.objects.get_for_model(ForwardSync),
                    object_id=self.sync.pk,
                    name=f"btn-api-sync - {suffix}",
                    status=JobStatusChoices.STATUS_COMPLETED,
                    job_id=f"123e4567-e89b-12d3-a456-4266141741{index:02d}",
                )
                with patch(
                    "forward_netbox.jobs.enqueue_forward_job",
                    return_value=real_job,
                ) as enqueue:
                    extra = self.EXTRA_POST_DATA.get(kind)
                    if kind == "prune_unmanaged":
                        # Names a device that exists: the endpoint refuses a
                        # pk the user may not delete, and a missing one is not.
                        extra = {"device_pks": [self.sample_device.pk]}
                    response = self._post(self.admin, kind, extra)
                self.assertEqual(response.status_code, 201, kind)
                self.assertEqual(response.data["name"], f"btn-api-sync - {suffix}")
                enqueue.assert_called_once()

    def test_actions_403_without_permission(self):
        for kind, _suffix in self.KINDS:
            with self.subTest(kind=kind):
                with patch("forward_netbox.jobs.enqueue_forward_job") as enqueue:
                    response = self._post(self.plain_user, kind)
                self.assertEqual(response.status_code, 403, kind)
                enqueue.assert_not_called()

    def test_active_job_maps_to_202_already_running(self):
        # Idempotent for retry-blind schedulers (cron), matching the webhook:
        # the work is already queued/running, so acknowledge instead of 409.
        active = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=self.sync.pk,
            name="btn-api-sync - dependency preview",
            status=JobStatusChoices.STATUS_RUNNING,
            job_id="123e4567-e89b-12d3-a456-426614174199",
        )
        response = self._post(self.admin, "dependency_preview")
        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.data["status"], "already_running")
        self.assertEqual(response.data["job_id"], active.pk)


class ButtonJobRunnerParityTest(TestCase):
    """Every supported button job uses the JobRunner lifecycle."""

    @classmethod
    def setUpTestData(cls):
        cls.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="runner-src",
            type="saas",
            url="https://fwd.app",
            status="ready",
            parameters={
                "username": "user@example.com",
                "password": "secret",
                "verify": True,
                "network_id": "net-1",
            },
        )
        cls.sync = ForwardSync.objects.create(
            name="runner-sync",
            source=cls.source,
            parameters={"snapshot_id": "latestProcessed"},
        )
        cls.other_sync = ForwardSync.objects.create(
            name="runner-sync-2",
            source=cls.source,
            parameters={"snapshot_id": "latestProcessed"},
        )

    def test_meta_names_match_button_spec_suffixes(self):
        # Over every kind: the spec's dotted path must import, must be a
        # JobRunner, and its `name` must equal the suffix the enqueue path
        # builds the job name from. A mismatch means the overlap guard looks
        # for a name the runner never writes, so the button stacks duplicates.
        from django.utils.module_loading import import_string

        from netbox.jobs import JobRunner

        for kind, (path, suffix, _permission) in BUTTON_JOB_SPECS.items():
            with self.subTest(kind=kind):
                runner_cls = import_string(path)
                self.assertTrue(issubclass(runner_cls, JobRunner), kind)
                self.assertEqual(runner_cls.name, suffix, kind)

    def test_fixed_name_occurrence_blocks_same_sync_button(self):
        Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=self.sync.pk,
            name="prune orphans",
            status=JobStatusChoices.STATUS_RUNNING,
            job_id="123e4567-e89b-12d3-a456-426614176001",
        )
        with self.assertRaises(JobAlreadyActive):
            enqueue_button_job(self.sync, "prune_orphans", None)

    def test_fixed_name_occurrence_on_other_sync_does_not_block(self):
        Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=self.other_sync.pk,
            name="prune orphans",
            status=JobStatusChoices.STATUS_RUNNING,
            job_id="123e4567-e89b-12d3-a456-426614176002",
        )
        with patch(
            "forward_netbox.jobs.enqueue_forward_job",
            return_value=Mock(pk=60),
        ) as enqueue:
            enqueue_button_job(self.sync, "prune_orphans", None)
        enqueue.assert_called_once()

    # Every kind, not a sample: a runner whose `run` never reaches its work
    # function is a button that completes green having done nothing.
    WORK_FUNCTIONS = {
        "dependency_preview": "_dependency_preview_work",
        "prune_orphans": "_prune_forward_orphans_work",
        "prune_stale_hardware_notices": "_prune_stale_hardware_notices_work",
        "prune_uncovered": "_prune_uncovered_devices_work",
        "prune_unmanaged": "_prune_unmanaged_devices_work",
        "merge_site_relabel_duplicates": "_merge_site_relabel_duplicates_work",
        "prune_out_of_scope_catalogue": "_prune_out_of_scope_catalogue_work",
        "preview_stale_device_rows": "_preview_stale_device_rows_work",
        "remove_stale_device_rows": "_remove_stale_device_rows_work",
        "preview_platform_restore": "_preview_platform_restore_work",
        "restore_platforms": "_restore_platforms_work",
        "site_move_preview": "_site_move_preview_work",
        "site_move_remove_vlans": "_site_move_remove_vlans_work",
        "config_backup": "_run_forward_config_backup_work",
        "recover_stuck_sync": "_recover_stuck_sync_work",
        "tag_delete_eligible_ipam": "_tag_delete_eligible_ipam_work",
        "tag_bgp_neighbour_ips": "_tag_bgp_neighbour_ips_work",
        "audit_primary_ip": "_audit_primary_ip_work",
        "audit_global_ipam": "_audit_global_ipam_work",
        "audit_stale_hardware_notices": "_audit_stale_hardware_notices_work",
        "audit_apply_identity": "_audit_apply_identity_work",
        "audit_apic_cimc_readiness": "_audit_apic_cimc_readiness_work",
        "audit_fast_baseline_preflight": "_audit_fast_baseline_preflight_work",
        "release_foreign_delete_blockers": "_release_foreign_delete_blockers_work",
    }

    def test_every_kind_names_its_work_function(self):
        # Fails when a kind is added without extending WORK_FUNCTIONS, which
        # is what keeps test_runner_run_invokes_work exhaustive rather than
        # exhaustive-as-of-whenever-it-was-written.
        self.assertEqual(
            set(self.WORK_FUNCTIONS),
            set(BUTTON_JOB_SPECS),
        )

    def test_runner_run_invokes_work(self):
        from django.utils.module_loading import import_string

        pairs = tuple(
            (
                import_string(BUTTON_JOB_SPECS[kind][0]),
                f"forward_netbox.jobs.{work}",
            )
            for kind, work in sorted(self.WORK_FUNCTIONS.items())
        )
        for index, (runner_cls, work_path) in enumerate(pairs):
            with self.subTest(runner=runner_cls.__name__):
                job = Job.objects.create(
                    object_type=ContentType.objects.get_for_model(ForwardSync),
                    object_id=self.sync.pk,
                    name=runner_cls.name,
                    status=JobStatusChoices.STATUS_RUNNING,
                    job_id=f"123e4567-e89b-12d3-a456-4266141761{index:02d}",
                )
                with patch(work_path) as work:
                    runner_cls(job).run()
                work.assert_called_once_with(job)
