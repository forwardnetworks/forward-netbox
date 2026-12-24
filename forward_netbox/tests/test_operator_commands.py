import json
import os
from datetime import timedelta
from io import StringIO
from unittest.mock import patch

from core.choices import JobStatusChoices
from core.models import Job
from django.contrib.contenttypes.models import ContentType
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import TestCase
from django.utils import timezone
from netbox_branching.choices import BranchStatusChoices
from netbox_branching.models import Branch

from forward_netbox.choices import ForwardSyncStatusChoices
from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardOwnershipReconciliation
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.utilities.drift_report import build_latest_sync_evidence


class SingleBranchOperatorCommandTest(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="operator-command-source",
            type="saas",
            url="https://fwd.app",
            parameters={
                "username": "operator@example.com",
                "password": "secret",
                "network_id": "network-1",
            },
        )
        cls.sync = ForwardSync.objects.create(
            name="operator-command-sync",
            source=cls.source,
            status=ForwardSyncStatusChoices.COMPLETED,
            parameters={"snapshot_id": "latestProcessed"},
        )
        cls.branch = Branch(name="operator-command-branch")
        cls.branch.save(provision=False)
        Branch.objects.filter(pk=cls.branch.pk).update(
            status=BranchStatusChoices.MERGED
        )
        cls.branch.refresh_from_db()
        cls.ingestion = ForwardIngestion.objects.create(
            sync=cls.sync,
            branch=cls.branch,
            snapshot_id="snapshot-1",
            baseline_ready=True,
            applied_change_count=3,
        )
        now = timezone.now()
        cls.stage_job = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardIngestion),
            object_id=cls.ingestion.pk,
            name="operator-stage-job",
            status=JobStatusChoices.STATUS_COMPLETED,
            job_id="123e4567-e89b-12d3-a456-426614174010",
            created=now,
            started=now,
            completed=now,
            data={
                "logs": [
                    [
                        now.isoformat(),
                        "warning",
                        "operator-command-sync",
                        "",
                        "Synthetic warning.",
                    ]
                ]
            },
        )
        cls.merge_job = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardIngestion),
            object_id=cls.ingestion.pk,
            name="operator-merge-job",
            status=JobStatusChoices.STATUS_COMPLETED,
            job_id="123e4567-e89b-12d3-a456-426614174011",
            created=now,
            started=now,
            completed=now,
            data={
                "logs": [
                    [
                        now.isoformat(),
                        "error",
                        "operator-command-sync",
                        "",
                        "Synthetic error.",
                    ]
                ]
            },
        )
        cls.ingestion.job = cls.stage_job
        cls.ingestion.merge_job = cls.merge_job
        cls.ingestion.save(update_fields=["job", "merge_job"])
        ForwardOwnershipReconciliation.objects.create(
            sync=cls.sync,
            domain=ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS,
            generation=cls.ingestion.pk,
            snapshot_id=cls.ingestion.snapshot_id,
            status=ForwardOwnershipReconciliation.Status.COMPLETED,
            completed_at=now,
        )
        ForwardOwnershipReconciliation.objects.create(
            sync=cls.sync,
            domain=ForwardOwnershipReconciliation.Domain.STATUS_TAGS,
            generation=cls.ingestion.pk,
            snapshot_id=cls.ingestion.snapshot_id,
            status=ForwardOwnershipReconciliation.Status.COMPLETED,
            completed_at=now,
        )

    def test_watch_reports_single_branch_and_jobs(self):
        output = StringIO()

        call_command(
            "forward_watch_sync",
            "--sync-id",
            str(self.sync.pk),
            "--max-polls",
            "1",
            stdout=output,
        )

        report = json.loads(output.getvalue())
        self.assertEqual(report["branch"]["id"], self.branch.pk)
        self.assertEqual(report["job"]["id"], self.stage_job.pk)
        self.assertEqual(report["merge_job"]["id"], self.merge_job.pk)
        self.assertTrue(report["ingestion"]["baseline_ready"])
        self.assertTrue(report["ownership"]["complete"])
        self.assertNotIn("execution_run", report)

    def test_watch_fails_for_failed_or_nonterminal_sync(self):
        self.sync.status = ForwardSyncStatusChoices.FAILED
        self.sync.save(update_fields=["status"])
        with self.assertRaises(CommandError):
            call_command(
                "forward_watch_sync",
                "--sync-id",
                str(self.sync.pk),
                stdout=StringIO(),
            )

        self.sync.status = ForwardSyncStatusChoices.SYNCING
        self.sync.save(update_fields=["status"])
        with self.assertRaises(CommandError):
            call_command(
                "forward_watch_sync",
                "--sync-id",
                str(self.sync.pk),
                "--max-polls",
                "1",
                stdout=StringIO(),
            )

    def test_watch_does_not_complete_before_ownership_converges(self):
        ForwardOwnershipReconciliation.objects.filter(sync=self.sync).update(
            status=ForwardOwnershipReconciliation.Status.PENDING,
            completed_at=None,
        )

        with self.assertRaises(CommandError):
            call_command(
                "forward_watch_sync",
                "--sync-id",
                str(self.sync.pk),
                "--max-polls",
                "1",
                stdout=StringIO(),
            )

    def test_warning_audit_scans_stage_and_merge_jobs(self):
        overlay_job = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=self.sync.pk,
            name=f"{self.sync.name} - link vsys/vdom parents (auto)",
            status=JobStatusChoices.STATUS_COMPLETED,
            job_id="123e4567-e89b-12d3-a456-426614174012",
            created=timezone.now(),
            data={"logs": []},
        )
        output = StringIO()

        call_command(
            "forward_warning_audit",
            "--sync-id",
            str(self.sync.pk),
            stdout=output,
        )

        report = json.loads(output.getvalue())
        self.assertEqual(report["warning_count"], 1)
        self.assertEqual(report["error_count"], 1)
        self.assertEqual(
            report["job_ids"],
            sorted([self.stage_job.pk, self.merge_job.pk, overlay_job.pk]),
        )
        with self.assertRaises(CommandError):
            call_command(
                "forward_warning_audit",
                "--sync-id",
                str(self.sync.pk),
                "--fail-on-error",
                stdout=StringIO(),
            )

    def test_warning_audit_uses_latest_overlay_attempt_for_generation(self):
        name = f"{self.sync.name} - reconcile device scope tags (auto)"
        content_type = ContentType.objects.get_for_model(ForwardSync)
        failed = Job.objects.create(
            object_type=content_type,
            object_id=self.sync.pk,
            name=name,
            status=JobStatusChoices.STATUS_ERRORED,
            job_id="123e4567-e89b-12d3-a456-426614174013",
            created=timezone.now(),
            data={
                "forward_ingestion_id": self.ingestion.pk,
                "logs": [
                    [
                        timezone.now().isoformat(),
                        "error",
                        self.sync.name,
                        "",
                        "Recovered overlay failure.",
                    ]
                ],
            },
        )
        recovered = Job.objects.create(
            object_type=content_type,
            object_id=self.sync.pk,
            name=name,
            status=JobStatusChoices.STATUS_COMPLETED,
            job_id="123e4567-e89b-12d3-a456-426614174014",
            created=timezone.now() + timedelta(seconds=1),
            data={
                "forward_ingestion_id": self.ingestion.pk,
                "logs": [],
            },
        )
        output = StringIO()

        call_command(
            "forward_warning_audit",
            "--sync-id",
            str(self.sync.pk),
            stdout=output,
        )

        report = json.loads(output.getvalue())
        self.assertNotIn(failed.pk, report["job_ids"])
        self.assertIn(recovered.pk, report["job_ids"])
        self.assertEqual(report["error_count"], 1)

    def test_warning_audit_ignores_pre_ingestion_overlay_without_metadata(self):
        old_overlay = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=self.sync.pk,
            name=f"{self.sync.name} - link vsys/vdom parents (auto)",
            status=JobStatusChoices.STATUS_ERRORED,
            job_id="123e4567-e89b-12d3-a456-426614174015",
            created=timezone.now(),
            data={"logs": []},
        )
        Job.objects.filter(pk=old_overlay.pk).update(
            created=self.ingestion.created - timedelta(seconds=1)
        )
        output = StringIO()

        call_command(
            "forward_warning_audit",
            "--sync-id",
            str(self.sync.pk),
            stdout=output,
        )

        report = json.loads(output.getvalue())
        self.assertNotIn(old_overlay.pk, report["job_ids"])


class UIHarnessCommandTest(TestCase):
    def test_seed_refuses_shared_runtime(self):
        with (
            patch.dict(os.environ, {}, clear=True),
            self.assertRaisesMessage(CommandError, "isolated"),
        ):
            call_command("forward_seed_ui_harness", stdout=StringIO())

    def test_seed_is_idempotent_and_creates_completed_ownership_evidence(self):
        options = {
            "username": "ui-command-admin",
            "password": "test-password",
            "source_name": "ui-command-source",
            "sync_name": "ui-command-sync",
            "snapshot_id": "ui-command-snapshot",
            "network_id": "ui-command-network",
            "stdout": StringIO(),
        }

        with patch.dict(os.environ, {"FORWARD_UI_HARNESS_ISOLATED": "true"}):
            call_command("forward_seed_ui_harness", **options)
            call_command("forward_seed_ui_harness", **options)

        sync = ForwardSync.objects.get(name="ui-command-sync")
        ingestion = ForwardIngestion.objects.get(sync=sync)
        preview_job = Job.objects.get(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=sync.pk,
            name__icontains="dependency preview",
        )
        reconciliations = ForwardOwnershipReconciliation.objects.filter(sync=sync)

        self.assertEqual(
            set(reconciliations.values_list("domain", flat=True)),
            {
                ForwardOwnershipReconciliation.Domain.STATUS_TAGS,
                ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS,
            },
        )
        self.assertFalse(
            reconciliations.exclude(
                ingestion=ingestion,
                status=ForwardOwnershipReconciliation.Status.COMPLETED,
            ).exists()
        )
        self.assertEqual(
            build_latest_sync_evidence(ingestion, preview_job.data)["status"],
            "confirmation_required",
        )
