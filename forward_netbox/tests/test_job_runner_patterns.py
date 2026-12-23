# Background jobs follow NetBox's plugin job patterns.
#
# Sync and merge run through a `JobRunner`, a job queued by a running job is that job's
# child, and a finished job links to the page that shows its result.
from datetime import timedelta
from inspect import getsource
from unittest.mock import patch
from uuid import uuid4

from core.choices import JobStatusChoices
from core.models import Job
from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse
from django.utils import timezone
from netbox.jobs import JobRunner

from forward_netbox import jobs
from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.utilities import apply_engine_copy_sql
from forward_netbox.utilities import apply_engine_decision
from forward_netbox.utilities import merge_set_based
from forward_netbox.utilities.job_queue import enqueue_forward_job

HAS_PARENT = any(f.name == "parent" for f in Job._meta.get_fields())


def queued_test_job(job, **kwargs):
    return job


class _Fixtures(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_user(username="job-pattern-owner")
        self.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="source-job-patterns",
            type="saas",
            url="https://fwd.app",
            parameters={
                "username": "user@example.com",
                "password": "secret",
                "verify": True,
                "timeout": 1200,
                "network_id": "test-network",
            },
        )
        self.sync = ForwardSync.objects.create(
            name="sync-job-patterns",
            source=self.source,
            user=self.user,
            parameters={"snapshot_id": "latestProcessed"},
        )

    def _job(self, name, instance=None, status=JobStatusChoices.STATUS_COMPLETED, **kw):
        return Job.objects.create(
            object=instance or self.sync,
            name=name,
            status=status,
            job_id=uuid4(),
            user=self.user,
            **kw,
        )


class SyncAndMergeAreJobRunnersTest(TestCase):
    def test_the_queued_functions_run_through_a_job_runner(self):
        for runner, entry in (
            (jobs.ForwardSyncJob, jobs.sync_forwardsync),
            (jobs.ForwardMergeJob, jobs.merge_forwardingestion),
        ):
            with self.subTest(runner=runner.__name__):
                self.assertTrue(issubclass(runner, JobRunner))
                job = object()
                with patch.object(runner, "handle") as handle:
                    entry(job, marker=1)
                handle.assert_called_once_with(job, marker=1)


class ChildJobTest(_Fixtures):
    def _enqueue(self, **kwargs):
        with self.captureOnCommitCallbacks(execute=False):
            return enqueue_forward_job(
                queued_test_job, instance=self.sync, user=self.user, name="x", **kwargs
            )

    def test_a_job_queued_by_a_running_job_is_its_child(self):
        if not HAS_PARENT:
            self.skipTest("this NetBox has no Job.parent")
        queued = []

        class Producer(jobs.ForwardJobRunner):
            class Meta:
                name = "producer"

            def run(runner, *args, **kwargs):
                queued.append(self._enqueue())

        producer = self._job("producer", status=JobStatusChoices.STATUS_PENDING)
        Producer.handle(producer)

        self.assertEqual(Job.objects.get(pk=queued[0].pk).parent_id, producer.pk)
        self.assertIsNone(self._enqueue().parent_id)

    def test_a_later_occurrence_is_not_a_child(self):
        if not HAS_PARENT:
            self.skipTest("this NetBox has no Job.parent")
        producer = self._job("producer", status=JobStatusChoices.STATUS_RUNNING)
        with jobs.running_job(producer):
            later = self._enqueue(schedule_at=timezone.now() + timedelta(hours=1))
            recurring = self._enqueue(interval=60)

        self.assertIsNone(later.parent_id)
        self.assertIsNone(recurring.parent_id)

    def test_a_deleted_producer_does_not_stop_the_enqueue(self):
        producer = self._job("producer", status=JobStatusChoices.STATUS_RUNNING)
        with jobs.running_job(producer):
            Job.objects.filter(pk=producer.pk).delete()
            child = self._enqueue()

        self.assertIsNone(getattr(child, "parent_id", None))

    def test_plugin_jobs_name_their_source(self):
        if not any(f.name == "source" for f in Job._meta.get_fields()):
            self.skipTest("this NetBox has no Job.source")
        self.assertEqual(self._enqueue().source, "forward_netbox")


class JobResultUrlTest(_Fixtures):
    def setUp(self):
        super().setUp()
        try:
            from core.utils import register_job_result_url  # noqa: F401
        except ImportError:
            self.skipTest("this NetBox has no job result URLs")

    def _sync_url(self, route, *args):
        return reverse(
            f"plugins:forward_netbox:forwardsync_{route}", args=[self.sync.pk, *args]
        )

    def _core(self, job):
        return reverse("core:job", args=[job.pk])

    def test_a_completed_report_job_links_to_its_report(self):
        for suffix, expected in (
            ("scope reconciliation", self._sync_url("scope_reconciliation")),
            ("dependency preview", self._sync_url("dependency_preview")),
            ("module readiness", self._sync_url("module_readiness")),
            (
                "audit primary IP resolution",
                self._sync_url("audit_report", "primary_ip"),
            ),
        ):
            with self.subTest(suffix=suffix):
                job = self._job(f"{self.sync.name} - {suffix}")
                self.assertEqual(job.get_absolute_url(), expected)

    def test_a_standing_preview_links_to_the_same_report(self):
        job = self._job("dependency preview")
        self.assertEqual(job.get_absolute_url(), self._sync_url("dependency_preview"))

    def test_a_job_with_no_stored_result_keeps_its_own_page(self):
        name = f"{self.sync.name} - scope reconciliation"
        for job in (
            self._job(name, status=JobStatusChoices.STATUS_ERRORED),
            self._job(name, status=JobStatusChoices.STATUS_PENDING),
            self._job(name, data={"skipped": "immediate_equivalent_active"}),
            self._job(f"{self.sync.name} - adhoc"),
            self._job(f"{self.sync.name} - prune orphans"),
        ):
            with self.subTest(name=job.name, status=job.status, data=job.data):
                self.assertEqual(job.get_absolute_url(), self._core(job))

    def test_a_merge_job_links_to_its_ingestion(self):
        ingestion = ForwardIngestion.objects.create(sync=self.sync)
        job = self._job("merge", instance=ingestion)
        self.assertEqual(job.get_absolute_url(), ingestion.get_absolute_url())


class RawInsertPrimaryKeyTest(TestCase):
    """Raw COPY/SQL inserts bypass the ORM, so on a NetBox with pluggable primary-key
    allocation they must either ask for keys or stay off."""

    def test_raw_insert_engines_allocate_keys_or_stay_below_4_8(self):
        for module, series in (
            (
                apply_engine_copy_sql,
                apply_engine_decision.COPY_SQL_SUPPORTED_NETBOX_SERIES,
            ),
            (merge_set_based, merge_set_based.SET_BASED_MERGE_SUPPORTED_NETBOX_SERIES),
        ):
            with self.subTest(module=module.__name__):
                allocates = "allocate_pks(" in getsource(module)
                below = tuple(int(part) for part in series.split(".")) < (4, 8)
                self.assertTrue(allocates or below)
