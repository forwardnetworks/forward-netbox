# Recovery contract for syncs wedged by a dead worker while the ForwardSync or
# Branch remains in a nonterminal state.
from datetime import timedelta
from unittest.mock import patch

from core.choices import JobStatusChoices
from core.models import Job
from django.contrib.contenttypes.models import ContentType
from django.test import TestCase
from django.utils import timezone
from netbox_branching.choices import BranchStatusChoices
from netbox_branching.models import Branch

from forward_netbox.choices import ForwardCatchupStatusChoices
from forward_netbox.choices import ForwardSyncStatusChoices
from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardOwnershipReconciliation
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.utilities.stuck_recovery import classify_stuck_sync
from forward_netbox.utilities.stuck_recovery import FORWARD_STUCK_MERGE_REQUEUE_LIMIT
from forward_netbox.utilities.stuck_recovery import recover_stuck_sync
from forward_netbox.utilities.stuck_recovery import stuck_verdict_with_reason


class StuckRecoveryTest(TestCase):
    @classmethod
    def setUpTestData(cls):
        from django.contrib.auth import get_user_model

        cls.user = get_user_model().objects.create_user(username="stuck-user")
        cls.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="stuck-src",
            type="saas",
            url="https://fwd.app",
            parameters={
                "username": "u@example.com",
                "password": "x",
                "verify": True,
                "network_id": "n",
            },
        )

    def _sync(self, name, status, *, updated_ago=timedelta(hours=1)):
        sync = ForwardSync.objects.create(
            name=name,
            source=self.source,
            user=self.user,
            parameters={"snapshot_id": "latestProcessed"},
        )
        ForwardSync.objects.filter(pk=sync.pk).update(
            status=status, last_updated=timezone.now() - updated_ago
        )
        sync.refresh_from_db()
        return sync

    def _merge_job(self, sync, *, status=JobStatusChoices.STATUS_RUNNING, suffix="1"):
        return Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardIngestion),
            object_id=0,
            name=f"{sync.name} Merge",
            status=status,
            started=timezone.now() - timedelta(hours=1),
            job_id=f"123e4567-e89b-12d3-a456-42661418000{suffix}",
        )

    def test_live_merge_is_not_touched(self):
        sync = self._sync("live", ForwardSyncStatusChoices.MERGING)
        ingestion = ForwardIngestion.objects.create(
            sync=sync, merge_job=self._merge_job(sync)
        )
        ingestion  # noqa: B018
        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=True,
        ):
            self.assertIsNone(classify_stuck_sync(sync))

    def test_ready_to_merge_is_never_recovered(self):
        # Operator review lane - a sync with nothing merged is out of scope.
        sync = self._sync("review", ForwardSyncStatusChoices.READY_TO_MERGE)
        self.assertIsNone(classify_stuck_sync(sync))

    # -- a sync left ready to merge after its merge was applied -------------

    def _ready_sync_with_ingestion(self, name, *, merge_applied, branch_status=None):
        sync = self._sync(name, ForwardSyncStatusChoices.READY_TO_MERGE)
        branch = None
        if branch_status is not None:
            branch = Branch.objects.create(name=f"{name}-branch")
            Branch.objects.filter(pk=branch.pk).update(status=branch_status)
            branch.refresh_from_db()
        ingestion = ForwardIngestion.objects.create(
            sync=sync,
            branch=branch,
            snapshot_id=f"snapshot-{name}",
            merge_applied_at=timezone.now() if merge_applied else None,
        )
        return sync, ingestion

    def _classify_without_live_workers(self, sync, **kwargs):
        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=False,
        ):
            return classify_stuck_sync(sync, **kwargs)

    def test_ready_to_merge_with_an_applied_merge_and_no_branch_is_closed_out(self):
        sync, ingestion = self._ready_sync_with_ingestion(
            "applied-gone", merge_applied=True
        )

        verdict = self._classify_without_live_workers(sync, grace_seconds=0)

        self.assertEqual(verdict["action"], "finalize_merged_bookkeeping")
        self.assertEqual(verdict["ingestion_id"], ingestion.pk)

    def test_ready_to_merge_with_an_applied_merge_on_a_merged_branch_is_closed_out(
        self,
    ):
        sync, _ingestion = self._ready_sync_with_ingestion(
            "applied-merged",
            merge_applied=True,
            branch_status=BranchStatusChoices.MERGED,
        )

        verdict = self._classify_without_live_workers(sync, grace_seconds=0)

        self.assertEqual(verdict["action"], "finalize_merged_bookkeeping")

    def test_closing_out_a_merged_ready_to_merge_sync_completes_it(self):
        sync, ingestion = self._ready_sync_with_ingestion(
            "close-out", merge_applied=True
        )

        with (
            patch(
                "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
                return_value=False,
            ),
            patch(
                "forward_netbox.utilities.merge_flow.latest_processed_catchup_decision",
                return_value={"should_queue": False},
            ) as decision,
            patch(
                "forward_netbox.jobs._enqueue_post_sync_overlays",
                return_value={"scheduled": True},
            ),
        ):
            verdict = classify_stuck_sync(sync, grace_seconds=0)
            result = recover_stuck_sync(sync, verdict, user=self.user)

        self.assertEqual(result["action"], "finalized_merged_bookkeeping")
        sync.refresh_from_db()
        ingestion.refresh_from_db()
        # Closing out leaves the catch-up pending until ownership converges.
        decision.assert_not_called()
        self.assertEqual(ingestion.catchup_status, ForwardCatchupStatusChoices.PENDING)
        self.assertEqual(sync.status, ForwardSyncStatusChoices.COMPLETED)
        self.assertTrue(ingestion.baseline_ready)

    def test_a_staged_run_waiting_for_review_is_never_closed_out(self):
        # The review lane proper: a branch staged and ready, nothing applied.
        sync, _ingestion = self._ready_sync_with_ingestion(
            "staged", merge_applied=False, branch_status=BranchStatusChoices.READY
        )

        self.assertIsNone(self._classify_without_live_workers(sync, grace_seconds=0))

    def test_a_merge_nobody_can_prove_was_applied_is_never_closed_out(self):
        # No branch and no durable merge-applied evidence: not provable.
        sync, _ingestion = self._ready_sync_with_ingestion(
            "unproven", merge_applied=False
        )

        self.assertIsNone(self._classify_without_live_workers(sync, grace_seconds=0))

    def test_an_applied_merge_with_a_branch_still_ready_is_left_to_the_operator(self):
        sync, _ingestion = self._ready_sync_with_ingestion(
            "branch-ready", merge_applied=True, branch_status=BranchStatusChoices.READY
        )

        self.assertIsNone(self._classify_without_live_workers(sync, grace_seconds=0))

    def test_a_live_job_blocks_the_close_out(self):
        sync, ingestion = self._ready_sync_with_ingestion(
            "live-job", merge_applied=True
        )
        ForwardIngestion.objects.filter(pk=ingestion.pk).update(
            merge_job=self._merge_job(sync)
        )

        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=True,
        ):
            self.assertIsNone(classify_stuck_sync(sync, grace_seconds=0))

    def test_the_close_out_waits_out_the_grace_window(self):
        sync = self._sync(
            "recent",
            ForwardSyncStatusChoices.READY_TO_MERGE,
            updated_ago=timedelta(seconds=5),
        )
        ForwardIngestion.objects.create(
            sync=sync, snapshot_id="snapshot-recent", merge_applied_at=timezone.now()
        )

        self.assertIsNone(self._classify_without_live_workers(sync))

    # -- an empty verdict says why ------------------------------------------

    def _reason(self, sync, **kwargs):
        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=False,
        ):
            return stuck_verdict_with_reason(sync, **kwargs)

    def test_a_staged_run_explains_that_it_is_waiting_for_review(self):
        sync, _ingestion = self._ready_sync_with_ingestion(
            "why-staged", merge_applied=False, branch_status=BranchStatusChoices.READY
        )

        verdict, reason = self._reason(sync, grace_seconds=0)

        self.assertIsNone(verdict)
        self.assertIn("waiting for review", reason)

    def test_a_live_job_is_named_as_the_reason(self):
        sync, ingestion = self._ready_sync_with_ingestion(
            "why-live", merge_applied=True
        )
        ForwardIngestion.objects.filter(pk=ingestion.pk).update(
            merge_job=self._merge_job(sync)
        )

        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=True,
        ):
            verdict, reason = stuck_verdict_with_reason(sync, grace_seconds=0)

        self.assertIsNone(verdict)
        self.assertIn("still running", reason)

    def test_the_grace_window_is_named_as_the_reason(self):
        sync = self._sync(
            "why-recent",
            ForwardSyncStatusChoices.READY_TO_MERGE,
            updated_ago=timedelta(seconds=5),
        )
        ForwardIngestion.objects.create(
            sync=sync, snapshot_id="snapshot-why", merge_applied_at=timezone.now()
        )

        verdict, reason = self._reason(sync)

        self.assertIsNone(verdict)
        self.assertIn("grace window", reason)

    def test_a_status_recovery_does_not_act_on_names_the_status(self):
        sync = self._sync("why-idle", ForwardSyncStatusChoices.NEW)

        verdict, reason = self._reason(sync)

        self.assertIsNone(verdict)
        self.assertIn("not one recovery acts on", reason)

    def test_a_real_verdict_carries_its_own_reason(self):
        sync, _ingestion = self._ready_sync_with_ingestion(
            "why-real", merge_applied=True
        )

        verdict, reason = self._reason(sync, grace_seconds=0)

        self.assertEqual(verdict["action"], "finalize_merged_bookkeeping")
        self.assertEqual(reason, verdict["reason"])

    def test_classify_and_the_reason_variant_agree(self):
        sync, _ingestion = self._ready_sync_with_ingestion(
            "why-agree", merge_applied=True
        )

        self.assertEqual(
            self._classify_without_live_workers(sync, grace_seconds=0),
            self._reason(sync, grace_seconds=0)[0],
        )

    def test_future_scheduled_first_sync_is_not_recovered_as_dead(self):
        sync = self._sync("future-first", ForwardSyncStatusChoices.QUEUED)
        scheduled = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=sync.pk,
            name=f"{sync.name} - scheduled",
            status=JobStatusChoices.STATUS_SCHEDULED,
            scheduled=timezone.now() + timedelta(hours=2),
            job_id="123e4567-e89b-12d3-a456-426614180095",
        )

        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=False,
        ):
            verdict = classify_stuck_sync(sync)

        self.assertIsNone(verdict)
        scheduled.refresh_from_db()
        self.assertEqual(scheduled.status, JobStatusChoices.STATUS_SCHEDULED)

    def test_dead_standing_occurrence_is_reconciled_without_failing_sync(self):
        sync = self._sync("dead-standing", ForwardSyncStatusChoices.COMPLETED)
        parameters = dict(sync.parameters or {})
        parameters["validation_schedule_interval"] = 30
        ForwardSync.objects.filter(pk=sync.pk).update(parameters=parameters)
        sync.refresh_from_db()
        standing = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=sync.pk,
            name="validation",
            status=JobStatusChoices.STATUS_RUNNING,
            started=timezone.now() - timedelta(hours=1),
            interval=30,
            job_id="123e4567-e89b-12d3-a456-426614180096",
        )

        with (
            patch(
                "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
                return_value=False,
            ),
            patch(
                "forward_netbox.utilities.sync_facade.reconcile_standing_schedules"
            ) as reconcile,
        ):
            verdict = classify_stuck_sync(sync, grace_seconds=0)
            self.assertEqual(verdict["action"], "reconcile_standing_schedules")
            result = recover_stuck_sync(sync, verdict, user=self.user)

        self.assertEqual(result["action"], "reconciled_standing_schedules")
        standing.refresh_from_db()
        sync.refresh_from_db()
        self.assertEqual(standing.status, JobStatusChoices.STATUS_FAILED)
        self.assertEqual(sync.status, ForwardSyncStatusChoices.COMPLETED)
        reconcile.assert_called_once()

    def test_dead_immediate_preview_is_failed_without_changing_sync_state(self):
        sync = self._sync("dead-preview", ForwardSyncStatusChoices.COMPLETED)
        preview = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=sync.pk,
            name=f"{sync.name} - dependency preview",
            status=JobStatusChoices.STATUS_RUNNING,
            started=timezone.now() - timedelta(hours=1),
            job_id="123e4567-e89b-12d3-a456-426614180094",
        )

        with (
            patch(
                "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
                return_value=False,
            ),
            patch(
                "forward_netbox.utilities.sync_facade.reconcile_standing_schedules"
            ) as reconcile,
        ):
            verdict = classify_stuck_sync(sync, grace_seconds=0)
            self.assertEqual(verdict["action"], "reconcile_standing_schedules")
            result = recover_stuck_sync(sync, verdict, user=self.user)

        self.assertEqual(result["action"], "reconciled_standing_schedules")
        preview.refresh_from_db()
        sync.refresh_from_db()
        self.assertEqual(preview.status, JobStatusChoices.STATUS_FAILED)
        self.assertEqual(sync.status, ForwardSyncStatusChoices.COMPLETED)
        reconcile.assert_called_once()

    def test_grace_window_respected(self):
        sync = self._sync(
            "young",
            ForwardSyncStatusChoices.MERGING,
            updated_ago=timedelta(seconds=30),
        )
        job = self._merge_job(sync)
        # A recent wedge (job started within the grace window) is not eligible.
        Job.objects.filter(pk=job.pk).update(
            started=timezone.now() - timedelta(seconds=20)
        )
        ForwardIngestion.objects.create(sync=sync, merge_job=job)
        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=False,
        ):
            self.assertIsNone(classify_stuck_sync(sync))

    def test_dead_merge_requeues_and_resets_branch(self):
        sync = self._sync("wedged", ForwardSyncStatusChoices.MERGING)
        branch = Branch.objects.create(name="wedged-branch")
        Branch.objects.filter(pk=branch.pk).update(status=BranchStatusChoices.MERGING)
        branch.refresh_from_db()
        dead = self._merge_job(sync)
        ingestion = ForwardIngestion.objects.create(
            sync=sync, merge_job=dead, branch=branch
        )
        producer = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardIngestion),
            object_id=ingestion.pk,
            name=f"{sync.name} - scheduled",
            status=JobStatusChoices.STATUS_RUNNING,
            started=timezone.now() - timedelta(hours=1),
            job_id="123e4567-e89b-12d3-a456-426614180097",
        )
        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=False,
        ):
            verdict = classify_stuck_sync(sync)
            self.assertEqual(verdict["action"], "requeue_merge")
            with patch.object(ForwardIngestion, "enqueue_merge_job") as enqueue:
                enqueue.return_value = Job(pk=999, name="x")
                result = recover_stuck_sync(sync, verdict, user=self.user)
        enqueue.assert_called_once_with(
            self.user,
            remove_branch=True,
            recovery_sync_job_pks=[producer.pk],
        )
        self.assertEqual(result["action"], "requeued_merge")
        branch.refresh_from_db()
        self.assertEqual(str(branch.status), BranchStatusChoices.READY)
        dead.refresh_from_db()
        self.assertEqual(dead.status, JobStatusChoices.STATUS_FAILED)
        sync.refresh_from_db()
        self.assertEqual(sync.parameters["stuck_recovery"]["attempts"], 1)
        ingestion  # noqa: B018

    def test_budget_exhaustion_fails_and_records_issue(self):
        from forward_netbox.models import ForwardIngestionIssue

        sync = self._sync("exhausted", ForwardSyncStatusChoices.MERGING)
        branch = Branch.objects.create(name="exhausted-branch")
        Branch.objects.filter(pk=branch.pk).update(status=BranchStatusChoices.MERGING)
        branch.refresh_from_db()
        ingestion = ForwardIngestion.objects.create(
            sync=sync, merge_job=self._merge_job(sync), branch=branch
        )
        ForwardSync.objects.filter(pk=sync.pk).update(
            parameters={
                **sync.parameters,
                "stuck_recovery": {
                    "ingestion_id": ingestion.pk,
                    "attempts": FORWARD_STUCK_MERGE_REQUEUE_LIMIT,
                },
            }
        )
        sync.refresh_from_db()
        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=False,
        ):
            verdict = classify_stuck_sync(sync)
            self.assertEqual(verdict["action"], "give_up")
            recover_stuck_sync(sync, verdict, user=self.user)
        sync.refresh_from_db()
        self.assertEqual(sync.status, ForwardSyncStatusChoices.FAILED)
        self.assertTrue(
            ForwardIngestionIssue.objects.filter(
                ingestion=ingestion, exception="StuckMergeRecoveryExhausted"
            ).exists()
        )

    def test_dead_sync_run_is_failed(self):
        sync = self._sync("dead-sync", ForwardSyncStatusChoices.SYNCING)
        ingestion = ForwardIngestion.objects.create(sync=sync)
        job = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardIngestion),
            object_id=ingestion.pk,
            name=f"{sync.name} - adhoc",
            status=JobStatusChoices.STATUS_RUNNING,
            started=timezone.now() - timedelta(hours=1),
            job_id="123e4567-e89b-12d3-a456-426614180099",
        )
        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=False,
        ):
            verdict = classify_stuck_sync(sync)
            self.assertEqual(verdict["action"], "fail_sync")
            self.assertEqual(verdict["dead_job_pks"], [job.pk])
            recover_stuck_sync(sync, verdict, user=self.user)
        sync.refresh_from_db()
        job.refresh_from_db()
        self.assertEqual(sync.status, ForwardSyncStatusChoices.FAILED)
        self.assertEqual(job.status, JobStatusChoices.STATUS_FAILED)
        self.assertIsNotNone(job.completed)

    def test_recover_reclassifies_as_live_under_lock(self):
        sync = self._sync("racy", ForwardSyncStatusChoices.MERGING)
        branch = Branch.objects.create(name="racy-branch")
        Branch.objects.filter(pk=branch.pk).update(status=BranchStatusChoices.MERGING)
        ingestion = ForwardIngestion.objects.create(
            sync=sync, merge_job=self._merge_job(sync), branch=branch
        )
        ingestion  # noqa: B018
        verdict = {
            "action": "requeue_merge",
            "ingestion_id": ingestion.pk,
            "attempts": 0,
            "dead_job_pks": [],
        }
        # Worker came back alive between classify and recover.
        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=True,
        ):
            result = recover_stuck_sync(sync, verdict, user=self.user)
        self.assertEqual(result["action"], "skipped")

    def test_recover_does_not_apply_stale_verdict_after_state_transition(self):
        sync = self._sync("state-race", ForwardSyncStatusChoices.MERGING)
        branch = Branch.objects.create(name="state-race-branch")
        Branch.objects.filter(pk=branch.pk).update(status=BranchStatusChoices.READY)
        branch.refresh_from_db()
        dead = self._merge_job(sync)
        ForwardIngestion.objects.create(sync=sync, merge_job=dead, branch=branch)

        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=False,
        ):
            verdict = classify_stuck_sync(sync, grace_seconds=0)
            self.assertEqual(verdict["action"], "requeue_merge")
            ForwardSync.objects.filter(pk=sync.pk).update(
                status=ForwardSyncStatusChoices.READY_TO_MERGE
            )
            result = recover_stuck_sync(sync, verdict, user=self.user)

        self.assertEqual(result["action"], "skipped")
        self.assertEqual(result["reason"], "state changed under lock")
        dead.refresh_from_db()
        self.assertEqual(dead.status, JobStatusChoices.STATUS_RUNNING)

    def test_merged_branch_recovery_completes_bookkeeping_and_dispatches(self):
        sync = self._sync("merged-bookkeeping", ForwardSyncStatusChoices.MERGING)
        branch = Branch.objects.create(name="merged-bookkeeping-branch")
        Branch.objects.filter(pk=branch.pk).update(
            status=BranchStatusChoices.MERGED,
            merged_time=timezone.now(),
        )
        branch.refresh_from_db()
        dead = self._merge_job(sync)
        ingestion = ForwardIngestion.objects.create(
            sync=sync,
            merge_job=dead,
            branch=branch,
            snapshot_id="snapshot-merged-bookkeeping",
            merge_applied_at=branch.merged_time,
        )

        with (
            patch(
                "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
                return_value=False,
            ),
            patch(
                "forward_netbox.utilities.merge_flow.latest_processed_catchup_decision",
                return_value={"should_queue": False},
            ) as decision,
            patch(
                "forward_netbox.jobs._enqueue_post_sync_overlays",
                return_value={"scheduled": True},
            ) as enqueue,
        ):
            verdict = classify_stuck_sync(sync, grace_seconds=0)
            self.assertEqual(verdict["action"], "finalize_merged_bookkeeping")
            result = recover_stuck_sync(sync, verdict, user=self.user)

        self.assertEqual(result["action"], "finalized_merged_bookkeeping")
        enqueue.assert_called_once_with(
            sync,
            snapshot_id="snapshot-merged-bookkeeping",
            ingestion_id=ingestion.pk,
        )
        ingestion.refresh_from_db()
        sync.refresh_from_db()
        dead.refresh_from_db()
        self.assertTrue(ingestion.baseline_ready)
        self.assertIsNone(ingestion.branch)
        # Recovery leaves the catch-up pending until ownership converges.
        decision.assert_not_called()
        self.assertEqual(ingestion.catchup_status, ForwardCatchupStatusChoices.PENDING)
        self.assertEqual(sync.status, ForwardSyncStatusChoices.COMPLETED)
        self.assertEqual(dead.status, JobStatusChoices.STATUS_COMPLETED)

    def test_completed_sync_with_pending_ownership_is_redispatched(self):
        sync = self._sync("ownership-pending", ForwardSyncStatusChoices.COMPLETED)
        ingestion = ForwardIngestion.objects.create(
            sync=sync,
            snapshot_id="snapshot-ownership",
            baseline_ready=True,
        )
        ForwardOwnershipReconciliation.objects.create(
            sync=sync,
            domain=ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS,
            generation=ingestion.pk,
            snapshot_id=ingestion.snapshot_id,
            status=ForwardOwnershipReconciliation.Status.PENDING,
        )

        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=False,
        ):
            verdict = classify_stuck_sync(sync, grace_seconds=0)
        self.assertEqual(verdict["action"], "redispatch_ownership")
        with patch(
            "forward_netbox.jobs._enqueue_post_sync_overlays",
            return_value={"scheduled": True},
        ) as enqueue:
            result = recover_stuck_sync(sync, verdict, user=self.user)

        self.assertEqual(result["action"], "redispatched_ownership")
        enqueue.assert_called_once_with(
            sync,
            snapshot_id="snapshot-ownership",
            ingestion_id=ingestion.pk,
        )

    def test_completed_sync_with_failed_catchup_is_retried(self):
        sync = self._sync("catchup-failed", ForwardSyncStatusChoices.COMPLETED)
        dead_merge_job = self._merge_job(sync, suffix="8")
        ingestion = ForwardIngestion.objects.create(
            sync=sync,
            merge_job=dead_merge_job,
            snapshot_id="snapshot-catchup-failed",
            baseline_ready=True,
            merge_applied_at=timezone.now() - timedelta(hours=1),
            merge_finalized_at=timezone.now() - timedelta(hours=1),
            catchup_status=ForwardCatchupStatusChoices.FAILED,
            catchup_reason="latest_processed_lookup_failed",
            catchup_checked_at=timezone.now() - timedelta(hours=1),
        )
        for domain in (
            ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS,
            ForwardOwnershipReconciliation.Domain.STATUS_TAGS,
        ):
            ForwardOwnershipReconciliation.objects.create(
                sync=sync,
                domain=domain,
                generation=ingestion.pk,
                snapshot_id=ingestion.snapshot_id,
                status=ForwardOwnershipReconciliation.Status.COMPLETED,
                completed_at=timezone.now(),
            )

        with (
            patch(
                "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
                return_value=False,
            ),
            patch(
                "forward_netbox.utilities.merge_flow.reconcile_ingestion_catchup",
                return_value={"should_queue": True, "job_id": 992},
            ) as retry,
        ):
            verdict = classify_stuck_sync(sync, grace_seconds=0)
            self.assertEqual(verdict["action"], "retry_catchup")
            result = recover_stuck_sync(sync, verdict, user=self.user)

        self.assertEqual(result["action"], "retried_catchup")
        retry.assert_called_once_with(ingestion, current_job=None, client=None)
        dead_merge_job.refresh_from_db()
        self.assertEqual(dead_merge_job.status, JobStatusChoices.STATUS_COMPLETED)

    def test_completed_sync_finalizes_dead_producer_after_ownership_converges(self):
        sync = self._sync("producer-pending", ForwardSyncStatusChoices.COMPLETED)
        ingestion = ForwardIngestion.objects.create(
            sync=sync,
            snapshot_id="snapshot-complete",
            baseline_ready=True,
        )
        ForwardOwnershipReconciliation.objects.create(
            sync=sync,
            domain=ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS,
            generation=ingestion.pk,
            snapshot_id=ingestion.snapshot_id,
            status=ForwardOwnershipReconciliation.Status.COMPLETED,
            completed_at=timezone.now(),
        )
        ForwardOwnershipReconciliation.objects.create(
            sync=sync,
            domain=ForwardOwnershipReconciliation.Domain.STATUS_TAGS,
            generation=ingestion.pk,
            snapshot_id=ingestion.snapshot_id,
            status=ForwardOwnershipReconciliation.Status.COMPLETED,
            completed_at=timezone.now(),
        )
        producer = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=sync.pk,
            name=f"{sync.name} - adhoc",
            status=JobStatusChoices.STATUS_RUNNING,
            started=timezone.now() - timedelta(hours=1),
            job_id="123e4567-e89b-12d3-a456-426614180088",
        )

        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=False,
        ):
            verdict = classify_stuck_sync(sync, grace_seconds=0)
            self.assertEqual(verdict["action"], "finalize_completed_jobs")
            result = recover_stuck_sync(sync, verdict, user=self.user)

        self.assertEqual(result["action"], "finalized_completed_jobs")
        producer.refresh_from_db()
        self.assertEqual(producer.status, JobStatusChoices.STATUS_COMPLETED)

    def test_completed_recovery_never_terminates_unrelated_operator_job(self):
        sync = self._sync("producer-only", ForwardSyncStatusChoices.COMPLETED)
        ingestion = ForwardIngestion.objects.create(
            sync=sync,
            snapshot_id="snapshot-producer-only",
            baseline_ready=True,
        )
        for domain in (
            ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS,
            ForwardOwnershipReconciliation.Domain.STATUS_TAGS,
        ):
            ForwardOwnershipReconciliation.objects.create(
                sync=sync,
                domain=domain,
                generation=ingestion.pk,
                snapshot_id=ingestion.snapshot_id,
                status=ForwardOwnershipReconciliation.Status.COMPLETED,
                completed_at=timezone.now(),
            )
        producer = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=sync.pk,
            name=f"{sync.name} - adhoc",
            status=JobStatusChoices.STATUS_RUNNING,
            started=timezone.now() - timedelta(hours=1),
            job_id="123e4567-e89b-12d3-a456-426614180089",
        )
        operator_job = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=sync.pk,
            name=f"{sync.name} - prune orphans",
            status=JobStatusChoices.STATUS_RUNNING,
            started=timezone.now() - timedelta(hours=1),
            job_id="123e4567-e89b-12d3-a456-426614180090",
        )

        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=False,
        ):
            verdict = classify_stuck_sync(sync, grace_seconds=0)
            self.assertEqual(verdict["dead_job_pks"], [producer.pk])
            recover_stuck_sync(sync, verdict, user=self.user)

        producer.refresh_from_db()
        operator_job.refresh_from_db()
        self.assertEqual(producer.status, JobStatusChoices.STATUS_COMPLETED)
        self.assertEqual(operator_job.status, JobStatusChoices.STATUS_RUNNING)

    def test_producer_rebound_to_older_ingestion_remains_visible(self):
        sync = self._sync("older-producer", ForwardSyncStatusChoices.SYNCING)
        older = ForwardIngestion.objects.create(sync=sync, snapshot_id="older")
        ForwardIngestion.objects.create(sync=sync, snapshot_id="newer")
        producer = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardIngestion),
            object_id=older.pk,
            name=f"{sync.name} - adhoc",
            status=JobStatusChoices.STATUS_RUNNING,
            started=timezone.now() - timedelta(hours=1),
            job_id="123e4567-e89b-12d3-a456-426614180091",
        )

        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=False,
        ):
            verdict = classify_stuck_sync(sync, grace_seconds=0)

        self.assertEqual(verdict["action"], "fail_sync")
        self.assertEqual(verdict["producer_job_pks"], [producer.pk])

    def test_recovery_skips_when_pending_replacement_job_commits(self):
        sync = self._sync("replacement-race", ForwardSyncStatusChoices.SYNCING)
        ingestion = ForwardIngestion.objects.create(sync=sync)
        original = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardIngestion),
            object_id=ingestion.pk,
            name=f"{sync.name} - adhoc",
            status=JobStatusChoices.STATUS_RUNNING,
            started=timezone.now() - timedelta(hours=1),
            job_id="123e4567-e89b-12d3-a456-426614180092",
        )
        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=False,
        ):
            verdict = classify_stuck_sync(sync, grace_seconds=0)

        Job.objects.filter(pk=original.pk).update(
            status=JobStatusChoices.STATUS_FAILED,
            completed=timezone.now(),
        )
        replacement = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=sync.pk,
            name=f"{sync.name} - adhoc",
            status=JobStatusChoices.STATUS_PENDING,
            job_id="123e4567-e89b-12d3-a456-426614180093",
        )
        with patch(
            "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
            return_value=False,
        ):
            result = recover_stuck_sync(sync, verdict, user=self.user)

        self.assertEqual(result["action"], "skipped")
        self.assertEqual(result["reason"], "candidate jobs changed under lock")
        replacement.refresh_from_db()
        self.assertEqual(replacement.status, JobStatusChoices.STATUS_PENDING)

    def test_completed_scheduled_producer_restores_recurrence(self):
        sync = self._sync("scheduled-producer", ForwardSyncStatusChoices.COMPLETED)
        ForwardSync.objects.filter(pk=sync.pk).update(
            interval=30,
            scheduled=timezone.now() - timedelta(hours=1),
        )
        sync.refresh_from_db()
        ingestion = ForwardIngestion.objects.create(
            sync=sync,
            snapshot_id="snapshot-scheduled-producer",
            baseline_ready=True,
        )
        for domain in (
            ForwardOwnershipReconciliation.Domain.VIRTUAL_PARENTS,
            ForwardOwnershipReconciliation.Domain.STATUS_TAGS,
        ):
            ForwardOwnershipReconciliation.objects.create(
                sync=sync,
                domain=domain,
                generation=ingestion.pk,
                snapshot_id=ingestion.snapshot_id,
                status=ForwardOwnershipReconciliation.Status.COMPLETED,
                completed_at=timezone.now(),
            )
        producer = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardIngestion),
            object_id=ingestion.pk,
            name=f"{sync.name} - scheduled",
            status=JobStatusChoices.STATUS_RUNNING,
            started=timezone.now() - timedelta(hours=1),
            job_id="123e4567-e89b-12d3-a456-426614180094",
        )

        with (
            patch(
                "forward_netbox.utilities.stuck_recovery.job_has_live_execution",
                return_value=False,
            ),
            patch("forward_netbox.jobs._reconcile_sync_run_schedules") as reconcile,
        ):
            verdict = classify_stuck_sync(sync, grace_seconds=0)
            recover_stuck_sync(sync, verdict, user=self.user)

        reconcile.assert_called_once()
        args, kwargs = reconcile.call_args
        self.assertEqual(args[0].pk, sync.pk)
        self.assertEqual(args[1].pk, producer.pk)
        self.assertEqual(kwargs, {"adhoc": False})

    def test_recovery_without_producer_self_heals_standing_schedules(self):
        sync = self._sync("schedule-only", ForwardSyncStatusChoices.COMPLETED)

        with patch(
            "forward_netbox.utilities.sync_facade.reconcile_standing_schedules"
        ) as reconcile:
            from forward_netbox.jobs import _complete_recovered_sync_producers

            _complete_recovered_sync_producers(sync, [])

        reconcile.assert_called_once()
        self.assertEqual(reconcile.call_args.args[0].pk, sync.pk)
