# One branch per sync. Dependency-ordered workloads stage in the same native
# Branching branch, which is reviewed and merged exactly once.
from core.exceptions import SyncError
from core.models import ObjectType
from netbox_branching.choices import BranchStatusChoices
from netbox_branching.models import Branch
from rq.timeouts import JobTimeoutException

from ..choices import ForwardSyncStatusChoices
from .branch_budget import build_branch_plan
from .branching import build_branch_request
from .branching import missing_branch_table_report
from .change_explainability import branch_model_change_counts
from .executor_base import ForwardExecutorBase
from .plan_item_apply import create_noop_ingestion
from .plan_item_apply import initialize_plan_statistics
from .plan_item_apply import persist_density_observations
from .plan_item_apply import run_item_in_branch
from .primary_ip import apply_primary_ip_from_mgmt_tags
from .primary_ip import primary_ip_step_enabled
from .query_fetch import ForwardQueryFetcher
from .run_size_guard import decide_run_size_hold
from .run_size_guard import hold_record
from .run_size_guard import record_hold
from .sync_reporting import persist_refused_delete_identities
from .validation import ForwardValidationRunner
from .workload_state import stage_and_promote_noop_workload_states
from .workload_state import stage_workload_states


def failed_model_strings(model_results) -> list[str]:
    """Models whose fetch failed, so an empty workload set is not convergence.

    An empty workload set means one of two very different things: the source
    genuinely converged, or every fetch failed and produced nothing. They are
    indistinguishable from the workload alone, so the failure results decide it.

    A model skipped because the sync has no NQE Map enabled for it is the sync's
    configuration, not a failed fetch: a run with Forward changes logs it and
    goes on, so a run without them must too, or every manual re-run of an
    unchanged snapshot failed on it. Only when no model fetched at all does it
    count, since then nothing ran.
    """
    results = list(model_results or [])
    failed = [result for result in results if getattr(result, "failure_count", 0)]
    if any(not getattr(result, "failure_count", 0) for result in results):
        failed = [
            result
            for result in failed
            if str(getattr(result, "failure_reason", "") or "")
            not in CONFIGURED_OFF_REASONS
        ]
    return sorted(
        {str(getattr(result, "model_string", "") or "") for result in failed} - {""}
    )


# Failure reasons that mean the sync is configured not to fetch the model.
CONFIGURED_OFF_REASONS = frozenset({"no-enabled-query-maps"})
# `no-resolved-query-maps` stays a failure: a map the sync enabled that did not
# resolve is not a choice the operator made.


class ForwardSingleBranchExecutor(ForwardExecutorBase):
    """Stage a whole sync into ONE provisioned branch, then bulk-merge once."""

    def _hold_for_run_size(self, ingestion, branch):
        """Leave a run staged for review instead of auto-merging it, if it is huge.

        Returns True when the run was held. Never raises: a guard that failed
        would stop every sync, so an error is logged and the merge proceeds as
        it always did (see `run_size_guard`).
        """
        try:
            findings = decide_run_size_hold(
                self.sync, ingestion, branch_model_change_counts(branch)
            )
        except JobTimeoutException:
            raise
        except Exception as exc:  # noqa: BLE001 - never fail a sync over a guard
            self.logger.log_warning(
                "Could not check this run's size before the automatic merge "
                f"({type(exc).__name__}); merging as usual.",
                obj=ingestion,
            )
            return False
        if not findings:
            return False
        record_hold(self.logger, findings)
        self.sync.status = ForwardSyncStatusChoices.READY_TO_MERGE
        self.sync.__class__.objects.filter(pk=self.sync.pk).update(
            status=self.sync.status
        )
        self.logger.log_warning(
            "Auto merge is holding this run for review instead of merging it. "
            + hold_record(findings)["summary"]
            + " Review the changes on the ingestion and merge them from there "
            "if they are expected, or delete the ingestion to discard them.",
            obj=ingestion,
        )
        return True

    def _overlay_rerun_pending(self):
        """A primary-IP setting changed since the step last ran (and one is on)."""
        return bool(
            primary_ip_step_enabled(self.sync)
            and (self.sync.parameters or {}).get("overlay_rerun_pending")
        )

    def _clear_overlay_rerun_pending(self):
        # From the stored parameters, not this run's copy: a form saved while the
        # run was staging must not be reverted by writing the old dict back.
        stored = (
            self.sync.__class__.objects.filter(pk=self.sync.pk)
            .values_list("parameters", flat=True)
            .first()
        )
        self.sync.parameters = {
            key: value
            for key, value in (self.sync.parameters or {}).items()
            if key != "overlay_rerun_pending"
        }
        if stored and "overlay_rerun_pending" in stored:
            self.sync.__class__.objects.filter(pk=self.sync.pk).update(
                parameters={
                    key: value
                    for key, value in stored.items()
                    if key != "overlay_rerun_pending"
                }
            )

    def _finish_noop_run(self, fetcher, context):
        self.logger.log_info("No Forward changes were returned for this run.")
        ingestion = create_noop_ingestion(self, context.as_dict())
        staged_contributor_relations = fetcher.stage_pending_contributor_baseline(
            ingestion, context
        )
        if staged_contributor_relations:
            self.logger.log_info(
                "Staged "
                f"{staged_contributor_relations} contributor relation(s) "
                "for merge-gated no-op promotion.",
                obj=ingestion,
            )
        promoted = stage_and_promote_noop_workload_states(
            ingestion,
            fetcher.pending_workload_states,
        )
        if promoted:
            self.logger.log_info(
                f"Promoted {promoted} durable workload state(s) without branch provisioning.",
                obj=ingestion,
            )
        return [ingestion]

    def run(self):
        self.logger.log_info("Starting single-branch readiness checks.", obj=self.sync)
        # Fail in seconds — before the expensive fetch and before provisioning
        # would die mid-CREATE TABLE on a table that was never migrated.
        missing_tables = missing_branch_table_report()
        if missing_tables:
            detail = "; ".join(
                f"{app}: {', '.join(tables)}" for app, tables in missing_tables.items()
            )
            raise SyncError(
                "Cannot provision a branch: database tables are missing for "
                f"installed apps ({detail}). Ask an administrator to apply "
                "the migrations for those apps, or to remove the plugin from "
                "PLUGINS, then re-run the sync."
            )
        fetcher = ForwardQueryFetcher(self.sync, self.client, self.logger)
        context = fetcher.resolve_context()
        self.logger.log_info(
            "Resolving snapshot and building the validated single-branch workload.",
            obj=self.sync,
        )
        workloads = fetcher.fetch_workloads(context, include_diagnostics=False)
        self.last_model_results = [r.as_dict() for r in fetcher.model_results]
        self.logger.log_info(
            "Recording single-branch validation results.",
            obj=self.sync,
        )
        runner = ForwardValidationRunner(
            self.sync,
            self.client,
            self.logger,
            job=self.job,
        )
        # The run exists before it is judged, and the executor holds it before
        # it can raise: a blocked run raises out of `record_plan_validation`, so
        # assigning only its return value left the failed ingestion with no
        # validation run and nothing to click for the blocking reasons.
        self.last_validation_run = runner.start_run()
        try:
            recorded = runner.record_plan_validation(
                context.as_dict(),
                workloads,
                self.last_model_results,
                validation_run=self.last_validation_run,
            )
        except Exception as exc:
            # A block saves the run as BLOCKED before it raises; any other
            # failure would leave the run RUNNING, and the failed ingestion now
            # links it. `fail_run` only touches a run still RUNNING.
            runner.fail_run(self.last_validation_run, exc)
            raise
        self.last_validation_run = recorded or self.last_validation_run
        if not workloads:
            # Previously any empty workload recorded a completed, zero-change,
            # branchless ingestion, so a run whose every fetch failed was
            # indistinguishable from a converged one. Fail closed instead.
            failed_models = failed_model_strings(fetcher.model_results)
            if failed_models:
                error = SyncError(
                    "No Forward changes were returned because "
                    f"{len(failed_models)} model(s) failed to fetch: "
                    f"{', '.join(failed_models)}. This run applied nothing and is "
                    "not a converged sync. Resolve the reported query failures "
                    "and re-run; see the execution contract preflight warnings "
                    "on this job for the failing maps."
                )
                # `safe_operation_failure` strips this message before the
                # ingestion issue records it, which is correct for arbitrary
                # exception text and wrong for facts the plugin itself derived.
                # Attach them structurally so the issue names the models and
                # reasons without persisting any message body.
                error.safe_diagnosis = {
                    "failed_models": failed_models,
                    "failed_model_reasons": sorted(
                        {
                            str(getattr(result, "failure_reason", "") or "")
                            for result in fetcher.model_results
                            if getattr(result, "failure_count", 0)
                            and getattr(result, "model_string", "") in failed_models
                        }
                        - {""}
                    ),
                }
                raise error
            if not self._overlay_rerun_pending():
                return self._finish_noop_run(fetcher, context)
            # Forward has nothing new, but a primary-IP setting changed since the
            # primary-IP step last ran. That step lives in the branch stage, which
            # a no-op run skips, so changing the setting would otherwise do
            # nothing until Forward data happened to change.
            self.logger.log_info(
                "No Forward changes were returned, but a primary-IP setting "
                "changed since it last ran: staging that step in a branch."
            )

        from .fast_baseline import fast_baseline_static_decision, run_fast_baseline_load

        fast_baseline_decision = fast_baseline_static_decision(
            sync=self.sync,
            workloads=workloads,
            model_results=self.last_model_results,
        )
        fast_baseline_enabled = bool(
            (self.sync.parameters or {}).get("enable_fast_baseline_load")
        )
        fast_baseline_required = bool(
            (self.sync.parameters or {}).get("require_fast_baseline_eligibility")
        )
        if fast_baseline_required and not fast_baseline_enabled:
            raise SyncError(
                "Fast baseline eligibility cannot be required while the fast "
                "baseline load is disabled."
            )
        if fast_baseline_enabled:
            if fast_baseline_decision.enabled:
                self.logger.log_info(
                    "Fast baseline static checks passed; acquiring locked empty-"
                    "database eligibility checks.",
                    obj=self.sync,
                )
                ingestion, locked_decision = run_fast_baseline_load(
                    self,
                    context=context,
                    workloads=workloads,
                    fetcher=fetcher,
                )
                if ingestion is not None:
                    return [ingestion]
                if fast_baseline_required:
                    raise SyncError(
                        "Fast baseline eligibility is required; locked proof "
                        f"failed ({locked_decision.reason_code})."
                    )
                self.logger.log_info(
                    "Fast baseline failed closed "
                    f"({locked_decision.reason_code}); using the ordinary branch path.",
                    obj=self.sync,
                )
            else:
                if fast_baseline_required:
                    raise SyncError(
                        "Fast baseline eligibility is required; static proof "
                        f"failed ({fast_baseline_decision.reason_code})."
                    )
                self.logger.log_info(
                    "Fast baseline failed closed "
                    f"({fast_baseline_decision.reason_code}); using the ordinary branch path.",
                    obj=self.sync,
                )

        request = build_branch_request(self.user)
        ingestion = self._create_ingestion(
            context.as_dict(), change_request_id=request.id
        )
        staged_contributor_relations = fetcher.stage_pending_contributor_baseline(
            ingestion,
            context,
        )
        if staged_contributor_relations:
            self.logger.log_info(
                f"Staged {staged_contributor_relations} contributor relation(s) "
                "for merge-gated promotion.",
                obj=ingestion,
            )
        staged_states = stage_workload_states(
            ingestion,
            fetcher.pending_workload_states,
        )
        if staged_states:
            self.logger.log_info(
                f"Staged {staged_states} durable workload state(s) for merge-gated promotion.",
                obj=ingestion,
            )

        # Provision exactly ONE branch for the whole sync.
        self.logger.log_info("Provisioning single sync branch.", obj=self.sync)
        branch = Branch(name=f"Forward Sync {self.sync.pk} - ingestion {ingestion.pk}")
        branch.save(provision=False)
        branch.provision(user=self.user)
        branch.refresh_from_db()
        if branch.status == BranchStatusChoices.FAILED:
            self.logger.log_failure(f"Branch failed: `{branch}`", obj=branch)
            raise SyncError("Branch provisioning failed for single-branch sync.")
        ingestion.branch = branch
        ingestion.save(update_fields=["branch"])
        if self.job is not None:
            self.job.object_type = ObjectType.objects.get_for_model(ingestion)
            self.job.object_id = ingestion.pk
            self.job.save(update_fields=["object_type", "object_id"])

        # Stage every workload into the single branch. Bulk staging emits native
        # branch ObjectChanges for its parity-tested model set; an explicit
        # enable_bulk_orm=False keeps the adapter path. The workload budget
        # partitions oversized workloads into bounded staging/progress units,
        # all targeting this same branch. An indivisible identity bucket may
        # exceed the budget and is reported below without breaking colocation.
        max_changes_per_staging_item = self.sync.get_max_changes_per_staging_item()
        warned_models = set()
        for workload in workloads:
            if workload.estimated_changes > max_changes_per_staging_item:
                self.logger.log_warning(
                    f"{workload.model_string} workload has "
                    f"{workload.estimated_changes} estimated changes, exceeding "
                    f"the staging-item budget of {max_changes_per_staging_item}."
                )
                warned_models.add(workload.model_string)
        plan = build_branch_plan(
            workloads,
            max_changes_per_staging_item=max_changes_per_staging_item,
            oversized_bucket_policy="warn",
        )
        for item in plan:
            if (
                item.estimated_changes > max_changes_per_staging_item
                and item.model_string not in warned_models
            ):
                self.logger.log_warning(
                    f"{item.model_string} plan item has {item.estimated_changes} "
                    f"estimated changes, exceeding the staging-item budget of "
                    f"{max_changes_per_staging_item}."
                )
                warned_models.add(item.model_string)
        total = len(plan)
        initialize_plan_statistics(self, plan)
        context_dict = context.as_dict()
        # This is deliberately ephemeral. `ForwardQueryContext.as_dict()` is
        # also used by persisted reporting paths, while this guard needs the
        # concrete current scope only during branch staging.
        context_dict["_forward_primary_ip_scope_names"] = frozenset(
            context.scoped_device_names
        )
        context_dict["_forward_primary_ip_scope_restricted"] = bool(
            context.device_tag_include_tags or context.device_tag_exclude_tags
        )
        for item in plan:
            run_item_in_branch(
                self,
                item,
                context_dict,
                ingestion,
                branch,
                total_plan_items=total,
            )

        persist_density_observations(self)

        ingestion.sync_mode = self._sync_mode()
        ingestion.model_results = self.last_model_results
        # Which staged deletes this run did NOT perform. Promotion happens in a
        # different transaction at merge, so the refusals have to travel with
        # the ingestion; without them the state promotes a refused delete as
        # done and nothing ever retries it.
        persist_refused_delete_identities(self, ingestion)
        ingestion.save(update_fields=["sync_mode", "model_results", "snapshot_info"])

        # Optional: set device primary_ip4/6 from Forward Mgmt_<iface> tags. Runs
        # in the branch after every workload is staged (interfaces + IPs exist),
        # before merge, so the primary-IP updates merge with the rest of the sync.
        if primary_ip_step_enabled(self.sync):
            self.logger.log_info(
                "Resolving device primary IPs from Mgmt_ tags and Forward's "
                "management addresses.",
                obj=self.sync,
            )
            apply_primary_ip_from_mgmt_tags(
                self,
                branch,
                snapshot_id=context_dict["snapshot_id"],
                request_id=ingestion.change_request_id,
            )

        if self.sync.auto_merge and self._hold_for_run_size(ingestion, branch):
            return [ingestion]

        if not self.sync.auto_merge:
            # Leave the single branch staged for operator review. The step has
            # run in that branch, so the marker is spent.
            self._clear_overlay_rerun_pending()
            self.sync.status = ForwardSyncStatusChoices.READY_TO_MERGE
            self.sync.__class__.objects.filter(pk=self.sync.pk).update(
                status=self.sync.status
            )
            self.logger.log_success(
                "Forward single-branch sync staged for review.", obj=ingestion
            )
            return [ingestion]

        # Auto-merge: bulk-merge the one branch into main (bulk_merge.py).
        self.logger.log_info("Bulk-merging the single sync branch.", obj=self.sync)
        ingestion.sync_merge(remove_branch=True)
        # Cleared once the merge succeeded: a held or failed run keeps it, so the
        # next run stages the step again.
        self._clear_overlay_rerun_pending()
        self.logger.log_info(
            "Forward single-branch ingestion completed.", obj=ingestion
        )
        return [ingestion]
