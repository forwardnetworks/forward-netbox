# Plan-item execution for the single production executor: run one plan item in its branch or,
# for a proved first baseline, directly to main, and keep the run's statistics and measured
# change density. A use case: it reaches the apply engine and the branch change log through
# ports.
from collections import defaultdict

from core.models import ObjectType
from netbox.context import current_request
from netbox_branching.contextvars import active_branch
from rq.timeouts import JobTimeoutException

from ..choices import ForwardApplyEngineChoices
from ..ports.apply_engine import select_apply_engine
from ..ports.unit_of_work import branch_change_watermark
from ..ports.unit_of_work import branch_changes_since
from .branching import set_run_request
from .query_fetch import plan_item_model_result
from .sync import ForwardSyncRunner

__all__ = [
    "create_noop_ingestion",
    "initialize_plan_statistics",
    "persist_density_observations",
    "run_item_direct_to_main",
    "run_item_in_branch",
]


def initialize_plan_statistics(executor, plan):
    """Set each model's progress total once, to its sum across every item.

    `build_branch_plan` splits one model's workload into several plan items
    when it exceeds the staging-item budget - a 70k-row table like
    `netbox_dlm.vulnerability` routinely does. Each item used to add only its
    OWN `estimated_changes` to the model's running total right before it
    applied, so the total grew in installments interleaved with `current`
    climbing toward the total AT THAT MOMENT: a later item's total could land
    while `current` was already most of the way to the prior (smaller) total,
    dropping the displayed percentage before it climbed back as that item's
    rows applied. The whole plan is known before any item runs, so the true
    per-model total can be set once, and `current` then climbs to it
    monotonically.
    """
    totals = defaultdict(int)
    for item in plan:
        totals[item.model_string] += item.estimated_changes
    initialized_models = getattr(executor, "_statistics_initialized_models", None)
    if initialized_models is None:
        initialized_models = set()
        executor._statistics_initialized_models = initialized_models
    # Separate from `initialized_models`: that set only means "don't reset
    # this model's total to 0 again." This one means "the total is already
    # complete - never add to it per item," which is what actually needs to
    # be true before any item runs to keep `current / total` monotonic.
    precomputed_totals = getattr(executor, "_statistics_totals_precomputed", None)
    if precomputed_totals is None:
        precomputed_totals = set()
        executor._statistics_totals_precomputed = precomputed_totals
    for model_string, total in totals.items():
        executor.logger.init_statistics(model_string, total)
        initialized_models.add(model_string)
        precomputed_totals.add(model_string)


def applied_row_watermark(executor, model_string) -> int:
    """Rows this model has had *written* so far, per the run statistics."""
    statistics = (getattr(executor.logger, "log_data", None) or {}).get("statistics")
    entry = (statistics or {}).get(model_string) or {}
    try:
        return int(entry.get("applied") or 0)
    except (TypeError, ValueError):
        return 0


def record_plan_item_density(executor, item, *, changes, applied_rows):
    """Attribute measured changes to the workload that produced them.

    Two things have to be right or the number is worse than the hardcoded table
    it replaces, because a wrong value would carry the authority of measurement.

    **Attribution.** Density is changes per row *of this workload*, which is what
    `effective_row_budget_for_model` divides the budget by. Measuring around one
    plan item is the only attribution that holds: grouping branch changes by the
    changed object's content type credits a cable's terminations to
    `dcim.cabletermination`, so `dcim.cable` would measure ~1.0 when its real
    density is 3.0.

    **Denominator.** It must be rows actually *written*, not rows submitted. On a
    steady-state sync most submitted rows are unchanged, so dividing by all of
    them yields a density near zero — which widens the row budget, letting a
    shard exceed the change budget it exists to enforce. Dividing by applied rows
    yields the true per-written-row multiplier and errs toward smaller shards.

    `ForwardExecutionRunStep.actual_changes` recorded this until it was retired
    in 2.6.0; nothing replaced it, which is why every deployment still runs on
    the hardcoded density table.
    """
    if applied_rows <= 0:
        # Nothing was written, so this run says nothing about how many changes a
        # written row produces. Silence is the honest answer.
        return
    observations = getattr(executor, "_density_observations", None)
    if observations is None:
        observations = []
        executor._density_observations = observations
    observations.append((item.model_string, applied_rows, max(0, int(changes))))


def create_noop_ingestion(executor, context):
    from ..models import ForwardIngestion

    ingestion = ForwardIngestion.objects.create(
        sync=executor.sync,
        job=executor.job,
        snapshot_selector=context["snapshot_selector"],
        snapshot_id=context["snapshot_id"],
        snapshot_info=context["snapshot_info"],
        snapshot_metrics=context["snapshot_metrics"],
        baseline_ready=False,
        model_results=executor.last_model_results,
        validation_run=executor.last_validation_run,
    )
    if executor.job:
        executor.job.object_type = ObjectType.objects.get_for_model(ingestion)
        executor.job.object_id = ingestion.pk
        executor.job.save(update_fields=["object_type", "object_id"])
    return ingestion


def _routing_policy_link_index(executor):
    from .sync_routing_policy import new_link_index

    index = getattr(executor, "_routing_policy_link_index", None)
    if index is None:
        index = executor._routing_policy_link_index = new_link_index()
    return index


def run_item_in_branch(executor, item, context, ingestion, branch, *, total_plan_items):
    runner = ForwardSyncRunner(
        sync=executor.sync,
        ingestion=ingestion,
        client=executor.client,
        logger_=executor.logger,
    )
    runner._model_coalesce_fields[item.model_string] = item.coalesce_fields
    # Per-device scope-tag map resolved at fetch time (apply_device_scope_tags);
    # without this, branched syncs would tag nothing.
    runner._scope_matched_tags = {
        str(k): list(v) for k, v in (context.get("scoped_matched_tags") or {}).items()
    }
    # Device names are customer data, so keep this resolved scope only on the
    # short-lived runner; do not copy it into persisted execution evidence.
    runner._primary_ip_reassignment_scope_names = context.get(
        "_forward_primary_ip_scope_names"
    )
    runner._primary_ip_reassignment_scope_restricted = bool(
        context.get("_forward_primary_ip_scope_restricted")
    )
    # Route-map links resolve through what the list items of the SAME run
    # recorded, so the index belongs to the executor, not to this item's runner.
    runner._routing_policy_link_index = _routing_policy_link_index(executor)
    ingestion.snapshot_selector = context["snapshot_selector"]
    ingestion.snapshot_id = context["snapshot_id"]
    ingestion.snapshot_info = context["snapshot_info"]
    ingestion.snapshot_metrics = context["snapshot_metrics"]
    ingestion.sync_mode = item.sync_mode
    ingestion.model_results = [
        plan_item_model_result(item, context, total_plan_items=total_plan_items)
    ]
    ingestion.save(
        update_fields=[
            "snapshot_selector",
            "snapshot_id",
            "snapshot_info",
            "snapshot_metrics",
            "sync_mode",
            "model_results",
        ],
    )
    initialized_models = getattr(executor, "_statistics_initialized_models", None)
    if initialized_models is None:
        initialized_models = set()
        executor._statistics_initialized_models = initialized_models
    if item.model_string not in initialized_models:
        executor.logger.init_statistics(item.model_string, 0)
        initialized_models.add(item.model_string)
    # `initialize_plan_statistics` already summed every item's
    # `estimated_changes` for this model across the whole plan and set the
    # total once; a caller that skipped it (e.g. running a single item in
    # isolation) still tracks the total incrementally here, same as before.
    precomputed_totals = getattr(executor, "_statistics_totals_precomputed", ())
    if item.model_string not in precomputed_totals:
        executor.logger.add_statistics_total(item.model_string, item.estimated_changes)
    executor.logger.log_info(
        f"Applying {item.model_string} ({item.index}/{total_plan_items}).",
        obj=executor.sync,
    )

    current_branch = active_branch.get()
    # The branch rows are logged under the ingestion's own request id, so this
    # run can later prove it made them.
    request_token = set_run_request(executor.user, ingestion.change_request_id)
    try:
        active_branch.set(branch)
        try:
            engine = select_apply_engine(
                sync=executor.sync,
                model_string=item.model_string,
            )
            watermark = branch_change_watermark(branch)
            applied_before = applied_row_watermark(executor, item.model_string)
            engine.apply_upserts(runner, item.model_string, item.upsert_rows)
            if item.delete_rows:
                engine.apply_deletes(runner, item.model_string, item.delete_rows)
            record_plan_item_density(
                executor,
                item,
                changes=branch_changes_since(branch, watermark),
                applied_rows=(
                    applied_row_watermark(executor, item.model_string) - applied_before
                ),
            )
            if item.model_string == "dcim.device":
                from .ownership import record_device_identity_candidates

                record_device_identity_candidates(
                    ingestion,
                    getattr(runner, "_device_identity_candidates", set()),
                )
        finally:
            active_branch.set(None)
    finally:
        active_branch.set(current_branch)
        if request_token is not None:
            current_request.reset(request_token)


def run_item_direct_to_main(executor, item, context, ingestion, *, total_plan_items):
    """Apply one proved first-baseline plan item with no active branch context."""
    runner = ForwardSyncRunner(
        sync=executor.sync,
        ingestion=ingestion,
        client=executor.client,
        logger_=executor.logger,
    )
    runner._model_coalesce_fields[item.model_string] = item.coalesce_fields
    runner._scope_matched_tags = {
        str(k): list(v) for k, v in (context.get("scoped_matched_tags") or {}).items()
    }
    runner._primary_ip_reassignment_scope_names = context.get(
        "_forward_primary_ip_scope_names"
    )
    runner._primary_ip_reassignment_scope_restricted = bool(
        context.get("_forward_primary_ip_scope_restricted")
    )
    # Route-map links resolve through what the list items of the SAME run
    # recorded, so the index belongs to the executor, not to this item's runner.
    runner._routing_policy_link_index = _routing_policy_link_index(executor)
    ingestion.sync_mode = item.sync_mode
    ingestion.model_results = [
        plan_item_model_result(item, context, total_plan_items=total_plan_items)
    ]
    ingestion.save(update_fields=["sync_mode", "model_results"])
    initialized_models = getattr(executor, "_statistics_initialized_models", None)
    if initialized_models is None:
        initialized_models = set()
        executor._statistics_initialized_models = initialized_models
    if item.model_string not in initialized_models:
        executor.logger.init_statistics(item.model_string, 0)
        initialized_models.add(item.model_string)
    # See the matching comment in `run_item_in_branch`.
    precomputed_totals = getattr(executor, "_statistics_totals_precomputed", ())
    if item.model_string not in precomputed_totals:
        executor.logger.add_statistics_total(item.model_string, item.estimated_changes)
    executor.logger.log_info(
        f"Fast baseline applying {item.model_string} ({item.index}/{total_plan_items}).",
        obj=executor.sync,
    )

    if active_branch.get() is not None or current_request.get() is not None:
        raise RuntimeError(
            "Fast baseline requires no active branch or request context."
        )
    from .fast_baseline_models import (
        FAST_BASELINE_SET_BASED_MODELS,
        fast_baseline_apply_upserts,
    )

    from .kubernetes_pod_rows import without_kubernetes_pod_rows

    # The direct loaders below do not pass `ForwardApplyEngine`, so pod rows are skipped
    # and counted here, once; the rows left carry no pod column, so the fallback
    # engine's own filter counts nothing twice.
    upsert_rows = without_kubernetes_pod_rows(
        runner, item.model_string, item.upsert_rows
    )
    used_bulk_spec = fast_baseline_apply_upserts(
        runner,
        item.model_string,
        upsert_rows,
    )
    model_engines = getattr(executor, "_fast_baseline_model_engines", None)
    if model_engines is None:
        model_engines = executor._fast_baseline_model_engines = {}
    if used_bulk_spec:
        model_engines[item.model_string] = "fast_baseline_set_based"
    else:
        if item.model_string in FAST_BASELINE_SET_BASED_MODELS:
            raise RuntimeError(
                f"Fast baseline dependency resolution failed for {item.model_string}."
            )
        model_engines[item.model_string] = "normal_apply_engine"
        engine = select_apply_engine(sync=executor.sync, model_string=item.model_string)
        engine.apply_upserts(runner, item.model_string, upsert_rows)
        if engine.name == ForwardApplyEngineChoices.ADAPTER:
            adapter_counts = dict(
                getattr(ingestion, "_fast_baseline_adapter_row_counts", {}) or {}
            )
            adapter_counts[item.model_string] = int(
                adapter_counts.get(item.model_string, 0)
            ) + len(upsert_rows)
            ingestion._fast_baseline_adapter_row_counts = adapter_counts
    if item.delete_rows:
        from .workload_normalization import (
            CVE_WITHOUT_IN_SCOPE_VULNERABILITY_DELETE_CONTRACT,
        )

        if not (
            item.model_string == "netbox_dlm.cve"
            and item.sync_mode == "full"
            and item.derived_delete_contract
            == CVE_WITHOUT_IN_SCOPE_VULNERABILITY_DELETE_CONTRACT
            and int(item.derived_delete_count or 0) == len(item.delete_rows)
        ):
            raise RuntimeError("Fast baseline cannot apply unproved deletes.")
        omitted = len(item.delete_rows)
        executor.logger.increment_statistics(
            item.model_string,
            outcome="skipped",
            amount=omitted,
        )
        ingestion._fast_baseline_omitted_proven_noop_deletes = (
            int(getattr(ingestion, "_fast_baseline_omitted_proven_noop_deletes", 0))
            + omitted
        )
    if item.model_string == "dcim.device":
        from .ownership import record_device_identity_candidates

        record_device_identity_candidates(
            ingestion,
            getattr(runner, "_device_identity_candidates", set()),
        )


def persist_density_observations(executor):
    """Fold this run's measured densities into the sync's learned profile.

    Until this existed, `set_model_change_density` had no production caller at
    all: the learning machinery was fully built — confidence scoring, variance,
    safety factors, budget widening — and permanently fed an empty map, so every
    deployment sized its row budgets from the hardcoded default table forever.

    Failure here must never fail a sync. A learned density is an optimisation;
    losing one run's observations only means the budget stays where it was.
    """
    observations = getattr(executor, "_density_observations", None)
    if not observations:
        return
    executor._density_observations = []
    try:
        from django.utils import timezone

        from .density_learning import learned_density_map_from_profile
        from .density_learning import record_density_observation

        observed_at = timezone.now().isoformat()
        profile = executor.sync.get_model_change_density_profile()
        for model_string, rows, changes in observations:
            profile = record_density_observation(
                profile,
                model_string,
                rows=rows,
                changes=changes,
                observed_at=observed_at,
            )
        executor.sync.set_model_change_density_profile(profile)
        executor.sync.set_model_change_density(
            learned_density_map_from_profile(profile)
        )
    except JobTimeoutException:
        raise
    except Exception as exc:  # noqa: BLE001 - never fail a sync over telemetry
        executor.logger.log_info(
            f"Could not record measured change density for this run: {exc}"
        )
