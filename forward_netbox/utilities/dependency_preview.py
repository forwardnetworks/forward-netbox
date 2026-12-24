# The dependency preview: what a sync would stage, measured against NetBox, without staging
# it. The preview job runs it and the preview tests read it; it moved here from `views.py`
# so the job no longer imports the web views.
import logging
import time

from django.db import connection
from django.utils import timezone

from ..ports.exceptions import ForwardQueryError
from .execution_telemetry import build_plan_preview

logger = logging.getLogger(__name__)


_PREVIEW_PLAN_ITEM_LIMIT = 25


def _dependency_plan_item_summary(item):
    return {
        "index": item.index,
        "model": item.model_string,
        "label": item.label,
        "estimated_changes": item.estimated_changes,
        "upsert_count": len(item.upsert_rows),
        "delete_count": len(item.delete_rows),
        "operation": item.operation,
        "sync_mode": item.sync_mode,
        "query_name": item.query_name,
        "execution_mode": item.execution_mode or "unknown",
        "fetch_mode": item.fetch_mode or "unknown",
        "fetch_key_family": item.fetch_key_family or "",
        "query_runtime_ms": item.query_runtime_ms,
        "apply_engine": item.apply_engine,
        "shard_key_count": len(item.shard_keys or ()),
    }


def _dependency_model_result_summary(
    result,
    comparison=None,
    comparison_runtime_ms=None,
    comparison_queries=None,
    comparison_sql_ms=None,
    comparison_error="",
    attribute_model_comparison=True,
    comparison_shared_with_sibling_maps=0,
):
    # ``fetcher.model_results`` are ForwardModelResult dataclasses, not dicts —
    # calling result.get(...) on them raised AttributeError and errored the whole
    # dependency preview (hidden as null-data until 2.2.4 surfaced job errors).
    from .query_fetch_execution import ForwardModelResult

    if not isinstance(result, ForwardModelResult):
        raise TypeError("Dependency preview results must be ForwardModelResult values.")
    data = result.as_dict()
    row_count = int(data.get("row_count") or 0)
    # `comparison` is computed ONCE PER MODEL (`_compare_rows_by_model` pools
    # every map's rows first), but several maps commonly share a model - all
    # three `dcim.inventoryitem` maps, for one. Attributing the same
    # model-wide deletes/creates/updates to every one of those maps counted
    # the same removals once per map instead of once: a customer's
    # dependency preview showed 1,394 pending inventory-item removals on a
    # map that had fetched zero rows, because that map shared its model with
    # two others. Attributed to exactly one map per model
    # (`attribute_model_comparison`, set by the caller for the first map it
    # sees for a given model) - every other map still shows its OWN
    # Forward-declared numbers, just not a second copy of the shared ones.
    attribute_comparison = comparison is not None and attribute_model_comparison
    # Forward's own declared deletes, plus any the comparison itself found -
    # `dcim.inventoryitem`'s module-native rows arrive as upsert rows and are
    # deleted by the apply rather than Forward's `delete_rows`, so they are
    # not in `data["delete_count"]` at all until the comparison classifies
    # them.
    durable_state = next(
        (
            diagnostic
            for diagnostic in data.get("diagnostics") or []
            if diagnostic.get("type") == "durable_workload_state"
        ),
        None,
    )
    # Forward's declared removals, as the fetch produced them. For a model on
    # durable workload state that is NOT what the next sync removes: rows the
    # state has already tombstoned - removed on an earlier run, or never
    # imported - are declared again on every run and staged never. Counting
    # them as pending made a customer's routing policy read ~6,300 pending
    # removals on every preview, forever, with nothing left to remove. The
    # state's own staged count is the honest number; the rest is reported
    # separately as already removed.
    forward_removal_count = int(data.get("delete_count") or 0)
    staged = (durable_state or {}).get("staged_delete_count")
    pending_forward_removals = (
        staged
        if isinstance(staged, int) and staged <= forward_removal_count
        else forward_removal_count
    )
    delete_count = pending_forward_removals + (
        int(comparison.get("deletes") or 0) if attribute_comparison else 0
    )
    return {
        "model": data.get("model") or "",
        "query_name": data.get("query_name") or "",
        "execution_mode": data.get("execution_mode") or "unknown",
        "fetch_mode": data.get("fetch_mode") or "unknown",
        "row_count": row_count,
        "delete_count": delete_count,
        "forward_removal_count": forward_removal_count,
        "already_removed_count": forward_removal_count - pending_forward_removals,
        "failure_count": int(data.get("failure_count") or 0),
        "failure_exception": str(data.get("failure_exception") or ""),
        "failure_reason": str(data.get("failure_reason") or ""),
        # Per-model change estimate. With a comparison ATTRIBUTED TO THIS MAP
        # this is how many objects actually differ - creates plus updates,
        # deletes counted separately by the drift report - so the figure
        # means what the page has always said it meant. Without one (no
        # comparison at all, or one shared with a sibling map that already
        # carries it) it stays the upper bound: this map's own fetched rows,
        # because nothing was attributed here.
        "estimated_changes": (
            comparison["creates"] + comparison["updates"]
            if attribute_comparison
            else row_count + delete_count
        ),
        "change_estimate_kind": (
            "exact_comparison"
            if attribute_comparison
            else (
                "shared_with_sibling_maps"
                if comparison is not None
                else "workload_upper_bound"
            )
        ),
        # How many OTHER maps target this same model - the comparison is
        # model-wide either way, so an operator reading one map's numbers
        # knows there are others to check, whether this is the map carrying
        # them or not.
        "comparison_shared_with_sibling_maps": comparison_shared_with_sibling_maps,
        # WHY this model is not measured, when a comparison exists for it and
        # raised. Empty for a model with no comparison, and for one that was
        # measured. An exception name, never a message: messages carry values.
        "comparison_error": str(comparison_error or ""),
        # Rows the comparison could not classify because they carry no usable
        # identity. Reported rather than folded into drift, which would read as
        # a difference between the two systems when it is a defect in the row.
        # Attributed with the rest of the comparison - never duplicated per map.
        "comparison_rejected_rows": (
            comparison.get("rejected", 0) if attribute_comparison else 0
        ),
        "unchanged_rows": (
            comparison.get("unchanged", 0) if attribute_comparison else 0
        ),
        # How long this model's comparison took. Recorded for every model that
        # was compared, so a slow one can be named rather than inferred from a
        # total. `None` where there was no comparison to time.
        "comparison_runtime_ms": (
            comparison_runtime_ms if comparison is not None else None
        ),
        # Paired with the runtime so a slow model says WHY it is slow. `None`
        # for a model with no comparison, exactly as the runtime is: reporting
        # zero queries for work that never ran would read as "free".
        "comparison_queries": (comparison_queries if comparison is not None else None),
        # The share of this model's runtime spent inside the database. Read
        # WITH the count: a low count and a high SQL share is a slow query to
        # index; a low count and a low SQL share is Python. `None` where there
        # was no comparison, for the same reason the others are.
        "comparison_sql_ms": (comparison_sql_ms if comparison is not None else None),
        "runtime_ms": float(data.get("runtime_ms") or 0.0),
        # Preserve aggregate state evidence without copying diagnostic samples or
        # source identifiers into the preview job payload.
        "durable_workload_state": durable_state,
    }


def _catalogue_outside_scope_in_netbox(fetcher, model_string):
    """NetBox entries of routing policy no in-scope device holds, or None.

    The catalogue maps are global policy: a definition only devices outside
    the sync's tags hold is dropped by the scope, never staged, and - when the
    source does not prune out-of-scope rows, or the rows predate the durable
    state - left in NetBox indefinitely. This counts them, by the definition's
    stored name, so the drift report can say how many there are and the
    Scope Reconciliation cleanup can act on exactly that set. Local only.
    """
    from rq.timeouts import JobTimeoutException

    from .routing_catalogue_cleanup import outside_scope_entry_queryset

    names = (getattr(fetcher, "catalogue_scope_names", None) or {}).get(model_string)
    if not names:
        return None
    try:
        return outside_scope_entry_queryset(
            model_string, names["out_of_scope"] - names["in_scope"]
        ).count()
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001 - an advisory count must not fail the preview
        return None


def _compare_rows_by_model(sync, rows_by_model):
    """Compare every model, one at a time, and never let one kill the rest.

    One missing attribute in one model's classification used to raise out of
    this loop and fail the whole preview job - every model read "Not measured"
    and the report showed nothing. That was 2.8.8's regression, and its plan
    recorded per-model isolation as the fix that would have turned the outage
    into a single cell. A model whose comparison raises is recorded as not
    measured WITH the exception's name, so the cell says why, and the loop
    moves on. A job timeout is the one thing not caught: the worker is being
    torn down, and swallowing it would let the job look finished.
    """
    from rq.timeouts import JobTimeoutException

    from ..ports.diagnostics import exception_type
    from .drift_comparison import compare_model_rows

    result = {
        "comparison": {},
        "runtime_ms": {},
        "queries": {},
        "sql_ms": {},
        "rows": {},
        "errors": {},
    }
    for model_string, rows in rows_by_model.items():
        meter = _QueryMeter()
        started = time.perf_counter()
        try:
            with connection.execute_wrapper(meter):
                result["comparison"][model_string] = compare_model_rows(
                    sync, model_string, rows
                )
        except JobTimeoutException:
            raise
        except Exception as exc:  # noqa: BLE001 - one model, not the preview
            result["comparison"][model_string] = None
            result["errors"][model_string] = exception_type(exc)
            logger.warning(
                "Dependency preview could not compare %s (%s); reported as not "
                "measured.",
                model_string,
                exception_type(exc),
                exc_info=True,
            )
        result["runtime_ms"][model_string] = round(
            (time.perf_counter() - started) * 1000, 1
        )
        result["queries"][model_string] = meter.count
        result["sql_ms"][model_string] = round(meter.seconds * 1000, 1)
        result["rows"][model_string] = len(rows)
    return result


class _QueryMeter:
    """Count queries AND time them, through Django's execute wrapper.

    `connection.queries` is only populated under DEBUG, which a release
    deployment never runs with - so the numbers that matter most are exactly
    the ones that are absent in production. The wrapper is always active and
    costs an integer increment and one clock read per query.

    The count alone is ambiguous in the direction that matters. A converged
    `dcim.macaddress` comparison issues a FLAT handful of queries locally - 13
    for 4,000 rows, not one per row - so a deployment reporting 276,377 ms will
    very likely report a low count too, and "low count, high runtime" reads as
    work inside Python. It has a second reading the count cannot exclude: few
    queries, each slow. A sequential scan over 122,478 rows, or a Postgres on
    another host where every round trip costs milliseconds, produces the same
    low count and wants a database fix, not a Python one. The share of the
    runtime spent inside `execute` is what separates them.

    The elapsed time is recorded in a `finally` so a query that RAISES still
    reports what it spent. Dropping it would lose the slowest query in exactly
    the case where something went wrong.
    """

    def __init__(self):
        self.count = 0
        self.seconds = 0.0

    def __call__(self, execute, sql, params, many, context):
        self.count += 1
        started = time.perf_counter()
        try:
            return execute(sql, params, many, context)
        finally:
            self.seconds += time.perf_counter() - started


def _dependency_dry_run_payload(sync, *, client=None):
    from collections import Counter

    from .api_usage import record_forward_api_usage
    from .branch_budget import build_branch_plan
    from .query_fetch import ForwardQueryFetcher

    client = client or sync.source.get_client()
    fetcher = ForwardQueryFetcher(sync, client, sync.logger)
    context = fetcher.resolve_context()
    workloads = fetcher.fetch_workloads(
        context, include_diagnostics=True, capture_comparison_rows=True
    )
    failures = [
        result for result in fetcher.model_results if int(result.failure_count or 0) > 0
    ]
    if failures:
        failed_models = [result.model_string for result in failures]
        sample = ", ".join(failed_models[:5])
        suffix = "" if len(failed_models) <= 5 else ", ..."
        # Carry WHY, not just which. `failure_exception` and `failure_reason`
        # are already populated on every failed result, and are already
        # value-free by construction - an exception class name and a slug from
        # the diagnostics catalogue. Collecting only `model_string` here threw
        # them away at the one point an operator reads, so a preview that died
        # because a published query rejected its parameters said only that two
        # models had "failed validation", and the reason had to be reproduced
        # by hand against the live API.
        reasons = sorted(
            {
                f"{result.failure_exception or 'error'}"
                + (f": {result.failure_reason}" if result.failure_reason else "")
                for result in failures
            }
        )
        error = ForwardQueryError(
            "Dependency preview query validation failed for "
            f"{len(failed_models)} model(s): {sample}{suffix}"
            + (f" ({'; '.join(reasons[:3])})." if reasons else ".")
        )
        error.safe_diagnosis = {
            "failed_models": failed_models[:20],
            "failed_model_reasons": reasons[:20],
        }
        raise error
    plan = build_branch_plan(
        workloads,
        max_changes_per_staging_item=sync.get_max_changes_per_staging_item(),
        oversized_bucket_policy="warn",
    )
    plan_preview = build_plan_preview(
        plan, max_changes_per_staging_item=sync.get_max_changes_per_staging_item()
    )
    plan_items = [_dependency_plan_item_summary(item) for item in plan]
    context_dict = context.as_dict()

    # Compare the fetched rows against NetBox so the drift report can state how
    # many objects actually differ. This is the NetBox-side read the preview
    # never did; it costs no Forward calls, because the Forward half is already
    # in `workloads`. Models with no comparison yet return None and keep their
    # upper-bound estimate rather than reporting a confident zero.

    # Measure against the rows the fetch produced, NOT against `workloads`.
    #
    # `workloads` is the PLAN, and the plan legitimately excludes any model with
    # nothing to stage: `apply_durable_workload_deltas` drops a workload whose
    # upsert and delete lists are both empty. Building the comparison from it
    # meant a model that had not changed since the last run was absent from
    # `comparison_by_model`, so its `.get()` returned None, the report called it
    # "Not measured", and its estimate fell back to every fetched row.
    #
    # The result was an exact inversion: the models in perfect sync were the
    # ones displayed as maximally uncertain. One deployment saw 30 of 32 models
    # that way, each showing change candidates precisely equal to its Forward
    # row count, which is the signature of the fallback rather than of drift.
    rows_by_model = fetcher.comparison_rows_by_model
    # Time it, per model.
    #
    # This comparison is work the preview did not do before: on a converged
    # estate every model now classifies its full row set, where previously the
    # whole thing was skipped and reported as unmeasured. The job cannot time
    # out over it - `enqueue_forward_job` floors every Forward job at 7200s and
    # the entire 1M-row merge projection is under 1800s - but "cannot fail" is
    # not the same as "costs nothing", and how long it actually takes on a large
    # fabric has never been observed.
    #
    # So the preview reports its own cost instead of anyone estimating it. The
    # numbers arrive with the payload, from the estate that has the scale.
    # Count queries as well as milliseconds.
    #
    # A runtime alone cannot tell the two failure shapes apart, and they want
    # opposite fixes. A deployment reported `dcim.macaddress` at 276,377 ms for
    # 122,478 fully converged rows - 2.26 ms/row against 0.065 ms/row measured
    # locally for the same converged shape. Time says "slow"; only a query count
    # says whether it is slow because it issued a hundred thousand queries or
    # slow inside Python. Every hypothesis tested locally against that number
    # was eliminated, and the next one needs this to be worth testing.
    #
    # `connection.queries` is only populated when DEBUG is on, so the count is
    # taken from the cursor-execution wrapper instead, which is always active
    # and adds one integer increment per query.
    compared = _compare_rows_by_model(sync, rows_by_model)
    comparison_by_model = compared["comparison"]
    comparison_runtime_ms_by_model = compared["runtime_ms"]
    comparison_queries_by_model = compared["queries"]
    comparison_sql_ms_by_model = compared["sql_ms"]
    comparison_rows_by_model_count = compared["rows"]
    comparison_error_by_model = compared["errors"]
    measured_models = sum(
        1 for value in comparison_by_model.values() if value is not None
    )
    # Rows the comparison actually read, counted only for models it could
    # compare. Rows handed to a model with no comparison were not measured, and
    # including them would make the cost per row look better than it is.
    compared_rows = sum(
        count
        for model_string, count in comparison_rows_by_model_count.items()
        if comparison_by_model.get(model_string) is not None
    )
    comparison_runtime_ms = round(
        sum(
            runtime
            for model_string, runtime in comparison_runtime_ms_by_model.items()
            if comparison_by_model.get(model_string) is not None
        ),
        1,
    )
    # Summed over the same models as the runtime, so cost per row and queries
    # per row are read from the same denominator.
    comparison_queries = sum(
        queries
        for model_string, queries in comparison_queries_by_model.items()
        if comparison_by_model.get(model_string) is not None
    )
    # Same denominator again, so the SQL share of the runtime is read against
    # the runtime it is a share OF.
    comparison_sql_ms = round(
        sum(
            sql_ms
            for model_string, sql_ms in comparison_sql_ms_by_model.items()
            if comparison_by_model.get(model_string) is not None
        ),
        1,
    )
    # Several maps commonly target one model (every built-in `dcim.inventoryitem`
    # map, for one); `comparison_by_model` is computed once per model, not once
    # per map. Attributed to the first map seen for each model, in fetch order -
    # every other map still reports its own Forward-declared numbers, never a
    # second copy of the shared comparison. See `_dependency_model_result_summary`.
    model_strings = [
        result.as_dict().get("model") or "" for result in fetcher.model_results
    ]
    sibling_map_counts = Counter(model_strings)
    attributed_models = set()
    model_results = []
    for result, model_string in zip(fetcher.model_results, model_strings):
        attribute_here = model_string not in attributed_models
        attributed_models.add(model_string)
        model_results.append(
            _dependency_model_result_summary(
                result,
                comparison=comparison_by_model.get(model_string),
                comparison_runtime_ms=comparison_runtime_ms_by_model.get(model_string),
                comparison_queries=comparison_queries_by_model.get(model_string),
                comparison_sql_ms=comparison_sql_ms_by_model.get(model_string),
                comparison_error=comparison_error_by_model.get(model_string, ""),
                attribute_model_comparison=attribute_here,
                comparison_shared_with_sibling_maps=sibling_map_counts[model_string]
                - 1,
            )
        )
        if attribute_here:
            outside = _catalogue_outside_scope_in_netbox(fetcher, model_string)
            if outside is not None:
                model_results[-1]["outside_scope_in_netbox_count"] = outside

    return {
        "generated_at": timezone.now().isoformat(),
        "sync": {
            "pk": sync.pk,
            "name": sync.name,
            "source": sync.source_id,
        },
        "context": {
            "network_id": context_dict.get("network_id"),
            "snapshot_id": context_dict.get("snapshot_id"),
            "snapshot_selector": context_dict.get("snapshot_selector"),
        },
        "plan_preview": plan_preview,
        "plan_items_count": len(plan_items),
        "plan_items_truncated": len(plan_items) > _PREVIEW_PLAN_ITEM_LIMIT,
        "plan_items": plan_items[:_PREVIEW_PLAN_ITEM_LIMIT],
        # Payload-level kind describes the weakest model in the set, so a
        # partially compared preview never advertises itself as exact.
        "change_estimate_kind": (
            "exact_comparison"
            if comparison_by_model and measured_models == len(comparison_by_model)
            else "workload_upper_bound"
        ),
        "comparison_coverage": {
            "measured_models": measured_models,
            "total_models": len(comparison_by_model),
            # What the measurement cost, reported rather than estimated.
            "runtime_ms": comparison_runtime_ms,
            # Queries alongside milliseconds, because the two distinguish the
            # only fix directions that differ: a high count is chatter to
            # batch, a low count with a high runtime is work inside Python.
            "queries": comparison_queries,
            # How much of that runtime was spent inside the database. A low
            # count says nothing about whether those few queries were slow;
            # this does, and it is the difference between an index and a
            # rewrite.
            "sql_ms": comparison_sql_ms,
            "rows_compared": compared_rows,
        },
        "model_results": model_results,
        "forward_api_usage": record_forward_api_usage(sync, client),
    }
