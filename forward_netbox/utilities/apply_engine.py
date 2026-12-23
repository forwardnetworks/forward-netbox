from dataclasses import dataclass

from . import apply_engine_decision as _decision_mod
from ..ports.choices import ForwardApplyEngineChoices
from ..ports.kubernetes_pod_rows import without_kubernetes_pod_rows
from ..ports.tenancy import tenant_scope
from .apply_engine_bulk import (
    bulk_orm_apply_simple_models as _bulk_orm_apply_simple_models_impl,
)
from .apply_engine_bulk import (
    bulk_orm_apply_tree_models as _bulk_orm_apply_tree_models_impl,
)
from .apply_engine_bulk import bulk_orm_delete_prefixes
from .apply_engine_bulk import lookup_key_from_object as _lookup_key_from_object_impl
from .apply_engine_bulk import lookup_key_from_values as _lookup_key_from_values_impl
from .apply_engine_bulk import lookup_key_value as _lookup_key_value_impl

ADAPTER_MODEL_BLOCKERS = _decision_mod.ADAPTER_MODEL_BLOCKERS
ADAPTER_MODELS_WITHOUT_BLOCKER = _decision_mod.ADAPTER_MODELS_WITHOUT_BLOCKER
ADAPTER_REQUIRED_MODELS = _decision_mod.ADAPTER_REQUIRED_MODELS
APPLY_ENGINE_MODEL_CLASSIFICATIONS = _decision_mod.APPLY_ENGINE_MODEL_CLASSIFICATIONS
BULK_ORM_ENABLED_MODELS = _decision_mod.BULK_ORM_ENABLED_MODELS
BULK_ORM_ENABLED_MODELS_WITHOUT_SPECS = (
    _decision_mod.BULK_ORM_ENABLED_MODELS_WITHOUT_SPECS
)
BULK_ORM_SPEC_MODELS = _decision_mod.BULK_ORM_SPEC_MODELS
ForwardApplyEngineDecision = _decision_mod.ForwardApplyEngineDecision
UNCLASSIFIED_SUPPORTED_MODELS = _decision_mod.UNCLASSIFIED_SUPPORTED_MODELS


@dataclass(frozen=True)
class ForwardApplyEngine:
    """Behavior-preserving apply-engine boundary.

    The adapter engine delegates to the model-specific row adapters; bulk ORM is
    selected only for the parity-tested model set.
    """

    name: str = ForwardApplyEngineChoices.ADAPTER
    decision: ForwardApplyEngineDecision | None = None

    def apply_plan_item(self, runner, model_string, upsert_rows, delete_rows):
        """Apply one planner item without recalculating its approved delta.

        COPY/SQL needs the upserts and the approved deletes together: it commits
        target rows, FK side effects, ObjectChanges and ChangeDiffs in one
        transaction, which two separate engine calls cannot express. Every other
        engine keeps its existing two-call dispatch.
        """
        # Kubernetes pod rows are skipped and counted here, before any engine; the
        # column is gone from the rows that remain.
        upsert_rows = without_kubernetes_pod_rows(runner, model_string, upsert_rows)
        if self.name == ForwardApplyEngineChoices.COPY_SQL:
            from .apply_engine_copy_sql import copy_sql_apply_plan_item

            # Resolve the fallback engine up front, with COPY/SQL excluded, so a
            # SQL fault has somewhere to replay the whole item to.
            fallback_decision = _decision_mod.apply_engine_decision_for(
                sync=runner.sync,
                model_string=model_string,
                consider_copy_sql=False,
            )
            fallback_engine = ForwardApplyEngine(
                name=fallback_decision.selected_engine,
                decision=fallback_decision,
            )
            return copy_sql_apply_plan_item(
                runner=runner,
                model_string=model_string,
                upsert_rows=upsert_rows,
                delete_rows=delete_rows,
                fallback_engine=fallback_engine,
            )
        self.apply_upserts(runner, model_string, upsert_rows)
        if delete_rows:
            self.apply_deletes(runner, model_string, delete_rows)

    def apply_upserts(self, runner, model_string, rows):
        # Every engine skips Kubernetes pod rows the same way.
        rows = without_kubernetes_pod_rows(runner, model_string, rows)
        if self.name == ForwardApplyEngineChoices.COPY_SQL:
            return self.apply_plan_item(runner, model_string, rows, ())
        if self.name == ForwardApplyEngineChoices.BULK_ORM and model_string in (
            BULK_ORM_ENABLED_MODELS
        ):
            if model_string in BULK_ORM_ENABLED_MODELS_WITHOUT_SPECS:
                runner._record_issue(
                    model_string,
                    "Bulk ORM was selected but no model spec is defined; falling back to adapter.",
                    {},
                    context={"reason_code": "bulk_orm_enabled_model_missing_spec"},
                )
            if _bulk_orm_apply_simple_models(runner, model_string, rows):
                return
        return runner._apply_model_rows(model_string, rows)

    def apply_deletes(self, runner, model_string, rows):
        if self.name == ForwardApplyEngineChoices.COPY_SQL:
            return self.apply_plan_item(runner, model_string, (), rows)
        if (
            self.name == ForwardApplyEngineChoices.BULK_ORM
            and model_string == "ipam.prefix"
            # An adopted row is never deleted; only the adapter checks each one.
            and not tenant_scope.get().any_adopted("ipam.prefix")
            and bulk_orm_delete_prefixes(runner, rows)
        ):
            return
        return runner._delete_model_rows(model_string, rows)


def select_apply_engine(*, sync, model_string):
    decision = apply_engine_decision_for(sync=sync, model_string=model_string)
    return ForwardApplyEngine(name=decision.selected_engine, decision=decision)


def apply_engine_name_for(*, sync, model_string):
    return select_apply_engine(sync=sync, model_string=model_string).name


def apply_engine_decision_for(*, sync, model_string):
    _decision_mod.BULK_ORM_ENABLED_MODELS = BULK_ORM_ENABLED_MODELS
    _decision_mod.ADAPTER_REQUIRED_MODELS = ADAPTER_REQUIRED_MODELS
    _decision_mod.ADAPTER_MODEL_BLOCKERS = ADAPTER_MODEL_BLOCKERS
    _decision_mod.BULK_ORM_ENABLED_MODELS_WITHOUT_SPECS = (
        BULK_ORM_ENABLED_MODELS_WITHOUT_SPECS
    )
    return _decision_mod.apply_engine_decision_for(
        sync=sync,
        model_string=model_string,
    )


def apply_engine_decision_summary(*, sync, model_string):
    return apply_engine_decision_for(sync=sync, model_string=model_string).as_dict()


def _bulk_orm_apply_simple_models(runner, model_string, rows):
    return _bulk_orm_apply_simple_models_impl(runner, model_string, rows)


def _lookup_key_from_object(obj, lookup_set):
    return _lookup_key_from_object_impl(obj, lookup_set)


def _lookup_key_from_values(values, lookup_set):
    return _lookup_key_from_values_impl(values, lookup_set)


def _lookup_key_value(value):
    return _lookup_key_value_impl(value)


def _bulk_orm_apply_tree_models(
    *,
    runner,
    model_string,
    model,
    fields,
    lookup_sets,
    normalized_rows,
):
    return _bulk_orm_apply_tree_models_impl(
        runner=runner,
        model_string=model_string,
        model=model,
        fields=fields,
        lookup_sets=lookup_sets,
        normalized_rows=normalized_rows,
    )
