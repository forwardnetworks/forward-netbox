from dataclasses import dataclass
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as distribution_version

from django.conf import settings
from netbox_branching.choices import BranchStatusChoices
from netbox_branching.contextvars import active_branch

from ..ports.apply_engine_tables import ADAPTER_MODEL_BLOCKERS
from ..ports.apply_engine_tables import ADAPTER_REQUIRED_MODELS
from ..ports.apply_engine_tables import APPLY_ENGINE_MODEL_CLASSIFICATIONS
from ..ports.apply_engine_tables import BULK_ORM_ENABLED_MODELS
from ..ports.apply_engine_tables import BULK_ORM_SPEC_MODELS
from ..ports.apply_engine_tables import COPY_SQL_ALLOWED_MODELS
from ..ports.apply_engine_tables import COPY_SQL_MODEL_SPEC_VERSIONS
from ..ports.choices import FORWARD_SUPPORTED_MODELS
from ..ports.choices import ForwardApplyEngineChoices
from ..ports.tenancy import tenant_scope
from ..ports.validated_runtime import plugin_runtime_mismatch
from ..ports.validated_runtime import VALIDATED_OPTIONAL_DISTRIBUTIONS
from ..ports.validated_runtime import VALIDATED_PLUGIN_APPS
from ..ports.version_series import series_matches


COPY_SQL_SUPPORTED_NETBOX_SERIES = "4.7"
COPY_SQL_SUPPORTED_BRANCHING_SERIES = "1.2"
# Derived from the single validated-runtime declaration; see
# `validated_runtime` for why these are no longer written out per engine, and
# for the netbox-validity entry - a CONSUMER integration reads configuration
# files from a git data source and writes nothing this engine touches, and is
# listed there because this tuple is an exact match that fails closed.
COPY_SQL_SUPPORTED_OPTIONAL_DISTRIBUTIONS = VALIDATED_OPTIONAL_DISTRIBUTIONS
COPY_SQL_SUPPORTED_PLUGIN_APPS = VALIDATED_PLUGIN_APPS


UNCLASSIFIED_SUPPORTED_MODELS = tuple(
    model_string
    for model_string in FORWARD_SUPPORTED_MODELS
    if model_string not in APPLY_ENGINE_MODEL_CLASSIFICATIONS
)

ADAPTER_MODELS_WITHOUT_BLOCKER = tuple(
    model_string
    for model_string in ADAPTER_REQUIRED_MODELS
    if model_string not in ADAPTER_MODEL_BLOCKERS
)

BULK_ORM_ENABLED_MODELS_WITHOUT_SPECS = tuple(
    model_string
    for model_string in BULK_ORM_ENABLED_MODELS
    if model_string not in BULK_ORM_SPEC_MODELS
)


@dataclass(frozen=True)
class ForwardApplyEngineDecision:
    model_string: str
    selected_engine: str
    reason_code: str
    reason: str
    available_engines: tuple[str, ...]
    rejected_engines: tuple[dict, ...]
    bulk_orm_safe: bool = False
    copy_sql_safe: bool = False

    def as_dict(self):
        return {
            "model": self.model_string,
            "selected_engine": self.selected_engine,
            "reason_code": self.reason_code,
            "reason": self.reason,
            "available_engines": list(self.available_engines),
            "rejected_engines": list(self.rejected_engines),
            "bulk_orm_safe": self.bulk_orm_safe,
            "copy_sql_safe": self.copy_sql_safe,
        }


def _bulk_orm_enabled_state(sync_parameters):
    raw_value = sync_parameters.get("enable_bulk_orm")
    if raw_value in ("", None):
        auto_enabled = True
        return auto_enabled, auto_enabled
    if isinstance(raw_value, str):
        normalized = raw_value.strip().lower()
        if normalized in {"true", "1", "yes", "on"}:
            return True, False
        if normalized in {"false", "0", "no", "off"}:
            return False, False
    return bool(raw_value), False


def _copy_sql_enabled_state(sync_parameters):
    raw_value = sync_parameters.get("enable_copy_sql", False)
    if isinstance(raw_value, str):
        return raw_value.strip().lower() in {"true", "1", "yes", "on"}
    return bool(raw_value)


def _copy_sql_kill_switches(sync_parameters):
    raw_value = sync_parameters.get("copy_sql_kill_switches") or []
    if isinstance(raw_value, str):
        raw_value = [part.strip() for part in raw_value.split(",")]
    if not isinstance(raw_value, (list, tuple, set, frozenset)):
        return frozenset()
    return frozenset(str(value).strip() for value in raw_value if str(value).strip())


def _installed_distribution_version(distribution):
    try:
        return distribution_version(distribution)
    except PackageNotFoundError:
        return None


def copy_sql_runtime_version_tuple():
    """Return the exact runtime tuple consumed by COPY/SQL selection."""
    release = getattr(settings, "RELEASE", None)
    netbox_version = getattr(release, "version", None) or getattr(
        settings, "VERSION", ""
    )
    return (
        str(netbox_version or ""),
        _installed_distribution_version("netboxlabs-netbox-branching"),
        tuple(
            (distribution, _installed_distribution_version(distribution))
            for distribution in sorted(COPY_SQL_SUPPORTED_OPTIONAL_DISTRIBUTIONS)
        ),
    )


def _copy_sql_runtime_supported():
    netbox_version, branching_version, optional_versions = (
        copy_sql_runtime_version_tuple()
    )
    if not series_matches(netbox_version, COPY_SQL_SUPPORTED_NETBOX_SERIES):
        return (
            False,
            "unsupported_netbox_version",
            {
                "expected": f"{COPY_SQL_SUPPORTED_NETBOX_SERIES}.x",
                "actual": netbox_version,
            },
        )
    if not series_matches(branching_version, COPY_SQL_SUPPORTED_BRANCHING_SERIES):
        return (
            False,
            "unsupported_branching_version",
            {
                "expected": f"{COPY_SQL_SUPPORTED_BRANCHING_SERIES}.x",
                "actual": branching_version,
            },
        )
    mismatch = plugin_runtime_mismatch(
        getattr(settings, "PLUGINS", ()) or (), optional_versions
    )
    if mismatch is not None:
        return (False, *mismatch)
    return (
        True,
        "supported_exact_runtime_tuple",
        {
            "netbox": netbox_version,
            "branching": branching_version,
            "optional_plugins": dict(optional_versions),
        },
    )


def _active_provisioned_copy_sql_branch():
    branch = active_branch.get()
    if branch is None:
        return None, "active_branch_required"
    if getattr(branch, "status", None) != BranchStatusChoices.READY:
        return None, "provisioned_ready_branch_required"
    if not getattr(branch, "schema_name", None) or not getattr(
        branch, "connection_name", None
    ):
        return None, "provisioned_branch_schema_required"
    # A registered field migrator changes the JSON comparison/replay contract.
    # MAC has none on the supported tuple; fail closed if a runtime adds one.
    if getattr(branch, "migrators", {}).get("dcim.macaddress"):
        return None, "objectchange_field_migrator_present"
    return branch, "active_provisioned_branch"


def _copy_sql_rejection(*, model_string, sync_parameters):
    if model_string not in COPY_SQL_ALLOWED_MODELS:
        return "model_not_allowlisted", {
            "allowlist": sorted(COPY_SQL_ALLOWED_MODELS),
        }
    if model_string in _copy_sql_kill_switches(sync_parameters):
        return "model_kill_switch_set", {"model": model_string}
    runtime_supported, reason_code, context = _copy_sql_runtime_supported()
    if not runtime_supported:
        return reason_code, context
    branch, branch_reason = _active_provisioned_copy_sql_branch()
    if branch is None:
        return branch_reason, {}
    return None, {
        **context,
        "branch_id": getattr(branch, "pk", None),
        "model_spec_version": COPY_SQL_MODEL_SPEC_VERSIONS[model_string],
    }


def apply_engine_decision_for(*, sync, model_string, consider_copy_sql=True):
    model_string = str(model_string or "")
    sync_parameters = getattr(sync, "parameters", None) or {}
    bulk_orm_enabled, bulk_orm_auto_enabled = _bulk_orm_enabled_state(sync_parameters)
    rejected_engines = ()
    if not tenant_scope.get().fast_engines_allowed(sync):
        return ForwardApplyEngineDecision(
            model_string=model_string,
            selected_engine=ForwardApplyEngineChoices.ADAPTER,
            reason_code="tenant_scoped_lookups_required",
            reason=(
                "Another tenant owns a source or rows here, so only the "
                "tenant-scoped adapter engine runs."
            ),
            available_engines=(ForwardApplyEngineChoices.ADAPTER,),
            rejected_engines=(),
        )
    if consider_copy_sql and _copy_sql_enabled_state(sync_parameters):
        copy_rejection, copy_context = _copy_sql_rejection(
            model_string=model_string,
            sync_parameters=sync_parameters,
        )
        if copy_rejection is None:
            available = [ForwardApplyEngineChoices.ADAPTER]
            if model_string in BULK_ORM_ENABLED_MODELS:
                available.append(ForwardApplyEngineChoices.BULK_ORM)
            available.append(ForwardApplyEngineChoices.COPY_SQL)
            return ForwardApplyEngineDecision(
                model_string=model_string,
                selected_engine=ForwardApplyEngineChoices.COPY_SQL,
                reason_code="copy_sql_enabled_exact_model_spec",
                reason=(
                    "Using branch-only COPY/SQL for an explicitly enabled, "
                    "version-pinned model specification."
                ),
                available_engines=tuple(available),
                rejected_engines=(),
                bulk_orm_safe=model_string in BULK_ORM_ENABLED_MODELS,
                copy_sql_safe=True,
            )
        rejected_engines = (
            {
                "engine": ForwardApplyEngineChoices.COPY_SQL,
                "reason_code": copy_rejection,
                "reason": (
                    "COPY/SQL failed a branch, version, allowlist, or model "
                    "kill-switch safety gate; using the existing engine."
                ),
                "context": copy_context,
            },
        )
    if model_string in BULK_ORM_ENABLED_MODELS:
        if model_string in BULK_ORM_ENABLED_MODELS_WITHOUT_SPECS:
            return ForwardApplyEngineDecision(
                model_string=model_string,
                selected_engine=ForwardApplyEngineChoices.ADAPTER,
                reason_code="bulk_orm_enabled_model_missing_spec",
                reason=(
                    "Using adapter engine because this model is marked bulk-ORM "
                    "enabled but has no implemented bulk specification."
                ),
                available_engines=(ForwardApplyEngineChoices.ADAPTER,),
                rejected_engines=(
                    {
                        "engine": ForwardApplyEngineChoices.BULK_ORM,
                        "reason_code": "missing_bulk_model_spec",
                        "reason": (
                            "Define and parity-test the bulk ORM model spec before "
                            "enabling this model."
                        ),
                    },
                    *rejected_engines,
                ),
                bulk_orm_safe=False,
            )
        if not bulk_orm_enabled:
            return ForwardApplyEngineDecision(
                model_string=model_string,
                selected_engine=ForwardApplyEngineChoices.ADAPTER,
                reason_code="bulk_orm_disabled_by_default",
                reason=(
                    "Using adapter engine by default. Enable `enable_bulk_orm` "
                    "on the sync to run bulk ORM for eligible models."
                ),
                available_engines=(ForwardApplyEngineChoices.ADAPTER,),
                rejected_engines=(
                    {
                        "engine": ForwardApplyEngineChoices.BULK_ORM,
                        "reason_code": "feature_flag_disabled",
                        "reason": (
                            "Bulk ORM is disabled unless explicitly enabled per sync."
                        ),
                    },
                    *rejected_engines,
                ),
                bulk_orm_safe=False,
            )
        return ForwardApplyEngineDecision(
            model_string=model_string,
            selected_engine=ForwardApplyEngineChoices.BULK_ORM,
            reason_code=(
                "bulk_orm_auto_enabled_safe_model_set"
                if bulk_orm_auto_enabled
                else "bulk_orm_enabled_safe_model_set"
            ),
            reason=(
                "Using bulk ORM automatically for the parity-tested safe "
                "model set because no explicit sync override was provided."
                if bulk_orm_auto_enabled
                else "Using bulk ORM for a narrow safe model set with scalar "
                "fields and deterministic coalesce identity."
            ),
            available_engines=(
                ForwardApplyEngineChoices.ADAPTER,
                ForwardApplyEngineChoices.BULK_ORM,
            ),
            rejected_engines=rejected_engines,
            bulk_orm_safe=True,
        )
    if model_string in ADAPTER_REQUIRED_MODELS:
        blocker = ADAPTER_MODEL_BLOCKERS.get(
            model_string,
            {
                "blocker_code": "adapter_contract_required",
                "blocker_reason": (
                    "Model-specific adapter behavior is required until a dedicated "
                    "bulk ORM parity proof exists."
                ),
            },
        )
        return ForwardApplyEngineDecision(
            model_string=model_string,
            selected_engine=ForwardApplyEngineChoices.ADAPTER,
            reason_code="adapter_required_model_contract",
            reason=(
                "Using the adapter engine because this model has model-specific "
                "validation, dependency handling, relationship side effects, or "
                "row-level skip behavior that must stay on the native adapter path."
            ),
            available_engines=(ForwardApplyEngineChoices.ADAPTER,),
            rejected_engines=(
                {
                    "engine": ForwardApplyEngineChoices.BULK_ORM,
                    "reason_code": "model_contract_requires_adapter",
                    "blocker_code": blocker["blocker_code"],
                    "reason": blocker["blocker_reason"],
                },
                *rejected_engines,
            ),
            bulk_orm_safe=False,
        )
    return ForwardApplyEngineDecision(
        model_string=model_string,
        selected_engine=ForwardApplyEngineChoices.ADAPTER,
        reason_code="adapter_supported_model_contract",
        reason=(
            "Using the adapter engine as the supported path for this model's "
            "NetBox validation and relationship contract."
        ),
        available_engines=(ForwardApplyEngineChoices.ADAPTER,),
        rejected_engines=(
            {
                "engine": ForwardApplyEngineChoices.BULK_ORM,
                "reason_code": "model_contract_requires_adapter",
                "reason": (
                    "This model's supported architecture uses the adapter path."
                ),
            },
            *rejected_engines,
        ),
        bulk_orm_safe=False,
    )


def apply_engine_decision_summary(*, sync, model_string):
    return apply_engine_decision_for(sync=sync, model_string=model_string).as_dict()
