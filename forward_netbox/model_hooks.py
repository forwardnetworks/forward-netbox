# The hook the models call for the work the framework asks of them: the branch-gate check on
# delete, the ownership release and its lock, encrypting a secret on save, and the model
# checks on clean. The domain owns this registry and imports nothing from the project; the
# use-case implementation is registered at start-up. An empty registry refuses: it never
# looks for the implementation itself.
from typing import Any
from typing import ContextManager
from typing import Protocol


class ModelHooksNotRegistered(RuntimeError):
    """No model-hook implementation was registered."""


class ModelHooks(Protocol):
    def ensure_change_may_be_deleted(self, change) -> Any:
        """Refuse the delete of a change that a branch still needs."""
        raise NotImplementedError

    def operator_ownership_write_lock(self) -> ContextManager:
        """The lock an operator's bulk delete holds while ownership is released."""
        raise NotImplementedError

    def release_source_ownership(self, source, **kwargs) -> Any:
        """Release what a source owns before it is deleted."""
        raise NotImplementedError

    def release_sync_ownership(self, sync, **kwargs) -> Any:
        """Release what a sync owns before it is deleted."""
        raise NotImplementedError

    def encrypt_secret(self, value) -> Any:
        """The stored form of a secret."""
        raise NotImplementedError

    def clean_source(self, source) -> Any:
        """The checks on a source."""
        raise NotImplementedError

    def source_write(self, source, **kwargs) -> ContextManager:
        """The tenant rules around the write of a source."""
        raise NotImplementedError

    def sync_tenant_id(self, sync) -> Any:
        """The tenant a sync is stored under."""
        raise NotImplementedError

    def clean_nqe_map(self, nqe_map) -> Any:
        """The checks on a query map."""
        raise NotImplementedError

    def clean_sync(self, sync) -> Any:
        """The checks on a sync."""
        raise NotImplementedError

    def validate_sync_runtime(self, sync) -> Any:
        """The runtime checks on a sync."""
        raise NotImplementedError


_registered = None


def register(implementation) -> None:
    """Make `implementation` what `get()` returns, replacing any earlier one."""
    global _registered
    _registered = implementation


def clear() -> None:
    global _registered
    _registered = None
    _groups.clear()


def get() -> ModelHooks:
    if _registered is None:
        raise ModelHooksNotRegistered("no model-hook implementation is registered")
    return _registered


# The use-case modules the models call besides the framework hook above, and the operation each
# one serves. Each group has one implementation, registered at start-up; a group that is
# empty, or lacks an operation, refuses.
GROUPS = {
    "forward_api": (
        "forward_client",
        "get_latest_processed_snapshot",
        "get_networks",
        "get_snapshots",
        "run_nqe_query",
    ),
    "ingestion_merge": (
        "cleanup_merged_branch",
        "enqueue_merge_job",
        "record_change_totals",
        "sync_merge_ingestion",
    ),
    "ingestion_presentation": (
        "get_advisory_summary",
        "get_analysis_summary",
        "get_execution_summary",
        "get_model_results_summary",
        "get_snapshot_metrics_summary",
        "get_snapshot_summary",
        "get_statistics",
        "get_workload_summary",
    ),
    "logging": ("sync_logging",),
    "sync_facade": (
        "enabled_models",
        "enqueue_sync_job",
        "enqueue_validation_job",
        "get_maps",
        "get_query_parameters",
        "normalize_forward_sync",
        "resolve_snapshot_id",
    ),
    "sync_orchestration": ("run_forward_sync",),
    "sync_state": (
        "get_advisory_summary",
        "get_analysis_summary",
        "get_display_parameters",
        "get_execution_summary",
        "get_job_logs",
        "get_max_changes_per_staging_item",
        "get_model_change_density",
        "get_model_change_density_profile",
        "get_sync_activity",
        "get_workload_summary",
        "ready_for_sync",
        "set_model_change_density",
        "set_model_change_density_profile",
    ),
    "validation": ("force_allow_validation_run",),
    "validation_guidance": ("guidance_for_reasons",),
}
_groups = {}


def register_group(name, implementation) -> None:
    """Make `implementation` the one `group(name)` returns. It must offer every operation."""
    if name not in GROUPS:
        raise ValueError(f"{name} is not a model-hook group")
    missing = [
        op for op in GROUPS[name] if not callable(getattr(implementation, op, None))
    ]
    if missing:
        raise ValueError(f"the {name} group lacks {', '.join(missing)}")
    _groups[name] = implementation


def group(name):
    if name not in GROUPS:
        raise ValueError(f"{name} is not a model-hook group")
    if name not in _groups:
        raise ModelHooksNotRegistered(f"no {name} hook is registered")
    return _groups[name]


def forward_api():
    return group("forward_api")


def ingestion_merge():
    return group("ingestion_merge")


def ingestion_presentation():
    return group("ingestion_presentation")


def logging():
    return group("logging")


def sync_facade():
    return group("sync_facade")


def sync_orchestration():
    return group("sync_orchestration")


def sync_state():
    return group("sync_state")


def validation():
    return group("validation")


def validation_guidance():
    return group("validation_guidance")
