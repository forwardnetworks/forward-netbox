# The implementation of the models' hook, wired in the composition root: each operation calls
# the code the model called directly before. It reaches an adapter (the branch gate) as well as
# use cases, which only the composition root may do. Each operation looks its function up in
# its module when it is called, so a test that replaces one there still changes what runs.
from .change_control import branch_gate
from .ports.tenancy import tenancy as tenancy_port
from .ports.tenancy import tenant_scope as tenant_scope_port
from .utilities import crypto
from .utilities import forward_api
from .utilities import ingestion_merge
from .utilities import ingestion_presentation
from .utilities import logging as sync_logging_module
from .utilities import merge_flow
from .utilities import model_validation
from .utilities import ownership
from .utilities import sync_facade
from .utilities import sync_orchestration
from .utilities import sync_state
from .utilities import tenancy as tenancy_rules
from .utilities import tenant_scope as tenant_scope_rules
from .utilities import validation
from .utilities import validation_guidance


class ModelHookWiring:
    def ensure_change_may_be_deleted(self, change):
        return branch_gate.ensure_change_may_be_deleted(change)

    def operator_ownership_write_lock(self):
        return ownership.ownership_write_lock(
            max_wait_seconds=ownership.OWNERSHIP_LOCK_OPERATOR_WAIT_SECONDS
        )

    def release_source_ownership(self, source, **kwargs):
        return ownership.release_source_ownership(source, **kwargs)

    def release_sync_ownership(self, sync, **kwargs):
        return ownership.release_sync_ownership(sync, **kwargs)

    def encrypt_secret(self, value):
        return crypto.encrypt_secret(value)

    def clean_source(self, source):
        return model_validation.clean_forward_source(source)

    def source_write(self, source, **kwargs):
        return tenancy_rules.source_write(source, **kwargs)

    def sync_tenant_id(self, sync):
        return tenancy_rules.sync_tenant_id(sync)

    def clean_nqe_map(self, nqe_map):
        return model_validation.clean_forward_nqe_map(nqe_map)

    def clean_sync(self, sync):
        return model_validation.clean_forward_sync(sync)

    def validate_sync_runtime(self, sync):
        return model_validation.validate_forward_sync_runtime(sync)


MODEL_HOOKS = ModelHookWiring()

# The tenancy rules, as the adapters reach them (`ports.tenancy`).
tenancy_port.register(tenancy_rules)
tenant_scope_port.register(tenant_scope_rules)


class ForwardApiGroup:
    def forward_client(self, *args, **kwargs):
        return forward_api.ForwardClient(*args, **kwargs)

    def get_latest_processed_snapshot(self, *args, **kwargs):
        return forward_api.get_latest_processed_snapshot(*args, **kwargs)

    def get_networks(self, *args, **kwargs):
        return forward_api.get_networks(*args, **kwargs)

    def get_snapshots(self, *args, **kwargs):
        return forward_api.get_snapshots(*args, **kwargs)

    def run_nqe_query(self, *args, **kwargs):
        return forward_api.run_nqe_query(*args, **kwargs)


class IngestionMergeGroup:
    def cleanup_merged_branch(self, *args, **kwargs):
        return ingestion_merge.cleanup_merged_branch(*args, **kwargs)

    def enqueue_merge_job(self, *args, **kwargs):
        return merge_flow.enqueue_merge_job(*args, **kwargs)

    def record_change_totals(self, *args, **kwargs):
        return merge_flow.record_change_totals(*args, **kwargs)

    def sync_merge_ingestion(self, *args, **kwargs):
        return merge_flow.sync_merge_ingestion(*args, **kwargs)


class IngestionPresentationGroup:
    def get_advisory_summary(self, *args, **kwargs):
        return ingestion_presentation.get_advisory_summary(*args, **kwargs)

    def get_analysis_summary(self, *args, **kwargs):
        return ingestion_presentation.get_analysis_summary(*args, **kwargs)

    def get_execution_summary(self, *args, **kwargs):
        return ingestion_presentation.get_execution_summary(*args, **kwargs)

    def get_model_results_summary(self, *args, **kwargs):
        return ingestion_presentation.get_model_results_summary(*args, **kwargs)

    def get_snapshot_metrics_summary(self, *args, **kwargs):
        return ingestion_presentation.get_snapshot_metrics_summary(*args, **kwargs)

    def get_snapshot_summary(self, *args, **kwargs):
        return ingestion_presentation.get_snapshot_summary(*args, **kwargs)

    def get_statistics(self, *args, **kwargs):
        return ingestion_presentation.get_statistics(*args, **kwargs)

    def get_workload_summary(self, *args, **kwargs):
        return ingestion_presentation.get_workload_summary(*args, **kwargs)


class LoggingGroup:
    def sync_logging(self, *args, **kwargs):
        return sync_logging_module.SyncLogging(*args, **kwargs)


class SyncFacadeGroup:
    def enabled_models(self, *args, **kwargs):
        return sync_facade.enabled_models(*args, **kwargs)

    def enqueue_sync_job(self, *args, **kwargs):
        return sync_facade.enqueue_sync_job(*args, **kwargs)

    def enqueue_validation_job(self, *args, **kwargs):
        return sync_facade.enqueue_validation_job(*args, **kwargs)

    def get_maps(self, *args, **kwargs):
        return sync_facade.get_maps(*args, **kwargs)

    def get_query_parameters(self, *args, **kwargs):
        return sync_facade.get_query_parameters(*args, **kwargs)

    def normalize_forward_sync(self, *args, **kwargs):
        return sync_facade.normalize_forward_sync(*args, **kwargs)

    def resolve_snapshot_id(self, *args, **kwargs):
        return sync_facade.resolve_snapshot_id(*args, **kwargs)


class SyncOrchestrationGroup:
    def run_forward_sync(self, *args, **kwargs):
        return sync_orchestration.run_forward_sync(*args, **kwargs)


class SyncStateGroup:
    def get_advisory_summary(self, *args, **kwargs):
        return sync_state.get_advisory_summary(*args, **kwargs)

    def get_analysis_summary(self, *args, **kwargs):
        return sync_state.get_analysis_summary(*args, **kwargs)

    def get_display_parameters(self, *args, **kwargs):
        return sync_state.get_display_parameters(*args, **kwargs)

    def get_execution_summary(self, *args, **kwargs):
        return sync_state.get_execution_summary(*args, **kwargs)

    def get_job_logs(self, *args, **kwargs):
        return sync_state.get_job_logs(*args, **kwargs)

    def get_max_changes_per_staging_item(self, *args, **kwargs):
        return sync_state.get_max_changes_per_staging_item(*args, **kwargs)

    def get_model_change_density(self, *args, **kwargs):
        return sync_state.get_model_change_density(*args, **kwargs)

    def get_model_change_density_profile(self, *args, **kwargs):
        return sync_state.get_model_change_density_profile(*args, **kwargs)

    def get_sync_activity(self, *args, **kwargs):
        return sync_state.get_sync_activity(*args, **kwargs)

    def get_workload_summary(self, *args, **kwargs):
        return sync_state.get_workload_summary(*args, **kwargs)

    def ready_for_sync(self, *args, **kwargs):
        return sync_state.ready_for_sync(*args, **kwargs)

    def set_model_change_density(self, *args, **kwargs):
        return sync_state.set_model_change_density(*args, **kwargs)

    def set_model_change_density_profile(self, *args, **kwargs):
        return sync_state.set_model_change_density_profile(*args, **kwargs)


class ValidationGroup:
    def force_allow_validation_run(self, *args, **kwargs):
        return validation.force_allow_validation_run(*args, **kwargs)


class ValidationGuidanceGroup:
    def guidance_for_reasons(self, *args, **kwargs):
        return validation_guidance.guidance_for_reasons(*args, **kwargs)


MODEL_GROUPS = {
    "forward_api": ForwardApiGroup(),
    "ingestion_merge": IngestionMergeGroup(),
    "ingestion_presentation": IngestionPresentationGroup(),
    "logging": LoggingGroup(),
    "sync_facade": SyncFacadeGroup(),
    "sync_orchestration": SyncOrchestrationGroup(),
    "sync_state": SyncStateGroup(),
    "validation": ValidationGroup(),
    "validation_guidance": ValidationGuidanceGroup(),
}
