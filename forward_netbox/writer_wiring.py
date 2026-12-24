# The implementations of slice 5's ports, wired in the composition root: each operation
# calls the function its caller imported directly before. It reaches adapters as well as
# use cases, which only the composition root may do. Each operation looks its function
# up in its module when it is called, so a test that replaces one there still changes
# what runs.
from .ports import apply_engine as apply_engine_port
from .ports import apply_engine_selection as apply_engine_selection_port
from .ports import branch_merge as branch_merge_port
from .ports import bulk_apply as bulk_apply_port
from .ports import cable_writer as cable_writer_port
from .ports import copy_sql_runtime as copy_sql_runtime_port
from .ports import core_model_writer as core_model_writer_port
from .ports import created_types as created_types_port
from .ports import device_guard_triggers as device_guard_triggers_port
from .ports import device_writer as device_writer_port
from .ports import dlm_writer as dlm_writer_port
from .ports import interface_writer as interface_writer_port
from .ports import inventory_module_writer as inventory_module_writer_port
from .ports import ipam_writer as ipam_writer_port
from .ports import merge_driving as merge_driving_port
from .ports import merge_services as merge_services_port
from .ports import plugin_integrations as plugin_integrations_port
from .ports import routing_writer as routing_writer_port
from .ports import row_store as row_store_port
from .ports import unit_of_work as unit_of_work_port
from .ports import writer_services as writer_services_port
from .utilities import apply_engine
from .utilities import apply_engine_bulk
from .utilities import apply_engine_decision
from .utilities import branch_lifecycle
from .utilities import bulk_delete
from .utilities import bulk_merge
from .utilities import constraint_diagnosis
from .utilities import context_ip_copies
from .utilities import device_guard_triggers
from .utilities import ingestion_merge
from .utilities import interface_vlan_audit
from .utilities import merge
from .utilities import merge_flow
from .utilities import merge_observability
from .utilities import merge_profiling
from .utilities import merge_set_based
from .utilities import netbox_type_matching
from .utilities import ownership
from .utilities import plugin_integrations
from .utilities import scope_reconciliation
from .utilities import search_batching
from .utilities import sync_cable
from .utilities import sync_core_models
from .utilities import sync_created_types
from .utilities import sync_device
from .utilities import sync_dlm
from .utilities import sync_events
from .utilities import sync_interface
from .utilities import sync_inventory_module
from .utilities import sync_ipam
from .utilities import sync_primitives
from .utilities import sync_reporting
from .utilities import sync_routing_impl
from .utilities import sync_routing_policy

__all__ = ["register_writer_ports"]


class UnitOfWorkWiring:
    def suppress_ingest_side_effect_signals(self, *args, **kwargs):
        return ingestion_merge.suppress_ingest_side_effect_signals(*args, **kwargs)

    def lock_tables_for_writes(self, *args, **kwargs):
        return bulk_delete.lock_tables_for_writes(*args, **kwargs)

    def lock_related_writes_for_delete(self, *args, **kwargs):
        return bulk_delete.lock_related_writes_for_delete(*args, **kwargs)

    def collector_delete_without_model_signals(self, *args, **kwargs):
        return bulk_delete.collector_delete_without_model_signals(*args, **kwargs)

    def branch_change_watermark(self, *args, **kwargs):
        return branch_lifecycle.branch_change_watermark(*args, **kwargs)

    def branch_changes_since(self, *args, **kwargs):
        return branch_lifecycle.branch_changes_since(*args, **kwargs)

    def suppress_branch_merge_side_effect_signals(self, *args, **kwargs):
        return ingestion_merge.suppress_branch_merge_side_effect_signals(
            *args, **kwargs
        )

    def job_schedule_transaction(self, *args, **kwargs):
        return ingestion_merge.job_schedule_transaction(*args, **kwargs)


class BranchMergeWiring:
    def merge_branch(self, *args, **kwargs):
        return merge.merge_branch(*args, **kwargs)

    def describe_protecting_references(self, *args, **kwargs):
        return bulk_merge.describe_protecting_references(*args, **kwargs)


class MergeServicesWiring:
    def profile_scope(self, *args, **kwargs):
        return merge_profiling.profile_scope(*args, **kwargs)

    def set_based_merge_decision(self, *args, **kwargs):
        return merge_set_based.set_based_merge_decision(*args, **kwargs)

    def apply_set_based_mac_range(self, *args, **kwargs):
        return merge_set_based.apply_set_based_mac_range(*args, **kwargs)

    def keep_job_query_cache(self, *args, **kwargs):
        return search_batching.keep_job_query_cache(*args, **kwargs)

    def reset_delete_signal_memory(self, *args, **kwargs):
        return sync_events.reset_delete_signal_memory(*args, **kwargs)

    def release_authoritative_device_delete_ownership(self, *args, **kwargs):
        return ownership.release_authoritative_device_delete_ownership(*args, **kwargs)

    def initialize_merge_attempt(self, *args, **kwargs):
        return merge_observability.initialize_merge_attempt(*args, **kwargs)

    def checkpoint_merge_attempt(self, *args, **kwargs):
        return merge_observability.checkpoint_merge_attempt(*args, **kwargs)

    def mark_merge_attempt_applied(self, *args, **kwargs):
        return merge_observability.mark_merge_attempt_applied(*args, **kwargs)

    def serializer_prefetch_fields(self, *args, **kwargs):
        return apply_engine_bulk._serializer_prefetch_fields(*args, **kwargs)


class ApplyEngineWiring:
    def select_apply_engine(self, *args, **kwargs):
        return apply_engine.select_apply_engine(*args, **kwargs)


class MergeDrivingWiring:
    def sync_merge_ingestion(self, *args, **kwargs):
        return merge_flow.sync_merge_ingestion(*args, **kwargs)

    def reconcile_catchup_if_ownership_complete(self, *args, **kwargs):
        return merge_flow.reconcile_catchup_if_ownership_complete(*args, **kwargs)

    def resume_post_merge_bookkeeping(self, *args, **kwargs):
        return merge_flow.resume_post_merge_bookkeeping(*args, **kwargs)


class WriterServicesWiring:
    def annotate_integrity_error(self, *args, **kwargs):
        return constraint_diagnosis.annotate_integrity_error(*args, **kwargs)

    def exclude_context_copies(self, *args, **kwargs):
        return context_ip_copies.exclude_context_copies(*args, **kwargs)

    def role_for_new_address(self, *args, **kwargs):
        return context_ip_copies.role_for_new_address(*args, **kwargs)

    def clear_cross_site_untagged_vlans(self, *args, **kwargs):
        return interface_vlan_audit.clear_cross_site_untagged_vlans(*args, **kwargs)

    def increment_ingestion_delete_totals(self, *args, **kwargs):
        return sync_reporting._increment_ingestion_delete_totals(*args, **kwargs)

    def record_issue(self, *args, **kwargs):
        return sync_reporting.record_issue(*args, **kwargs)

    def site_relabel_pairs(self, *args, **kwargs):
        return scope_reconciliation.site_relabel_pairs(*args, **kwargs)

    def community_value(self, *args, **kwargs):
        return sync_routing_policy.community_value(*args, **kwargs)

    def parse_route_map_clauses(self, *args, **kwargs):
        return sync_routing_policy.parse_route_map_clauses(*args, **kwargs)

    def policy_object_name(self, *args, **kwargs):
        return sync_routing_policy.policy_object_name(*args, **kwargs)

    def prime_policy_link_objects(self, *args, **kwargs):
        return sync_routing_policy.prime_policy_link_objects(*args, **kwargs)

    def resolve_policy_link(self, *args, **kwargs):
        return sync_routing_policy.resolve_policy_link(*args, **kwargs)

    def route_map_link_names(self, *args, **kwargs):
        return sync_routing_policy.route_map_link_names(*args, **kwargs)

    def TypeIndex(self, *args, **kwargs):
        return netbox_type_matching.TypeIndex(*args, **kwargs)


class CoreModelWriterWiring:
    def apply_dcim_site(self, *args, **kwargs):
        return sync_core_models.apply_dcim_site(*args, **kwargs)

    def apply_dcim_manufacturer(self, *args, **kwargs):
        return sync_core_models.apply_dcim_manufacturer(*args, **kwargs)

    def apply_dcim_platform(self, *args, **kwargs):
        return sync_core_models.apply_dcim_platform(*args, **kwargs)

    def apply_dcim_devicerole(self, *args, **kwargs):
        return sync_core_models.apply_dcim_devicerole(*args, **kwargs)

    def apply_dcim_devicetype(self, *args, **kwargs):
        return sync_core_models.apply_dcim_devicetype(*args, **kwargs)

    def delete_dcim_site(self, *args, **kwargs):
        return sync_core_models.delete_dcim_site(*args, **kwargs)

    def delete_dcim_manufacturer(self, *args, **kwargs):
        return sync_core_models.delete_dcim_manufacturer(*args, **kwargs)

    def delete_dcim_platform(self, *args, **kwargs):
        return sync_core_models.delete_dcim_platform(*args, **kwargs)

    def delete_dcim_devicerole(self, *args, **kwargs):
        return sync_core_models.delete_dcim_devicerole(*args, **kwargs)

    def delete_dcim_devicetype(self, *args, **kwargs):
        return sync_core_models.delete_dcim_devicetype(*args, **kwargs)


class CableWriterWiring:
    def apply_dcim_cable(self, *args, **kwargs):
        return sync_cable.apply_dcim_cable(*args, **kwargs)

    def delete_dcim_cable(self, *args, **kwargs):
        return sync_cable.delete_dcim_cable(*args, **kwargs)

    def lookup_cable_between(self, *args, **kwargs):
        return sync_cable.lookup_cable_between(*args, **kwargs)


class DeviceWriterWiring:
    def apply_dcim_device(self, *args, **kwargs):
        return sync_device.apply_dcim_device(*args, **kwargs)

    def apply_dcim_virtualchassis(self, *args, **kwargs):
        return sync_device.apply_dcim_virtualchassis(*args, **kwargs)

    def delete_dcim_device(self, *args, **kwargs):
        return sync_device.delete_dcim_device(*args, **kwargs)

    def delete_dcim_virtualchassis(self, *args, **kwargs):
        return sync_device.delete_dcim_virtualchassis(*args, **kwargs)


class InterfaceWriterWiring:
    def apply_dcim_interface(self, *args, **kwargs):
        return sync_interface.apply_dcim_interface(*args, **kwargs)

    def apply_dcim_macaddress(self, *args, **kwargs):
        return sync_interface.apply_dcim_macaddress(*args, **kwargs)

    def apply_extras_taggeditem(self, *args, **kwargs):
        return sync_interface.apply_extras_taggeditem(*args, **kwargs)

    def delete_dcim_interface(self, *args, **kwargs):
        return sync_interface.delete_dcim_interface(*args, **kwargs)

    def delete_dcim_macaddress(self, *args, **kwargs):
        return sync_interface.delete_dcim_macaddress(*args, **kwargs)

    def delete_extras_taggeditem(self, *args, **kwargs):
        return sync_interface.delete_extras_taggeditem(*args, **kwargs)


class IpamWriterWiring:
    def apply_ipam_fhrpgroup(self, *args, **kwargs):
        return sync_ipam.apply_ipam_fhrpgroup(*args, **kwargs)

    def apply_ipam_ipaddress(self, *args, **kwargs):
        return sync_ipam.apply_ipam_ipaddress(*args, **kwargs)

    def apply_ipam_prefix(self, *args, **kwargs):
        return sync_ipam.apply_ipam_prefix(*args, **kwargs)

    def apply_ipam_vlan(self, *args, **kwargs):
        return sync_ipam.apply_ipam_vlan(*args, **kwargs)

    def apply_ipam_vrf(self, *args, **kwargs):
        return sync_ipam.apply_ipam_vrf(*args, **kwargs)

    def delete_ipam_fhrpgroup(self, *args, **kwargs):
        return sync_ipam.delete_ipam_fhrpgroup(*args, **kwargs)

    def delete_ipam_ipaddress(self, *args, **kwargs):
        return sync_ipam.delete_ipam_ipaddress(*args, **kwargs)

    def delete_ipam_prefix(self, *args, **kwargs):
        return sync_ipam.delete_ipam_prefix(*args, **kwargs)

    def delete_ipam_vlan(self, *args, **kwargs):
        return sync_ipam.delete_ipam_vlan(*args, **kwargs)

    def delete_ipam_vrf(self, *args, **kwargs):
        return sync_ipam.delete_ipam_vrf(*args, **kwargs)


class RoutingWriterWiring:
    def apply_netbox_peering_manager_peeringsession(self, *args, **kwargs):
        return sync_routing_impl.apply_netbox_peering_manager_peeringsession(
            *args, **kwargs
        )

    def apply_netbox_routing_bgpaddressfamily(self, *args, **kwargs):
        return sync_routing_impl.apply_netbox_routing_bgpaddressfamily(*args, **kwargs)

    def apply_netbox_routing_bgppeer(self, *args, **kwargs):
        return sync_routing_impl.apply_netbox_routing_bgppeer(*args, **kwargs)

    def apply_netbox_routing_bgppeeraddressfamily(self, *args, **kwargs):
        return sync_routing_impl.apply_netbox_routing_bgppeeraddressfamily(
            *args, **kwargs
        )

    def apply_netbox_routing_ospfarea(self, *args, **kwargs):
        return sync_routing_impl.apply_netbox_routing_ospfarea(*args, **kwargs)

    def apply_netbox_routing_ospfinstance(self, *args, **kwargs):
        return sync_routing_impl.apply_netbox_routing_ospfinstance(*args, **kwargs)

    def apply_netbox_routing_ospfinterface(self, *args, **kwargs):
        return sync_routing_impl.apply_netbox_routing_ospfinterface(*args, **kwargs)

    def bgp_address_family_comments(self, *args, **kwargs):
        return sync_routing_impl.bgp_address_family_comments(*args, **kwargs)

    def bgp_peer_address_family_comments(self, *args, **kwargs):
        return sync_routing_impl.bgp_peer_address_family_comments(*args, **kwargs)

    def bgp_peer_comments(self, *args, **kwargs):
        return sync_routing_impl.bgp_peer_comments(*args, **kwargs)

    def bgp_peer_name(self, *args, **kwargs):
        return sync_routing_impl.bgp_peer_name(*args, **kwargs)

    def bgp_peer_values(self, *args, **kwargs):
        return sync_routing_impl.bgp_peer_values(*args, **kwargs)

    def bgp_vrf(self, *args, **kwargs):
        return sync_routing_impl.bgp_vrf(*args, **kwargs)

    def delete_netbox_peering_manager_peeringsession(self, *args, **kwargs):
        return sync_routing_impl.delete_netbox_peering_manager_peeringsession(
            *args, **kwargs
        )

    def delete_netbox_routing_bgpaddressfamily(self, *args, **kwargs):
        return sync_routing_impl.delete_netbox_routing_bgpaddressfamily(*args, **kwargs)

    def delete_netbox_routing_bgppeer(self, *args, **kwargs):
        return sync_routing_impl.delete_netbox_routing_bgppeer(*args, **kwargs)

    def delete_netbox_routing_bgppeeraddressfamily(self, *args, **kwargs):
        return sync_routing_impl.delete_netbox_routing_bgppeeraddressfamily(
            *args, **kwargs
        )

    def delete_netbox_routing_ospfarea(self, *args, **kwargs):
        return sync_routing_impl.delete_netbox_routing_ospfarea(*args, **kwargs)

    def delete_netbox_routing_ospfinstance(self, *args, **kwargs):
        return sync_routing_impl.delete_netbox_routing_ospfinstance(*args, **kwargs)

    def delete_netbox_routing_ospfinterface(self, *args, **kwargs):
        return sync_routing_impl.delete_netbox_routing_ospfinterface(*args, **kwargs)

    def ensure_bgp_address_family(self, *args, **kwargs):
        return sync_routing_impl.ensure_bgp_address_family(*args, **kwargs)

    def ensure_bgp_peer_address_family(self, *args, **kwargs):
        return sync_routing_impl.ensure_bgp_peer_address_family(*args, **kwargs)

    def ensure_bgp_peer_ip(self, *args, **kwargs):
        return sync_routing_impl.ensure_bgp_peer_ip(*args, **kwargs)

    def ensure_bgp_router(self, *args, **kwargs):
        return sync_routing_impl.ensure_bgp_router(*args, **kwargs)

    def ensure_bgp_scope(self, *args, **kwargs):
        return sync_routing_impl.ensure_bgp_scope(*args, **kwargs)

    def ensure_bgp_scope_for_row(self, *args, **kwargs):
        return sync_routing_impl.ensure_bgp_scope_for_row(*args, **kwargs)

    def ensure_netbox_routing_bgppeer(self, *args, **kwargs):
        return sync_routing_impl.ensure_netbox_routing_bgppeer(*args, **kwargs)

    def ensure_ospf_area(self, *args, **kwargs):
        return sync_routing_impl.ensure_ospf_area(*args, **kwargs)

    def ensure_ospf_instance(self, *args, **kwargs):
        return sync_routing_impl.ensure_ospf_instance(*args, **kwargs)

    def ensure_ospf_interface(self, *args, **kwargs):
        return sync_routing_impl.ensure_ospf_interface(*args, **kwargs)

    def ensure_peering_relationship(self, *args, **kwargs):
        return sync_routing_impl.ensure_peering_relationship(*args, **kwargs)

    def host_address(self, *args, **kwargs):
        return sync_routing_impl.host_address(*args, **kwargs)

    def lookup_device_for_routing(self, *args, **kwargs):
        return sync_routing_impl.lookup_device_for_routing(*args, **kwargs)

    def lookup_ipaddress_by_host(self, *args, **kwargs):
        return sync_routing_impl.lookup_ipaddress_by_host(*args, **kwargs)

    def normalize_bgp_address_family(self, *args, **kwargs):
        return sync_routing_impl.normalize_bgp_address_family(*args, **kwargs)

    def ospf_area_type(self, *args, **kwargs):
        return sync_routing_impl.ospf_area_type(*args, **kwargs)

    def ospf_instance_comments(self, *args, **kwargs):
        return sync_routing_impl.ospf_instance_comments(*args, **kwargs)

    def ospf_interface_comments(self, *args, **kwargs):
        return sync_routing_impl.ospf_interface_comments(*args, **kwargs)

    def ospf_process_values(self, *args, **kwargs):
        return sync_routing_impl.ospf_process_values(*args, **kwargs)

    def preview_leaf_outcome(self, *args, **kwargs):
        return sync_routing_impl.preview_leaf_outcome(*args, **kwargs)

    def resolve_bgp_address_family_for_delete(self, *args, **kwargs):
        return sync_routing_impl.resolve_bgp_address_family_for_delete(*args, **kwargs)

    def resolve_bgp_peer_for_delete(self, *args, **kwargs):
        return sync_routing_impl.resolve_bgp_peer_for_delete(*args, **kwargs)

    def resolve_bgp_scope_for_delete(self, *args, **kwargs):
        return sync_routing_impl.resolve_bgp_scope_for_delete(*args, **kwargs)

    def rib_presence_label(self, *args, **kwargs):
        return sync_routing_impl.rib_presence_label(*args, **kwargs)

    def routing_interface_lookup_candidates(self, *args, **kwargs):
        return sync_routing_impl.routing_interface_lookup_candidates(*args, **kwargs)

    def routing_vrf(self, *args, **kwargs):
        return sync_routing_impl.routing_vrf(*args, **kwargs)


class BulkApplyWiring:
    def bulk_orm_apply_interface(self, *args, **kwargs):
        return apply_engine_bulk.bulk_orm_apply_interface(*args, **kwargs)

    def bulk_orm_apply_ipaddress(self, *args, **kwargs):
        return apply_engine_bulk.bulk_orm_apply_ipaddress(*args, **kwargs)

    def bulk_orm_apply_simple_models(self, *args, **kwargs):
        return apply_engine_bulk.bulk_orm_apply_simple_models(*args, **kwargs)

    def emit_branch_object_changes(self, *args, **kwargs):
        return apply_engine_bulk.emit_branch_object_changes(*args, **kwargs)

    def lookup_key_from_object(self, *args, **kwargs):
        return apply_engine_bulk.lookup_key_from_object(*args, **kwargs)

    def lookup_key_from_values(self, *args, **kwargs):
        return apply_engine_bulk.lookup_key_from_values(*args, **kwargs)


class RowStoreWiring:
    def authoritative_update_values(self, *args, **kwargs):
        return sync_primitives._authoritative_update_values(*args, **kwargs)

    def chunks(self, *args, **kwargs):
        return sync_primitives._chunks(*args, **kwargs)

    def coalesce_lookup(self, *args, **kwargs):
        return sync_primitives.coalesce_lookup(*args, **kwargs)

    def coalesce_sets_for(self, *args, **kwargs):
        return sync_primitives.coalesce_sets_for(*args, **kwargs)

    def coalesce_update_or_create(self, *args, **kwargs):
        return sync_primitives.coalesce_update_or_create(*args, **kwargs)

    def coalesce_upsert(self, *args, **kwargs):
        return sync_primitives.coalesce_upsert(*args, **kwargs)

    def content_type_for(self, *args, **kwargs):
        return sync_primitives.content_type_for(*args, **kwargs)

    def dedupe_lookups(self, *args, **kwargs):
        return sync_primitives._dedupe_lookups(*args, **kwargs)

    def delete_by_coalesce(self, *args, **kwargs):
        return sync_primitives.delete_by_coalesce(*args, **kwargs)

    def dependency_parent_coverage_summary(self, *args, **kwargs):
        return sync_primitives.dependency_parent_coverage_summary(*args, **kwargs)

    def forget_lookup_object(self, *args, **kwargs):
        return sync_primitives.forget_lookup_object(*args, **kwargs)

    def get_device_by_name(self, *args, **kwargs):
        return sync_primitives.get_device_by_name(*args, **kwargs)

    def get_unique_or_raise(self, *args, **kwargs):
        return sync_primitives.get_unique_or_raise(*args, **kwargs)

    def lookup_device_by_name(self, *args, **kwargs):
        return sync_primitives.lookup_device_by_name(*args, **kwargs)

    def lookup_interface(self, *args, **kwargs):
        return sync_primitives.lookup_interface(*args, **kwargs)

    def lookup_module_bay(self, *args, **kwargs):
        return sync_primitives.lookup_module_bay(*args, **kwargs)

    def m2m_link_changes(self, *args, **kwargs):
        return sync_primitives.m2m_link_changes(*args, **kwargs)

    def model_field_value_matches(self, *args, **kwargs):
        return sync_primitives._model_field_value_matches(*args, **kwargs)

    def model_field_values(self, *args, **kwargs):
        return sync_primitives.model_field_values(*args, **kwargs)

    def optional_model(self, *args, **kwargs):
        return sync_primitives.optional_model(*args, **kwargs)

    def prime_dependency_lookup_caches(self, *args, **kwargs):
        return sync_primitives.prime_dependency_lookup_caches(*args, **kwargs)

    def record_vlan_row_out_of_range(self, *args, **kwargs):
        return sync_primitives.record_vlan_row_out_of_range(*args, **kwargs)

    def remember_lookup_object(self, *args, **kwargs):
        return sync_primitives.remember_lookup_object(*args, **kwargs)

    def update_existing_or_create(self, *args, **kwargs):
        return sync_primitives.update_existing_or_create(*args, **kwargs)

    def upsert_row(self, *args, **kwargs):
        return sync_primitives.upsert_row(*args, **kwargs)

    def upsert_row_from_defaults(self, *args, **kwargs):
        return sync_primitives.upsert_row_from_defaults(*args, **kwargs)

    def upsert_values_from_defaults(self, *args, **kwargs):
        return sync_primitives.upsert_values_from_defaults(*args, **kwargs)

    def vlan_id_in_range(self, *args, **kwargs):
        return sync_primitives.vlan_id_in_range(*args, **kwargs)

    def vlan_id_out_of_range_message(self, *args, **kwargs):
        return sync_primitives.vlan_id_out_of_range_message(*args, **kwargs)


class CopySqlRuntimeWiring:
    def copy_sql_runtime_supported(self, *args, **kwargs):
        return apply_engine_decision._copy_sql_runtime_supported(*args, **kwargs)


class ApplyEngineSelectionWiring:
    def apply_engine_decision_for(self, *args, **kwargs):
        return apply_engine.apply_engine_decision_for(*args, **kwargs)

    def apply_engine_decision_summary(self, *args, **kwargs):
        return apply_engine.apply_engine_decision_summary(*args, **kwargs)


class DlmWriterWiring:
    def apply_netbox_dlm_cve(self, *args, **kwargs):
        return sync_dlm.apply_netbox_dlm_cve(*args, **kwargs)

    def apply_netbox_dlm_devicesoftware(self, *args, **kwargs):
        return sync_dlm.apply_netbox_dlm_devicesoftware(*args, **kwargs)

    def apply_netbox_dlm_hardwarenotice(self, *args, **kwargs):
        return sync_dlm.apply_netbox_dlm_hardwarenotice(*args, **kwargs)

    def apply_netbox_dlm_inventoryitemroleplatform(self, *args, **kwargs):
        return sync_dlm.apply_netbox_dlm_inventoryitemroleplatform(*args, **kwargs)

    def apply_netbox_dlm_inventoryitemsoftware(self, *args, **kwargs):
        return sync_dlm.apply_netbox_dlm_inventoryitemsoftware(*args, **kwargs)

    def apply_netbox_dlm_softwareversion(self, *args, **kwargs):
        return sync_dlm.apply_netbox_dlm_softwareversion(*args, **kwargs)

    def apply_netbox_dlm_vulnerability(self, *args, **kwargs):
        return sync_dlm.apply_netbox_dlm_vulnerability(*args, **kwargs)

    def delete_netbox_dlm_cve(self, *args, **kwargs):
        return sync_dlm.delete_netbox_dlm_cve(*args, **kwargs)

    def delete_netbox_dlm_devicesoftware(self, *args, **kwargs):
        return sync_dlm.delete_netbox_dlm_devicesoftware(*args, **kwargs)

    def delete_netbox_dlm_hardwarenotice(self, *args, **kwargs):
        return sync_dlm.delete_netbox_dlm_hardwarenotice(*args, **kwargs)

    def delete_netbox_dlm_inventoryitemsoftware(self, *args, **kwargs):
        return sync_dlm.delete_netbox_dlm_inventoryitemsoftware(*args, **kwargs)

    def delete_netbox_dlm_softwareversion(self, *args, **kwargs):
        return sync_dlm.delete_netbox_dlm_softwareversion(*args, **kwargs)

    def delete_netbox_dlm_vulnerability(self, *args, **kwargs):
        return sync_dlm.delete_netbox_dlm_vulnerability(*args, **kwargs)


class InventoryModuleWriterWiring:
    def apply_dcim_inventoryitem(self, *args, **kwargs):
        return sync_inventory_module.apply_dcim_inventoryitem(*args, **kwargs)

    def apply_dcim_module(self, *args, **kwargs):
        return sync_inventory_module.apply_dcim_module(*args, **kwargs)

    def delete_dcim_inventoryitem(self, *args, **kwargs):
        return sync_inventory_module.delete_dcim_inventoryitem(*args, **kwargs)

    def delete_dcim_module(self, *args, **kwargs):
        return sync_inventory_module.delete_dcim_module(*args, **kwargs)


class DeviceGuardTriggersWiring:
    def create_trigger_sql(self, *args, **kwargs):
        return device_guard_triggers.create_trigger_sql(*args, **kwargs)


class CreatedTypesWiring:
    def sync_created_types(self, *args, **kwargs):
        return sync_created_types.sync_created_types(*args, **kwargs)


class PluginIntegrationsWiring:
    def integration_capability(self, *args, **kwargs):
        return plugin_integrations.registry.integration_capability(*args, **kwargs)

    def integration_capability_summary(self, *args, **kwargs):
        return plugin_integrations.registry.integration_capability_summary(
            *args, **kwargs
        )

    def iter_integrations(self, *args, **kwargs):
        return plugin_integrations.registry.iter_integrations(*args, **kwargs)

    def optional_integration_for_model(self, *args, **kwargs):
        return plugin_integrations.registry.optional_integration_for_model(
            *args, **kwargs
        )


WRITER_PORTS = (
    (unit_of_work_port, UnitOfWorkWiring()),
    (branch_merge_port, BranchMergeWiring()),
    (merge_services_port, MergeServicesWiring()),
    (apply_engine_port, ApplyEngineWiring()),
    (merge_driving_port, MergeDrivingWiring()),
    (writer_services_port, WriterServicesWiring()),
    (core_model_writer_port, CoreModelWriterWiring()),
    (cable_writer_port, CableWriterWiring()),
    (device_writer_port, DeviceWriterWiring()),
    (interface_writer_port, InterfaceWriterWiring()),
    (ipam_writer_port, IpamWriterWiring()),
    (routing_writer_port, RoutingWriterWiring()),
    (bulk_apply_port, BulkApplyWiring()),
    (row_store_port, RowStoreWiring()),
    (copy_sql_runtime_port, CopySqlRuntimeWiring()),
    (apply_engine_selection_port, ApplyEngineSelectionWiring()),
    (dlm_writer_port, DlmWriterWiring()),
    (inventory_module_writer_port, InventoryModuleWriterWiring()),
    (device_guard_triggers_port, DeviceGuardTriggersWiring()),
    (created_types_port, CreatedTypesWiring()),
    (plugin_integrations_port, PluginIntegrationsWiring()),
)


def register_writer_ports():
    """Fill every slice-5 port with its implementation."""
    for port, implementation in WRITER_PORTS:
        port.register(implementation)
