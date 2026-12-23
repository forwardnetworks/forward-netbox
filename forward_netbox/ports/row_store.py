# The sync_primitives functions the use cases call. The implementation is registered at
# start-up by the composition root. Four operations stand for private functions:
# authoritative_update_values, chunks, dedupe_lookups and model_field_value_matches are
# `_authoritative_update_values`, `_chunks`, `_dedupe_lookups` and
# `_model_field_value_matches`.
from typing import Any
from typing import Protocol

from ._slot import Slot


class RowStore(Protocol):
    def authoritative_update_values(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives._authoritative_update_values`."""
        raise NotImplementedError

    def chunks(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives._chunks`."""
        raise NotImplementedError

    def coalesce_lookup(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.coalesce_lookup`."""
        raise NotImplementedError

    def coalesce_sets_for(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.coalesce_sets_for`."""
        raise NotImplementedError

    def coalesce_update_or_create(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.coalesce_update_or_create`."""
        raise NotImplementedError

    def coalesce_upsert(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.coalesce_upsert`."""
        raise NotImplementedError

    def content_type_for(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.content_type_for`."""
        raise NotImplementedError

    def dedupe_lookups(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives._dedupe_lookups`."""
        raise NotImplementedError

    def delete_by_coalesce(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.delete_by_coalesce`."""
        raise NotImplementedError

    def dependency_parent_coverage_summary(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.dependency_parent_coverage_summary`."""
        raise NotImplementedError

    def forget_lookup_object(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.forget_lookup_object`."""
        raise NotImplementedError

    def get_device_by_name(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.get_device_by_name`."""
        raise NotImplementedError

    def get_unique_or_raise(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.get_unique_or_raise`."""
        raise NotImplementedError

    def lookup_device_by_name(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.lookup_device_by_name`."""
        raise NotImplementedError

    def lookup_interface(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.lookup_interface`."""
        raise NotImplementedError

    def lookup_module_bay(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.lookup_module_bay`."""
        raise NotImplementedError

    def m2m_link_changes(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.m2m_link_changes`."""
        raise NotImplementedError

    def model_field_value_matches(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives._model_field_value_matches`."""
        raise NotImplementedError

    def model_field_values(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.model_field_values`."""
        raise NotImplementedError

    def optional_model(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.optional_model`."""
        raise NotImplementedError

    def prime_dependency_lookup_caches(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.prime_dependency_lookup_caches`."""
        raise NotImplementedError

    def record_vlan_row_out_of_range(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.record_vlan_row_out_of_range`."""
        raise NotImplementedError

    def remember_lookup_object(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.remember_lookup_object`."""
        raise NotImplementedError

    def update_existing_or_create(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.update_existing_or_create`."""
        raise NotImplementedError

    def upsert_row(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.upsert_row`."""
        raise NotImplementedError

    def upsert_row_from_defaults(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.upsert_row_from_defaults`."""
        raise NotImplementedError

    def upsert_values_from_defaults(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.upsert_values_from_defaults`."""
        raise NotImplementedError

    def vlan_id_in_range(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.vlan_id_in_range`."""
        raise NotImplementedError

    def vlan_id_out_of_range_message(self, *args, **kwargs) -> Any:
        """`utilities.sync_primitives.vlan_id_out_of_range_message`."""
        raise NotImplementedError


_slot = Slot("row-store")
register = _slot.register
clear = _slot.clear
get = _slot.get


def authoritative_update_values(*args, **kwargs):
    """`utilities.sync_primitives._authoritative_update_values`, through the registered implementation."""
    return get().authoritative_update_values(*args, **kwargs)


def chunks(*args, **kwargs):
    """`utilities.sync_primitives._chunks`, through the registered implementation."""
    return get().chunks(*args, **kwargs)


def coalesce_lookup(*args, **kwargs):
    """`utilities.sync_primitives.coalesce_lookup`, through the registered implementation."""
    return get().coalesce_lookup(*args, **kwargs)


def coalesce_sets_for(*args, **kwargs):
    """`utilities.sync_primitives.coalesce_sets_for`, through the registered implementation."""
    return get().coalesce_sets_for(*args, **kwargs)


def coalesce_update_or_create(*args, **kwargs):
    """`utilities.sync_primitives.coalesce_update_or_create`, through the registered implementation."""
    return get().coalesce_update_or_create(*args, **kwargs)


def coalesce_upsert(*args, **kwargs):
    """`utilities.sync_primitives.coalesce_upsert`, through the registered implementation."""
    return get().coalesce_upsert(*args, **kwargs)


def content_type_for(*args, **kwargs):
    """`utilities.sync_primitives.content_type_for`, through the registered implementation."""
    return get().content_type_for(*args, **kwargs)


def dedupe_lookups(*args, **kwargs):
    """`utilities.sync_primitives._dedupe_lookups`, through the registered implementation."""
    return get().dedupe_lookups(*args, **kwargs)


def delete_by_coalesce(*args, **kwargs):
    """`utilities.sync_primitives.delete_by_coalesce`, through the registered implementation."""
    return get().delete_by_coalesce(*args, **kwargs)


def dependency_parent_coverage_summary(*args, **kwargs):
    """`utilities.sync_primitives.dependency_parent_coverage_summary`, through the registered implementation."""
    return get().dependency_parent_coverage_summary(*args, **kwargs)


def forget_lookup_object(*args, **kwargs):
    """`utilities.sync_primitives.forget_lookup_object`, through the registered implementation."""
    return get().forget_lookup_object(*args, **kwargs)


def get_device_by_name(*args, **kwargs):
    """`utilities.sync_primitives.get_device_by_name`, through the registered implementation."""
    return get().get_device_by_name(*args, **kwargs)


def get_unique_or_raise(*args, **kwargs):
    """`utilities.sync_primitives.get_unique_or_raise`, through the registered implementation."""
    return get().get_unique_or_raise(*args, **kwargs)


def lookup_device_by_name(*args, **kwargs):
    """`utilities.sync_primitives.lookup_device_by_name`, through the registered implementation."""
    return get().lookup_device_by_name(*args, **kwargs)


def lookup_interface(*args, **kwargs):
    """`utilities.sync_primitives.lookup_interface`, through the registered implementation."""
    return get().lookup_interface(*args, **kwargs)


def lookup_module_bay(*args, **kwargs):
    """`utilities.sync_primitives.lookup_module_bay`, through the registered implementation."""
    return get().lookup_module_bay(*args, **kwargs)


def m2m_link_changes(*args, **kwargs):
    """`utilities.sync_primitives.m2m_link_changes`, through the registered implementation."""
    return get().m2m_link_changes(*args, **kwargs)


def model_field_value_matches(*args, **kwargs):
    """`utilities.sync_primitives._model_field_value_matches`, through the registered implementation."""
    return get().model_field_value_matches(*args, **kwargs)


def model_field_values(*args, **kwargs):
    """`utilities.sync_primitives.model_field_values`, through the registered implementation."""
    return get().model_field_values(*args, **kwargs)


def optional_model(*args, **kwargs):
    """`utilities.sync_primitives.optional_model`, through the registered implementation."""
    return get().optional_model(*args, **kwargs)


def prime_dependency_lookup_caches(*args, **kwargs):
    """`utilities.sync_primitives.prime_dependency_lookup_caches`, through the registered implementation."""
    return get().prime_dependency_lookup_caches(*args, **kwargs)


def record_vlan_row_out_of_range(*args, **kwargs):
    """`utilities.sync_primitives.record_vlan_row_out_of_range`, through the registered implementation."""
    return get().record_vlan_row_out_of_range(*args, **kwargs)


def remember_lookup_object(*args, **kwargs):
    """`utilities.sync_primitives.remember_lookup_object`, through the registered implementation."""
    return get().remember_lookup_object(*args, **kwargs)


def update_existing_or_create(*args, **kwargs):
    """`utilities.sync_primitives.update_existing_or_create`, through the registered implementation."""
    return get().update_existing_or_create(*args, **kwargs)


def upsert_row(*args, **kwargs):
    """`utilities.sync_primitives.upsert_row`, through the registered implementation."""
    return get().upsert_row(*args, **kwargs)


def upsert_row_from_defaults(*args, **kwargs):
    """`utilities.sync_primitives.upsert_row_from_defaults`, through the registered implementation."""
    return get().upsert_row_from_defaults(*args, **kwargs)


def upsert_values_from_defaults(*args, **kwargs):
    """`utilities.sync_primitives.upsert_values_from_defaults`, through the registered implementation."""
    return get().upsert_values_from_defaults(*args, **kwargs)


def vlan_id_in_range(*args, **kwargs):
    """`utilities.sync_primitives.vlan_id_in_range`, through the registered implementation."""
    return get().vlan_id_in_range(*args, **kwargs)


def vlan_id_out_of_range_message(*args, **kwargs):
    """`utilities.sync_primitives.vlan_id_out_of_range_message`, through the registered implementation."""
    return get().vlan_id_out_of_range_message(*args, **kwargs)
