# Every delete in the package is on this list, with why it cannot reach another tenant's
# row. A new delete call, raw delete or delete statement fails until it is placed here.
import ast
import collections
import pathlib

from django.test import SimpleTestCase

PACKAGE = pathlib.Path(__file__).resolve().parent.parent

# guarded: asks the tenant guard for the row. refused: refuses while more than one tenant
# owns a source. filtered: the statement or queryset is cut to the tenant first. plugin:
# the plugin's own records, core jobs or Branching rows of one sync. covered: reached only
# after a guarded call in the same operation.
INVENTORY = {
    "change_control/comments.py::delete_comment delete(comment)": "plugin",
    "change_control/comments.py::delete_reply delete(reply)": "plugin",
    "change_control/criteria_admin.py::delete delete(criterion)": "plugin",
    "change_control/predict.py::save_proposal delete": "plugin",
    "change_control/runner.py::record_evidence delete": "plugin",
    "change_control/scope.py::remove_device delete(row)": "plugin",
    "delete_guards.py::enforce_sync_job_safety delete(job)": "plugin",
    "jobs.py::_trim_validation_runs delete": "plugin",
    "management/commands/forward_seed_ui_harness.py::_ensure_validation_run delete": "plugin",
    "management/commands/forward_seed_ui_harness.py::_ensure_ingestion delete": "plugin",
    "management/commands/forward_seed_ui_harness.py::_ensure_dependency_preview delete": "plugin",
    "models.py::delete delete": "plugin",
    "models.py::delete delete(obj)": "plugin",
    "utilities/apply_engine_bulk.py::_apply_cabled_lag_row delete(cable)": "guarded",
    "utilities/apply_engine_bulk.py::_link_created_children delete": "covered",
    "utilities/apply_engine_copy_sql.py::_apply_target_dml sql": "filtered",
    "utilities/bulk_delete.py::collector_delete_without_model_signals _raw_delete(related_queryset)": "covered",
    "utilities/contributor_baseline.py::_delete_exact sql": "plugin",
    "utilities/contributor_baseline.py::promote_contributor_baselines_locked delete": "plugin",
    "utilities/device_analysis.py::refresh_device_analysis delete(stale)": "plugin",
    "utilities/dlm_notice_audit.py::delete_stale_hardware_notices delete": "refused",
    "utilities/forward_throttle.py::_throttle_with_shared_cache delete(cache)": "plugin",
    "utilities/ingestion_merge.py::cleanup_merged_branch _raw_delete": "plugin",
    "utilities/ingestion_merge.py::cleanup_merged_branch delete(branching_branch)": "plugin",
    "utilities/job_queue.py::_dispatch_persisted_job delete(job)": "plugin",
    "utilities/merge.py::_retire_resolved_merge_issues delete": "plugin",
    "utilities/merge_set_based.py::_apply_target_dml sql": "filtered",
    "utilities/merge_set_based.py::_sync_search_cache sql": "covered",
    "utilities/ownership.py::finalize_device_identities_locked delete(current)": "plugin",
    "utilities/ownership.py::resolve_device_identities delete": "plugin",
    "utilities/ownership.py::_materialize_managed_tag delete": "plugin",
    "utilities/ownership.py::reconcile_source_device_tag_claims delete": "plugin",
    "utilities/ownership.py::reconcile_sync_scope_tag_claims delete": "plugin",
    "utilities/ownership.py::_cleanup_managed_virtual_contexts delete(ownership)": "plugin",
    "utilities/ownership.py::_cleanup_managed_virtual_contexts delete(virtual_context)": "refused",
    "utilities/ownership.py::_release_prunable_device_ownership_locked delete": "plugin",
    "utilities/ownership.py::release_authoritative_device_delete_ownership delete": "plugin",
    "utilities/ownership.py::reconcile_virtual_parent_claims delete": "plugin",
    "utilities/ownership.py::release_sync_ownership delete": "plugin",
    "utilities/routing_catalogue_cleanup.py::prune_out_of_scope_catalogue delete": "refused",
    "utilities/routing_catalogue_cleanup.py::prune_out_of_scope_catalogue delete(parent)": "refused",
    "utilities/scope_reconciliation.py::record_device_absence delete(returned)": "plugin",
    "utilities/scope_reconciliation.py::_delete_prunable_devices delete": "guarded",
    "utilities/scope_reconciliation.py::prune_orphan_sites delete": "filtered",
    "utilities/scope_reconciliation.py::_delete_releasable_object delete(obj)": "covered",
    "utilities/scope_reconciliation.py::merge_site_relabel_duplicates delete": "plugin",
    "utilities/site_move_leftovers.py::_confirm_one delete(vlan)": "guarded",
    "utilities/sync_cable.py::delete_dcim_cable delete(cable)": "guarded",
    "utilities/sync_facade.py::_enqueue_standing_job delete(job)": "plugin",
    "utilities/sync_facade.py::_enqueue_standing_job delete(existing)": "plugin",
    "utilities/sync_facade.py::cancel_standing_schedule delete(job)": "plugin",
    "utilities/sync_facade.py::reconcile_standing_schedules delete(job)": "plugin",
    "utilities/sync_interface.py::apply_dcim_interface delete(existing_cable)": "guarded",
    "utilities/sync_ipam.py::delete_ipam_fhrpgroup delete(assignment)": "guarded",
    "utilities/sync_ipam.py::delete_ipam_fhrpgroup delete(ip_address)": "guarded",
    "utilities/sync_ipam.py::delete_ipam_fhrpgroup delete(group)": "guarded",
    "utilities/sync_ipam.py::apply_ipam_fhrpgroup delete(group)": "covered",
    "utilities/sync_kubernetes_apply.py::delete_kubernetes_row delete(obj)": "guarded",
    "utilities/sync_primitives.py::delete_by_coalesce delete(obj)": "guarded",
    "utilities/sync_routing_impl.py::delete_netbox_routing_bgppeer delete(peer)": "guarded",
    "utilities/sync_routing_impl.py::delete_netbox_routing_bgpaddressfamily delete(address_family)": "guarded",
    "utilities/sync_routing_impl.py::delete_bgp_scope_tree_if_unreferenced delete(obj)": "guarded",
    "utilities/sync_routing_policy.py::_delete_parent_if_empty delete(parent)": "guarded",
    "utilities/sync_routing_static.py::delete_netbox_routing_staticroute delete(route)": "guarded",
    "utilities/sync_vmware_apply.py::delete_virtualization_vminterface delete(interface)": "guarded",
    "utilities/sync_vmware_apply.py::delete_virtualization_virtualmachine delete(vm)": "guarded",
    "utilities/sync_vmware_apply.py::_delete_esxi_host delete(device)": "guarded",
    "utilities/sync_vmware_apply.py::delete_virtualization_cluster delete(cluster)": "guarded",
    "utilities/tenant_scope.py::drop_foreign_mac_deletes sql": "plugin",
    "utilities/workload_state.py::_delete_releasing delete(queryset)": "covered",
    "utilities/workload_state.py::stage_workload_states delete": "plugin",
    "utilities/workload_state.py::promote_workload_states_locked delete(old_states)": "plugin",
}


def deletes_in(source, path):
    """``{"path::function call": count}`` for every delete in one module's source."""
    found = collections.Counter()

    def walk(node, owner):
        for child in ast.iter_child_nodes(node):
            name = owner
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                name = child.name
            if (
                isinstance(child, ast.Call)
                and isinstance(child.func, ast.Attribute)
                and child.func.attr in ("delete", "_raw_delete")
            ):
                target = child.func.value
                # A queryset chain is named by its function; a plain name by itself.
                shown = f"({target.id})" if isinstance(target, ast.Name) else ""
                found[f"{path}::{owner} {child.func.attr}{shown}"] += 1
            if (
                isinstance(child, ast.Constant)
                and isinstance(child.value, str)
                and "DELETE FROM" in child.value
            ):
                found[f"{path}::{owner} sql"] += 1
            walk(child, name)

    walk(ast.parse(source), "<module>")
    return found


def package_deletes():
    found = collections.Counter()
    for path in sorted(PACKAGE.rglob("*.py")):
        relative = path.relative_to(PACKAGE).as_posix()
        if relative.startswith(("tests/", "migrations/")):
            continue
        found.update(deletes_in(path.read_text(), relative))
    return found


class DeleteInventoryTest(SimpleTestCase):
    def test_every_delete_is_on_the_list(self):
        self.assertEqual(sorted(set(package_deletes()) - set(INVENTORY)), [])

    def test_the_list_names_only_deletes_that_exist(self):
        self.assertEqual(sorted(set(INVENTORY) - set(package_deletes())), [])

    def test_raw_deletes_and_command_deletes_are_seen(self):
        source = (
            "def handle(self):\n"
            "    Device.objects.all()._raw_delete(using='default')\n"
            "    cursor.execute('DELETE FROM dcim_device')\n"
            "    device.delete()\n"
        )
        path = "management/commands/forward_new.py"

        self.assertEqual(
            sorted(deletes_in(source, path)),
            [
                f"{path}::handle _raw_delete",
                f"{path}::handle delete(device)",
                f"{path}::handle sql",
            ],
        )
        self.assertFalse(set(deletes_in(source, path)) & set(INVENTORY))
