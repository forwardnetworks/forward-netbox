from django.contrib.contenttypes.models import ContentType
from django.db import connection
from django.db import transaction
from django.db.models.signals import post_migrate
from django.db.models.signals import pre_delete
from django.db.models.signals import pre_save
from django.dispatch import receiver

from .ports.delete_guards import enforce_sync_job_safety
from .ports.delete_guards import protect_ingestion_from_deletion_while_live_or_running
from .ports.models import ForwardChange
from .ports.models import ForwardIngestion
from .ports.models import ForwardNQEMap
from .ports.models import ForwardSync
from .ports.tenancy import tenant_scope
from .utilities.bulk_delete import install_device_generic_relation_guards
from .utilities.query_registry import builtin_nqe_map_rows
from .utilities.query_registry import BUILTIN_OPTIONAL_QUERY_MAPS
from .utilities.scope_ipam_audit import (
    rewrite_delete_eligible_description_after_upgrade,
)


@receiver(pre_save)
def stamp_source_tenant(sender, instance, raw=False, **kwargs):
    """A row a run creates takes the source's tenant, whichever path creates it."""
    if raw or not instance._state.adding:
        return
    rules = tenant_scope.get()
    scope = rules.current()
    if scope is not None:
        rules.stamp(scope, instance)


@receiver(post_migrate)
def ensure_device_generic_relation_guards(sender, using, **kwargs):
    if sender.label not in {"forward_netbox", "netbox_routing"}:
        return
    install_device_generic_relation_guards(using=using)


@receiver(post_migrate)
def seed_builtin_nqe_maps(sender, **kwargs):
    if sender.label not in {
        "forward_netbox",
        "netbox_routing",
        "netbox_peering_manager",
        "netbox_cisco_aci",
        "netbox_dlm",
    }:
        return
    if ForwardNQEMap._meta.db_table not in connection.introspection.table_names():
        return

    enabled_optional_maps = {
        (query_default["model_string"], query_default["name"])
        for query_default in BUILTIN_OPTIONAL_QUERY_MAPS
        if query_default.get("enabled", True)
    }

    for row in builtin_nqe_map_rows():
        app_label, model = row["model_string"].split(".", 1)
        try:
            netbox_model = ContentType.objects.get(app_label=app_label, model=model)
        except ContentType.DoesNotExist:
            continue

        query_map, created = ForwardNQEMap.objects.get_or_create(
            netbox_model=netbox_model,
            name=row["name"],
            built_in=True,
            defaults={
                "query_id": row["query_id"],
                "query_repository": row["query_repository"],
                "query_path": row["query_path"],
                "query": row["query"],
                "commit_id": row["commit_id"],
                "parameters": row["parameters"],
                "coalesce_fields": row["coalesce_fields"],
                "weight": row["weight"],
            },
        )
        if created:
            if query_map.enabled != row.get("enabled", True):
                query_map.enabled = row.get("enabled", True)
                query_map.save(update_fields=["enabled"])
            continue

        update_fields = []
        if not query_map.query_id and not query_map.query_path:
            for field_name in ("query", "commit_id"):
                value = row[field_name]
                if getattr(query_map, field_name) != value:
                    setattr(query_map, field_name, value)
                    update_fields.append(field_name)
        for field_name in ("parameters", "coalesce_fields", "weight"):
            value = row[field_name]
            if getattr(query_map, field_name) != value:
                setattr(query_map, field_name, value)
                update_fields.append(field_name)
        if (
            not query_map.query_id
            and not query_map.query_path
            and query_map.query == row["query"]
            and (row["model_string"], row["name"]) in enabled_optional_maps
            and not query_map.enabled
        ):
            query_map.enabled = True
            update_fields.append("enabled")
        if update_fields:
            query_map.save(update_fields=update_fields)


@receiver(post_migrate)
def refresh_delete_eligible_tag_text(sender, using, **kwargs):
    """An upgrade rewrites an existing tag's description; it creates no tag.

    Earlier text invited deleting what was tagged, and the operator may never
    run the tag action again.
    """
    if sender.label != "forward_netbox":
        return
    rewrite_delete_eligible_description_after_upgrade(using)


@receiver(pre_delete, sender=ForwardChange)
def discard_prediction_on_change_delete(sender, instance, **kwargs):
    """Delete the change's Forward change set once the delete has committed.

    A change set that Forward holds and NetBox no longer knows about keeps its
    predicted snapshots out of Forward's retention. The call waits for the commit
    so a bulk delete never makes Forward calls inside the delete transaction and
    a rolled-back delete never loses the id of a change set that still exists.
    Best-effort: Forward being unreachable must not make a change undeletable.
    """
    change_set_id = getattr(instance, "predict_change_set_id", "")
    if not change_set_id:
        return
    from .ports.change_workflow import delete_remote_change_set

    source = instance.source
    network_id = instance.workspace_network_id
    transaction.on_commit(
        lambda: delete_remote_change_set(source, network_id, change_set_id)
    )


@receiver(pre_delete, sender=ForwardSync)
def cancel_enqueued_jobs_on_sync_delete(sender, instance, **kwargs):
    """Signal entry point, kept for any delete path that skips the override.

    On Django 6.1 (NetBox 4.7) this fires TOO LATE to do its job: the
    collector removes the `jobs` GenericRelation rows before sending
    `pre_delete` for the ForwardSync, so by the time this runs there is
    nothing left to find. Verified directly - `Job.objects.count()` is 0
    inside this handler while a RUNNING job existed a moment earlier.

    That is why `ForwardSync.delete()` calls `enforce_sync_job_safety()`
    itself, before anything is collected. This receiver stays because a delete
    path that bypasses the model override would otherwise have no guard at
    all, and running it twice is harmless: the refusal is a read, and the
    cancellation is idempotent.
    """
    enforce_sync_job_safety(instance)


@receiver(pre_delete, sender=ForwardIngestion)
def refuse_ingestion_delete_with_live_baseline(sender, instance, **kwargs):
    protect_ingestion_from_deletion_while_live_or_running(instance)
