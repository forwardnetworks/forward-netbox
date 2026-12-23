from django.db import migrations

NAME = "Forward (unassigned)"
SLUG = "forward-unassigned"


def assign(apps, schema_editor):
    """Give every existing source the unassigned tenant."""
    alias = schema_editor.connection.alias
    Source = apps.get_model("forward_netbox", "ForwardSource")
    Sync = apps.get_model("forward_netbox", "ForwardSync")
    Tenant = apps.get_model("tenancy", "Tenant")
    pending = Source.objects.using(alias).filter(tenant__isnull=True)
    if not pending.exists():
        return
    tenant, _ = Tenant.objects.using(alias).get_or_create(
        slug=SLUG, defaults={"name": NAME}
    )
    pending.update(tenant=tenant)
    for source_id, tenant_id in Source.objects.using(alias).values_list(
        "pk", "tenant_id"
    ):
        Sync.objects.using(alias).filter(source_id=source_id).update(
            tenant_id=tenant_id
        )


class Migration(migrations.Migration):
    dependencies = [("forward_netbox", "0070_tenant_on_source")]

    # The reverse is a no-op: the tenant stays on the rows.
    operations = [migrations.RunPython(assign, migrations.RunPython.noop)]
