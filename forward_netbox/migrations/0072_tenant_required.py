import django.db.models.deletion
from django.db import migrations
from django.db import models


class Migration(migrations.Migration):
    dependencies = [("forward_netbox", "0071_assign_unassigned_tenant")]

    operations = [
        migrations.AlterField(
            model_name="forwardsource",
            name="tenant",
            field=models.ForeignKey(
                on_delete=django.db.models.deletion.PROTECT,
                related_name="forward_sources",
                to="tenancy.tenant",
            ),
        ),
        migrations.AlterField(
            model_name="forwardsync",
            name="tenant",
            field=models.ForeignKey(
                editable=False,
                on_delete=django.db.models.deletion.PROTECT,
                related_name="+",
                to="tenancy.tenant",
            ),
        ),
        migrations.AddConstraint(
            model_name="forwardsource",
            constraint=models.UniqueConstraint(
                fields=("id", "tenant"), name="forward_source_id_tenant"
            ),
        ),
        # A sync's tenant is its source's, held by the database: deferred, so a
        # reassignment updates both sides in one transaction, and without ON UPDATE
        # CASCADE, so a one-sided update is refused at commit.
        migrations.RunSQL(
            sql=(
                "ALTER TABLE forward_netbox_sync "
                "ADD CONSTRAINT forward_sync_source_tenant_fk "
                "FOREIGN KEY (source_id, tenant_id) "
                "REFERENCES forward_netbox_source (id, tenant_id) "
                "DEFERRABLE INITIALLY DEFERRED"
            ),
            reverse_sql=(
                "ALTER TABLE forward_netbox_sync "
                "DROP CONSTRAINT forward_sync_source_tenant_fk"
            ),
        ),
    ]
