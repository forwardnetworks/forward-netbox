from django.db import migrations
from django.db import models


class Migration(migrations.Migration):
    dependencies = [("forward_netbox", "0072_tenant_required")]

    operations = [
        migrations.AlterField(
            model_name="forwardsource",
            name="name",
            field=models.CharField(max_length=100),
        ),
        migrations.AlterField(
            model_name="forwardsync",
            name="name",
            field=models.CharField(max_length=100),
        ),
        migrations.AddConstraint(
            model_name="forwardsource",
            constraint=models.UniqueConstraint(
                fields=("tenant", "name"),
                name="forward_source_tenant_name",
                violation_error_message="A Forward source with this name already exists.",
            ),
        ),
        migrations.AddConstraint(
            model_name="forwardsync",
            constraint=models.UniqueConstraint(
                fields=("tenant", "name"), name="forward_netbox_sync_tenant_name"
            ),
        ),
    ]
