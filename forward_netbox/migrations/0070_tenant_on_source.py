import django.db.models.deletion
from django.db import migrations
from django.db import models


class Migration(migrations.Migration):
    dependencies = [
        ("contenttypes", "0002_remove_content_type_name"),
        ("tenancy", "__first__"),
        ("forward_netbox", "0069_vmware_nqe_map_choices"),
    ]

    operations = [
        migrations.AddField(
            model_name="forwardsource",
            name="tenant",
            field=models.ForeignKey(
                null=True,
                on_delete=django.db.models.deletion.PROTECT,
                related_name="forward_sources",
                to="tenancy.tenant",
            ),
        ),
        migrations.AddField(
            model_name="forwardsource",
            name="tenant_backfill",
            field=models.JSONField(blank=True, editable=False, null=True),
        ),
        migrations.AddField(
            model_name="forwardsync",
            name="tenant",
            field=models.ForeignKey(
                editable=False,
                null=True,
                on_delete=django.db.models.deletion.PROTECT,
                related_name="+",
                to="tenancy.tenant",
            ),
        ),
        migrations.CreateModel(
            name="ForwardAdoptedRow",
            fields=[
                (
                    "id",
                    models.BigAutoField(
                        auto_created=True, primary_key=True, serialize=False
                    ),
                ),
                ("object_id", models.PositiveBigIntegerField()),
                (
                    "kind",
                    models.CharField(
                        choices=[("adopted", "Adopted"), ("assigned", "Assigned")],
                        default="adopted",
                        max_length=16,
                    ),
                ),
                ("adopted_at", models.DateTimeField(auto_now_add=True)),
                (
                    "content_type",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="+",
                        to="contenttypes.contenttype",
                    ),
                ),
                (
                    "sync",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="adopted_rows",
                        to="forward_netbox.forwardsync",
                    ),
                ),
            ],
            options={
                "verbose_name": "Forward Adopted Row",
                "verbose_name_plural": "Forward Adopted Rows",
                "db_table": "forward_netbox_adopted_row",
                "ordering": ("pk",),
                "constraints": [
                    models.UniqueConstraint(
                        fields=("sync", "content_type", "object_id"),
                        name="forward_adopted_row_identity",
                    )
                ],
            },
        ),
    ]
