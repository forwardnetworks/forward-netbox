from dcim.api.serializers import DeviceSerializer
from django.contrib.contenttypes.models import ContentType
from netbox.api.fields import ChoiceField
from netbox.api.fields import ContentTypeField
from netbox.api.serializers import OrganizationalModelSerializer
from netbox_branching.api.serializers import BranchSerializer
from rest_framework import serializers
from tenancy.api.serializers import TenantSerializer

from forward_netbox.ports.choices import ForwardDriftPolicyBaselineChoices
from forward_netbox.ports.choices import ForwardIngestionPhaseChoices
from forward_netbox.ports.choices import ForwardSourceDeploymentChoices
from forward_netbox.ports.choices import ForwardSourceStatusChoices
from forward_netbox.ports.choices import ForwardSyncStatusChoices
from forward_netbox.ports.choices import ForwardValidationStatusChoices
from forward_netbox.ports.models import FORWARD_SUPPORTED_SYNC_MODELS
from forward_netbox.ports.models import ForwardDeviceAnalysis
from forward_netbox.ports.models import ForwardDriftPolicy
from forward_netbox.ports.models import ForwardIngestion
from forward_netbox.ports.models import ForwardIngestionIssue
from forward_netbox.ports.models import ForwardNQEMap
from forward_netbox.ports.models import ForwardSource
from forward_netbox.ports.models import ForwardSync
from forward_netbox.ports.models import ForwardValidationRun
from forward_netbox.utilities.json_safe import json_safe_value
from forward_netbox.utilities.sync_vmware import shown_vmware_parameters


class EmptySerializer(serializers.Serializer):
    pass


class SiteMoveRemovalRequestSerializer(serializers.Serializer):
    """The body of the site-move VLAN removal action."""

    preview_job = serializers.IntegerField(
        required=False,
        min_value=1,
        help_text=(
            "The completed site-move preview job you reviewed. Without one, or with "
            "a preview older than the sync's latest merge, the removal job is "
            "refused and deletes nothing."
        ),
    )


class JobScheduleRequestSerializer(serializers.Serializer):
    """Optional standing-schedule parameters for job-enqueue actions. Both
    fields absent = immediate one-shot run."""

    schedule_at = serializers.DateTimeField(required=False, allow_null=True)
    interval = serializers.IntegerField(
        required=False,
        allow_null=True,
        min_value=0,
        help_text=(
            "Recurrence interval in minutes; requires the RQ scheduler. "
            "0 cancels the standing schedule."
        ),
    )

    def __init__(self, *args, min_interval=1, **kwargs):
        super().__init__(*args, **kwargs)
        self.min_interval = min_interval

    def validate_schedule_at(self, value):
        from django.utils import timezone

        if value and value < timezone.now():
            raise serializers.ValidationError("schedule_at must be in the future.")
        return value

    def validate(self, data):
        # schedule_at without interval would occupy the same enqueue_once
        # dedup slot as the standing schedule and silently replace it, so
        # one-shot delayed runs are rejected outright: an empty body runs
        # immediately, interval creates the standing schedule.
        interval = data.get("interval")
        if interval == 0 and data.get("schedule_at"):
            raise serializers.ValidationError(
                {"interval": "interval 0 cancels the schedule; omit schedule_at."}
            )
        if data.get("schedule_at") and interval is None:
            raise serializers.ValidationError(
                {"interval": "schedule_at requires interval."}
            )
        if interval and interval < self.min_interval:
            raise serializers.ValidationError(
                {
                    "interval": (
                        f"interval must be at least {self.min_interval} "
                        "minutes for this action."
                    )
                }
            )
        return data


class ForwardNQEMapSerializer(OrganizationalModelSerializer):
    netbox_model = ContentTypeField(
        queryset=ContentType.objects.filter(FORWARD_SUPPORTED_SYNC_MODELS)
    )
    execution_mode = serializers.CharField(read_only=True)
    execution_value = serializers.CharField(read_only=True)

    class Meta:
        model = ForwardNQEMap
        fields = (
            "id",
            "url",
            "name",
            "display",
            "netbox_model",
            "query_id",
            "query_repository",
            "query_path",
            "query",
            "commit_id",
            "diff_commit_id",
            "full_source_sha256",
            "diff_source_sha256",
            "parameters",
            "coalesce_fields",
            "execution_mode",
            "execution_value",
            "enabled",
            "built_in",
            "weight",
            "created",
            "last_updated",
        )
        read_only_fields = (
            "diff_commit_id",
            "full_source_sha256",
            "diff_source_sha256",
        )
        brief_fields = (
            "id",
            "url",
            "name",
            "display",
            "netbox_model",
            "execution_mode",
            "execution_value",
            "enabled",
        )


class ForwardSourceSerializer(OrganizationalModelSerializer):
    status = ChoiceField(choices=ForwardSourceStatusChoices, read_only=True)
    type = ChoiceField(choices=ForwardSourceDeploymentChoices)
    # NetBox declares `url` as the object's own API link on every serializer,
    # so the model's `url` (the Forward base URL) needs its own name.
    forward_url = serializers.CharField(source="url", max_length=200)
    tenant = TenantSerializer(nested=True)

    class Meta:
        model = ForwardSource
        fields = (
            "id",
            "url",
            "display_url",
            "display",
            "name",
            "tenant",
            "type",
            "forward_url",
            "status",
            "parameters",
            "description",
            "comments",
            "last_synced",
            "tenant_backfill",
            "created",
            "last_updated",
        )
        read_only_fields = ("tenant_backfill",)
        brief_fields = (
            "id",
            "url",
            "display",
            "name",
            "type",
            "status",
        )

    def to_representation(self, instance):
        data = super().to_representation(instance)
        data["parameters"] = {
            **instance.get_masked_parameters(),
            **shown_vmware_parameters(instance.parameters),
        }
        return data


class ForwardSyncSerializer(OrganizationalModelSerializer):
    status = ChoiceField(choices=ForwardSyncStatusChoices, read_only=True)
    source = ForwardSourceSerializer(nested=True)
    enabled_models = serializers.SerializerMethodField(read_only=True)
    latest_validation_run = serializers.SerializerMethodField(read_only=True)
    analysis_summary = serializers.SerializerMethodField(read_only=True)
    workload_summary = serializers.SerializerMethodField(read_only=True)
    advisory_summary = serializers.SerializerMethodField(read_only=True)

    class Meta:
        model = ForwardSync
        fields = (
            "id",
            "url",
            "display",
            "name",
            "source",
            "enabled_models",
            "status",
            "parameters",
            "auto_merge",
            "drift_policy",
            "latest_validation_run",
            "analysis_summary",
            "workload_summary",
            "advisory_summary",
            "last_synced",
            "scheduled",
            "interval",
            "user",
            "created",
            "last_updated",
        )
        # The sync runs as this user; only the server sets it.
        read_only_fields = ("user",)
        brief_fields = (
            "id",
            "url",
            "display",
            "name",
            "source",
            "enabled_models",
            "status",
            "auto_merge",
            "analysis_summary",
            "workload_summary",
            "advisory_summary",
        )

    def get_enabled_models(self, obj):
        return obj.enabled_models()

    def get_latest_validation_run(self, obj):
        validation_run = obj.latest_validation_run
        return validation_run.pk if validation_run else None

    def get_analysis_summary(self, obj):
        return obj.get_analysis_summary()

    def get_workload_summary(self, obj):
        return obj.get_workload_summary()

    def get_advisory_summary(self, obj):
        return obj.get_advisory_summary()

    def validate(self, attrs):
        if self.instance is None:
            from ..utilities.sync_facade import apply_new_sync_primary_ip_defaults

            attrs = dict(attrs)
            attrs["parameters"] = apply_new_sync_primary_ip_defaults(
                attrs.get("parameters")
            )
        return super().validate(attrs)

    def to_representation(self, instance):
        data = super().to_representation(instance)
        data["parameters"] = instance.get_display_parameters()
        return data


class ForwardDeviceAnalysisSerializer(OrganizationalModelSerializer):
    sync = ForwardSyncSerializer(nested=True)
    device = DeviceSerializer(nested=True)

    class Meta:
        model = ForwardDeviceAnalysis
        fields = (
            "id",
            "url",
            "display",
            "sync",
            "device",
            "reachable",
            "blast_radius",
            "cve_count",
            "up_interfaces",
            "detail",
            "snapshot_id",
            "created",
            "last_updated",
        )
        brief_fields = (
            "id",
            "url",
            "display",
            "device",
            "reachable",
            "blast_radius",
            "cve_count",
        )


class ForwardDriftPolicySerializer(OrganizationalModelSerializer):
    baseline_mode = ChoiceField(choices=ForwardDriftPolicyBaselineChoices)

    class Meta:
        model = ForwardDriftPolicy
        fields = (
            "id",
            "url",
            "display",
            "name",
            "enabled",
            "baseline_mode",
            "require_processed_snapshot",
            "block_on_query_errors",
            "block_on_zero_rows",
            "max_deleted_objects",
            "max_deleted_percent",
            "block_on_row_shrink",
            "max_row_shrink_percent",
            "created",
            "last_updated",
        )
        brief_fields = ("id", "url", "display", "name", "enabled", "baseline_mode")


class ForwardValidationRunSerializer(OrganizationalModelSerializer):
    status = ChoiceField(choices=ForwardValidationStatusChoices, read_only=True)
    sync = ForwardSyncSerializer(nested=True)
    policy = ForwardDriftPolicySerializer(nested=True, required=False, allow_null=True)
    override_user = serializers.CharField(read_only=True)

    class Meta:
        model = ForwardValidationRun
        fields = (
            "id",
            "url",
            "display",
            "sync",
            "policy",
            "job",
            "status",
            "allowed",
            "snapshot_selector",
            "snapshot_id",
            "baseline_snapshot_id",
            "snapshot_info",
            "snapshot_metrics",
            "model_results",
            "drift_summary",
            "blocking_reasons",
            "override_applied",
            "override_user",
            "override_reason",
            "override_blocking_reasons",
            "override_at",
            "created",
            "started",
            "completed",
        )
        brief_fields = (
            "id",
            "url",
            "display",
            "sync",
            "status",
            "allowed",
            "snapshot_id",
        )


class ForwardValidationRunOverrideSerializer(serializers.Serializer):
    reason = serializers.CharField()


class ForwardIngestionSerializer(OrganizationalModelSerializer):
    branch = BranchSerializer(read_only=True)
    sync = ForwardSyncSerializer(nested=True)
    validation_run = ForwardValidationRunSerializer(nested=True, required=False)
    analysis_summary = serializers.SerializerMethodField(read_only=True)
    workload_summary = serializers.SerializerMethodField(read_only=True)
    advisory_summary = serializers.SerializerMethodField(read_only=True)
    fast_baseline_attestation = serializers.SerializerMethodField(read_only=True)

    class Meta:
        model = ForwardIngestion
        fields = (
            "id",
            "url",
            "display",
            "name",
            "branch",
            "sync",
            "validation_run",
            "analysis_summary",
            "workload_summary",
            "advisory_summary",
            "fast_baseline_attestation",
            "snapshot_selector",
            "snapshot_id",
            "snapshot_info",
            "snapshot_metrics",
            "model_results",
            "catchup_status",
            "catchup_target_snapshot_id",
            "catchup_reason",
            "catchup_error_type",
            "catchup_checked_at",
            "created",
        )
        brief_fields = ("id", "url", "display", "name", "branch", "sync", "snapshot_id")

    def get_analysis_summary(self, obj):
        return obj.get_analysis_summary()

    def get_workload_summary(self, obj):
        return obj.get_workload_summary()

    def get_advisory_summary(self, obj):
        return obj.get_advisory_summary()

    def get_fast_baseline_attestation(self, obj):
        return dict((obj.snapshot_info or {}).get("fast_baseline_load") or {})


class ForwardIngestionIssueSerializer(OrganizationalModelSerializer):
    phase = ChoiceField(choices=ForwardIngestionPhaseChoices, read_only=True)
    ingestion = ForwardIngestionSerializer(nested=True)

    def to_representation(self, instance):
        # Tier 1, deliberately: this is an authenticated in-deployment read,
        # the same trust level as the GUI, so `raw_data` keeps its
        # `operator_detail` values here. The redaction applies to FILES - a
        # support bundle is exported to be sent to us, and
        # `export_redaction.export_safe_payload` drops that key on every
        # download path. Do not "fix" this by filtering here; the operator
        # troubleshooting their own estate is the reason the values exist.
        data = super().to_representation(instance)
        data["coalesce_fields"] = json_safe_value(data.get("coalesce_fields"))
        data["defaults"] = json_safe_value(data.get("defaults"))
        data["raw_data"] = json_safe_value(data.get("raw_data"))
        return data

    class Meta:
        model = ForwardIngestionIssue
        fields = (
            "id",
            "url",
            "ingestion",
            "timestamp",
            "phase",
            "model",
            "message",
            "coalesce_fields",
            "defaults",
            "raw_data",
            "exception",
        )


# The change-control serializers live in their own module but are looked up by NetBox
# as attributes of this one (`get_serializer_for_model`), so they are re-exported.
from forward_netbox.api.change_serializers import (  # noqa: E402,F401
    ForwardChangeApprovalRuleSerializer,
    ForwardChangeCommentReplySerializer,
    ForwardChangeCommentSerializer,
    ForwardChangeCriterionSerializer,
    ForwardChangePolicyRuleSerializer,
    ForwardChangePolicySerializer,
    ForwardChangeReviewSerializer,
    ForwardChangeSerializer,
    ForwardChangeValidationPolicySerializer,
    ForwardChangeValidationResultSerializer,
    ForwardChangeValidationRuleSerializer,
    ForwardChangeValidationRunSerializer,
)
