import django_filters
from core.choices import ObjectChangeActionChoices
from core.models import ObjectChange
from django.db.models import Q
from netbox.filtersets import BaseFilterSet
from netbox.filtersets import ChangeLoggedModelFilterSet
from netbox.filtersets import NetBoxModelFilterSet
from netbox_branching.models import ChangeDiff
from tenancy.models import Tenant
from utilities.filtersets import register_filterset

from .ports.change_control_choices import ForwardChangeStateChoices
from .ports.change_control_choices import ForwardChangeVerdictChoices
from .ports.choices import ForwardDriftPolicyBaselineChoices
from .ports.choices import ForwardIngestionPhaseChoices
from .ports.choices import ForwardSourceDeploymentChoices
from .ports.choices import ForwardSourceStatusChoices
from .ports.choices import ForwardSyncStatusChoices
from .ports.choices import ForwardValidationStatusChoices
from .ports.models import ForwardChange
from .ports.models import ForwardChangeApprovalRule
from .ports.models import ForwardChangeComment
from .ports.models import ForwardChangeCriterion
from .ports.models import ForwardChangeEvidence
from .ports.models import ForwardChangePolicy
from .ports.models import ForwardChangePolicyRule
from .ports.models import ForwardChangeReview
from .ports.models import ForwardChangeValidationPolicy
from .ports.models import ForwardChangeValidationResult
from .ports.models import ForwardChangeValidationRule
from .ports.models import ForwardChangeValidationRun
from .ports.models import ForwardDeviceAnalysis
from .ports.models import ForwardDriftPolicy
from .ports.models import ForwardIngestion
from .ports.models import ForwardIngestionIssue
from .ports.models import ForwardNQEMap
from .ports.models import ForwardSource
from .ports.models import ForwardSync
from .ports.models import ForwardValidationRun


def _visible(model):
    """A filter's choices: only the rows the requesting user may view."""

    def choices(request):
        if request is None:
            return model.objects.all()
        return model.objects.restrict(request.user, "view")

    return choices


@register_filterset
class ForwardSourceFilterSet(NetBoxModelFilterSet):
    q = django_filters.CharFilter(method="search")
    status = django_filters.MultipleChoiceFilter(
        choices=ForwardSourceStatusChoices,
        null_value=None,
    )
    type = django_filters.MultipleChoiceFilter(
        choices=ForwardSourceDeploymentChoices,
        null_value=None,
    )

    tenant_id = django_filters.ModelMultipleChoiceFilter(
        queryset=_visible(Tenant), label="Tenant (ID)"
    )
    tenant = django_filters.ModelMultipleChoiceFilter(
        field_name="tenant__slug",
        queryset=_visible(Tenant),
        to_field_name="slug",
        label="Tenant (slug)",
    )

    class Meta:
        model = ForwardSource
        fields = ("id", "name", "status", "type", "tenant")

    def search(self, queryset, name, value):
        if not value.strip():
            return queryset
        return queryset.filter(
            Q(name__icontains=value)
            | Q(description__icontains=value)
            | Q(url__icontains=value)
            | Q(comments__icontains=value)
        )


@register_filterset
class ForwardNQEMapFilterSet(ChangeLoggedModelFilterSet):
    q = django_filters.CharFilter(method="search")

    class Meta:
        model = ForwardNQEMap
        fields = ("id", "name", "netbox_model", "enabled", "built_in")

    def search(self, queryset, name, value):
        if not value.strip():
            return queryset
        return queryset.filter(
            Q(name__icontains=value)
            | Q(query_id__icontains=value)
            | Q(query_path__icontains=value)
            | Q(query_repository__icontains=value)
            | Q(query__icontains=value)
            | Q(commit_id__icontains=value)
            | Q(netbox_model__app_label__icontains=value)
            | Q(netbox_model__model__icontains=value)
        )


@register_filterset
class ForwardSyncFilterSet(ChangeLoggedModelFilterSet):
    q = django_filters.CharFilter(method="search")
    status = django_filters.MultipleChoiceFilter(
        choices=ForwardSyncStatusChoices,
        null_value=None,
    )

    class Meta:
        model = ForwardSync
        fields = ("id", "name", "status", "source", "drift_policy")

    def search(self, queryset, name, value):
        if not value.strip():
            return queryset
        return queryset.filter(
            Q(name__icontains=value) | Q(source__name__icontains=value)
        )


class ForwardIngestionChangeFilterSet(BaseFilterSet):
    q = django_filters.CharFilter(method="search")
    action = django_filters.MultipleChoiceFilter(choices=ObjectChangeActionChoices)

    class Meta:
        model = ChangeDiff
        fields = ("branch", "action", "object_type")

    def search(self, queryset, name, value):
        if not value.strip():
            return queryset
        return queryset.filter(
            Q(current__icontains=value)
            | Q(modified__icontains=value)
            | Q(original__icontains=value)
            | Q(action__icontains=value)
            | Q(object_type__model__icontains=value)
        )


class ForwardIngestionObjectChangeFilterSet(BaseFilterSet):
    q = django_filters.CharFilter(method="search")
    action = django_filters.MultipleChoiceFilter(choices=ObjectChangeActionChoices)

    class Meta:
        model = ObjectChange
        fields = ("action", "changed_object_type")

    def search(self, queryset, name, value):
        if not value.strip():
            return queryset
        return queryset.filter(
            Q(prechange_data__icontains=value)
            | Q(postchange_data__icontains=value)
            | Q(action__icontains=value)
            | Q(changed_object_type__model__icontains=value)
            | Q(object_repr__icontains=value)
        )


@register_filterset
class ForwardIngestionFilterSet(BaseFilterSet):
    q = django_filters.CharFilter(method="search")
    sync_id = django_filters.ModelMultipleChoiceFilter(
        field_name="sync",
        queryset=_visible(ForwardSync),
        label="Sync (ID)",
    )
    sync = django_filters.ModelMultipleChoiceFilter(
        field_name="sync__name",
        queryset=_visible(ForwardSync),
        to_field_name="name",
        label="Sync (name)",
    )

    class Meta:
        model = ForwardIngestion
        fields = ("id", "branch", "sync", "validation_run")

    def search(self, queryset, name, value):
        if not value.strip():
            return queryset
        return queryset.filter(
            Q(branch__name__icontains=value) | Q(sync__name__icontains=value)
        )


@register_filterset
class ForwardIngestionIssueFilterSet(BaseFilterSet):
    q = django_filters.CharFilter(method="search")
    phase = django_filters.MultipleChoiceFilter(
        choices=ForwardIngestionPhaseChoices,
        null_value=None,
    )
    # "Which of these actually stops the baseline" was answerable only by
    # running a command against the ingestion. Same predicate as readiness.
    blocking = django_filters.BooleanFilter(
        method="filter_blocking",
        label="Blocks baseline readiness",
    )

    class Meta:
        model = ForwardIngestionIssue
        fields = ("phase", "model", "timestamp", "exception", "message")

    def filter_blocking(self, queryset, name, value):
        from django.db.models import Q

        from .utilities.ingestion_issues import blocking_issue_q

        if value is None:
            return queryset
        # Matches the column, in both its exclusions. A row whose ingestion
        # promoted blocked nothing; and a row the merge recorded as skipped
        # blocked nothing either, because no retry can satisfy it - that is
        # true whether or not the run went on to promote. Filtering to rows
        # the column calls Blocking and getting back rows it calls Skipped or
        # Promoted over is the same disagreement in the other direction.
        #
        # Rows written before 2.9.5 carry no `disposition` key, and they must
        # keep their old behaviour with no migration. `~Q(disposition=...)`
        # alone does NOT do that: a missing JSONB key reads as NULL, `NOT NULL`
        # is NULL rather than true, and every legacy row would be dropped from
        # the Blocking filter it used to match. The key's absence has to be
        # tested explicitly.
        not_skipped = ~Q(raw_data__has_key="disposition") | ~Q(
            raw_data__disposition="skipped"
        )
        predicate = (
            blocking_issue_q() & Q(ingestion__baseline_ready=False) & not_skipped
        )
        return queryset.filter(predicate if value else ~predicate)

    def search(self, queryset, name, value):
        if not value.strip():
            return queryset
        return queryset.filter(
            Q(phase__icontains=value)
            | Q(model__icontains=value)
            | Q(exception__icontains=value)
            | Q(message__icontains=value)
        )


@register_filterset
class ForwardDeviceAnalysisFilterSet(ChangeLoggedModelFilterSet):
    q = django_filters.CharFilter(method="search")

    class Meta:
        model = ForwardDeviceAnalysis
        fields = ("id", "sync", "device", "reachable", "blast_radius", "cve_count")

    def search(self, queryset, name, value):
        if not value.strip():
            return queryset
        return queryset.filter(
            Q(device__name__icontains=value) | Q(detail__icontains=value)
        )


@register_filterset
class ForwardDriftPolicyFilterSet(ChangeLoggedModelFilterSet):
    q = django_filters.CharFilter(method="search")
    baseline_mode = django_filters.MultipleChoiceFilter(
        choices=ForwardDriftPolicyBaselineChoices,
        null_value=None,
    )

    class Meta:
        model = ForwardDriftPolicy
        fields = ("id", "name", "enabled", "baseline_mode")

    def search(self, queryset, name, value):
        if not value.strip():
            return queryset
        return queryset.filter(Q(name__icontains=value))


@register_filterset
class ForwardValidationRunFilterSet(BaseFilterSet):
    q = django_filters.CharFilter(method="search")
    status = django_filters.MultipleChoiceFilter(
        choices=ForwardValidationStatusChoices,
        null_value=None,
    )

    class Meta:
        model = ForwardValidationRun
        fields = ("id", "sync", "policy", "status", "allowed", "snapshot_id")

    def search(self, queryset, name, value):
        if not value.strip():
            return queryset
        return queryset.filter(
            Q(sync__name__icontains=value)
            | Q(snapshot_id__icontains=value)
            | Q(baseline_snapshot_id__icontains=value)
        )


@register_filterset
class ForwardChangeFilterSet(NetBoxModelFilterSet):
    q = django_filters.CharFilter(method="search")
    source_id = django_filters.ModelMultipleChoiceFilter(
        queryset=_visible(ForwardSource)
    )
    state = django_filters.MultipleChoiceFilter(choices=ForwardChangeStateChoices)
    verdict = django_filters.MultipleChoiceFilter(choices=ForwardChangeVerdictChoices)

    class Meta:
        model = ForwardChange
        fields = ("id", "ref", "title", "priority", "branch_id", "requester_id")

    def search(self, queryset, name, value):
        if not value.strip():
            return queryset
        return queryset.filter(
            Q(title__icontains=value)
            | Q(ref__icontains=value)
            | Q(summary__icontains=value)
        )


@register_filterset
class ForwardChangePolicyFilterSet(NetBoxModelFilterSet):
    q = django_filters.CharFilter(method="search")

    class Meta:
        model = ForwardChangePolicy
        fields = ("id", "name", "enabled")

    def search(self, queryset, name, value):
        if not value.strip():
            return queryset
        return queryset.filter(Q(name__icontains=value))


@register_filterset
class ForwardChangePolicyRuleFilterSet(ChangeLoggedModelFilterSet):
    class Meta:
        model = ForwardChangePolicyRule
        fields = ("id", "policy_id", "device_role_id", "site_id", "tag_slug")


@register_filterset
class ForwardChangeApprovalRuleFilterSet(ChangeLoggedModelFilterSet):
    class Meta:
        model = ForwardChangeApprovalRule
        fields = ("id", "policy_id", "name", "any_reviewer")


@register_filterset
class ForwardChangeCriterionFilterSet(ChangeLoggedModelFilterSet):
    class Meta:
        model = ForwardChangeCriterion
        fields = ("id", "change_id", "name", "family", "blocking")


@register_filterset
class ForwardChangeReviewFilterSet(ChangeLoggedModelFilterSet):
    class Meta:
        model = ForwardChangeReview
        fields = ("id", "change_id", "phase", "approved")


@register_filterset
class ForwardChangeCommentFilterSet(ChangeLoggedModelFilterSet):
    class Meta:
        model = ForwardChangeComment
        fields = ("id", "change_id", "resolved")


@register_filterset
class ForwardChangeEvidenceFilterSet(BaseFilterSet):
    class Meta:
        model = ForwardChangeEvidence
        fields = ("id", "criterion_id", "phase", "passed", "snapshot_id")


@register_filterset
class ForwardChangeValidationPolicyFilterSet(NetBoxModelFilterSet):
    q = django_filters.CharFilter(method="search")

    class Meta:
        model = ForwardChangeValidationPolicy
        fields = ("id", "name", "enabled", "require_passed_run", "run_on_submission")

    def search(self, queryset, name, value):
        if not value.strip():
            return queryset
        return queryset.filter(Q(name__icontains=value))


@register_filterset
class ForwardChangeValidationRuleFilterSet(ChangeLoggedModelFilterSet):
    class Meta:
        model = ForwardChangeValidationRule
        fields = (
            "id",
            "policy_id",
            "name",
            "engine",
            "category",
            "severity",
            "enabled",
        )


@register_filterset
class ForwardChangeValidationRunFilterSet(ChangeLoggedModelFilterSet):
    class Meta:
        model = ForwardChangeValidationRun
        fields = ("id", "change_id", "policy_id", "trigger", "status", "snapshot_id")


@register_filterset
class ForwardChangeValidationResultFilterSet(BaseFilterSet):
    class Meta:
        model = ForwardChangeValidationResult
        fields = (
            "id",
            "run_id",
            "rule_id",
            "engine",
            "category",
            "status",
            "severity",
            "device_name",
        )
