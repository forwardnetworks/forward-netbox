# The composition root gives the REST view sets their filter sets.
#
# The API modules name no filter set: each view set's `filterset_class` is `None` until
# `ready()` runs `bind_filter_sets()`. The pairing is a static import here, so the analyzer
# sees the dependency and a filter set renamed without this module fails start-up with an
# AttributeError instead of switching filtering off at request time.
from . import filtersets
from .api import change_views
from .api import views


def bind_filter_sets():
    """Give each REST view set the filter set it names below."""
    views.ForwardSourceViewSet.filterset_class = filtersets.ForwardSourceFilterSet
    views.ForwardNQEMapViewSet.filterset_class = filtersets.ForwardNQEMapFilterSet
    views.ForwardSyncViewSet.filterset_class = filtersets.ForwardSyncFilterSet
    views.ForwardDeviceAnalysisViewSet.filterset_class = (
        filtersets.ForwardDeviceAnalysisFilterSet
    )
    views.ForwardDriftPolicyViewSet.filterset_class = (
        filtersets.ForwardDriftPolicyFilterSet
    )
    views.ForwardValidationRunViewSet.filterset_class = (
        filtersets.ForwardValidationRunFilterSet
    )
    change_views.ForwardChangeViewSet.filterset_class = (
        filtersets.ForwardChangeFilterSet
    )
    change_views.ForwardChangePolicyViewSet.filterset_class = (
        filtersets.ForwardChangePolicyFilterSet
    )
    change_views.ForwardChangePolicyRuleViewSet.filterset_class = (
        filtersets.ForwardChangePolicyRuleFilterSet
    )
    change_views.ForwardChangeApprovalRuleViewSet.filterset_class = (
        filtersets.ForwardChangeApprovalRuleFilterSet
    )
    change_views.ForwardChangeCriterionViewSet.filterset_class = (
        filtersets.ForwardChangeCriterionFilterSet
    )
    change_views.ForwardChangeEvidenceViewSet.filterset_class = (
        filtersets.ForwardChangeEvidenceFilterSet
    )
    change_views.ForwardChangeReviewViewSet.filterset_class = (
        filtersets.ForwardChangeReviewFilterSet
    )
    change_views.ForwardChangeCommentViewSet.filterset_class = (
        filtersets.ForwardChangeCommentFilterSet
    )
    change_views.ForwardChangeValidationPolicyViewSet.filterset_class = (
        filtersets.ForwardChangeValidationPolicyFilterSet
    )
    change_views.ForwardChangeValidationRuleViewSet.filterset_class = (
        filtersets.ForwardChangeValidationRuleFilterSet
    )
    change_views.ForwardChangeValidationRunViewSet.filterset_class = (
        filtersets.ForwardChangeValidationRunFilterSet
    )
    change_views.ForwardChangeValidationResultViewSet.filterset_class = (
        filtersets.ForwardChangeValidationResultFilterSet
    )
