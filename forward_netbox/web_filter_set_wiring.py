# The composition root gives the web list and tab views their filter sets, as
# `filter_set_wiring.py` does for the REST view sets.
#
# `views.py` names no filter set: each view's `filterset` is `None` until `ready()` runs
# `bind_web_filter_sets()`. The pairing is a static import here, so the analyzer sees the
# dependency and a filter set renamed without this module fails start-up with an
# AttributeError instead of switching filtering off at request time.
from . import filtersets
from . import views


def bind_web_filter_sets():
    """Give each web view the filter set it names below."""
    views.ForwardSourceListView.filterset = filtersets.ForwardSourceFilterSet
    views.ForwardNQEMapListView.filterset = filtersets.ForwardNQEMapFilterSet
    views.ForwardSyncListView.filterset = filtersets.ForwardSyncFilterSet
    views.ForwardIngestionTabView.filterset = filtersets.ForwardIngestionFilterSet
    views.ForwardIngestionListView.filterset = filtersets.ForwardIngestionFilterSet
    views.ForwardIngestionChangesView.filterset = (
        filtersets.ForwardIngestionChangeFilterSet
    )
    views.ForwardIngestionIssuesView.filterset = (
        filtersets.ForwardIngestionIssueFilterSet
    )
    views.ForwardIngestionIssueListView.filterset = (
        filtersets.ForwardIngestionIssueFilterSet
    )
    views.ForwardDeviceAnalysisListView.filterset = (
        filtersets.ForwardDeviceAnalysisFilterSet
    )
    views.ForwardDriftPolicyListView.filterset = filtersets.ForwardDriftPolicyFilterSet
    views.ForwardValidationRunListView.filterset = (
        filtersets.ForwardValidationRunFilterSet
    )
    views.ForwardIngestionChangesView.change_filterset = (
        filtersets.ForwardIngestionChangeFilterSet
    )
    views.ForwardIngestionChangesView.object_change_filterset = (
        filtersets.ForwardIngestionObjectChangeFilterSet
    )
    views.ForwardChangeListView.filterset = filtersets.ForwardChangeFilterSet
    views.ForwardChangePolicyListView.filterset = (
        filtersets.ForwardChangePolicyFilterSet
    )
    views.ForwardChangeValidationPolicyListView.filterset = (
        filtersets.ForwardChangeValidationPolicyFilterSet
    )
    views.ForwardChangeValidationRunListView.filterset = (
        filtersets.ForwardChangeValidationRunFilterSet
    )
