# The domain's failure-description helpers, re-exported so an adapter reaches them
# through a port. The names are the ones the merge engine, the NetBox writers, the web
# views and the job module import.
from ..utilities.diagnostics import describe_failure
from ..utilities.diagnostics import diagnostic_shape
from ..utilities.diagnostics import diff_fallback_summary
from ..utilities.diagnostics import exception_type
from ..utilities.diagnostics import failure_classifier
from ..utilities.diagnostics import is_caused_rule_rejection
from ..utilities.diagnostics import is_preexisting_rule_rejection
from ..utilities.diagnostics import model_failure_summary
from ..utilities.diagnostics import ownership_conflict_reason
from ..utilities.diagnostics import plugin_raise_site
from ..utilities.diagnostics import REDACTED_DIAGNOSTIC
from ..utilities.diagnostics import safe_job_error_summary
from ..utilities.diagnostics import safe_operation_failure
from ..utilities.diagnostics import sanitize_job_diagnostics
from ..utilities.diagnostics import structured_failure_diagnosis
from ..utilities.diagnostics import with_raise_site

__all__ = [
    "REDACTED_DIAGNOSTIC",
    "describe_failure",
    "diagnostic_shape",
    "diff_fallback_summary",
    "exception_type",
    "failure_classifier",
    "is_caused_rule_rejection",
    "is_preexisting_rule_rejection",
    "model_failure_summary",
    "ownership_conflict_reason",
    "plugin_raise_site",
    "safe_job_error_summary",
    "safe_operation_failure",
    "sanitize_job_diagnostics",
    "structured_failure_diagnosis",
    "with_raise_site",
]
