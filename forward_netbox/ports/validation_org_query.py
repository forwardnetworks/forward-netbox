# The validation-org query helper, re-exported from the domain so a primary adapter
# reaches it through a port. The name is the one the management command imported from
# `utilities/validation_org_query.py`.
from ..utilities.validation_org_query import build_validation_org_query_source

__all__ = ["build_validation_org_query_source"]
