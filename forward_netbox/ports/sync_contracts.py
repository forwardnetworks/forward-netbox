# The domain's row-contract rule for blank fields, re-exported so a NetBox writer
# adapter reaches it through a port.
from ..utilities.sync_contracts import preserve_existing_on_blank_fields_for_model

__all__ = [
    "preserve_existing_on_blank_fields_for_model",
]
