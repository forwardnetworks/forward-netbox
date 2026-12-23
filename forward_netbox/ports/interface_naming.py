# The domain's interface-name canonicalization, re-exported so a NetBox writer adapter
# reaches it through a port.
from ..utilities.interface_naming import canonical_interface_key

__all__ = [
    "canonical_interface_key",
]
