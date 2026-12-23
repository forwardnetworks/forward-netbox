# The domain's version-series match, re-exported so a NetBox writer adapter reaches it
# through a port.
from ..utilities.version_series import series_matches

__all__ = [
    "series_matches",
]
