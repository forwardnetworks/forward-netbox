# The literal constants the use cases and the NetBox writers share, re-exported from the
# domain so a writer reaches them through a port.
from ..utilities.writer_shared_constants import COLLAPSED_COMMENTS_KEY
from ..utilities.writer_shared_constants import DEPENDENCY_LOOKUP_PAIR_CHUNK_SIZE
from ..utilities.writer_shared_constants import DEPENDENCY_PARENT_DEVICE_FIELDS
from ..utilities.writer_shared_constants import DEPENDENCY_PARENT_DEVICE_MODELS
from ..utilities.writer_shared_constants import MODULE_NATIVE_ROW_NOT_COMPARABLE
from ..utilities.writer_shared_constants import ROUTING_INTERFACE_PREFIX_ALIASES
from ..utilities.writer_shared_constants import VLAN_ID_OUT_OF_RANGE_REASON
from ..utilities.writer_shared_constants import VRF_ABSENT

__all__ = [
    "COLLAPSED_COMMENTS_KEY",
    "DEPENDENCY_LOOKUP_PAIR_CHUNK_SIZE",
    "DEPENDENCY_PARENT_DEVICE_FIELDS",
    "DEPENDENCY_PARENT_DEVICE_MODELS",
    "MODULE_NATIVE_ROW_NOT_COMPARABLE",
    "ROUTING_INTERFACE_PREFIX_ALIASES",
    "VLAN_ID_OUT_OF_RANGE_REASON",
    "VRF_ABSENT",
]
