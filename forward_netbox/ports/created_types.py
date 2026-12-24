# The sync_created_types function a use case calls. The implementation is registered at
# start-up by the composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class CreatedTypes(Protocol):
    def sync_created_types(self, *args, **kwargs) -> Any:
        """`utilities.sync_created_types.sync_created_types`."""
        raise NotImplementedError


_slot = Slot("created-types")
register = _slot.register
clear = _slot.clear
get = _slot.get


def sync_created_types(*args, **kwargs):
    """`utilities.sync_created_types.sync_created_types`, through the registered implementation."""
    return get().sync_created_types(*args, **kwargs)
