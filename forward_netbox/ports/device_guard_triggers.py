# The device_guard_triggers function a use case calls. The implementation is registered
# at start-up by the composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class DeviceGuardTriggers(Protocol):
    def create_trigger_sql(self, *args, **kwargs) -> Any:
        """`utilities.device_guard_triggers.create_trigger_sql`."""
        raise NotImplementedError


_slot = Slot("device-guard-triggers")
register = _slot.register
clear = _slot.clear
get = _slot.get


def create_trigger_sql(*args, **kwargs):
    """`utilities.device_guard_triggers.create_trigger_sql`, through the registered implementation."""
    return get().create_trigger_sql(*args, **kwargs)
