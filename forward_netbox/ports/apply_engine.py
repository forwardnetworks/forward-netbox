# The port the use cases call to choose the engine that applies a model's rows. The
# implementation is registered at start-up by the composition root; a use case names
# this port and never the engine module.
from typing import Any
from typing import Protocol

from ._slot import Slot


class ApplyEngineSelector(Protocol):
    def select_apply_engine(self, *, sync, model_string) -> Any:
        """The engine that applies `model_string`'s rows for `sync`."""
        raise NotImplementedError


_slot = Slot("apply-engine")
register = _slot.register
clear = _slot.clear
get = _slot.get


def select_apply_engine(*args, **kwargs):
    """`utilities.apply_engine.select_apply_engine`, through the registered implementation."""
    return get().select_apply_engine(*args, **kwargs)
