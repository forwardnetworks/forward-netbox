# The apply_engine.py functions the use cases call besides `select_apply_engine`: the
# engine decision for one model and its summary. A port of its own:
# `ports/apply_engine.py` keeps the step-1 `select_apply_engine`. The implementation is
# registered at start-up by the composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class ApplyEngineSelection(Protocol):
    def apply_engine_decision_for(self, *, sync, model_string) -> Any:
        """`utilities.apply_engine.apply_engine_decision_for`."""
        raise NotImplementedError

    def apply_engine_decision_summary(self, *, sync, model_string) -> Any:
        """`utilities.apply_engine.apply_engine_decision_summary`."""
        raise NotImplementedError


_slot = Slot("apply-engine-selection")
register = _slot.register
clear = _slot.clear
get = _slot.get


def apply_engine_decision_for(*args, **kwargs):
    """`utilities.apply_engine.apply_engine_decision_for`, through the registered
    implementation."""
    return get().apply_engine_decision_for(*args, **kwargs)


def apply_engine_decision_summary(*args, **kwargs):
    """`utilities.apply_engine.apply_engine_decision_summary`, through the registered
    implementation."""
    return get().apply_engine_decision_summary(*args, **kwargs)
