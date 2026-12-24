# The apply_engine_decision function a use case calls: the health page's fast-path
# runtime check. The operation stands for the private `_copy_sql_runtime_supported`. The
# implementation is registered at start-up by the composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class CopySqlRuntime(Protocol):
    def copy_sql_runtime_supported(self, *args, **kwargs) -> Any:
        """`utilities.apply_engine_decision._copy_sql_runtime_supported`."""
        raise NotImplementedError


_slot = Slot("copy-sql-runtime")
register = _slot.register
clear = _slot.clear
get = _slot.get


def copy_sql_runtime_supported(*args, **kwargs):
    """`utilities.apply_engine_decision._copy_sql_runtime_supported`, through the registered
    implementation."""
    return get().copy_sql_runtime_supported(*args, **kwargs)
