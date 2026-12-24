# The apply_engine_bulk functions the use cases call. The implementation is registered
# at start-up by the composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class BulkApply(Protocol):
    def bulk_orm_apply_interface(self, *args, **kwargs) -> Any:
        """Apply interface rows on the bulk ORM path."""
        raise NotImplementedError

    def bulk_orm_apply_ipaddress(self, *args, **kwargs) -> Any:
        """Apply IP address rows on the bulk ORM path."""
        raise NotImplementedError

    def bulk_orm_apply_simple_models(self, *args, **kwargs) -> Any:
        """Apply rows of the simple models on the bulk ORM path."""
        raise NotImplementedError

    def emit_branch_object_changes(self, *args, **kwargs) -> Any:
        """Record created and updated objects as branch changes."""
        raise NotImplementedError

    def lookup_key_from_object(self, *args, **kwargs) -> Any:
        """The lookup key of a stored object."""
        raise NotImplementedError

    def lookup_key_from_values(self, *args, **kwargs) -> Any:
        """The lookup key of a row's values."""
        raise NotImplementedError


_slot = Slot("bulk-apply")
register = _slot.register
clear = _slot.clear
get = _slot.get


def bulk_orm_apply_interface(*args, **kwargs):
    """Apply interface rows on the bulk ORM path. Through the registered implementation."""
    return get().bulk_orm_apply_interface(*args, **kwargs)


def bulk_orm_apply_ipaddress(*args, **kwargs):
    """Apply IP address rows on the bulk ORM path. Through the registered implementation."""
    return get().bulk_orm_apply_ipaddress(*args, **kwargs)


def bulk_orm_apply_simple_models(*args, **kwargs):
    """Apply rows of the simple models on the bulk ORM path. Through the registered implementation."""
    return get().bulk_orm_apply_simple_models(*args, **kwargs)


def emit_branch_object_changes(*args, **kwargs):
    """Record created and updated objects as branch changes. Through the registered implementation."""
    return get().emit_branch_object_changes(*args, **kwargs)


def lookup_key_from_object(*args, **kwargs):
    """The lookup key of a stored object. Through the registered implementation."""
    return get().lookup_key_from_object(*args, **kwargs)


def lookup_key_from_values(*args, **kwargs):
    """The lookup key of a row's values. Through the registered implementation."""
    return get().lookup_key_from_values(*args, **kwargs)
