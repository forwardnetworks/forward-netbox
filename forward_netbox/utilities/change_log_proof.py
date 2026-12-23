# What NetBox's change log proves about who made a row. A leaf module, so that the delete
# paths and the tenant rules ask the same question without importing one another.
from .direct_changes import object_types_for_model_strings

_CHUNK = 2000


def change_log_ownership(model_string, pks, request_ids):
    """``(created_by_sync, changed_outside_sync)`` pk sets from the change log."""
    from core.models import ObjectChange
    from django.db import DEFAULT_DB_ALIAS
    from netbox_branching.contextvars import active_branch

    created, outside = set(), set()
    if not pks:
        return created, outside
    request_ids = {str(value) for value in request_ids}
    # Unpacking raises for a model that is not installed: an empty answer here would
    # read as "nothing was changed outside the sync".
    [object_type] = object_types_for_model_strings([model_string])
    # A delete runs inside the sync's branch, where reads of the change log are
    # routed to the branch's own table. An earlier run's creation is in main; this
    # run's is in the branch. Read both.
    aliases = [DEFAULT_DB_ALIAS]
    branch = active_branch.get()
    if branch is not None:
        aliases.append(branch.connection_name)
    pks = list(pks)
    for alias in aliases:
        for start in range(0, len(pks), _CHUNK):
            for pk, action, request_id in (
                ObjectChange.objects.using(alias)
                .filter(
                    changed_object_type=object_type,
                    changed_object_id__in=pks[start : start + _CHUNK],
                )
                .values_list("changed_object_id", "action", "request_id")
            ):
                ours = str(request_id) in request_ids
                if action == "create" and ours:
                    created.add(pk)
                elif not ours:
                    outside.add(pk)
    return created, outside
