# The branch change log, read for the plan-item executor's density measurement: the
# adapter half of the branch-staging lifecycle. The use-case half is `plan_item_apply`.
from django.db.models import Max
from rq.timeouts import JobTimeoutException


def branch_change_watermark(branch) -> int:
    """Highest branch change id so far, or 0.

    An indexed MAX rather than a count: the branch can hold ~1M changes, and
    this runs once per plan item, so counting the whole table each time would
    cost more than the work being measured.
    """
    try:
        return int(branch.get_unmerged_changes().aggregate(Max("id"))["id__max"] or 0)
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001 - measurement must never fail a sync
        return 0


def branch_changes_since(branch, watermark) -> int:
    """Changes staged since `watermark`. Costs the delta, not the branch."""
    try:
        return int(branch.get_unmerged_changes().filter(id__gt=watermark).count())
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001 - measurement must never fail a sync
        return 0
