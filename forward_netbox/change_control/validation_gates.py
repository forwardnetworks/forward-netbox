# Whether a change's validation lets a gate pass: which policies apply to the change,
# how a run's results score, and what the applicable policies still want. Its own module
# so the state machine reads it without importing the validation runner.
from .choices import ForwardValidationResultStatusChoices as Status
from .choices import ForwardValidationRunStatusChoices as RunStatus
from .choices import ForwardValidationSeverityChoices as Severity


def _region_ids(regions):
    ids = set()
    for region in regions:
        ids.update(
            region.get_descendants(include_self=True).values_list("pk", flat=True)
        )
    return ids


def _scope_matches(policy, devices):
    """Every kind the policy names must be matched by some device in the change."""
    kinds = (
        (
            list(policy.sites.all()),
            lambda d, ids: d.site_id in ids,
            lambda x: {s.pk for s in x},
        ),
        (
            list(policy.regions.all()),
            lambda d, ids: d.site.region_id in ids,
            _region_ids,
        ),
        (
            list(policy.site_groups.all()),
            lambda d, ids: d.site.group_id in ids,
            lambda x: {g.pk for g in x},
        ),
        (
            list(policy.device_roles.all()),
            lambda d, ids: d.role_id in ids,
            lambda x: {r.pk for r in x},
        ),
        (
            list(policy.platforms.all()),
            lambda d, ids: d.platform_id in ids,
            lambda x: {p.pk for p in x},
        ),
        (
            list(policy.scope_tags.all()),
            lambda d, ids: bool(ids & {t.pk for t in d.tags.all()}),
            lambda x: {t.pk for t in x},
        ),
    )
    for entries, test, to_ids in kinds:
        if not entries:
            continue
        ids = to_ids(entries)
        if not any(test(device, ids) for device in devices):
            return False
    return True


def policies_for(change):
    """Enabled validation policies that apply to the change, by its devices."""
    from ..models import ForwardChangeValidationPolicy

    devices = [
        row.device
        for row in change.devices.select_related(
            "device__site__region",
            "device__site__group",
            "device__role",
            "device__platform",
        )
    ]
    return [
        policy
        for policy in ForwardChangeValidationPolicy.objects.filter(
            enabled=True
        ).prefetch_related(
            "rules",
            "sites",
            "regions",
            "site_groups",
            "device_roles",
            "platforms",
            "scope_tags",
        )
        if _scope_matches(policy, devices)
    ]


def score_results(results):
    """100 minus a penalty per failing or erroring result, by rule severity.

    Nothing measured gives no score at all (None): a run in which every rule was
    skipped must not read as a perfect one.
    """
    measured = [r for r in results if r.status != Status.SKIP]
    if not measured:
        return None
    penalty = 0
    for r in measured:
        if r.status in (Status.FAIL, Status.ERROR):
            penalty += Severity.PENALTY.get(r.severity, 0)
        elif r.status == Status.WARNING:
            penalty += Severity.PENALTY[Severity.WARNING]
    return max(0, 100 - penalty)


def run_is_current(run, change):
    """A run counts only against the snapshots the change is pinned to now."""
    return (
        run.status == RunStatus.COMPLETED
        and run.before_snapshot_id == change.before_snapshot_id
        and run.after_snapshot_id == change.after_snapshot_id
    )


def _results_for_policy(run, policy):
    """The run's results that came from this policy's rules, as scorable rows."""
    return list(
        run.results.filter(rule__policy=policy).values_list("status", "severity")
    )


class _Row:
    def __init__(self, status, severity):
        self.status = status
        self.severity = severity


def validation_blockers(change):
    """What the applicable policies still want before a gate may pass.

    Judged policy by policy: a policy that asks for a run needs a completed, current
    run that actually ran its rules (a run of another policy does not stand in for
    it), with nothing unanswered, that measured something and reached its score. A
    policy that asks for nothing adds nothing.
    """
    blockers = []
    runs = list(
        change.validation_runs.filter(status=RunStatus.COMPLETED).order_by("-created")
    )
    for policy in policies_for(change):
        if not (policy.require_passed_run or policy.min_score):
            continue
        covering = None
        for run in runs:
            rows = _results_for_policy(run, policy)
            if rows:
                covering = (run, rows)
                break
        name = policy.name
        if covering is None:
            blockers.append(
                f"Run validation: policy '{name}' requires a completed validation run."
            )
            continue
        run, rows = covering
        if not run_is_current(run, change):
            blockers.append(
                f"Validation is out of date for policy '{name}': the change's "
                "snapshots moved since the last run. Run it again."
            )
            continue
        unanswered = sum(1 for status, _sev in rows if status == Status.ERROR)
        if unanswered:
            blockers.append(
                f"Policy '{name}': {unanswered} rule result(s) could not be answered "
                "by Forward, so the run cannot pass."
            )
            continue
        score = score_results([_Row(status, severity) for status, severity in rows])
        if score is None:
            blockers.append(
                f"Policy '{name}': the last validation run measured nothing, so it "
                "cannot pass."
            )
        elif score < policy.min_score:
            blockers.append(
                f"Policy '{name}': validation scored {score}; at least "
                f"{policy.min_score} is required."
            )
    return blockers
