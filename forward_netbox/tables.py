import json

import django_tables2 as tables
from core.models import ObjectChange
from django.utils.html import format_html
from django.utils.translation import gettext_lazy as _
from netbox.tables import columns
from netbox.tables import NetBoxTable
from netbox_branching.models import ChangeDiff

from .ports.models import ForwardChange
from .ports.models import ForwardChangeCriterion
from .ports.models import ForwardChangePolicy
from .ports.models import ForwardChangeValidationPolicy
from .ports.models import ForwardChangeValidationRun
from .ports.models import ForwardDeviceAnalysis
from .ports.models import ForwardDriftPolicy
from .ports.models import ForwardIngestion
from .ports.models import ForwardIngestionIssue
from .ports.models import ForwardNQEMap
from .ports.models import ForwardSource
from .ports.models import ForwardSync
from .ports.models import ForwardValidationRun
from .utilities.json_safe import json_safe_value


DIFF_BUTTON = """
    <a href="#"
          hx-get="{% url 'plugins:forward_netbox:forwardingestion_change_diff' pk=record.branch.forwardingestion.pk change_pk=record.pk %}"
          hx-target="#htmx-modal-content"
          data-bs-toggle="modal"
          data-bs-target="#htmx-modal"
          class="btn btn-success btn-sm"
        >
        <i class="mdi mdi-code-tags">Diff</i>
    </a>
"""


class ForwardSourceTable(NetBoxTable):
    name = tables.Column(linkify=True)
    tenant = tables.Column(linkify=True)
    status = columns.ChoiceFieldColumn()
    type = columns.ChoiceFieldColumn()

    class Meta(NetBoxTable.Meta):
        model = ForwardSource
        fields = (
            "pk",
            "name",
            "tenant",
            "status",
            "type",
            "url",
            "description",
            "last_synced",
        )
        default_columns = (
            "pk",
            "name",
            "tenant",
            "status",
            "type",
            "url",
            "last_synced",
        )


class ForwardNQEMapTable(NetBoxTable):
    name = tables.Column(linkify=True)
    netbox_model = columns.ContentTypeColumn(verbose_name=_("NetBox Model"))
    execution_mode = tables.Column(verbose_name=_("Execution"))
    execution_value = tables.Column(verbose_name=_("Query Reference"))

    class Meta(NetBoxTable.Meta):
        model = ForwardNQEMap
        fields = (
            "name",
            "netbox_model",
            "execution_mode",
            "execution_value",
            "coalesce_fields",
            "commit_id",
            "enabled",
            "built_in",
            "weight",
        )
        default_columns = (
            "name",
            "netbox_model",
            "execution_mode",
            "execution_value",
            "enabled",
            "weight",
        )


class ForwardSyncTable(NetBoxTable):
    name = tables.Column(linkify=True)
    status = columns.ChoiceFieldColumn()
    source = tables.Column(linkify=True, verbose_name=_("Source"))
    latest_failure = tables.Column(
        verbose_name=_("Latest Failure"),
        orderable=False,
        empty_values=(),
    )
    last_ingestion = tables.Column(accessor="last_ingestion", linkify=True)
    drift_policy = tables.Column(linkify=True, verbose_name=_("Drift Policy"))

    def render_last_ingestion(self, value):
        return getattr(value, "name", "---") if value else "---"

    def render_latest_failure(self, value, record):
        # 2.0 removed the execution-run ledger; surface the latest ingestion's
        # failed-change count (the always-populated 2.0 failure signal) instead.
        ingestion = record.forwardingestion_set.last()
        failed = getattr(ingestion, "failed_change_count", 0) or 0
        if not failed:
            return "---"
        return format_html(
            '<span class="text-danger">{}</span>',
            _("{n} failed change(s)").format(n=failed),
        )

    class Meta(NetBoxTable.Meta):
        model = ForwardSync
        fields = (
            "pk",
            "name",
            "status",
            "source",
            "latest_failure",
            "auto_merge",
            "drift_policy",
            "last_synced",
            "last_ingestion",
            "scheduled",
            "interval",
            "user",
        )
        default_columns = (
            "pk",
            "name",
            "status",
            "source",
            "latest_failure",
            "scheduled",
            "auto_merge",
            "drift_policy",
            "last_ingestion",
            "last_synced",
        )


class ForwardIngestionTable(NetBoxTable):
    name = tables.Column(linkify=True, order_by=("branch_name", "sync_name", "id"))
    sync = tables.Column(linkify=True)
    branch = tables.Column(linkify=True)
    validation_run = tables.Column(linkify=True)
    changes = tables.Column(
        accessor="staged_changes",
        verbose_name=_("Number of Changes"),
    )
    # Read-only overlay: no edit view, so only offer delete. This was briefly
    # an empty action set — the 2.6.3 fix for a NoReverseMatch crash removed the
    # action rather than registering the delete view it pointed at, which left
    # ingestions undeletable from the UI entirely.
    actions = columns.ActionsColumn(actions=("delete",))

    def render_name(self, record):
        if getattr(record, "branch_name", None):
            return record.branch_name
        if getattr(record, "sync_name", None):
            return f"{record.sync_name} (Ingestion {record.pk})"
        return f"Ingestion {record.pk}"

    class Meta(NetBoxTable.Meta):
        model = ForwardIngestion
        fields = ("name", "sync", "branch", "validation_run", "user", "changes")
        default_columns = ("name", "sync", "branch", "user", "changes")


class ForwardDeviceAnalysisTable(NetBoxTable):
    device = tables.Column(linkify=True)
    sync = tables.Column(linkify=True)
    reachable = columns.BooleanColumn()
    # The one way from this list to the analysis itself.
    blast_radius = tables.Column(linkify=lambda record: record.get_absolute_url())
    # Read-only overlay: no edit view, so only offer delete in the row actions.
    actions = columns.ActionsColumn(actions=("delete",))

    class Meta(NetBoxTable.Meta):
        model = ForwardDeviceAnalysis
        fields = (
            "pk",
            "device",
            "sync",
            "reachable",
            "blast_radius",
            "cve_count",
            "up_interfaces",
            "detail",
            "snapshot_id",
            "last_updated",
        )
        default_columns = (
            "device",
            "sync",
            "reachable",
            "blast_radius",
            "cve_count",
            "up_interfaces",
        )


class ForwardDriftPolicyTable(NetBoxTable):
    name = tables.Column(linkify=True)
    baseline_mode = columns.ChoiceFieldColumn()

    class Meta(NetBoxTable.Meta):
        model = ForwardDriftPolicy
        fields = (
            "pk",
            "name",
            "enabled",
            "baseline_mode",
            "require_processed_snapshot",
            "block_on_query_errors",
            "block_on_zero_rows",
            "max_deleted_objects",
            "max_deleted_percent",
            "block_on_row_shrink",
            "max_row_shrink_percent",
        )
        default_columns = (
            "pk",
            "name",
            "enabled",
            "baseline_mode",
            "require_processed_snapshot",
            "block_on_query_errors",
        )


class ForwardValidationRunTable(NetBoxTable):
    sync = tables.Column(linkify=True)
    policy = tables.Column(linkify=True)
    status = columns.ChoiceFieldColumn()
    override_applied = columns.BooleanColumn(verbose_name=_("Force Allowed"))
    actions = columns.ActionsColumn(actions=("delete",))

    class Meta(NetBoxTable.Meta):
        model = ForwardValidationRun
        fields = (
            "pk",
            "sync",
            "policy",
            "status",
            "allowed",
            "override_applied",
            "snapshot_id",
            "baseline_snapshot_id",
            "created",
            "completed",
        )
        default_columns = (
            "pk",
            "sync",
            "status",
            "allowed",
            "override_applied",
            "snapshot_id",
            "baseline_snapshot_id",
            "completed",
        )


class ForwardIngestionChangesTable(NetBoxTable):
    id = tables.Column(verbose_name=_("ID"))
    pk = None
    object_type = tables.Column(
        accessor="object_type.model",
        verbose_name=_("Object Type"),
    )
    object = tables.Column(verbose_name=_("Object"), order_by="object_repr")
    actions = None
    diffs = columns.TemplateColumn(template_code=DIFF_BUTTON, orderable=False)

    def render_object(self, value, record):
        if value and hasattr(value, "get_absolute_url"):
            label = (
                getattr(value, "name", None)
                or getattr(value, "model", None)
                or getattr(value, "address", None)
                or getattr(value, "prefix", None)
                or getattr(value, "mac_address", None)
            )
            if label:
                return format_html(
                    "<a href='{}'>{}</a>", value.get_absolute_url(), label
                )
        return record.object_repr

    class Meta(NetBoxTable.Meta):
        model = ChangeDiff
        fields = ("object", "action", "object_type", "diffs")
        default_columns = ("object", "action", "object_type", "diffs")


class ForwardIngestionObjectChangesTable(NetBoxTable):
    id = tables.Column(verbose_name=_("ID"))
    pk = None
    object_type = tables.Column(
        accessor="changed_object_type.model",
        verbose_name=_("Object Type"),
    )
    object = tables.Column(
        accessor="changed_object",
        verbose_name=_("Object"),
        order_by="object_repr",
    )
    actions = None

    def render_object(self, value, record):
        if value and hasattr(value, "get_absolute_url"):
            label = (
                getattr(value, "name", None)
                or getattr(value, "model", None)
                or getattr(value, "address", None)
                or getattr(value, "prefix", None)
                or getattr(value, "mac_address", None)
            )
            if label:
                return format_html(
                    "<a href='{}'>{}</a>", value.get_absolute_url(), label
                )
        return record.object_repr

    class Meta(NetBoxTable.Meta):
        model = ObjectChange
        fields = ("object", "action", "object_type")
        default_columns = ("object", "action", "object_type")


class ForwardIngestionIssueTable(NetBoxTable):
    # Linkified so a failure can actually be opened; the list truncates the
    # message and shows only the exception class.
    timestamp = tables.Column(linkify=True)
    phase = columns.ChoiceFieldColumn()
    coalesce_fields = tables.Column(verbose_name=_("Coalesce Fields"))
    defaults = tables.Column(verbose_name=_("Defaults"))
    # Which of these rows actually holds the baseline back. Without it the
    # list is a flat wall of a few hundred entries against a "not ready"
    # banner, and the only thing that could separate them was a command.
    blocking = tables.Column(
        empty_values=(),
        orderable=False,
        verbose_name=_("Blocking"),
    )
    actions = None

    def render_blocking(self, record):
        # Computed from the row, not annotated: this table renders on the
        # ingestion detail tab as well as the list view, and an annotation
        # only one caller supplies is a column that breaks on the other.
        #
        # Four states, not two. "This kind of issue blocks readiness", "could
        # a retry satisfy this row" and "did this run promote" are three
        # different questions; a validation rejection in a run that also had a
        # retryable failure answers yes, no, no - and used to render red.
        from .utilities.ingestion_issues import issue_blocking_disposition

        disposition = issue_blocking_disposition(record)
        if disposition == "blocking":
            return format_html(
                '<span class="badge text-bg-red">{}</span>', _("Blocking")
            )
        if disposition == "skipped":
            return format_html(
                '<span class="badge text-bg-warning" title="{}">{}</span>',
                _(
                    "NetBox refused this row on its own validation rules, so no "
                    "retry can satisfy it and it is not what holds the baseline "
                    "back. Other rows in this run did fail, so the baseline has "
                    "not promoted yet. Resolve the underlying row in NetBox to "
                    "converge it."
                ),
                _("Skipped"),
            )
        if disposition == "promoted_over":
            return format_html(
                '<span class="badge text-bg-warning" title="{}">{}</span>',
                _(
                    "NetBox refused this row on its own validation rules. "
                    "Re-running cannot change that, so it was recorded and the "
                    "baseline was promoted over it. Resolve the underlying row "
                    "in NetBox to converge it."
                ),
                _("Promoted over"),
            )
        return format_html(
            '<span class="badge text-bg-gray">{}</span>', _("Non-blocking")
        )

    def _render_json(self, value):
        payload = json_safe_value(value or {})
        text = ", ".join(
            f"{key}: {item if isinstance(item, str) else json.dumps(item)}"
            for key, item in sorted(payload.items())
        )
        return format_html('<span class="text-break">{}</span>', text or "—")

    def render_coalesce_fields(self, value):
        return self._render_json(value)

    def render_defaults(self, value):
        return self._render_json(value)

    class Meta(NetBoxTable.Meta):
        model = ForwardIngestionIssue
        fields = (
            "timestamp",
            "blocking",
            "phase",
            "model",
            "exception",
            "coalesce_fields",
            "defaults",
            "message",
        )
        default_columns = (
            "timestamp",
            "blocking",
            "phase",
            "model",
            "exception",
            "coalesce_fields",
            "defaults",
            "message",
        )


class ForwardChangeTable(NetBoxTable):
    title = tables.Column(linkify=True)
    source = tables.Column(linkify=True)
    state = columns.ChoiceFieldColumn()
    verdict = columns.ChoiceFieldColumn()

    class Meta(NetBoxTable.Meta):
        model = ForwardChange
        fields = (
            "pk",
            "ref",
            "title",
            "source",
            "state",
            "verdict",
            "branch_name",
            "before_snapshot_id",
            "after_snapshot_id",
            "applied_at",
            "created",
        )
        default_columns = (
            "pk",
            "ref",
            "title",
            "source",
            "state",
            "verdict",
            "applied_at",
        )


class ForwardChangeCriterionTable(NetBoxTable):
    name = tables.Column(linkify=False)
    change = tables.Column(linkify=True)
    family = columns.ChoiceFieldColumn()
    expectation = columns.ChoiceFieldColumn()
    blocking = columns.BooleanColumn()
    actions = columns.ActionsColumn(actions=())

    class Meta(NetBoxTable.Meta):
        model = ForwardChangeCriterion
        fields = (
            "pk",
            "name",
            "change",
            "family",
            "expectation",
            "blocking",
            "query_path",
            "query_id",
            "commit_id",
        )
        default_columns = (
            "name",
            "change",
            "family",
            "expectation",
            "blocking",
            "commit_id",
        )


class ForwardChangePolicyTable(NetBoxTable):
    name = tables.Column(linkify=True)

    class Meta(NetBoxTable.Meta):
        model = ForwardChangePolicy
        fields = ("pk", "name", "enabled", "min_pre_approvals", "min_post_approvals")
        default_columns = (
            "pk",
            "name",
            "enabled",
            "min_pre_approvals",
            "min_post_approvals",
        )


class ForwardChangeValidationPolicyTable(NetBoxTable):
    name = tables.Column(linkify=True)
    enabled = columns.BooleanColumn()
    require_passed_run = columns.BooleanColumn()
    run_on_submission = columns.BooleanColumn()

    class Meta(NetBoxTable.Meta):
        model = ForwardChangeValidationPolicy
        fields = (
            "pk",
            "name",
            "enabled",
            "min_score",
            "require_passed_run",
            "run_on_submission",
        )
        default_columns = fields


class ForwardChangeValidationRunTable(NetBoxTable):
    id = tables.Column(linkify=True, verbose_name="Run")
    change = tables.Column(linkify=True)
    policy = tables.Column(linkify=True)
    status = columns.ChoiceFieldColumn()
    trigger = columns.ChoiceFieldColumn()
    actions = columns.ActionsColumn(actions=())

    class Meta(NetBoxTable.Meta):
        model = ForwardChangeValidationRun
        fields = (
            "pk",
            "id",
            "change",
            "policy",
            "trigger",
            "status",
            "score",
            "started_at",
            "completed_at",
            "created",
        )
        default_columns = (
            "id",
            "change",
            "policy",
            "trigger",
            "status",
            "score",
            "completed_at",
        )
