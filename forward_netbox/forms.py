from core.choices import JobIntervalChoices
from dcim.models import Device
from django import forms
from django.contrib.contenttypes.models import ContentType
from django.utils.html import format_html
from django.utils.translation import gettext_lazy as _
from netbox.forms import NetBoxModelBulkEditForm
from netbox.forms import NetBoxModelForm
from netbox.forms import PrimaryModelImportForm
from tenancy.models import Tenant
from utilities.datetime import local_now
from utilities.forms import add_blank_choice
from utilities.forms import ConfirmationForm
from utilities.forms import CSVModelForm
from utilities.forms import FilterForm
from utilities.forms import get_field_value
from utilities.forms.fields import CommentField
from utilities.forms.fields import CSVChoiceField
from utilities.forms.fields import DynamicModelChoiceField
from utilities.forms.fields import DynamicModelMultipleChoiceField
from utilities.forms.rendering import FieldSet
from utilities.forms.widgets import APISelect
from utilities.forms.widgets import APISelectMultiple
from utilities.forms.widgets import DateTimePicker
from utilities.forms.widgets import HTMXSelect
from utilities.forms.widgets import NumberWithOptions

from .ports.change_control_choices import ForwardChangeStateChoices
from .ports.change_control_choices import ForwardChangeVerdictChoices
from .ports.change_control_choices import ForwardValidationRunStatusChoices
from .ports.change_control_choices import ForwardValidationTriggerChoices
from .ports.choices import forward_configured_models
from .ports.choices import FORWARD_OPTIONAL_MODELS
from .ports.choices import ForwardDiffFallbackModeChoices
from .ports.choices import ForwardDriftPolicyBaselineChoices
from .ports.choices import ForwardIngestionPhaseChoices
from .ports.choices import ForwardSourceDeploymentChoices
from .ports.choices import ForwardSourceStatusChoices
from .ports.choices import ForwardSyncStatusChoices
from .ports.choices import ForwardValidationStatusChoices
from .ports.defaults import DEFAULT_FORWARD_API_REQUESTS_PER_MINUTE
from .ports.defaults import DEFAULT_FORWARD_API_TIMEOUT_SECONDS
from .ports.defaults import DEFAULT_FORWARD_SAAS_API_REQUESTS_PER_MINUTE
from .ports.defaults import DEFAULT_NQE_ASYNC_MAX_POLLS
from .ports.defaults import DEFAULT_NQE_ASYNC_POLL_INTERVAL_SECONDS
from .ports.defaults import DEFAULT_NQE_FETCH_ALL_MAX_PAGES
from .ports.defaults import DEFAULT_NQE_IDENTICAL_FULL_PAGE_STREAK_LIMIT
from .ports.defaults import DEFAULT_NQE_PAGE_SIZE
from .ports.defaults import DEFAULT_QUERY_DIAGNOSTICS_ENABLED
from .ports.defaults import DEFAULT_QUERY_FETCH_CONCURRENCY
from .ports.defaults import FORWARD_SAAS_API_HARD_BLOCK_REQUESTS_PER_MINUTE
from .ports.defaults import LATEST_COLLECTED_SNAPSHOT
from .ports.defaults import LATEST_PROCESSED_SNAPSHOT
from .ports.defaults import MAX_FORWARD_API_REQUESTS_PER_MINUTE
from .ports.defaults import MAX_NQE_ASYNC_MAX_POLLS
from .ports.defaults import MAX_NQE_ASYNC_POLL_INTERVAL_SECONDS
from .ports.defaults import MAX_NQE_FETCH_ALL_MAX_PAGES
from .ports.defaults import MAX_NQE_IDENTICAL_FULL_PAGE_STREAK_LIMIT
from .ports.defaults import MAX_NQE_PAGE_SIZE
from .ports.defaults import MAX_QUERY_FETCH_CONCURRENCY
from .ports.exceptions import ForwardConnectivityError
from .ports.exceptions import ForwardSyncError
from .ports.forward_api import get_snapshots
from .ports.models import ForwardChange
from .ports.models import ForwardChangeApprovalRule
from .ports.models import ForwardChangeCriterion
from .ports.models import ForwardChangePolicy
from .ports.models import ForwardChangePolicyRule
from .ports.models import ForwardChangeValidationPolicy
from .ports.models import ForwardChangeValidationRule
from .ports.models import ForwardChangeValidationRun
from .ports.models import ForwardDeviceAnalysis
from .ports.models import ForwardDriftPolicy
from .ports.models import ForwardIngestion
from .ports.models import ForwardIngestionIssue
from .ports.models import ForwardNQEMap
from .ports.models import ForwardSource
from .ports.models import ForwardSync
from .ports.models import ForwardValidationRun
from .ports.web_values import DEFAULT_CONFIG_BACKUP_PATH_PREFIX
from .ports.web_values import format_site_rules
from .ports.web_values import normalize_config_backup_path_prefix
from .ports.web_values import normalize_site_rules
from .ports.web_values import parse_site_rules_text
from .ports.web_values import SiteRuleError
from .utilities.absence_quarantine import DEFAULT_PRUNE_ABSENCE_HOURS
from .utilities.absence_quarantine import DEFAULT_PRUNE_ABSENCE_RUNS
from .utilities.primary_ip import overlay_rerun_needed
from .utilities.query_registry import missing_query_specs_message
from .utilities.query_registry import models_without_query_specs
from .utilities.runtime_guidance import DEFAULT_PUSHDOWN_DIFF_WARN_RATIO
from .utilities.runtime_guidance import DEFAULT_PUSHDOWN_FALLBACK_WARN_RATE
from .utilities.runtime_guidance import (
    DEFAULT_PUSHDOWN_RUNTIME_FALLBACK_WARN_SHARE,
)
from .utilities.sync_facade import DEFAULT_ENABLE_BULK_ORM_FOR_NEW_SYNCS
from .utilities.sync_facade import DEFAULT_ENABLE_COPY_SQL_FOR_NEW_SYNCS
from .utilities.sync_facade import effective_scope_endpoints_by_include_tags
from .utilities.tenant_scope import user_visible
from .widgets import SiteRulesWidget


def _configure_api_select(widget, query_params=None):
    widget.attrs.setdefault("selector", False)
    widget.attrs.setdefault("disabled", False)
    if query_params:
        widget.add_query_params(query_params)


def _selected_choice(selected_value):
    choices = [("", "---------")]
    if selected_value:
        choices.append((selected_value, selected_value))
    return choices


def _snapshot_selected_choice(selected_value):
    choices = []
    if selected_value == LATEST_PROCESSED_SNAPSHOT:
        choices.append((LATEST_PROCESSED_SNAPSHOT, "latestProcessed"))
    elif selected_value == LATEST_COLLECTED_SNAPSHOT:
        choices.append((LATEST_COLLECTED_SNAPSHOT, "latestCollected (skip backfilled)"))
    elif selected_value:
        choices.append((selected_value, selected_value))
    return choices


def _model_string_from_form(form):
    if form.is_bound:
        model_value = form.data.get("netbox_model")
        if not model_value:
            return ""
        if "." in str(model_value):
            return str(model_value).strip().lower()
        try:
            content_type = ContentType.objects.get(pk=model_value)
        except (ContentType.DoesNotExist, TypeError, ValueError):
            return ""
        return f"{content_type.app_label}.{content_type.model}".lower()
    instance_model = getattr(form.instance, "netbox_model", None)
    if instance_model:
        return f"{instance_model.app_label}.{instance_model.model}".lower()
    return ""


FORWARD_NQE_QUERY_MODE_CHOICES = (
    ("query_path", "Repository Query Path"),
    ("query_id", "Direct Query ID"),
    ("query", "Raw Query Text"),
)

FORWARD_NQE_QUERY_REPOSITORY_CHOICES = (
    ("org", "Org Repository"),
    ("fwd", "Forward Library"),
)

FORWARD_NQE_BULK_QUERY_OPERATION_CHOICES = (
    ("", "No query reference change"),
    (
        "bind_query_path",
        "Use repository query paths (query IDs resolve at sync time)",
    ),
    (
        "publish_bundled_query_path",
        "Publish bundled queries and use repository query paths",
    ),
    ("restore_raw_query", "Restore bundled raw query text"),
)


class FlexibleMultipleChoiceField(forms.MultipleChoiceField):
    """Accept scalar widget payloads and coerce them into list form."""

    def to_python(self, value):
        if isinstance(value, str):
            value = [value]
        return super().to_python(value)


def _quarantine_threshold(value, default):
    """Persist an explicit 0 but fall back to the default on blank/absent.

    ``or default`` would quietly turn a deliberate "no delay" into 72 hours, so
    the emptiness test has to be separate from the falsiness of zero.
    """
    if value is None or value == "":
        return default
    return value


def _git_data_source_queryset():
    from core.models import DataSource

    return DataSource.objects.filter(type="git").order_by("name")


class ForwardSourceForm(NetBoxModelForm):
    comments = CommentField()
    # The view restricts the choices to the tenants the user may see, and the
    # model refuses any other.
    tenant = DynamicModelChoiceField(queryset=Tenant.objects.all(), required=True)

    class Meta:
        model = ForwardSource
        fields = [
            "name",
            "tenant",
            "type",
            "url",
            "description",
            "owner",
            "comments",
        ]
        widgets = {
            "type": HTMXSelect(),
        }

    @staticmethod
    def _normalize_tag_values(value):
        if not value:
            return []
        if isinstance(value, str):
            return [part.strip() for part in value.split(",") if part.strip()]
        if isinstance(value, (list, tuple)):
            return [str(part).strip() for part in value if str(part).strip()]
        return [str(value).strip()] if str(value).strip() else []

    def _bound_tag_values(self, field_name):
        if not self.is_bound:
            return []
        if hasattr(self.data, "getlist"):
            values = self.data.getlist(field_name) or self.data.getlist(
                f"{field_name}[]"
            )
            if values:
                return values
            scalar = self.data.get(field_name) or self.data.get(f"{field_name}[]")
            return self._normalize_tag_values(scalar)
        raw = self.data.get(field_name) or self.data.get(f"{field_name}[]")
        return self._normalize_tag_values(raw)

    def _default_api_requests_per_minute(self, source_type=None):
        source_type = source_type or getattr(
            self, "source_type", ForwardSourceDeploymentChoices.SAAS
        )
        if source_type == ForwardSourceDeploymentChoices.SAAS:
            return DEFAULT_FORWARD_SAAS_API_REQUESTS_PER_MINUTE
        return DEFAULT_FORWARD_API_REQUESTS_PER_MINUTE

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.source_type = (
            get_field_value(self, "type")
            or getattr(self.instance, "type", None)
            or ForwardSourceDeploymentChoices.SAAS
        )

        self.fieldsets = [FieldSet("name", "tenant", "type", "url", name="Source")]

        self.fields["url"] = forms.URLField(
            required=True,
            label="Base URL",
            widget=forms.TextInput(attrs={"class": "form-control"}),
            help_text="For example https://fwd.app or https://my-forward.example.com.",
        )
        self.fields["username"] = forms.CharField(
            required=False,
            label="Username",
            help_text="Forward username used for basic authentication.",
        )
        self.fields["password"] = forms.CharField(
            required=False,
            label="Password",
            widget=forms.PasswordInput(render_value=False),
            help_text=(
                "Required for network discovery and sync. Leave blank only when editing "
                "an existing source to preserve the stored password."
            ),
        )
        self.fields["timeout"] = forms.IntegerField(
            required=False,
            min_value=1,
            label="Timeout",
            help_text="Timeout for Forward API requests in seconds.",
            widget=forms.NumberInput(attrs={"class": "form-control"}),
        )
        self.fields["nqe_page_size"] = forms.IntegerField(
            required=False,
            min_value=1,
            max_value=MAX_NQE_PAGE_SIZE,
            label="NQE Page Size",
            help_text=f"Rows requested per NQE page. Default: {DEFAULT_NQE_PAGE_SIZE}.",
            widget=forms.NumberInput(attrs={"class": "form-control"}),
        )
        self.fields["query_fetch_concurrency"] = forms.IntegerField(
            required=False,
            min_value=1,
            max_value=MAX_QUERY_FETCH_CONCURRENCY,
            label="Query Fetch Concurrency",
            help_text=(
                "Maximum concurrent NQE map fetch jobs per workload phase. "
                f"Default: {DEFAULT_QUERY_FETCH_CONCURRENCY}."
            ),
            widget=forms.NumberInput(attrs={"class": "form-control"}),
        )
        self.fields["api_requests_per_minute"] = forms.IntegerField(
            required=False,
            min_value=0,
            max_value=MAX_FORWARD_API_REQUESTS_PER_MINUTE,
            label="Forward API Requests Per Minute",
            help_text=(
                "Optional per-source API request cap for this Forward user. "
                f"Forward SaaS defaults to {DEFAULT_FORWARD_SAAS_API_REQUESTS_PER_MINUTE} "
                "to stay below the "
                f"{FORWARD_SAAS_API_HARD_BLOCK_REQUESTS_PER_MINUTE} requests/minute "
                "hard-block threshold. Set 0 to disable."
            ),
            widget=forms.NumberInput(attrs={"class": "form-control"}),
        )
        self.fields["nqe_fetch_all_max_pages"] = forms.IntegerField(
            required=False,
            min_value=1,
            max_value=MAX_NQE_FETCH_ALL_MAX_PAGES,
            label="NQE Fetch-All Page Cap",
            help_text=(
                "Maximum pages allowed in one fetch-all query before failing fast. "
                f"Default: {DEFAULT_NQE_FETCH_ALL_MAX_PAGES}."
            ),
            widget=forms.NumberInput(attrs={"class": "form-control"}),
        )
        self.fields["nqe_identical_full_page_streak_limit"] = forms.IntegerField(
            required=False,
            min_value=1,
            max_value=MAX_NQE_IDENTICAL_FULL_PAGE_STREAK_LIMIT,
            label="NQE Identical-Page Streak Cap",
            help_text=(
                "Fail fetch-all when identical full pages repeat with no progress. "
                f"Default: {DEFAULT_NQE_IDENTICAL_FULL_PAGE_STREAK_LIMIT}."
            ),
            widget=forms.NumberInput(attrs={"class": "form-control"}),
        )
        self.fields["query_diagnostics_enabled"] = forms.BooleanField(
            required=False,
            label="Query Diagnostics",
            help_text=(
                "Run additional NQE diagnostic queries for explicit validation "
                "and dependency previews. Normal ingestion runs only import maps."
            ),
        )
        self.fields["nqe_async_poll_interval_seconds"] = forms.FloatField(
            required=False,
            min_value=0.0,
            max_value=MAX_NQE_ASYNC_POLL_INTERVAL_SECONDS,
            label="Async NQE Poll Interval",
            help_text=(
                "Seconds between async status polls. "
                f"Default: {DEFAULT_NQE_ASYNC_POLL_INTERVAL_SECONDS}."
            ),
            widget=forms.NumberInput(attrs={"class": "form-control", "step": "0.1"}),
        )
        self.fields["nqe_async_max_polls"] = forms.IntegerField(
            required=False,
            min_value=1,
            max_value=MAX_NQE_ASYNC_MAX_POLLS,
            label="Async NQE Max Polls",
            help_text=(
                "Maximum async status polls before the query fails fast. "
                f"Default: {DEFAULT_NQE_ASYNC_MAX_POLLS}."
            ),
            widget=forms.NumberInput(attrs={"class": "form-control"}),
        )
        self.fields["pushdown_fallback_warn_rate"] = forms.FloatField(
            required=False,
            min_value=0.0,
            max_value=1.0,
            label="Pushdown Fallback Warn Rate",
            help_text=(
                "Warn in health/support when fallback fetch step rate meets or "
                f"exceeds this ratio. Default: {DEFAULT_PUSHDOWN_FALLBACK_WARN_RATE}."
            ),
            widget=forms.NumberInput(attrs={"class": "form-control", "step": "0.01"}),
        )
        self.fields["pushdown_runtime_fallback_warn_share"] = forms.FloatField(
            required=False,
            min_value=0.0,
            max_value=1.0,
            label="Pushdown Runtime Fallback Warn Share",
            help_text=(
                "Warn in health/support when fallback fetch runtime share meets or "
                "exceeds this ratio. Default: "
                f"{DEFAULT_PUSHDOWN_RUNTIME_FALLBACK_WARN_SHARE}."
            ),
            widget=forms.NumberInput(attrs={"class": "form-control", "step": "0.01"}),
        )
        self.fields["pushdown_diff_warn_ratio"] = forms.FloatField(
            required=False,
            min_value=0.0,
            max_value=1.0,
            label="Pushdown Diff Warn Ratio",
            help_text=(
                "Warn in health/support when diff execution ratio for eligible "
                f"query maps is at or below this ratio. Default: {DEFAULT_PUSHDOWN_DIFF_WARN_RATIO}."
            ),
            widget=forms.NumberInput(attrs={"class": "form-control", "step": "0.01"}),
        )
        self.fields["verify"] = forms.BooleanField(
            required=False,
            initial=True,
            label="Verify",
            help_text="Certificate validation. Uncheck only for custom deployments using self-signed certificates.",
        )
        source_saved = bool(self.instance.pk)
        self.fields["network_id"] = forms.ChoiceField(
            required=True,
            label="Network",
            choices=(),
            widget=(
                APISelect(api_url="/api/plugins/forward/source/available-networks/")
                if source_saved
                else forms.TextInput(attrs={"class": "form-control"})
            ),
            help_text="Forward network used as the default for syncs using this source.",
        )
        self.fields["device_tag_include_tags"] = FlexibleMultipleChoiceField(
            required=False,
            choices=(),
            widget=(
                APISelectMultiple(api_url="/api/plugins/forward/source/available-tags/")
                if source_saved
                else forms.SelectMultiple()
            ),
            label="Device Tags Include",
            help_text=(
                "Optional Forward device tags. Devices must match the selected include logic."
            ),
        )
        self.fields["device_tag_exclude_tags"] = FlexibleMultipleChoiceField(
            required=False,
            choices=(),
            widget=(
                APISelectMultiple(api_url="/api/plugins/forward/source/available-tags/")
                if source_saved
                else forms.SelectMultiple()
            ),
            label="Device Tags Exclude",
            help_text=(
                "Optional Forward device tags. Devices with any selected tag are excluded."
            ),
        )
        self.fields["device_tag_include_match"] = forms.ChoiceField(
            required=False,
            label="Include Tag Match",
            choices=(
                ("any", "Any selected tag (OR)"),
                ("all", "All selected tags (AND)"),
            ),
            help_text="How include tags are matched.",
        )
        self.fields["device_tag_filter_mode"] = forms.ChoiceField(
            required=False,
            label="Tag Filter Mode",
            choices=(
                ("local", "Plugin Local Filter (default)"),
                (
                    "query_parameters",
                    "Forward Query Parameters",
                ),
            ),
            help_text=(
                "Use Local Filter to filter rows after retrieval. Use Query Parameters "
                "when the selected Forward queries declare the plural device-tag parameters."
            ),
        )
        self.fields["device_tag_prune_out_of_scope"] = forms.BooleanField(
            required=False,
            label="Prune Out-of-Scope Rows",
            help_text=(
                "When enabled, rows excluded by device-tag scope are treated as delete "
                "candidates during full query execution."
            ),
        )
        self.fields["device_tag_prune_absence_runs"] = forms.IntegerField(
            required=False,
            min_value=0,
            label="Prune Quarantine (Runs)",
            help_text=(
                "How many consecutive syncs must report a device missing before "
                "the orphan prune may delete it. A device disabled in Forward "
                "looks exactly like one that was decommissioned, so this delay "
                "is what keeps a maintenance window from becoming a deletion. "
                "Default 3; 0 disables the run threshold."
            ),
        )
        self.fields["device_tag_prune_absence_hours"] = forms.IntegerField(
            required=False,
            min_value=0,
            label="Prune Quarantine (Hours)",
            help_text=(
                "How long a device must have been missing before the orphan "
                "prune may delete it. Applied together with the run threshold, "
                "so a frequent schedule cannot run the count up in an hour. "
                "Default 72; 0 disables the time threshold."
            ),
        )
        self.fields["apply_device_scope_tags"] = forms.BooleanField(
            required=False,
            label="Apply Device Scope Tags",
            help_text=(
                "When enabled, each synced device is tagged in NetBox with its "
                "Forward device-scope include tag(s), so in-scope devices can be "
                "filtered in NetBox."
            ),
        )
        self.fields["sync_endpoints"] = forms.BooleanField(
            required=False,
            label="Import SNMP Endpoints as Devices",
            help_text=(
                "Import recognized Avocent and Opengear console-server SNMP "
                "endpoints as NetBox devices. "
                "Use the endpoint include-scope option below when this source "
                "has device include tags."
            ),
        )
        self.fields["sync_generic_endpoints"] = forms.BooleanField(
            required=False,
            label="Import Generic SNMP Endpoints as Devices",
            help_text=(
                "Also import every other eligible SNMP endpoint using its "
                "limited MIB-2 identity. These rows are often sparse; leave "
                "off unless generic endpoint inventory is intentional."
            ),
        )
        self.fields["sync_vmware"] = forms.BooleanField(
            required=False,
            label="Sync VMware Hosts, Clusters and Virtual Machines",
            help_text=(
                "Off by default. Imports a cluster per vCenter, one device per "
                "ESXi host, and the virtual machines it can name and place in a "
                "vCenter (named by the ESXi row, or the only one), with one "
                "interface per MAC. "
                "Forward does not hold CPU, memory, disk, platform or "
                "power state, so those stay empty. Objects the sync creates "
                "carry the forward-vmware tag and the sync's own tag; only "
                "those are updated or removed."
            ),
        )
        self.fields["sync_kubernetes"] = forms.BooleanField(
            required=False,
            label="Sync Kubernetes Nodes and Clusters",
            help_text=(
                "Off by default. Places each Kubernetes node device Forward "
                "collected in a cluster named after its control plane, with a "
                "node role, a VRF per cluster, the pod blocks as prefixes and "
                "the service addresses. Reads Forward's generated internal "
                "Kubernetes tables (a stopgap until Forward has a Kubernetes "
                "NQE model). Pods are never written as devices, with this on or "
                "off. Objects it creates carry the forward-kubernetes tag and "
                "the sync's own tag; only those are updated or removed."
            ),
        )
        self.fields["scope_endpoints_by_include_tags"] = forms.BooleanField(
            required=False,
            label="Scope SNMP Endpoints by Include Tags",
            help_text=(
                "Require imported SNMP endpoints to also carry the device "
                "include tags above (all/any per the include match). Only "
                "applies when include tags are set and endpoint import is on. "
                "Endpoints without an include tag will not import — and may be "
                "pruned if prune-out-of-scope is enabled. Leave off to import "
                "every SNMP endpoint regardless of include tags (exclude tags "
                "always apply)."
            ),
        )
        self.fields["site_rules"] = forms.CharField(
            required=False,
            label="Site mapping rules",
            widget=SiteRulesWidget(),
            help_text=(
                "The Forward location is the NetBox site unless a mapping applies. "
                "A mapping puts devices at a NetBox site of your choosing: one rule "
                "per line, `location <pattern> -> <site>` (a Forward location, with "
                "* as a wildcard) or `tag <Forward tag> -> <site>`. For each device "
                "the first match wins: a NetBox_Site_<name> tag on the device, then "
                "the first rule that matches, top to bottom, then the Forward "
                "location. Publish the bundled queries before saving rules."
            ),
        )
        self.fields["config_backup_data_source"] = forms.ModelChoiceField(
            required=False,
            queryset=_git_data_source_queryset(),
            label="Config Backup Data Source",
            help_text=(
                "Back up each synced device's running configuration - as "
                "Forward collected it, per snapshot - into the git repository "
                "behind this data source after every successful sync. The "
                "push uses the data source's own URL, credentials and branch; "
                "leave empty to disable. Configurations retain hashed "
                "secrets, so treat the repository as access-controlled."
            ),
        )
        self.fields["config_backup_include_unmanaged"] = forms.BooleanField(
            required=False,
            label="Config Backup Includes Unmanaged Devices",
            help_text=(
                "Also archive configurations for devices Forward collected "
                "that this sync does not manage, under a separate "
                "`unmanaged/` prefix named by their Forward device name. Off, "
                "the fetch is scoped to this sync's devices and nothing else "
                "is transferred. On, the fetch is the whole collected estate."
            ),
        )
        self.fields["enable_predict"] = forms.BooleanField(
            required=False,
            label="Ask Forward to predict change-control changes",
            help_text=(
                "Off by default. Forward's Predict is licensed separately and "
                "does not model every protocol, so change control never offers "
                "it unless this is on. Turning it on lets an operator propose "
                "CLI commands for a change and ask Forward to predict them in "
                "the change's workspace; Forward refuses it where the licence "
                "or the account does not allow it. The verdict does not depend "
                "on it either way: it is computed from the post-change "
                "snapshot, which every licence tier has."
            ),
        )
        self.fields["config_backup_path_prefix"] = forms.CharField(
            required=False,
            max_length=255,
            label="Config Backup Folder",
            help_text=(
                "Folder in the repository, relative to its root, where each "
                "device's configuration is written as `<folder>/<NetBox device "
                "name>.cfg`. Default `configs`; a nested path such as "
                "`net/configs` is allowed. Point Validity's `device_config_path` "
                "at the same folder (the Health tab prints the exact value). "
                "Changing it does not move or remove files already written "
                "under the old folder; they stay where they were and are no "
                "longer updated."
            ),
        )
        self.fields["sync_device_tags"] = FlexibleMultipleChoiceField(
            required=False,
            choices=(),
            widget=(
                APISelectMultiple(api_url="/api/plugins/forward/source/available-tags/")
                if source_saved
                else forms.SelectMultiple()
            ),
            label="Sync Device Tags",
            help_text=(
                "Forward device tags (e.g. Mgmt_*) to sync onto NetBox devices as "
                "device tags. Select one or more; leave empty to sync none. "
                "Independent of the include/exclude scope filters above."
            ),
        )
        self.fields["device_tag_include_tags"].widget.attrs["multiple"] = "multiple"
        self.fields["device_tag_exclude_tags"].widget.attrs["multiple"] = "multiple"
        self.fields["sync_device_tags"].widget.attrs["multiple"] = "multiple"
        if self.instance.pk:
            _configure_api_select(
                self.fields["network_id"].widget,
                {"source_id": self.instance.pk},
            )
            _configure_api_select(
                self.fields["device_tag_include_tags"].widget,
                {"source_id": self.instance.pk, "network_id": "$network_id"},
            )
            _configure_api_select(
                self.fields["device_tag_exclude_tags"].widget,
                {"source_id": self.instance.pk, "network_id": "$network_id"},
            )
            _configure_api_select(
                self.fields["sync_device_tags"].widget,
                {"source_id": self.instance.pk, "network_id": "$network_id"},
            )

        parameters = self.instance.parameters or {}
        existing_username = parameters.get("username")
        existing_network_id = (
            self.data.get("network_id")
            if self.is_bound
            else (parameters.get("network_id") or "")
        )
        self.fields["username"].initial = existing_username
        self.fields["timeout"].initial = (
            parameters.get("timeout") or DEFAULT_FORWARD_API_TIMEOUT_SECONDS
        )
        self.fields["nqe_page_size"].initial = (
            parameters.get("nqe_page_size") or DEFAULT_NQE_PAGE_SIZE
        )
        self.fields["query_fetch_concurrency"].initial = (
            parameters.get("query_fetch_concurrency") or DEFAULT_QUERY_FETCH_CONCURRENCY
        )
        self.fields["api_requests_per_minute"].initial = (
            parameters.get("api_requests_per_minute")
            if parameters.get("api_requests_per_minute") not in ("", None)
            else self._default_api_requests_per_minute()
        )
        self.fields["nqe_fetch_all_max_pages"].initial = (
            parameters.get("nqe_fetch_all_max_pages") or DEFAULT_NQE_FETCH_ALL_MAX_PAGES
        )
        self.fields["nqe_identical_full_page_streak_limit"].initial = (
            parameters.get("nqe_identical_full_page_streak_limit")
            or DEFAULT_NQE_IDENTICAL_FULL_PAGE_STREAK_LIMIT
        )
        self.fields["query_diagnostics_enabled"].initial = bool(
            parameters.get(
                "query_diagnostics_enabled", DEFAULT_QUERY_DIAGNOSTICS_ENABLED
            )
        )
        self.fields["nqe_async_poll_interval_seconds"].initial = (
            parameters.get("nqe_async_poll_interval_seconds")
            if parameters.get("nqe_async_poll_interval_seconds") not in ("", None)
            else DEFAULT_NQE_ASYNC_POLL_INTERVAL_SECONDS
        )
        self.fields["nqe_async_max_polls"].initial = (
            parameters.get("nqe_async_max_polls") or DEFAULT_NQE_ASYNC_MAX_POLLS
        )
        self.fields["pushdown_fallback_warn_rate"].initial = (
            parameters.get("pushdown_fallback_warn_rate")
            if parameters.get("pushdown_fallback_warn_rate") not in ("", None)
            else DEFAULT_PUSHDOWN_FALLBACK_WARN_RATE
        )
        self.fields["pushdown_runtime_fallback_warn_share"].initial = (
            parameters.get("pushdown_runtime_fallback_warn_share")
            if parameters.get("pushdown_runtime_fallback_warn_share") not in ("", None)
            else DEFAULT_PUSHDOWN_RUNTIME_FALLBACK_WARN_SHARE
        )
        self.fields["pushdown_diff_warn_ratio"].initial = (
            parameters.get("pushdown_diff_warn_ratio")
            if parameters.get("pushdown_diff_warn_ratio") not in ("", None)
            else DEFAULT_PUSHDOWN_DIFF_WARN_RATIO
        )
        self.fields["verify"].initial = parameters.get("verify", True)
        self.fields["network_id"].initial = existing_network_id
        self.fields["network_id"].choices = _selected_choice(existing_network_id)
        include_bound = []
        exclude_bound = []
        sync_tags_bound = []
        if self.is_bound:
            include_bound = self._bound_tag_values("device_tag_include_tags")
            exclude_bound = self._bound_tag_values("device_tag_exclude_tags")
            sync_tags_bound = self._bound_tag_values("sync_device_tags")
        include_initial = (
            include_bound
            if self.is_bound
            else parameters.get("device_tag_include_tags")
        )
        include_initial = self._normalize_tag_values(include_initial)
        exclude_initial = (
            exclude_bound
            if self.is_bound
            else parameters.get("device_tag_exclude_tags")
        )
        exclude_initial = self._normalize_tag_values(exclude_initial)
        sync_tags_initial = (
            sync_tags_bound if self.is_bound else parameters.get("sync_device_tags")
        )
        sync_tags_initial = self._normalize_tag_values(sync_tags_initial)
        self.fields["device_tag_include_tags"].initial = include_initial
        self.fields["device_tag_exclude_tags"].initial = exclude_initial
        self.fields["sync_device_tags"].initial = sync_tags_initial
        self.fields["sync_endpoints"].initial = bool(parameters.get("sync_endpoints"))
        self.fields["config_backup_data_source"].initial = (
            parameters.get("config_backup_data_source") or None
        )
        self.fields["config_backup_include_unmanaged"].initial = bool(
            parameters.get("config_backup_include_unmanaged")
        )
        self.fields["enable_predict"].initial = bool(parameters.get("enable_predict"))
        self.fields["config_backup_path_prefix"].initial = (
            parameters.get("config_backup_path_prefix")
            or DEFAULT_CONFIG_BACKUP_PATH_PREFIX
        )
        self.fields["sync_generic_endpoints"].initial = bool(
            parameters.get("sync_generic_endpoints")
        )
        self.fields["sync_vmware"].initial = bool(parameters.get("sync_vmware"))
        self.fields["sync_kubernetes"].initial = bool(parameters.get("sync_kubernetes"))
        self.fields["site_rules"].initial = format_site_rules(
            parameters.get("site_rules")
        )
        self.fields["site_rules"].widget.source_id = self.instance.pk
        self.fields["scope_endpoints_by_include_tags"].initial = (
            effective_scope_endpoints_by_include_tags(parameters)
            if self.instance.pk
            else True
        )
        self.fields["device_tag_include_tags"].choices = [
            (tag, tag) for tag in include_initial
        ]
        self.fields["device_tag_exclude_tags"].choices = [
            (tag, tag) for tag in exclude_initial
        ]
        self.fields["sync_device_tags"].choices = [
            (tag, tag) for tag in sync_tags_initial
        ]
        self.fields["device_tag_include_match"].initial = (
            parameters.get("device_tag_include_match") or "any"
        )
        self.fields["device_tag_filter_mode"].initial = (
            parameters.get("device_tag_filter_mode") or "local"
        )
        self.fields["device_tag_prune_out_of_scope"].initial = bool(
            parameters.get("device_tag_prune_out_of_scope")
        )
        # Show the effective threshold, not a blank box. An operator reading a
        # blank field cannot tell "no quarantine" from "the default one".
        self.fields["device_tag_prune_absence_runs"].initial = (
            parameters.get("device_tag_prune_absence_runs")
            if parameters.get("device_tag_prune_absence_runs") is not None
            else DEFAULT_PRUNE_ABSENCE_RUNS
        )
        self.fields["device_tag_prune_absence_hours"].initial = (
            parameters.get("device_tag_prune_absence_hours")
            if parameters.get("device_tag_prune_absence_hours") is not None
            else DEFAULT_PRUNE_ABSENCE_HOURS
        )
        self.fields["apply_device_scope_tags"].initial = bool(
            parameters.get("apply_device_scope_tags")
        )

        if self.source_type == ForwardSourceDeploymentChoices.SAAS:
            self.fields["url"].initial = "https://fwd.app"
            self.fields["url"].disabled = True
            self.fields["url"].required = False
            self.fields["verify"].initial = True
            self.fieldsets.append(
                FieldSet(
                    "username",
                    "password",
                    "network_id",
                    "timeout",
                    "nqe_page_size",
                    "query_fetch_concurrency",
                    "api_requests_per_minute",
                    "nqe_fetch_all_max_pages",
                    "nqe_identical_full_page_streak_limit",
                    "query_diagnostics_enabled",
                    "nqe_async_poll_interval_seconds",
                    "nqe_async_max_polls",
                    "pushdown_fallback_warn_rate",
                    "pushdown_runtime_fallback_warn_share",
                    "pushdown_diff_warn_ratio",
                    "device_tag_include_tags",
                    "device_tag_include_match",
                    "device_tag_exclude_tags",
                    "device_tag_filter_mode",
                    "device_tag_prune_out_of_scope",
                    "device_tag_prune_absence_runs",
                    "device_tag_prune_absence_hours",
                    "apply_device_scope_tags",
                    "sync_device_tags",
                    "sync_endpoints",
                    "sync_generic_endpoints",
                    "sync_vmware",
                    "sync_kubernetes",
                    "scope_endpoints_by_include_tags",
                    "site_rules",
                    "config_backup_data_source",
                    "config_backup_include_unmanaged",
                    "enable_predict",
                    "config_backup_path_prefix",
                    name="Parameters",
                )
            )
        else:
            self.fieldsets.append(
                FieldSet(
                    "username",
                    "password",
                    "verify",
                    "network_id",
                    "timeout",
                    "nqe_page_size",
                    "query_fetch_concurrency",
                    "api_requests_per_minute",
                    "nqe_fetch_all_max_pages",
                    "nqe_identical_full_page_streak_limit",
                    "query_diagnostics_enabled",
                    "nqe_async_poll_interval_seconds",
                    "nqe_async_max_polls",
                    "pushdown_fallback_warn_rate",
                    "pushdown_runtime_fallback_warn_share",
                    "pushdown_diff_warn_ratio",
                    "device_tag_include_tags",
                    "device_tag_include_match",
                    "device_tag_exclude_tags",
                    "device_tag_filter_mode",
                    "device_tag_prune_out_of_scope",
                    "device_tag_prune_absence_runs",
                    "device_tag_prune_absence_hours",
                    "apply_device_scope_tags",
                    "sync_device_tags",
                    "sync_endpoints",
                    "sync_generic_endpoints",
                    "sync_vmware",
                    "sync_kubernetes",
                    "scope_endpoints_by_include_tags",
                    "site_rules",
                    "config_backup_data_source",
                    "config_backup_include_unmanaged",
                    "enable_predict",
                    "config_backup_path_prefix",
                    name="Parameters",
                )
            )

        self.fieldsets.append(FieldSet("description", "owner", name="Metadata"))

    def clean_site_rules(self):
        try:
            return normalize_site_rules(
                parse_site_rules_text(self.cleaned_data.get("site_rules"))
            )
        except SiteRuleError as exc:
            raise forms.ValidationError(str(exc)) from exc

    def _site_rules_to_save(self, cleaned, existing_parameters):
        """The rules to store: what the field posted, or what is saved when the
        field was not posted at all (this form rebuilds every parameter from
        scratch, so a key it does not carry over is lost)."""
        if "site_rules" in self.data:
            return cleaned.get("site_rules") or []
        try:
            return normalize_site_rules(existing_parameters.get("site_rules"))
        except SiteRuleError:
            return []

    def clean_config_backup_path_prefix(self):
        try:
            return normalize_config_backup_path_prefix(
                self.cleaned_data.get("config_backup_path_prefix")
            )
        except ValueError as exc:
            raise forms.ValidationError(str(exc).capitalize()) from exc

    def clean(self):
        cleaned = dict(self.cleaned_data)
        existing_parameters = self.instance.parameters or {}
        source_type = (
            cleaned.get("type")
            or self.source_type
            or ForwardSourceDeploymentChoices.SAAS
        )
        username = cleaned.get("username") or existing_parameters.get("username") or ""
        password = cleaned.get("password") or existing_parameters.get("password") or ""

        if not username or not password:
            raise forms.ValidationError("Provide a Forward username and password.")

        if source_type == ForwardSourceDeploymentChoices.SAAS:
            cleaned["url"] = "https://fwd.app"
            cleaned["verify"] = True
        elif not cleaned.get("url"):
            raise forms.ValidationError("Custom Forward sources require a base URL.")

        selected_network_id = cleaned.get("network_id") or ""
        include_tags = self._normalize_tag_values(
            cleaned.get("device_tag_include_tags")
        )
        exclude_tags = self._normalize_tag_values(
            cleaned.get("device_tag_exclude_tags")
        )
        if not include_tags:
            include_tags = self._normalize_tag_values(
                self._bound_tag_values("device_tag_include_tags")
            )
        if not exclude_tags:
            exclude_tags = self._normalize_tag_values(
                self._bound_tag_values("device_tag_exclude_tags")
            )
        sync_device_tags = self._normalize_tag_values(cleaned.get("sync_device_tags"))
        if not sync_device_tags:
            sync_device_tags = self._normalize_tag_values(
                self._bound_tag_values("sync_device_tags")
            )
        candidate_parameters = {
            "username": username,
            "password": password,
            "verify": (
                True
                if source_type == ForwardSourceDeploymentChoices.SAAS
                else cleaned.get("verify", True)
            ),
            "timeout": cleaned.get("timeout")
            or existing_parameters.get("timeout")
            or DEFAULT_FORWARD_API_TIMEOUT_SECONDS,
            "nqe_page_size": cleaned.get("nqe_page_size")
            or existing_parameters.get("nqe_page_size")
            or DEFAULT_NQE_PAGE_SIZE,
            "query_fetch_concurrency": cleaned.get("query_fetch_concurrency")
            or existing_parameters.get("query_fetch_concurrency")
            or DEFAULT_QUERY_FETCH_CONCURRENCY,
            "api_requests_per_minute": (
                cleaned.get("api_requests_per_minute")
                if cleaned.get("api_requests_per_minute") is not None
                else (
                    existing_parameters.get("api_requests_per_minute")
                    if existing_parameters.get("api_requests_per_minute")
                    not in ("", None)
                    else self._default_api_requests_per_minute(source_type)
                )
            ),
            "nqe_fetch_all_max_pages": cleaned.get("nqe_fetch_all_max_pages")
            or existing_parameters.get("nqe_fetch_all_max_pages")
            or DEFAULT_NQE_FETCH_ALL_MAX_PAGES,
            "nqe_identical_full_page_streak_limit": cleaned.get(
                "nqe_identical_full_page_streak_limit"
            )
            or existing_parameters.get("nqe_identical_full_page_streak_limit")
            or DEFAULT_NQE_IDENTICAL_FULL_PAGE_STREAK_LIMIT,
            "query_diagnostics_enabled": bool(
                cleaned.get(
                    "query_diagnostics_enabled", DEFAULT_QUERY_DIAGNOSTICS_ENABLED
                )
            ),
            "nqe_async_poll_interval_seconds": (
                cleaned.get("nqe_async_poll_interval_seconds")
                if cleaned.get("nqe_async_poll_interval_seconds") is not None
                else (
                    existing_parameters.get("nqe_async_poll_interval_seconds")
                    if existing_parameters.get("nqe_async_poll_interval_seconds")
                    not in ("", None)
                    else DEFAULT_NQE_ASYNC_POLL_INTERVAL_SECONDS
                )
            ),
            "nqe_async_max_polls": cleaned.get("nqe_async_max_polls")
            or existing_parameters.get("nqe_async_max_polls")
            or DEFAULT_NQE_ASYNC_MAX_POLLS,
            "pushdown_fallback_warn_rate": (
                cleaned.get("pushdown_fallback_warn_rate")
                if cleaned.get("pushdown_fallback_warn_rate") is not None
                else (
                    existing_parameters.get("pushdown_fallback_warn_rate")
                    if existing_parameters.get("pushdown_fallback_warn_rate")
                    not in ("", None)
                    else DEFAULT_PUSHDOWN_FALLBACK_WARN_RATE
                )
            ),
            "pushdown_runtime_fallback_warn_share": (
                cleaned.get("pushdown_runtime_fallback_warn_share")
                if cleaned.get("pushdown_runtime_fallback_warn_share") is not None
                else (
                    existing_parameters.get("pushdown_runtime_fallback_warn_share")
                    if existing_parameters.get("pushdown_runtime_fallback_warn_share")
                    not in ("", None)
                    else DEFAULT_PUSHDOWN_RUNTIME_FALLBACK_WARN_SHARE
                )
            ),
            "pushdown_diff_warn_ratio": (
                cleaned.get("pushdown_diff_warn_ratio")
                if cleaned.get("pushdown_diff_warn_ratio") is not None
                else (
                    existing_parameters.get("pushdown_diff_warn_ratio")
                    if existing_parameters.get("pushdown_diff_warn_ratio")
                    not in ("", None)
                    else DEFAULT_PUSHDOWN_DIFF_WARN_RATIO
                )
            ),
            "network_id": selected_network_id,
            "device_tag_include_tags": include_tags,
            "device_tag_exclude_tags": exclude_tags,
            "device_tag_include_match": (
                cleaned.get("device_tag_include_match") or "any"
            ),
            "device_tag_filter_mode": (
                cleaned.get("device_tag_filter_mode") or "local"
            ),
            "device_tag_prune_out_of_scope": bool(
                cleaned.get("device_tag_prune_out_of_scope")
            ),
            "device_tag_prune_absence_runs": _quarantine_threshold(
                cleaned.get("device_tag_prune_absence_runs"),
                DEFAULT_PRUNE_ABSENCE_RUNS,
            ),
            "device_tag_prune_absence_hours": _quarantine_threshold(
                cleaned.get("device_tag_prune_absence_hours"),
                DEFAULT_PRUNE_ABSENCE_HOURS,
            ),
            "apply_device_scope_tags": bool(cleaned.get("apply_device_scope_tags")),
            "sync_device_tags": sync_device_tags,
            "sync_endpoints": bool(cleaned.get("sync_endpoints")),
            "config_backup_data_source": (
                cleaned["config_backup_data_source"].pk
                if cleaned.get("config_backup_data_source")
                else None
            ),
            "config_backup_include_unmanaged": bool(
                cleaned.get("config_backup_include_unmanaged")
            ),
            "enable_predict": bool(cleaned.get("enable_predict")),
            "config_backup_path_prefix": (
                cleaned.get("config_backup_path_prefix")
                or DEFAULT_CONFIG_BACKUP_PATH_PREFIX
            ),
            "sync_generic_endpoints": bool(cleaned.get("sync_generic_endpoints")),
            "sync_vmware": bool(cleaned.get("sync_vmware")),
            "sync_kubernetes": bool(cleaned.get("sync_kubernetes")),
            "scope_endpoints_by_include_tags": bool(
                cleaned.get("scope_endpoints_by_include_tags")
            ),
        }
        site_rules = self._site_rules_to_save(cleaned, existing_parameters)
        if site_rules:
            candidate_parameters["site_rules"] = site_rules
        self.instance.type = source_type
        self.instance.url = (
            "https://fwd.app"
            if source_type == ForwardSourceDeploymentChoices.SAAS
            else (cleaned.get("url") or "").rstrip("/")
        )
        self.instance.parameters = candidate_parameters
        super().clean()
        # Runtime API clients accept only encrypted credentials. The form is the
        # plaintext input boundary, so validate with an encrypted, unsaved copy
        # while leaving ``self.instance`` for ``ForwardSource.save()`` to persist.
        from .utilities.crypto import encrypt_secret

        candidate_validation_parameters = dict(candidate_parameters)
        try:
            candidate_validation_parameters["password"] = encrypt_secret(password)
        except ValueError as error:
            raise forms.ValidationError(str(error)) from error
        candidate_source = ForwardSource(
            type=source_type,
            url=cleaned.get("url") or "",
            parameters=candidate_validation_parameters,
        )
        try:
            candidate_source.validate_connection()
        except ForwardSyncError as error:
            message = str(error)
            if isinstance(error, ForwardConnectivityError):
                message = (
                    "Could not connect to Forward. Verify the Forward URL and "
                    "network connectivity from NetBox to Forward."
                )
            if "Forward API request failed with HTTP" in message:
                message = (
                    "Could not authenticate to Forward. Verify username and password. "
                    "For new Forward accounts, set the account password in the Forward "
                    "web UI before using NetBox."
                )
            raise forms.ValidationError(message)

        if not selected_network_id:
            raise forms.ValidationError("Select a Forward network for this source.")
        self.fields["network_id"].choices = _selected_choice(selected_network_id)
        self.fields["device_tag_include_tags"].choices = [
            (tag, tag) for tag in include_tags
        ]
        self.fields["device_tag_exclude_tags"].choices = [
            (tag, tag) for tag in exclude_tags
        ]
        self.fields["sync_device_tags"].choices = [
            (tag, tag) for tag in sync_device_tags
        ]
        return cleaned

    def save(self, *args, **kwargs):
        existing_parameters = self.instance.parameters or {}
        source_type = (
            self.cleaned_data.get("type") or ForwardSourceDeploymentChoices.SAAS
        )
        self.instance.type = source_type
        self.instance.url = (
            "https://fwd.app"
            if source_type == ForwardSourceDeploymentChoices.SAAS
            else (self.cleaned_data.get("url") or "").rstrip("/")
        )
        include_tags = self._normalize_tag_values(
            self.cleaned_data.get("device_tag_include_tags")
        )
        exclude_tags = self._normalize_tag_values(
            self.cleaned_data.get("device_tag_exclude_tags")
        )
        if not include_tags:
            include_tags = self._normalize_tag_values(
                self._bound_tag_values("device_tag_include_tags")
            )
        if not exclude_tags:
            exclude_tags = self._normalize_tag_values(
                self._bound_tag_values("device_tag_exclude_tags")
            )
        sync_device_tags = self._normalize_tag_values(
            self.cleaned_data.get("sync_device_tags")
        )
        if not sync_device_tags:
            sync_device_tags = self._normalize_tag_values(
                self._bound_tag_values("sync_device_tags")
            )
        self.instance.parameters = {
            "username": self.cleaned_data.get("username")
            or existing_parameters.get("username")
            or "",
            "password": self.cleaned_data.get("password")
            or existing_parameters.get("password")
            or "",
            "verify": (
                True
                if source_type == ForwardSourceDeploymentChoices.SAAS
                else self.cleaned_data.get("verify", True)
            ),
            "timeout": self.cleaned_data.get("timeout")
            or existing_parameters.get("timeout")
            or DEFAULT_FORWARD_API_TIMEOUT_SECONDS,
            "nqe_page_size": self.cleaned_data.get("nqe_page_size")
            or existing_parameters.get("nqe_page_size")
            or DEFAULT_NQE_PAGE_SIZE,
            "query_fetch_concurrency": self.cleaned_data.get("query_fetch_concurrency")
            or existing_parameters.get("query_fetch_concurrency")
            or DEFAULT_QUERY_FETCH_CONCURRENCY,
            "api_requests_per_minute": (
                self.cleaned_data.get("api_requests_per_minute")
                if self.cleaned_data.get("api_requests_per_minute") is not None
                else (
                    existing_parameters.get("api_requests_per_minute")
                    if existing_parameters.get("api_requests_per_minute")
                    not in ("", None)
                    else self._default_api_requests_per_minute(source_type)
                )
            ),
            "nqe_fetch_all_max_pages": self.cleaned_data.get("nqe_fetch_all_max_pages")
            or existing_parameters.get("nqe_fetch_all_max_pages")
            or DEFAULT_NQE_FETCH_ALL_MAX_PAGES,
            "nqe_identical_full_page_streak_limit": self.cleaned_data.get(
                "nqe_identical_full_page_streak_limit"
            )
            or existing_parameters.get("nqe_identical_full_page_streak_limit")
            or DEFAULT_NQE_IDENTICAL_FULL_PAGE_STREAK_LIMIT,
            "query_diagnostics_enabled": bool(
                self.cleaned_data.get(
                    "query_diagnostics_enabled", DEFAULT_QUERY_DIAGNOSTICS_ENABLED
                )
            ),
            "nqe_async_poll_interval_seconds": (
                self.cleaned_data.get("nqe_async_poll_interval_seconds")
                if self.cleaned_data.get("nqe_async_poll_interval_seconds") is not None
                else (
                    existing_parameters.get("nqe_async_poll_interval_seconds")
                    if existing_parameters.get("nqe_async_poll_interval_seconds")
                    not in ("", None)
                    else DEFAULT_NQE_ASYNC_POLL_INTERVAL_SECONDS
                )
            ),
            "nqe_async_max_polls": self.cleaned_data.get("nqe_async_max_polls")
            or existing_parameters.get("nqe_async_max_polls")
            or DEFAULT_NQE_ASYNC_MAX_POLLS,
            "pushdown_fallback_warn_rate": (
                self.cleaned_data.get("pushdown_fallback_warn_rate")
                if self.cleaned_data.get("pushdown_fallback_warn_rate") is not None
                else (
                    existing_parameters.get("pushdown_fallback_warn_rate")
                    if existing_parameters.get("pushdown_fallback_warn_rate")
                    not in ("", None)
                    else DEFAULT_PUSHDOWN_FALLBACK_WARN_RATE
                )
            ),
            "pushdown_runtime_fallback_warn_share": (
                self.cleaned_data.get("pushdown_runtime_fallback_warn_share")
                if self.cleaned_data.get("pushdown_runtime_fallback_warn_share")
                is not None
                else (
                    existing_parameters.get("pushdown_runtime_fallback_warn_share")
                    if existing_parameters.get("pushdown_runtime_fallback_warn_share")
                    not in ("", None)
                    else DEFAULT_PUSHDOWN_RUNTIME_FALLBACK_WARN_SHARE
                )
            ),
            "pushdown_diff_warn_ratio": (
                self.cleaned_data.get("pushdown_diff_warn_ratio")
                if self.cleaned_data.get("pushdown_diff_warn_ratio") is not None
                else (
                    existing_parameters.get("pushdown_diff_warn_ratio")
                    if existing_parameters.get("pushdown_diff_warn_ratio")
                    not in ("", None)
                    else DEFAULT_PUSHDOWN_DIFF_WARN_RATIO
                )
            ),
            "network_id": self.cleaned_data.get("network_id") or "",
            "device_tag_include_tags": include_tags,
            "device_tag_exclude_tags": exclude_tags,
            "device_tag_include_match": (
                self.cleaned_data.get("device_tag_include_match") or "any"
            ),
            "device_tag_filter_mode": (
                self.cleaned_data.get("device_tag_filter_mode") or "local"
            ),
            "device_tag_prune_out_of_scope": bool(
                self.cleaned_data.get("device_tag_prune_out_of_scope")
            ),
            "device_tag_prune_absence_runs": _quarantine_threshold(
                self.cleaned_data.get("device_tag_prune_absence_runs"),
                DEFAULT_PRUNE_ABSENCE_RUNS,
            ),
            "device_tag_prune_absence_hours": _quarantine_threshold(
                self.cleaned_data.get("device_tag_prune_absence_hours"),
                DEFAULT_PRUNE_ABSENCE_HOURS,
            ),
            "apply_device_scope_tags": bool(
                self.cleaned_data.get("apply_device_scope_tags")
            ),
            "sync_device_tags": sync_device_tags,
            "sync_endpoints": bool(self.cleaned_data.get("sync_endpoints")),
            "config_backup_data_source": (
                self.cleaned_data["config_backup_data_source"].pk
                if self.cleaned_data.get("config_backup_data_source")
                else None
            ),
            "config_backup_include_unmanaged": bool(
                self.cleaned_data.get("config_backup_include_unmanaged")
            ),
            "config_backup_path_prefix": (
                self.cleaned_data.get("config_backup_path_prefix")
                or DEFAULT_CONFIG_BACKUP_PATH_PREFIX
            ),
            "sync_generic_endpoints": bool(
                self.cleaned_data.get("sync_generic_endpoints")
            ),
            "sync_vmware": bool(self.cleaned_data.get("sync_vmware")),
            "sync_kubernetes": bool(self.cleaned_data.get("sync_kubernetes")),
            "scope_endpoints_by_include_tags": bool(
                self.cleaned_data.get("scope_endpoints_by_include_tags")
            ),
            # This dict replaces the saved parameters, so a key left out is lost:
            # `enable_predict` was missing, which turned the option off on every save.
            "enable_predict": bool(self.cleaned_data.get("enable_predict")),
        }
        site_rules = self._site_rules_to_save(self.cleaned_data, existing_parameters)
        if site_rules:
            self.instance.parameters["site_rules"] = site_rules
        self.instance.status = ForwardSourceStatusChoices.NEW
        return super().save(*args, **kwargs)


class ForwardSourceBulkEditForm(NetBoxModelBulkEditForm):
    comments = CommentField()
    type = forms.ChoiceField(
        choices=add_blank_choice(ForwardSourceDeploymentChoices),
        required=False,
        initial="",
    )
    tenant = DynamicModelChoiceField(queryset=Tenant.objects.all(), required=False)

    model = ForwardSource
    fields = (
        "tenant",
        "type",
        "url",
        "description",
        "comments",
    )


class ForwardIngestionMergeForm(ConfirmationForm):
    remove_branch = forms.BooleanField(
        initial=True,
        required=False,
        label="Remove branch",
        help_text="Leave unchecked to keep the branch for inspection or rollback.",
    )


class ForwardValidationRunForceAllowForm(ConfirmationForm):
    reason = forms.CharField(
        label="Reason",
        widget=forms.Textarea(attrs={"rows": 4}),
        help_text="Record why the blocked validation run is being accepted.",
    )


def _sync_row_busy(instance):
    """A sentence when a running job holds this sync's row, else ``""``.

    Saving the sync updates its row. A job that holds the row (a post-sync step,
    a merge) makes that UPDATE wait, and a wait longer than the gateway allows
    loses the save behind a 504 with nothing on screen. Checking with NOWAIT
    turns that into an immediate, readable refusal."""
    from django.db import DatabaseError
    from django.db import transaction

    if not getattr(instance, "pk", None):
        return ""
    try:
        with transaction.atomic():
            ForwardSync.objects.select_for_update(nowait=True, no_key=True).filter(
                pk=instance.pk
            ).exists()
    except DatabaseError:
        return (
            "This sync is busy: a running job (a sync, merge or post-sync step) "
            "holds it, so the change could not be saved. Nothing was changed. "
            "Save again when the job finishes; the Jobs tab shows it."
        )
    return ""


class ForwardSyncForm(NetBoxModelForm):
    source = forms.ModelChoiceField(
        queryset=ForwardSource.objects.all(),
        required=True,
        label="Forward Source",
        widget=HTMXSelect(),
    )
    auto_merge = forms.BooleanField(
        required=False,
        label="Auto merge",
        initial=True,
        help_text=(
            "Automatically merge the native sync branch after staging. "
            "Leave unchecked to pause for review before the merge."
        ),
    )
    enable_bulk_orm = forms.BooleanField(
        required=False,
        label="Use safe bulk ORM models",
        help_text=(
            "Use the parity-tested bulk ORM apply engine for eligible low-risk "
            "models. Models with dependency, relationship, IPAM hierarchy, or "
            "plugin-specific contracts remain on the adapter path."
        ),
    )
    enable_fast_baseline_load = forms.BooleanField(
        required=False,
        initial=False,
        label="Use fast first-baseline load",
        help_text=(
            "Exact-version, first-full-snapshot opt-in for an empty NetBox. "
            "It omits branch review, per-row audit evidence, and branch "
            "rollback, so a bad first load cannot be unwound - verify a "
            "database backup before enabling it. Only use it on a NetBox with "
            "no inventory of its own, and leave it off for every run after the "
            "first."
        ),
    )
    require_fast_baseline_eligibility = forms.BooleanField(
        required=False,
        initial=False,
        label="Abort unless the fast baseline is eligible",
        help_text=(
            "Use the fetched workload once for the locked eligibility proof and "
            "direct load. If the proof fails, abort before creating an ingestion, "
            "branch, or target row instead of falling back to branch staging."
        ),
    )
    enable_copy_sql = forms.BooleanField(
        required=False,
        label="Use experimental COPY/SQL for MAC addresses",
        initial=DEFAULT_ENABLE_COPY_SQL_FOR_NEW_SYNCS,
        help_text=(
            "Opt in to the exact-version, branch-only COPY/SQL engine for "
            "dcim.macaddress. Unsupported runtimes fail closed to the existing engine."
        ),
    )
    copy_sql_kill_switches = forms.MultipleChoiceField(
        required=False,
        label="COPY/SQL model kill switches",
        choices=(("dcim.macaddress", "dcim.macaddress"),),
        widget=forms.CheckboxSelectMultiple,
        help_text="Force an allowlisted model back to its existing apply engine.",
    )
    set_primary_ip_from_mgmt_tag = forms.BooleanField(
        required=False,
        label="Set primary IP from Mgmt_ tag",
        help_text=(
            "When a Forward device carries a `Mgmt_<interface>` tag (e.g. "
            "`Mgmt_Vl211`), set the device's primary IP to the address on that "
            "interface (e.g. Vlan211). Off by default."
        ),
    )
    set_primary_ip_from_forward_management_ip = forms.BooleanField(
        required=False,
        label="Fall back to Forward's management IP",
        help_text=(
            "For a device with no `Mgmt_<interface>` tag, set its primary IP to "
            "the single management address Forward records for it, but only if "
            "that exact address is already on one of the device's interfaces. "
            "Devices with a `Mgmt_` tag, several management addresses, or an "
            "address on no interface are left alone. On for a new sync, unchanged "
            "for an existing one."
        ),
    )
    give_contexts_their_own_management_ip = forms.BooleanField(
        required=False,
        label="Give firewall contexts their own copy of a shared management IP",
        help_text=(
            "A virtual firewall context reports its chassis's management address, "
            "and NetBox allows one primary-IP owner per address object, so only "
            "one of them gets the primary IP. With this on, each context whose "
            "only management address is held by another device gets its own copy "
            "of that address on its own interface of the same name, marked "
            "Anycast (NetBox allows duplicate addresses only when every copy has "
            "a shared role) and tagged `forward-context-copy`, and that copy is "
            "its primary IP. Needs the management-IP fallback above. On for a "
            "new sync, unchanged for an existing one."
        ),
    )
    add_management_interface = forms.BooleanField(
        required=False,
        label="Add a management interface for an address no interface carries",
        help_text=(
            "Forward records some devices' management address on none of their "
            "interfaces: a Palo Alto's management port, a FortiGate modeled with "
            "no interfaces, a Fortinet vdom with no mgmt interface. NetBox sets a "
            "primary IP only from an address on one of the device's interfaces, "
            "so those devices get none. With this on, such a device gets a "
            "virtual, management-only interface (mgmt, or the name of the "
            "chassis interface that holds the address) tagged "
            "`forward-management-interface`, carrying the address as its primary "
            "IP. An interface of that name the sync did not add is never used. "
            "Needs the management-IP fallback above. On for a new sync, "
            "unchanged for an existing one."
        ),
    )
    diff_fallback_mode = forms.ChoiceField(
        choices=tuple(
            (value, label)
            for value, label, _color in ForwardDiffFallbackModeChoices.CHOICES
        ),
        required=False,
        label="Diff fallback mode",
        help_text=(
            "Allow full-query fallback when diff execution cannot run, or require "
            "diff-only execution once a baseline exists."
        ),
    )
    snapshot_id = forms.ChoiceField(
        required=False,
        label="Snapshot",
        choices=(),
        widget=APISelect(api_url="/api/plugins/forward/sync/available-snapshots/"),
        help_text="Choose a specific snapshot or leave the default `latestProcessed` selection.",
    )
    scheduled = forms.DateTimeField(
        required=False,
        widget=DateTimePicker(),
        label="Schedule at",
    )
    interval = forms.IntegerField(
        required=False,
        min_value=1,
        label="Recurs every",
        widget=NumberWithOptions(options=JobIntervalChoices),
    )
    drift_policy = forms.ModelChoiceField(
        queryset=ForwardDriftPolicy.objects.all(),
        required=False,
        label="Drift policy",
        help_text="Optional validation policy applied before branch creation.",
    )
    webhook_secret = forms.CharField(
        required=False,
        label="Webhook secret",
        widget=forms.PasswordInput(render_value=True),
        help_text=(
            "Shared secret for the push-triggered sync endpoint "
            "(POST /api/plugins/forward/sync/<id>/webhook/ with the "
            "X-Forward-Webhook-Secret header, or ?secret= for senders that "
            "cannot set headers). Leave empty to disable the webhook endpoint. "
            "Use a long random value; an already-running sync is not re-queued."
        ),
    )
    validation_schedule_interval = forms.IntegerField(
        required=False,
        min_value=1,
        label="Recurring validation (minutes)",
        help_text=(
            "Run query validation on a standing schedule every N minutes. "
            "Blank disables. The first run starts on save; the schedule "
            "self-heals after worker restarts."
        ),
    )
    preview_schedule_interval = forms.IntegerField(
        required=False,
        min_value=60,
        label="Recurring dependency preview (minutes)",
        help_text=(
            "Refresh the dependency preview on a standing schedule every N "
            "minutes (minimum 60 — it is a full live dry-run; daily or less "
            "is recommended on large fabrics). Blank disables."
        ),
    )

    class Meta:
        model = ForwardSync
        fields = ("name", "source", "drift_policy", "tags", "scheduled", "interval")

    def __init__(self, *args, **kwargs):
        initial = kwargs.get("initial", {}).copy()
        for name, value in initial.items():
            if (
                name in self.base_fields
                and isinstance(self.base_fields[name], forms.BooleanField)
                and isinstance(value, list)
                and len(value) > 1
            ):
                initial[name] = value[-1]
        kwargs["initial"] = initial
        super().__init__(*args, **kwargs)
        # What is stored now, before `clean()` replaces `instance.parameters`
        # with the submitted values: the primary-IP marker compares against this.
        self._stored_parameters = dict(self.instance.parameters or {})
        parameters = self.instance.parameters or {}
        self.fields["auto_merge"].initial = parameters.get("auto_merge", True)
        self.fields["enable_bulk_orm"].initial = parameters.get(
            "enable_bulk_orm",
            DEFAULT_ENABLE_BULK_ORM_FOR_NEW_SYNCS,
        )
        self.fields["enable_fast_baseline_load"].initial = parameters.get(
            "enable_fast_baseline_load",
            False,
        )
        self.fields["require_fast_baseline_eligibility"].initial = parameters.get(
            "require_fast_baseline_eligibility",
            False,
        )
        self.fields["enable_copy_sql"].initial = parameters.get(
            "enable_copy_sql",
            DEFAULT_ENABLE_COPY_SQL_FOR_NEW_SYNCS,
        )
        self.fields["copy_sql_kill_switches"].initial = parameters.get(
            "copy_sql_kill_switches", []
        )
        self.fields["set_primary_ip_from_mgmt_tag"].initial = parameters.get(
            "set_primary_ip_from_mgmt_tag",
            False,
        )
        # A new sync starts with every device getting a primary IP: the
        # management-IP fallback, the per-context copy and the management
        # interface. They were off by default and a customer's checklist showed
        # hundreds of devices with none until each was found and turned on. An
        # existing sync keeps what it stored, so editing one never switches
        # anything on.
        new_sync = self.instance.pk is None
        self.fields["set_primary_ip_from_forward_management_ip"].initial = (
            parameters.get("set_primary_ip_from_forward_management_ip", new_sync)
        )
        self.fields["give_contexts_their_own_management_ip"].initial = parameters.get(
            "give_contexts_their_own_management_ip", new_sync
        )
        self.fields["add_management_interface"].initial = parameters.get(
            "add_management_interface", new_sync
        )
        self.fields["diff_fallback_mode"].initial = parameters.get(
            "diff_fallback_mode",
            ForwardDiffFallbackModeChoices.ALLOW_FALLBACK,
        )
        self.fields["webhook_secret"].initial = parameters.get("webhook_secret", "")
        self.fields["validation_schedule_interval"].initial = (
            parameters.get("validation_schedule_interval") or None
        )
        self.fields["preview_schedule_interval"].initial = (
            parameters.get("preview_schedule_interval") or None
        )
        selected_snapshot_id = (
            self.data.get("snapshot_id")
            if self.is_bound
            else (parameters.get("snapshot_id") or LATEST_PROCESSED_SNAPSHOT)
        )
        _configure_api_select(
            self.fields["snapshot_id"].widget, {"source_id": "$source"}
        )
        self.fields["snapshot_id"].initial = selected_snapshot_id
        self.fields["snapshot_id"].choices = _snapshot_selected_choice(
            selected_snapshot_id
        )
        configured_models = forward_configured_models()
        for model_string in configured_models:
            self.fields[model_string] = forms.BooleanField(
                required=False,
                initial=parameters.get(
                    model_string,
                    model_string not in FORWARD_OPTIONAL_MODELS,
                ),
                # The break opportunity lets a long model name wrap on a phone.
                label=format_html("{}.<wbr>{}", *model_string.split(".", 1)),
            )

        self.fieldsets = [
            FieldSet("name", "source", "drift_policy", name="Forward Sync"),
            FieldSet("snapshot_id", name="Snapshot"),
            FieldSet(*configured_models, name="Model Selection"),
            FieldSet(
                "auto_merge",
                "enable_bulk_orm",
                "enable_fast_baseline_load",
                "require_fast_baseline_eligibility",
                "enable_copy_sql",
                "copy_sql_kill_switches",
                "set_primary_ip_from_mgmt_tag",
                "set_primary_ip_from_forward_management_ip",
                "give_contexts_their_own_management_ip",
                "add_management_interface",
                "diff_fallback_mode",
                "scheduled",
                "interval",
                "webhook_secret",
                name="Execution",
            ),
            FieldSet(
                "validation_schedule_interval",
                "preview_schedule_interval",
                name="Standing Schedules",
            ),
            FieldSet("tags", name="Tags"),
        ]

    def clean(self):
        super().clean()
        cleaned = dict(self.cleaned_data)
        if cleaned.get("scheduled") and cleaned["scheduled"] < local_now():
            raise forms.ValidationError("Scheduled time must be in the future.")
        if cleaned.get("interval") and not cleaned.get("scheduled"):
            cleaned["scheduled"] = local_now()
        busy = _sync_row_busy(self.instance)
        if busy:
            raise forms.ValidationError(busy)
        if cleaned.get("give_contexts_their_own_management_ip") and not cleaned.get(
            "set_primary_ip_from_forward_management_ip"
        ):
            self.add_error(
                "give_contexts_their_own_management_ip",
                "Needs the management-IP fallback: the copy is made for a device "
                "whose Forward management address another device holds.",
            )
        if cleaned.get("add_management_interface") and not cleaned.get(
            "set_primary_ip_from_forward_management_ip"
        ):
            self.add_error(
                "add_management_interface",
                "Needs the management-IP fallback: the interface carries the "
                "management address Forward records for the device.",
            )
        source = cleaned.get("source")
        network_id = (source.parameters or {}).get("network_id") if source else None
        if not network_id:
            raise forms.ValidationError(
                "Set a network on the source before creating the sync."
            )
        snapshot_id = cleaned.get("snapshot_id") or LATEST_PROCESSED_SNAPSHOT
        self.fields["snapshot_id"].choices = _snapshot_selected_choice(snapshot_id)
        dynamic_snapshot_selectors = {
            LATEST_PROCESSED_SNAPSHOT,
            LATEST_COLLECTED_SNAPSHOT,
        }
        if source and snapshot_id not in dynamic_snapshot_selectors:
            snapshot_ids = {
                snapshot["id"]
                for snapshot in get_snapshots(source.get_client(), network_id)
            }
            if snapshot_id not in snapshot_ids:
                raise forms.ValidationError(
                    "Selected snapshot is not available for the source network."
                )
        enabled_model_strings = [
            model_string
            for model_string in forward_configured_models()
            if cleaned.get(model_string, False)
        ]
        if not enabled_model_strings:
            raise forms.ValidationError("Select at least one NetBox model to sync.")
        # NQE maps are global, not per sync, so the checkbox cannot enable one;
        # say at save time exactly what the run would fail with otherwise.
        for model_string in models_without_query_specs(
            enabled_model_strings, self.instance.get_maps()
        ):
            self.add_error(model_string, missing_query_specs_message(model_string))
        if cleaned.get("require_fast_baseline_eligibility") and not cleaned.get(
            "enable_fast_baseline_load"
        ):
            raise forms.ValidationError(
                "Requiring fast-baseline eligibility also requires enabling the "
                "fast first-baseline load."
            )
        parameters = {
            "auto_merge": cleaned.get("auto_merge", False),
            "snapshot_id": snapshot_id,
            "enable_bulk_orm": bool(cleaned.get("enable_bulk_orm", False)),
            "enable_fast_baseline_load": bool(
                cleaned.get("enable_fast_baseline_load", False)
            ),
            "require_fast_baseline_eligibility": bool(
                cleaned.get("require_fast_baseline_eligibility", False)
            ),
            "enable_copy_sql": bool(cleaned.get("enable_copy_sql", False)),
            "copy_sql_kill_switches": list(cleaned.get("copy_sql_kill_switches") or []),
            "set_primary_ip_from_mgmt_tag": bool(
                cleaned.get("set_primary_ip_from_mgmt_tag", False)
            ),
            "set_primary_ip_from_forward_management_ip": bool(
                cleaned.get("set_primary_ip_from_forward_management_ip", False)
            ),
            "give_contexts_their_own_management_ip": bool(
                cleaned.get("give_contexts_their_own_management_ip", False)
            ),
            "add_management_interface": bool(
                cleaned.get("add_management_interface", False)
            ),
            "diff_fallback_mode": cleaned.get("diff_fallback_mode")
            or ForwardDiffFallbackModeChoices.ALLOW_FALLBACK,
            "webhook_secret": str(cleaned.get("webhook_secret") or ""),
            "validation_schedule_interval": int(
                cleaned.get("validation_schedule_interval") or 0
            ),
            "preview_schedule_interval": int(
                cleaned.get("preview_schedule_interval") or 0
            ),
        }
        for model_string in forward_configured_models():
            parameters[model_string] = cleaned.get(model_string, False)
        self.instance.parameters = parameters
        self.instance.auto_merge = cleaned.get("auto_merge", False)
        return cleaned

    def save(self, *args, **kwargs):
        parameters = {
            "auto_merge": self.cleaned_data.get("auto_merge", False),
            "snapshot_id": self.cleaned_data.get("snapshot_id")
            or LATEST_PROCESSED_SNAPSHOT,
            "enable_bulk_orm": bool(self.cleaned_data.get("enable_bulk_orm", False)),
            "enable_fast_baseline_load": bool(
                self.cleaned_data.get("enable_fast_baseline_load", False)
            ),
            "require_fast_baseline_eligibility": bool(
                self.cleaned_data.get("require_fast_baseline_eligibility", False)
            ),
            "enable_copy_sql": bool(self.cleaned_data.get("enable_copy_sql", False)),
            "copy_sql_kill_switches": list(
                self.cleaned_data.get("copy_sql_kill_switches") or []
            ),
            "set_primary_ip_from_mgmt_tag": bool(
                self.cleaned_data.get("set_primary_ip_from_mgmt_tag", False)
            ),
            "set_primary_ip_from_forward_management_ip": bool(
                self.cleaned_data.get(
                    "set_primary_ip_from_forward_management_ip", False
                )
            ),
            "give_contexts_their_own_management_ip": bool(
                self.cleaned_data.get("give_contexts_their_own_management_ip", False)
            ),
            "add_management_interface": bool(
                self.cleaned_data.get("add_management_interface", False)
            ),
            "diff_fallback_mode": self.cleaned_data.get("diff_fallback_mode")
            or ForwardDiffFallbackModeChoices.ALLOW_FALLBACK,
            "webhook_secret": str(self.cleaned_data.get("webhook_secret") or ""),
            "validation_schedule_interval": int(
                self.cleaned_data.get("validation_schedule_interval") or 0
            ),
            "preview_schedule_interval": int(
                self.cleaned_data.get("preview_schedule_interval") or 0
            ),
        }
        for model_string in forward_configured_models():
            parameters[model_string] = self.cleaned_data.get(model_string, False)
        # The primary-IP step runs only in a run's branch stage, which a run with
        # no Forward changes skips. Changing one of its settings must therefore
        # make the next run stage it, or "turn it on and run the sync" does
        # nothing until Forward data happens to change. The marker is set here and
        # cleared by the executor once the step has run.
        if overlay_rerun_needed(self._stored_parameters, parameters):
            parameters["overlay_rerun_pending"] = True
        self.instance.parameters = parameters
        self.instance.auto_merge = self.cleaned_data.get("auto_merge", False)
        self.instance.status = ForwardSyncStatusChoices.NEW
        instance = super().save(*args, **kwargs)
        # Make the enqueued Job rows match the stored schedule intent
        # (creates, replaces, or cancels the standing schedules).
        from .utilities.sync_facade import reconcile_standing_schedules

        reconcile_standing_schedules(instance)
        return instance


class ForwardSyncBulkEditForm(NetBoxModelBulkEditForm):
    model = ForwardSync
    fields = ("scheduled", "interval")


class ForwardNQEMapForm(NetBoxModelForm):
    query_mode = forms.ChoiceField(
        choices=FORWARD_NQE_QUERY_MODE_CHOICES,
        required=False,
        initial="query_id",
        label="Query Definition Mode",
        help_text=(
            "Use a published query ID for durable execution, or store raw NQE "
            "text in NetBox. Repository paths are supported for legacy rebinding."
        ),
    )
    query_source = forms.ModelChoiceField(
        queryset=ForwardSource.objects.all(),
        required=False,
        label="Forward Source for Query Lookup",
        help_text=(
            "Used only to populate Forward query selectors. Query choices are "
            "filtered by the selected NetBox model."
        ),
    )
    query_repository = forms.ChoiceField(
        choices=FORWARD_NQE_QUERY_REPOSITORY_CHOICES,
        required=False,
        initial="org",
        label="Query Repository",
        help_text="Select Org Repository for custom queries or Forward Library for built-in Forward queries.",
    )
    query_folder = forms.ChoiceField(
        required=False,
        label="Query Folder",
        choices=(),
        widget=APISelect(
            api_url="/api/plugins/forward/nqe-map/available-query-folders/"
        ),
        help_text="Optional folder filter for the query selector.",
    )
    query_id = forms.ChoiceField(
        required=False,
        label="Direct Query ID",
        choices=(),
        widget=APISelect(api_url="/api/plugins/forward/nqe-map/available-queries/"),
        help_text=(
            "Org-specific published Forward query ID. Query choices are "
            "filtered by the selected NetBox model. Folder moves do not change "
            "the binding."
        ),
    )
    query_path = forms.ChoiceField(
        required=False,
        label="Query Path",
        choices=(),
        widget=APISelect(api_url="/api/plugins/forward/nqe-map/available-queries/"),
        help_text=(
            "Legacy repository-path binding used to discover and save the "
            "corresponding query ID. Query choices are filtered by the selected "
            "NetBox model."
        ),
    )
    query = forms.CharField(
        required=False,
        label="Query",
        help_text="Use this for raw NQE text. Leave `Query ID` blank when `Query` is set.",
        widget=forms.Textarea(attrs={"class": "font-monospace", "rows": 10}),
    )
    commit_id = forms.ChoiceField(
        required=False,
        label="Commit ID",
        choices=(),
        widget=APISelect(
            api_url="/api/plugins/forward/nqe-map/available-query-commits/"
        ),
        help_text="Optional published query revision. Leave blank to use the latest committed revision.",
    )

    class Meta:
        model = ForwardNQEMap
        fields = (
            "name",
            "netbox_model",
            "query_id",
            "query_repository",
            "query_path",
            "query",
            "commit_id",
            "enabled",
            "weight",
        )

    fieldsets = (
        FieldSet("name", "netbox_model", name="NQE Map"),
        FieldSet(
            "query_mode",
            "query_source",
            "query_repository",
            "query_folder",
            "query_path",
            "query_id",
            "commit_id",
            "query",
            "enabled",
            "weight",
            name="Query Definition",
        ),
    )

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        selected_query_mode = (
            self.data.get("query_mode")
            if self.is_bound
            else (
                "query_id"
                if getattr(self.instance, "query_id", "")
                else (
                    "query_path"
                    if getattr(self.instance, "query_path", "")
                    else (
                        "query" if getattr(self.instance, "query", "") else "query_id"
                    )
                )
            )
        )
        selected_repository = (
            self.data.get("query_repository")
            if self.is_bound
            else (
                getattr(self.instance, "query_repository", "")
                or (
                    "fwd"
                    if str(getattr(self.instance, "query_id", "")).startswith("FQ_")
                    else "org"
                )
            )
        )
        selected_folder = self.data.get("query_folder") if self.is_bound else "/"
        selected_query_path = (
            self.data.get("query_path")
            if self.is_bound
            else getattr(self.instance, "query_path", "")
        )
        selected_query_id = (
            self.data.get("query_id")
            if self.is_bound
            else getattr(self.instance, "query_id", "")
        )
        selected_commit_id = (
            self.data.get("commit_id")
            if self.is_bound
            else getattr(self.instance, "commit_id", "")
        )
        self.fields["query_mode"].initial = selected_query_mode
        self.fields["query_repository"].initial = selected_repository
        self.fields["query_folder"].choices = _selected_choice(selected_folder)
        self.fields["query_path"].choices = _selected_choice(selected_query_path)
        self.fields["query_id"].choices = _selected_choice(selected_query_id)
        self.fields["commit_id"].choices = _selected_choice(selected_commit_id)
        _configure_api_select(
            self.fields["query_folder"].widget,
            {
                "source_id": "$query_source",
                "repository": "$query_repository",
            },
        )
        _configure_api_select(
            self.fields["query_path"].widget,
            {
                "source_id": "$query_source",
                "repository": "$query_repository",
                "directory": "$query_folder",
                "value_mode": "path",
                "model_string": "$netbox_model",
            },
        )
        _configure_api_select(
            self.fields["query_id"].widget,
            {
                "source_id": "$query_source",
                "repository": "$query_repository",
                "directory": "$query_folder",
                "value_mode": "query_id",
                "model_string": "$netbox_model",
            },
        )
        _configure_api_select(
            self.fields["commit_id"].widget,
            {
                "source_id": "$query_source",
                "repository": "$query_repository",
                "query_path": "$query_path",
                "query_id": "$query_id",
            },
        )
        if not self.is_bound:
            first_source = user_visible(ForwardSource.objects.order_by("pk")).first()
            if first_source is not None:
                self.fields["query_source"].initial = first_source.pk

    def clean(self):
        cleaned = super().clean() or self.cleaned_data
        query_id = (cleaned.get("query_id") or "").strip()
        query_path = (cleaned.get("query_path") or "").strip()
        query_repository = (cleaned.get("query_repository") or "").strip()
        query = (cleaned.get("query") or "").strip()
        query_mode = cleaned.get("query_mode") or (
            "query_path" if query_path else ("query_id" if query_id else "query")
        )
        if query_mode == "query_path":
            if not query_path:
                self.add_error("query_path", "Select a Forward query path.")
            if not query_repository:
                cleaned["query_repository"] = "org"
            cleaned["query_id"] = ""
            cleaned["query"] = ""
        elif query_mode == "query_id":
            if not query_id:
                self.add_error("query_id", "Select a published Forward query.")
            cleaned["query_path"] = ""
            cleaned["query"] = ""
        elif query_mode == "query":
            if not query:
                self.add_error("query", "Enter raw NQE query text.")
            cleaned["query_id"] = ""
            cleaned["query_repository"] = ""
            cleaned["query_path"] = ""
            cleaned["commit_id"] = ""
        return cleaned


class ForwardNQEMapBulkEditForm(NetBoxModelBulkEditForm):
    query_bulk_operation = forms.ChoiceField(
        choices=FORWARD_NQE_BULK_QUERY_OPERATION_CHOICES,
        required=False,
        label="Query Bulk Operation",
        help_text=(
            "Repository selection resolves and saves each published query ID. "
            "The selected path remains display metadata only. Enable commit "
            "pinning only when a fixed revision is required."
        ),
    )
    bind_query_source = forms.ModelChoiceField(
        queryset=ForwardSource.objects.all(),
        required=False,
        label="Forward Source for Query Lookup",
        help_text=(
            "Choose the Forward source used to read the repository folder and "
            "validate the repository paths selected for these maps."
        ),
    )
    bind_query_repository = forms.ChoiceField(
        choices=FORWARD_NQE_QUERY_REPOSITORY_CHOICES,
        required=False,
        initial="org",
        label="Query Repository",
        help_text="Repository containing the committed Forward NetBox query folder.",
    )
    bind_query_folder = forms.ChoiceField(
        required=False,
        label="Repository Folder",
        choices=(),
        widget=APISelect(
            api_url="/api/plugins/forward/nqe-map/available-query-folders/"
        ),
        help_text=(
            "Folder containing the committed query set. For customer-published "
            "Forward NetBox queries, select `/forward_netbox_validation`; the "
            "selectors below bind paths from that folder, not static query IDs."
        ),
    )
    bind_pin_commit = forms.BooleanField(
        required=False,
        label="Pin current commit",
        help_text="Store the current query commit ID instead of resolving latest at sync time.",
    )
    publish_overwrite = forms.BooleanField(
        required=False,
        label="Overwrite existing repository queries",
        help_text="Update existing Org Repository query files before committing. Leave disabled to publish only missing files and still bind selected maps to existing paths.",
    )
    publish_commit_message = forms.CharField(
        required=False,
        label="Commit message",
        initial="Publish Forward NetBox NQE maps",
        help_text="Commit title for Forward Org Repository writes. Requires Forward Network Operator or equivalent NQE-library write permission on the selected source.",
    )
    enabled = forms.NullBooleanField(required=False, label="Enabled")
    model = ForwardNQEMap
    fields = (
        "query_bulk_operation",
        "bind_query_source",
        "bind_query_repository",
        "bind_query_folder",
        "bind_pin_commit",
        "publish_overwrite",
        "publish_commit_message",
        "enabled",
    )

    fieldsets = (
        FieldSet(
            "query_bulk_operation",
            "bind_query_source",
            "bind_query_repository",
            "bind_query_folder",
            "bind_pin_commit",
            "publish_overwrite",
            "publish_commit_message",
            name="Bulk Query Reference",
        ),
        FieldSet(name="Map Query Path Choices"),
        FieldSet("enabled", name="Map State"),
    )

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.selected_query_path_fields = []
        selected_folder = self.data.get("bind_query_folder") if self.is_bound else "/"
        self.fields["bind_query_folder"].choices = _selected_choice(selected_folder)
        _configure_api_select(
            self.fields["bind_query_folder"].widget,
            {
                "source_id": "$bind_query_source",
                "repository": "$bind_query_repository",
            },
        )
        selected_maps = self._selected_maps()
        for query_map in selected_maps:
            field_name = self.query_path_field_name(query_map.pk)
            existing_query_path = getattr(query_map, "query_path", "")
            selected_query_path = (
                self.data.get(field_name) if self.is_bound else existing_query_path
            )
            self.fields[field_name] = forms.ChoiceField(
                required=False,
                label=f"{query_map.name} ({query_map.model_string})",
                choices=_selected_choice(selected_query_path),
                initial=existing_query_path,
                widget=APISelect(
                    api_url="/api/plugins/forward/nqe-map/available-queries/"
                ),
                help_text=(
                    "Select a published query for this NetBox map. Saving resolves "
                    "and stores its query ID; the path remains location metadata. "
                    "Leave blank to keep this map unchanged."
                ),
            )
            _configure_api_select(
                self.fields[field_name].widget,
                {
                    "source_id": "$bind_query_source",
                    "repository": "$bind_query_repository",
                    "directory": "$bind_query_folder",
                    "value_mode": "path",
                    "model_string": query_map.model_string,
                },
            )
            self.selected_query_path_fields.append(field_name)

        self.fieldsets = (
            FieldSet(
                "query_bulk_operation",
                "bind_query_source",
                "bind_query_repository",
                "bind_query_folder",
                "bind_pin_commit",
                "publish_overwrite",
                "publish_commit_message",
                name="Bulk Query Reference",
            ),
            FieldSet(
                *self.selected_query_path_fields,
                name="Map Query Path Choices",
            ),
            FieldSet("enabled", name="Map State"),
        )

    @staticmethod
    def query_path_field_name(map_id):
        return f"bind_query_path_{map_id}"

    def _selected_maps(self):
        pk_values = []
        if self.is_bound:
            if hasattr(self.data, "getlist"):
                pk_values = self.data.getlist("pk")
            else:
                raw_pk_values = self.data.get("pk", [])
                pk_values = (
                    raw_pk_values
                    if isinstance(raw_pk_values, (list, tuple))
                    else [raw_pk_values]
                )
        else:
            initial_pk = self.initial.get("pk", [])
            pk_values = [getattr(value, "pk", value) for value in initial_pk]
        pk_values = [pk for pk in pk_values if str(pk).isdigit()]
        if not pk_values:
            return ForwardNQEMap.objects.none()
        return ForwardNQEMap.objects.filter(pk__in=pk_values).select_related(
            "netbox_model"
        )

    def selected_query_paths_by_map_id(self):
        selected = {}
        for field_name in self.selected_query_path_fields:
            query_path = (self.cleaned_data.get(field_name) or "").strip()
            if not query_path:
                continue
            map_id = int(field_name.rsplit("_", 1)[-1])
            selected[map_id] = query_path
        return selected

    def get_query_bulk_operation(self):
        return self.cleaned_data.get("query_bulk_operation") or ""

    def has_query_binding_request(self):
        return self.get_query_bulk_operation() == "bind_query_path"

    def has_query_publish_request(self):
        return self.get_query_bulk_operation() == "publish_bundled_query_path"

    def has_query_restore_request(self):
        return self.get_query_bulk_operation() == "restore_raw_query"

    def clean(self):
        cleaned = super().clean() or self.cleaned_data
        query_bulk_operation = cleaned.get("query_bulk_operation") or ""
        bind_source = cleaned.get("bind_query_source")
        bind_folder = (cleaned.get("bind_query_folder") or "").strip()
        selected_query_paths = [
            (cleaned.get(field_name) or "").strip()
            for field_name in self.selected_query_path_fields
        ]
        has_query_path_selection = any(selected_query_paths)
        if not query_bulk_operation:
            return cleaned
        if query_bulk_operation == "restore_raw_query":
            return cleaned
        if query_bulk_operation == "publish_bundled_query_path":
            if not bind_source:
                self.add_error(
                    "bind_query_source",
                    "Select a Forward source for Org Repository publishing.",
                )
            if not bind_folder:
                self.add_error(
                    "bind_query_folder",
                    "Select the Org Repository folder to publish into.",
                )
            if cleaned.get("bind_query_repository") not in ("", "org"):
                self.add_error(
                    "bind_query_repository",
                    "Bundled query publishing writes only to the Forward Org Repository.",
                )
            if bind_source and not cleaned.get("bind_query_repository"):
                cleaned["bind_query_repository"] = "org"
            if not (cleaned.get("publish_commit_message") or "").strip():
                cleaned["publish_commit_message"] = "Publish Forward NetBox NQE maps"
            return cleaned
        if query_bulk_operation != "bind_query_path":
            self.add_error(
                "query_bulk_operation", "Select a valid query bulk operation."
            )
            return cleaned
        if bind_source and not bind_folder:
            self.add_error(
                "bind_query_folder",
                "Select a repository folder to bind selected maps.",
            )
        if (bind_folder or has_query_path_selection) and not bind_source:
            self.add_error(
                "bind_query_source",
                "Select a Forward source for query path binding.",
            )
        if has_query_path_selection and not bind_folder:
            self.add_error(
                "bind_query_folder",
                "Select the repository folder for the selected query paths.",
            )
        if bind_source and bind_folder and not has_query_path_selection:
            self.add_error(
                None,
                "Select at least one per-map repository query path to bind.",
            )
        if bind_source and not cleaned.get("bind_query_repository"):
            cleaned["bind_query_repository"] = "org"
        return cleaned


class ForwardDriftPolicyForm(NetBoxModelForm):
    class Meta:
        model = ForwardDriftPolicy
        fields = (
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

    fieldsets = (
        FieldSet("name", "enabled", "baseline_mode", name="Policy"),
        FieldSet(
            "require_processed_snapshot",
            "block_on_query_errors",
            "block_on_zero_rows",
            name="Blocking Checks",
        ),
        FieldSet(
            "max_deleted_objects",
            "max_deleted_percent",
            "block_on_row_shrink",
            "max_row_shrink_percent",
            name="Destructive Change Limits",
        ),
    )


class ForwardDriftPolicyBulkEditForm(NetBoxModelBulkEditForm):
    enabled = forms.NullBooleanField(required=False, label="Enabled")
    model = ForwardDriftPolicy
    fields = ("enabled",)


class ForwardChangeForm(NetBoxModelForm):
    """Author a change. State is NOT editable here.

    The workflow moves through `state_machine.check_transition`, which refuses
    with reasons; a form field would let an operator type their way past a gate
    that exists to stop exactly that.
    """

    class Meta:
        model = ForwardChange
        fields = (
            "ref",
            "title",
            "source",
            "requester",
            "priority",
            "summary",
            "branch",
            "window_start",
            "window_end",
            "description",
            "comments",
            "tags",
        )

    fieldsets = (
        FieldSet("ref", "title", "source", "requester", "priority", name="Change"),
        FieldSet("summary", "branch", name="Plan"),
        FieldSet("window_start", "window_end", name="Window"),
        FieldSet("description", "comments", "tags", name="Notes"),
    )

    def clean_branch(self):
        """Only a branch no sync owns, and only while the change is still planned.

        A sync ingestion branch is merged by the sync, not by a change, so tying a
        change to one would make the change's gate and the sync's merge fight over
        it. Once a change is staged its branch is part of what reviewers approved.
        """
        from .ports.change_values import branch_blocker

        branch = self.cleaned_data.get("branch")
        reason = branch_blocker(self.instance, branch)
        if reason:
            raise forms.ValidationError(reason)
        return branch


class ForwardChangeCriterionForm(NetBoxModelForm):
    """An assertion the change is judged against.

    Refuses to save while evidence exists or the change is past planning, and drops
    the pinned query version when the path changes (see `criteria_admin`).
    """

    class Meta:
        model = ForwardChangeCriterion
        fields = (
            "change",
            "name",
            "family",
            "expectation",
            "blocking",
            "query_path",
        )

    fieldsets = (
        FieldSet(
            "change", "name", "family", "expectation", "blocking", name="Criterion"
        ),
        FieldSet("query_path", name="Query"),
    )

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._previous_path = self.instance.query_path if self.instance.pk else ""
        if self.instance.pk:
            self.fields["change"].disabled = True

    def clean(self):
        from .change_control.criteria_admin import criterion_blocker

        super().clean()
        change = self.cleaned_data.get("change")
        if change is None:
            return
        probe = self.instance
        if not probe.pk:
            probe = ForwardChangeCriterion(change=change)
        reason = criterion_blocker(probe)
        if reason:
            raise forms.ValidationError(reason)
        path = (self.cleaned_data.get("query_path") or "").strip()
        if not path:
            self.add_error(
                "query_path",
                _("A criterion needs the path of an NQE query to run."),
            )

    def save(self, commit=True):
        from .change_control.criteria_admin import clear_binding_if_path_changed

        from django.db import transaction
        from utilities.exceptions import AbortRequest

        from .change_control.actions import _lock
        from .change_control.criteria_admin import criterion_blocker

        # The checks in `clean` ran without a lock, so a staging or an evidence
        # write may have landed since. Look again with the change locked.
        with transaction.atomic():
            locked = _lock(self.instance.change)
            if locked is None:
                raise AbortRequest(_("The change no longer exists."))
            probe = self.instance
            if probe.pk:
                probe = type(probe).objects.get(pk=probe.pk)
            else:
                probe = ForwardChangeCriterion(change=locked)
            reason = criterion_blocker(probe)
            if reason:
                raise AbortRequest(reason)
            clear_binding_if_path_changed(self.instance, self._previous_path)
            return super().save(commit=commit)


class ForwardChangePolicyForm(NetBoxModelForm):
    class Meta:
        model = ForwardChangePolicy
        fields = (
            "name",
            "enabled",
            "min_pre_approvals",
            "min_post_approvals",
            "description",
            "comments",
            "tags",
        )

    fieldsets = (
        FieldSet(
            "name",
            "enabled",
            "min_pre_approvals",
            "min_post_approvals",
            name="Policy",
        ),
        FieldSet("description", "comments", "tags", name="Notes"),
    )


class ForwardChangePolicyRuleForm(NetBoxModelForm):
    """Scope a policy to the properties a network change has.

    Without this the rules were creatable only through the ORM, so the scoping
    that decides how many approvals a change needs was unreachable to the
    operator who has to live with it.
    """

    class Meta:
        model = ForwardChangePolicyRule
        fields = ("policy", "device_role", "site", "tag_slug")

    fieldsets = (
        FieldSet("policy", name="Policy"),
        FieldSet("device_role", "site", "tag_slug", name="Scope"),
    )


class ForwardChangeApprovalRuleForm(NetBoxModelForm):
    """Say who must approve a change under a policy, and how many of them.

    A rule open to nobody blocks every change the policy covers, so the form
    refuses to save one that names no group and no user unless it is explicitly
    open to any reviewer.
    """

    class Meta:
        model = ForwardChangeApprovalRule
        fields = (
            "policy",
            "name",
            "min_reviews",
            "any_reviewer",
            "groups",
            "reviewers",
        )

    fieldsets = (
        FieldSet("policy", "name", "min_reviews", name="Rule"),
        FieldSet("any_reviewer", "groups", "reviewers", name="Who may approve"),
    )

    def clean(self):
        super().clean()
        cleaned = self.cleaned_data
        if (
            not cleaned.get("any_reviewer")
            and not cleaned.get("groups")
            and not cleaned.get("reviewers")
        ):
            raise forms.ValidationError(
                _(
                    "Name at least one group or reviewer, or mark the rule open to "
                    "any reviewer. A rule that names nobody would block every change."
                )
            )
        return cleaned


class ForwardIngestionIssueFilterForm(FilterForm):
    """Filter tab for the ingestion-issue list.

    The plugin's other list views carry no filter form, so this one is here for
    a specific reason: `blocking` is the only field on the page that separates
    the handful of rows holding a baseline back from the several hundred that
    are noise, and a filter reachable only by hand-editing the query string is
    not reachable. `forward_blocker_audit` was the previous answer.
    """

    model = ForwardIngestionIssue
    fieldsets = (
        FieldSet("q", "blocking"),
        FieldSet("phase", "exception", name="Failure"),
    )
    q = forms.CharField(required=False, label="Search")
    blocking = forms.NullBooleanField(
        required=False,
        label="Blocks baseline readiness",
        widget=forms.Select(
            choices=(
                ("", "---------"),
                ("true", "Blocking only"),
                ("false", "Non-blocking only"),
            )
        ),
    )
    phase = forms.MultipleChoiceField(
        choices=ForwardIngestionPhaseChoices,
        required=False,
    )
    # No field for the NetBox model: `model` is FilterForm's own attribute for
    # the model being filtered, and a form field of that name shadows it. The
    # search box already matches `model` (see the filterset's `search`).
    exception = forms.CharField(required=False, label="Exception")


class ForwardChangeValidationPolicyForm(NetBoxModelForm):
    """Which checks changes are held to, and the score the gates want."""

    class Meta:
        model = ForwardChangeValidationPolicy
        fields = (
            "name",
            "enabled",
            "min_score",
            "require_passed_run",
            "run_on_submission",
            "sites",
            "regions",
            "site_groups",
            "device_roles",
            "platforms",
            "scope_tags",
            "description",
            "comments",
            "tags",
        )

    fieldsets = (
        FieldSet(
            "name",
            "enabled",
            "min_score",
            "require_passed_run",
            "run_on_submission",
            name="Policy",
        ),
        FieldSet(
            "sites",
            "regions",
            "site_groups",
            "device_roles",
            "platforms",
            "scope_tags",
            name="Scope (empty applies to every change)",
        ),
        FieldSet("description", "comments", "tags", name="Notes"),
    )


class ForwardChangeValidationRuleForm(NetBoxModelForm):
    """One check. The parameters depend on the engine (see the help text)."""

    class Meta:
        model = ForwardChangeValidationRule
        fields = (
            "policy",
            "name",
            "engine",
            "category",
            "severity",
            "enabled",
            "parameters",
        )
        help_texts = {
            "parameters": (
                'nqe: {"query_path": "/org/query", "expectation": '
                '"no-rows"}. check: {"check_types": ["isolation"]} (optional '
                "`check_names`). predict: {}."
            )
        }

    fieldsets = (
        FieldSet(
            "policy", "name", "engine", "category", "severity", "enabled", name="Rule"
        ),
        FieldSet("parameters", name="Parameters"),
    )

    def clean(self):
        from .change_control.validation import rule_parameter_problems

        super().clean()
        engine = self.cleaned_data.get("engine")
        if engine and "parameters" in self.cleaned_data:
            problems = rule_parameter_problems(engine, self.cleaned_data["parameters"])
            if problems:
                raise forms.ValidationError(problems)


def _yes_no(label):
    """A tri-state filter: either value, or both when nothing is chosen."""
    return forms.NullBooleanField(
        required=False,
        label=label,
        widget=forms.Select(
            choices=(("", "---------"), ("true", "Yes"), ("false", "No"))
        ),
    )


class ForwardSourceFilterForm(FilterForm):
    model = ForwardSource
    q = forms.CharField(required=False, label="Search")
    status = forms.MultipleChoiceField(
        choices=ForwardSourceStatusChoices, required=False
    )
    type = forms.MultipleChoiceField(
        choices=ForwardSourceDeploymentChoices, required=False
    )
    tenant_id = DynamicModelMultipleChoiceField(
        queryset=Tenant.objects.all(), required=False, label="Tenant"
    )


class ForwardNQEMapFilterForm(FilterForm):
    model = ForwardNQEMap
    q = forms.CharField(required=False, label="Search")
    enabled = _yes_no("Enabled")
    built_in = _yes_no("Built-in")


class ForwardSyncFilterForm(FilterForm):
    model = ForwardSync
    q = forms.CharField(required=False, label="Search")
    status = forms.MultipleChoiceField(choices=ForwardSyncStatusChoices, required=False)
    source = DynamicModelChoiceField(
        queryset=ForwardSource.objects.all(), required=False
    )
    drift_policy = DynamicModelChoiceField(
        queryset=ForwardDriftPolicy.objects.all(), required=False
    )


class ForwardIngestionFilterForm(FilterForm):
    model = ForwardIngestion
    q = forms.CharField(required=False, label="Search")
    sync_id = DynamicModelMultipleChoiceField(
        queryset=ForwardSync.objects.all(), required=False, label="Sync"
    )


class ForwardDriftPolicyFilterForm(FilterForm):
    model = ForwardDriftPolicy
    q = forms.CharField(required=False, label="Search")
    enabled = _yes_no("Enabled")
    baseline_mode = forms.MultipleChoiceField(
        choices=ForwardDriftPolicyBaselineChoices, required=False
    )


class ForwardValidationRunFilterForm(FilterForm):
    model = ForwardValidationRun
    q = forms.CharField(required=False, label="Search")
    status = forms.MultipleChoiceField(
        choices=ForwardValidationStatusChoices, required=False
    )
    sync = DynamicModelChoiceField(queryset=ForwardSync.objects.all(), required=False)
    policy = DynamicModelChoiceField(
        queryset=ForwardDriftPolicy.objects.all(), required=False
    )
    allowed = _yes_no("Allowed")


class ForwardDeviceAnalysisFilterForm(FilterForm):
    model = ForwardDeviceAnalysis
    q = forms.CharField(required=False, label="Search")
    sync = DynamicModelChoiceField(queryset=ForwardSync.objects.all(), required=False)
    device = DynamicModelChoiceField(queryset=Device.objects.all(), required=False)
    reachable = _yes_no("Reachable")


class ForwardChangeFilterForm(FilterForm):
    model = ForwardChange
    q = forms.CharField(required=False, label="Search")
    source_id = DynamicModelMultipleChoiceField(
        queryset=ForwardSource.objects.all(), required=False, label="Source"
    )
    state = forms.MultipleChoiceField(choices=ForwardChangeStateChoices, required=False)
    verdict = forms.MultipleChoiceField(
        choices=ForwardChangeVerdictChoices, required=False
    )


class ForwardChangePolicyFilterForm(FilterForm):
    model = ForwardChangePolicy
    q = forms.CharField(required=False, label="Search")
    enabled = _yes_no("Enabled")


class ForwardChangeValidationPolicyFilterForm(FilterForm):
    model = ForwardChangeValidationPolicy
    q = forms.CharField(required=False, label="Search")
    enabled = _yes_no("Enabled")
    require_passed_run = _yes_no("A current completed run is required")
    run_on_submission = _yes_no("Run when the change is staged")


class ForwardChangeValidationRunFilterForm(FilterForm):
    model = ForwardChangeValidationRun
    status = forms.MultipleChoiceField(
        choices=ForwardValidationRunStatusChoices, required=False
    )
    trigger = forms.MultipleChoiceField(
        choices=ForwardValidationTriggerChoices, required=False
    )


class _ModelDefaultsImportMixin:
    """A column left out of a new row keeps the model's default.

    NetBox does not fill model defaults on import, so an omitted number is
    refused and an omitted checkbox is saved as off, which would create a
    policy with its blocking checks silently disabled.
    """

    def __init__(self, data=None, *args, **kwargs):
        super().__init__(data, *args, **kwargs)
        if data is None or self.instance.pk:
            return
        defaults = {
            field.name: field.get_default()
            for field in self.instance._meta.concrete_fields
            if field.name in self.fields
            and field.name not in data
            and field.has_default()
        }
        self.data = {**self.data, **defaults}


class ForwardDriftPolicyImportForm(_ModelDefaultsImportMixin, CSVModelForm):
    baseline_mode = CSVChoiceField(
        choices=ForwardDriftPolicyBaselineChoices, required=False
    )

    class Meta:
        model = ForwardDriftPolicy
        fields = ForwardDriftPolicyForm.Meta.fields


class ForwardChangePolicyImportForm(_ModelDefaultsImportMixin, PrimaryModelImportForm):
    class Meta:
        model = ForwardChangePolicy
        fields = (
            "name",
            "enabled",
            "min_pre_approvals",
            "min_post_approvals",
            "description",
            "owner",
            "comments",
            "tags",
        )


class ForwardChangeValidationPolicyImportForm(
    _ModelDefaultsImportMixin, PrimaryModelImportForm
):
    class Meta:
        model = ForwardChangeValidationPolicy
        fields = (
            "name",
            "enabled",
            "min_score",
            "require_passed_run",
            "run_on_submission",
            "description",
            "owner",
            "comments",
            "tags",
        )
