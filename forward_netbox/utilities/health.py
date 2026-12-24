import logging
from collections import Counter

from rq.timeouts import JobTimeoutException

from ..ports.forward_api import get_latest_processed_snapshot_id
from ..ports.forward_api import get_networks
from ..ports.forward_api import LATEST_PROCESSED_SNAPSHOT
from ..ports.forward_api import run_nqe_query
from ..ports.plugin_integrations import integration_capability_summary
from .branching import missing_branch_table_report
from .health_apply_fetch import apply_engine_summary as _apply_engine_summary_impl
from .health_apply_fetch import fetch_contract_summary as _fetch_contract_summary_impl
from .health_apply_fetch import model_summary as _model_summary_impl
from .health_checks import check as _check_impl
from .health_checks import health_checks as _health_checks_impl
from .health_checks import ingestion_check_message as _ingestion_check_message_impl
from .health_checks import ingestion_check_status as _ingestion_check_status_impl
from .health_checks import query_drift_check_message as _query_drift_check_message_impl
from .health_checks import query_drift_check_status as _query_drift_check_status_impl
from .health_checks import (
    query_fetch_concurrency_check as _query_fetch_concurrency_check_impl,
)
from .health_checks import recommendation_status as _recommendation_status_impl
from .health_checks import timeout_check as _timeout_check_impl
from .health_checks import validation_check_message as _validation_check_message_impl
from .health_checks import validation_check_status as _validation_check_status_impl
from .health_summary_blocks import delete_wave_summary as _delete_wave_summary_impl
from .health_summary_blocks import (
    density_learning_summary as _density_learning_summary_impl,
)
from .health_summary_blocks import (
    dependency_preflight_summary as _dependency_preflight_summary_impl,
)
from .health_summary_blocks import ingestion_summary as _ingestion_summary_impl
from .health_summary_blocks import query_map_summary as _query_map_summary_impl
from .health_summary_blocks import (
    query_path_resolution_summary as _query_path_resolution_summary_impl,
)
from .health_summary_blocks import runtime_summary as _runtime_summary_impl
from .health_summary_blocks import source_summary as _source_summary_impl
from .health_summary_blocks import throughput_summary as _throughput_summary_impl
from .health_summary_blocks import validation_summary as _validation_summary_impl
from .query_binding import local_query_binding_drift
from .query_binding_resolution import _QUERY_DRIFT_STATUS_LABELS
from .query_binding_resolution import builtin_query_default_for_map
from .query_registry import _default_query_parameters
from .query_registry import SITE_NAMING_QUERY_FILES
from .sync_facade import resolve_snapshot_id


logger = logging.getLogger(__name__)


DATA_FILE_HINTS = (
    "data file",
    "netbox_device_type_aliases",
    "netbox_feature_tag_rules",
    "with netbox",
    "with rules",
)
DATA_FILE_PROBES = {
    "netbox_device_type_aliases": {
        "label": "NetBox Device Type Aliases",
        "extension": "netbox_device_type_aliases",
        "hints": (
            "netbox_device_type_aliases",
            "device type aliases",
            "netbox aliases",
            "with netbox",
        ),
    },
    "netbox_feature_tag_rules": {
        "label": "NetBox Feature Tag Rules",
        "extension": "netbox_feature_tag_rules",
        "hints": (
            "netbox_feature_tag_rules",
            "feature tag rules",
            "with rules",
        ),
    },
}


# Bundled queries that gate an opt-in, parameter-driven feature. When the
# operator enables the feature but the map runs a pinned direct query ID, a
# stale org query silently ignores the injected parameter, so the toggle
# appears to do nothing. Elevate that map's drift from a quiet "info" to an
# actionable "warn" naming the exact remediation.
_OPTIN_FEATURE_QUERY_FILES = {
    "forward_devices.nqe": ("sync_endpoints", "Import SNMP Endpoints as Devices"),
    "forward_device_feature_tags.nqe": ("sync_device_tags", "Sync Device Tags"),
}


def _optin_feature_enabled(source_parameters, param_name):
    value = (source_parameters or {}).get(param_name)
    if isinstance(value, (list, tuple, set)):
        return len(value) > 0
    return bool(value)


def _elevate_optin_pinned_query_drift(query_drift, source_parameters):
    """Make silent pinned-query drift loud when it hides an enabled opt-in feature.

    A direct query ID that predates ``sync_endpoints`` / ``sync_device_tags``
    runs an old org query that ignores the parameter, so the toggle looks like a
    no-op. Publishing the bundled queries to the org and refreshing the pinned
    IDs is the fix; surface it as a warning instead of a silent info badge.
    """
    for item in query_drift or []:
        if not isinstance(item, dict):
            continue
        if item.get("status") != "direct_query_id_unverified":
            continue
        feature = _OPTIN_FEATURE_QUERY_FILES.get(
            str(item.get("expected_filename") or "")
        )
        if not feature:
            continue
        param_name, label = feature
        if not _optin_feature_enabled(source_parameters, param_name):
            continue
        item["status"] = "direct_query_id_optin_stale_risk"
        # Refresh the pre-baked badge label too - _query_drift_result computed
        # status_label from the old status, so mutating status alone leaves a
        # stale direct-ID badge on the elevated row.
        item["status_label"] = _QUERY_DRIFT_STATUS_LABELS.get(
            "direct_query_id_optin_stale_risk",
            "Direct ID - can't verify locally",
        )
        item["severity"] = "warn"
        # This is a "can't verify locally" heads-up, not a confirmed failure:
        # the Health page can't read a pinned query's contents, so it warns for
        # any pinned map with the feature on — including one that's already
        # current after publishing. Point at the live check, don't claim failure.
        item["message"] = (
            f"“{label}” is enabled and this map runs a pinned Forward query ID, "
            "which the Health page can't inspect locally to confirm it includes "
            "the feature. If those rows aren't importing, the pinned query may "
            "predate the feature."
        )
        item["remediation"] = (
            "Use Export Live Query Drift on this page to confirm the pinned "
            "query matches the current bundled source. If it doesn't, use "
            "Publish Bundled Queries to update the org query and convert the "
            "map to a live repository path, then re-run the sync."
        )
        item["remediation_action"] = "publish_bundled_queries"
    return query_drift


def _optin_feature_map_state_check(sync):
    """Warn when an opt-in feature is enabled but no enabled map provides it.

    Setting ``sync_endpoints`` / ``sync_device_tags`` on the source does nothing
    unless an enabled NQE map runs a query that declares that parameter. This bit
    a design partner whose enabled device/tag maps were the "with aliases" /
    "with rules" variants that (before this release) did not carry the feature —
    a silent misconfiguration the drift checks cannot see. Returns None when no
    opt-in feature is enabled.
    """
    source_parameters = getattr(getattr(sync, "source", None), "parameters", None) or {}
    features = (
        ("sync_endpoints", "Import SNMP Endpoints as Devices"),
        ("sync_device_tags", "Sync Device Tags"),
    )
    enabled_features = [
        (param, label)
        for param, label in features
        if _optin_feature_enabled(source_parameters, param)
    ]
    if not enabled_features:
        return None
    provided_params = set()
    for query_map in sync.get_maps():
        if not getattr(query_map, "enabled", True):
            continue
        if not sync.is_model_enabled(query_map.model_string):
            continue
        query_default, _reason = builtin_query_default_for_map(query_map)
        if not query_default:
            continue
        provided_params |= set(
            _default_query_parameters(query_default["filename"]) or {}
        )
    problems = [
        f"“{label}” is enabled, but no enabled NQE map runs a query that "
        f"provides it — enable a map whose query declares {param} (or publish "
        "the bundled queries), or it never syncs."
        for param, label in enabled_features
        if param not in provided_params
    ]
    if problems:
        return _check(
            name="Opt-in feature maps", status="warn", message=" ".join(problems)
        )
    return _check(
        name="Opt-in feature maps",
        status="pass",
        message="Enabled opt-in features have an enabled query map that provides them.",
    )


# The models whose rows name a NetBox site, so the site mapping rules have to reach
# their queries (see utilities/site_tag.py).
_SITE_NAMING_MODELS = ("dcim.site", "dcim.device", "ipam.vlan")


def _site_rules_map_state_check(sync):
    """Warn when site rules are set but an enabled map cannot take them.

    The rules are sent only to a query that declares them. A custom query saved
    without the parameter would put its devices on the wrong sites, and a sync stops
    rather than run it, so say so here first. This reads the maps; a published copy
    of a bundled query that predates the rules shows in the query drift section.
    None when no rules are set.
    """
    from .site_tag import SiteRuleError
    from .site_tag import normalize_site_rules

    source_parameters = getattr(getattr(sync, "source", None), "parameters", None) or {}
    try:
        rules = normalize_site_rules(source_parameters.get("site_rules"))
    except SiteRuleError:
        return _check(
            name="Site rules",
            status="warn",
            message="The site rules saved on the source are not valid; edit the source.",
        )
    if not rules:
        return None
    problems = []
    for query_map in sync.get_maps():
        if not getattr(query_map, "enabled", True):
            continue
        model_string = getattr(query_map, "model_string", "")
        if model_string not in _SITE_NAMING_MODELS:
            continue
        if not sync.is_model_enabled(model_string):
            continue
        query_default, _reason = builtin_query_default_for_map(query_map)
        if not query_default:
            # The sync accepts a custom query that is saved with the parameter (and
            # declares it in its text), so only one without it is a problem.
            if "site_rules" not in (getattr(query_map, "parameters", None) or {}):
                problems.append(
                    f"{model_string}: a custom query, which cannot take site rules"
                )
            continue
        filename = query_default["filename"]
        # A bundled query that names no site (the ACI inventory, for one) has
        # nothing for the rules to do. One that does must take them.
        if filename in SITE_NAMING_QUERY_FILES and "site_rules" not in (
            _default_query_parameters(filename) or {}
        ):
            problems.append(
                f"{model_string}: its bundled query ({filename}) does not take "
                "site rules"
            )
    if problems:
        return _check(
            name="Site rules",
            status="warn",
            message=(
                "Site rules are set, but these maps cannot apply them, so a sync "
                "will stop: " + "; ".join(problems) + ". Enable the bundled map "
                "for each model, or remove the rules."
            ),
        )
    return _check(
        name="Site rules",
        status="pass",
        message="Every enabled map that names a site takes the site rules.",
    )


# Base builtin query <-> its opt-in data-file variant. The variant REPLACES the
# base for the same model (device-type aliasing / feature-tag rules); enabling
# both makes two maps emit rows for the same model, which double-applies and
# churns. (Distinct from the IPv4/IPv6 splits, which are different queries for
# the same model on purpose — those are not listed here.)
_BASE_VARIANT_QUERY_PAIRS = (
    (
        "forward_devices.nqe",
        "forward_devices_with_netbox_aliases.nqe",
        "Forward device",
    ),
    (
        "forward_device_models.nqe",
        "forward_device_models_with_netbox_aliases.nqe",
        "Forward device-type",
    ),
    (
        "forward_device_feature_tags.nqe",
        "forward_device_feature_tags_with_rules.nqe",
        "Forward device-tag",
    ),
    (
        "forward_dlm_hardware_notices.nqe",
        "forward_dlm_hardware_notices_with_netbox_aliases.nqe",
        "Forward DLM hardware-notice",
    ),
)


def _fast_path_runtime_check():
    """Say when the fast paths are switched off, and by what.

    Three subsystems refuse to run outside a validated runtime: the COPY/SQL
    apply engine, the set-based merge, and the fast baseline. Failing closed
    is right - their SQL is generated against a known schema - but the
    consequence is invisible: for the fast baseline, a first sync taking hours
    instead of minutes, with no error anywhere.

    Reads each subsystem's own decision rather than re-deriving it, so this
    row cannot disagree with what the engines will actually do. A validated
    optional plugin that is not installed does not disable anything (it adds
    no tables, receivers or triggers); an installed plugin nobody validated,
    or an installed optional plugin at an unvalidated version, does.

    Returns None when every fast path is available.
    """
    from django.conf import settings

    from ..ports.copy_sql_runtime import (
        copy_sql_runtime_supported as _copy_sql_runtime_supported,
    )
    from .fast_baseline import _runtime_decision as _fast_baseline_runtime_decision
    from .fast_baseline import fast_baseline_runtime_tuple
    from .merge_set_based import _runtime_tuple_decision
    from .validated_runtime import plugin_runtime_mismatch

    disabled = []
    reasons = []

    def consider(label, enabled, reason):
        if not enabled:
            disabled.append(label)
            reasons.append(reason)

    def fast_baseline():
        decision = _fast_baseline_runtime_decision()
        return (
            decision.enabled or decision.reason_code != "unsupported_runtime_tuple",
            decision.reason_code,
        )

    def copy_sql():
        ok, reason, _detail = _copy_sql_runtime_supported()
        return ok, reason

    def set_based_merge():
        decision = _runtime_tuple_decision()
        return decision.enabled, decision.reason_code

    # Each engine on its own: one broken probe must not hide the others.
    for label, decide in (
        ("the fast baseline (first sync takes hours, not minutes)", fast_baseline),
        ("the COPY/SQL apply engine", copy_sql),
        ("the set-based merge", set_based_merge),
    ):
        try:
            enabled, reason = decide()
        except JobTimeoutException:
            raise
        except Exception:  # noqa: BLE001 - a health check must not break the page
            continue
        consider(label, enabled, reason)

    if not disabled:
        return None

    causes = []
    mismatch = None
    try:
        probe = fast_baseline_runtime_tuple()
        mismatch = plugin_runtime_mismatch(
            getattr(settings, "PLUGINS", ()) or (), probe["optional_plugins"]
        )
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001
        mismatch = None
    if mismatch is not None:
        reason, detail = mismatch
        if detail.get("unexpected"):
            causes.append(
                "installed plugins this release has not validated: "
                + ", ".join(f"`{name}`" for name in detail["unexpected"])
            )
        if detail.get("missing_required"):
            causes.append(
                "required plugins that are not installed: "
                + ", ".join(f"`{name}`" for name in detail["missing_required"])
            )
        if reason == "unsupported_optional_plugin_version":
            causes.append(
                f"`{detail['distribution']}` {detail['actual'] or 'unknown'} is "
                "not a validated version ("
                + ", ".join(sorted(detail["expected"]))
                + ")"
            )
    if not causes:
        causes.append(
            "the runtime is outside the validated NetBox / Branching series ("
            + ", ".join(sorted(set(reasons)))
            + ")"
        )

    return _check(
        name="Fast apply paths",
        status="warn",
        message=(
            "Disabled: "
            + "; ".join(disabled)
            + ". Cause: "
            + "; ".join(causes)
            + ". These subsystems fail closed outside a validated runtime, so "
            "syncs still succeed - only more slowly, and with no other warning."
        ),
    )


def config_backup_delivery_state(sync):
    """The value-free facts behind config-backup delivery, or None when off.

    Single source of truth for two tiers: `_config_backup_delivery_check`
    turns this into an operator-facing (value-carrying) message for the GUI,
    and `config_backup_delivery_bundle_payload` exports it as-is - booleans,
    pks and a timestamp, never a data source name or a custom-field value -
    so the export tier never needs to re-derive or separately redact this.
    """
    from .config_backup import CONFIG_BACKUP_PARAMETER_NAME
    from .config_backup import CONFIG_BACKUP_REPO_PREFIX
    from .config_backup_path import config_backup_path_prefix
    from .config_backup_path import device_config_path_template

    source_parameters = getattr(getattr(sync, "source", None), "parameters", None) or {}
    data_source_pk = source_parameters.get(CONFIG_BACKUP_PARAMETER_NAME)
    if not data_source_pk:
        return None

    from django.apps import apps as django_apps

    from core.models import DataSource

    state = {
        "data_source_pk": data_source_pk,
        "data_source_exists": False,
        "data_source_name": None,
        "branch_parameter_set": None,
        "last_synced": None,
        "validity_installed": django_apps.is_installed("validity"),
        "device_config_path_set": None,
        "device_config_path_matches_prefix": None,
        "path_prefix_customized": None,
        "path_prefix_valid": None,
        "expected_device_config_path": None,
        "in_scope_devices_now": None,
        "bound_via_tenant_or_default": None,
        "tenant_binding_check_errored": False,
        "url_scheme": None,
        "credentials_set": None,
        "proxy_applies": None,
        "proxy_kind": None,
        "proxy_config_errored": False,
        "env_proxy_set": _env_proxy_set(),
        **_last_config_backup_run(sync),
    }

    data_source = DataSource.objects.filter(pk=data_source_pk).first()
    if data_source is None:
        return state
    state.update(_config_backup_transport_facts(data_source))
    try:
        folder = config_backup_path_prefix(source_parameters)
        state["path_prefix_valid"] = True
    except ValueError:
        # A stored value that fails the rules cannot be written to; the backup
        # job says so. Health falls back to the default so this page renders.
        folder = CONFIG_BACKUP_REPO_PREFIX
        state["path_prefix_valid"] = False
    state["path_prefix_customized"] = folder != CONFIG_BACKUP_REPO_PREFIX
    state["expected_device_config_path"] = device_config_path_template(folder)
    try:
        from ..models import ForwardDeviceIdentity

        state["in_scope_devices_now"] = (
            ForwardDeviceIdentity.objects.filter(sync=sync, device__isnull=False)
            .values("source_device_key")
            .distinct()
            .count()
        )
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001 - a health check must never fail a page
        state["in_scope_devices_now"] = None

    state["data_source_exists"] = True
    # Not exported: the delivery bundle payload keeps this key off its export
    # (see `config_backup_delivery_bundle_payload`). Kept here because the GUI
    # check message names the data source.
    state["data_source_name"] = data_source.name
    state["branch_parameter_set"] = bool((data_source.parameters or {}).get("branch"))
    state["last_synced"] = data_source.last_synced

    if state["validity_installed"]:
        expected_prefix = f"{folder}/"
        template = (data_source.custom_field_data or {}).get("device_config_path") or ""
        state["device_config_path_set"] = bool(template)
        # The layout this plugin writes is `<folder>/<netbox name>.cfg`, the
        # folder being the source's config backup folder (default `configs`); a
        # template can reach it through filters, but it cannot without both.
        state["device_config_path_matches_prefix"] = (
            expected_prefix in template and ".cfg" in template
        )
        state["_expected_prefix"] = expected_prefix  # GUI message only
        state["_expected_device_config_path"] = device_config_path_template(folder)
        state["_device_config_path"] = template  # GUI message only
        try:
            from tenancy.models import Tenant

            # Validity casts this value out of JSON, so NetBox may have
            # stored it as a number or as a string depending on how it was
            # set. Matching only one produces a confident FALSE warning that
            # the binding is missing when it is right there.
            bound = (
                Tenant.objects.filter(
                    custom_field_data__data_source=data_source.pk
                ).exists()
                or Tenant.objects.filter(
                    custom_field_data__data_source=str(data_source.pk)
                ).exists()
            )
            default = DataSource.objects.filter(
                custom_field_data__default=True
            ).exists()
            state["bound_via_tenant_or_default"] = bound or default
        except JobTimeoutException:
            raise
        except Exception:  # noqa: BLE001 - a health check must never fail a page
            state["tenant_binding_check_errored"] = True

    return state


_URL_SCHEMES = {"http", "https", "ssh", "git", "file"}
_ENV_PROXY_NAMES = (
    "https_proxy",
    "HTTPS_PROXY",
    "http_proxy",
    "HTTP_PROXY",
    "all_proxy",
    "ALL_PROXY",
)


def _env_proxy_set():
    """dulwich honours these ahead of NetBox's configured proxy."""
    import os

    return any(os.environ.get(name) for name in _ENV_PROXY_NAMES)


def _config_backup_transport_facts(data_source):
    """Value-free facts about how config backup reaches the repository."""
    from .config_backup import _remote_connection
    from .config_backup import _url_scheme
    from .config_backup import ConfigBackupError

    scheme = _url_scheme(data_source.source_url)
    facts = {
        "url_scheme": (
            scheme if scheme in _URL_SCHEMES else ("path" if not scheme else "other")
        ),
        "credentials_set": bool((data_source.parameters or {}).get("username")),
        "proxy_applies": False,
        "proxy_kind": None,
        "proxy_config_errored": False,
    }
    try:
        connection = _remote_connection(data_source)
    except JobTimeoutException:
        raise
    except ConfigBackupError:
        facts["proxy_config_errored"] = True
        return facts
    except Exception:  # noqa: BLE001 - a health check must never fail a page
        facts["proxy_applies"] = None
        return facts
    if connection.socks_proxy:
        facts.update(proxy_applies=True, proxy_kind="socks")
    elif connection.proxy:
        facts.update(proxy_applies=True, proxy_kind="http")
    return facts


def _last_config_backup_run(sync):
    """The latest config-backup job's status and, if it failed, where and why.

    Only closed tokens leave here: the stage must be a declared stage and the
    category a declared category (or `http_NNN` / `other:<ExceptionType>`),
    so a value that is not one of them is reported as `other` rather than
    carried through.
    """
    import re

    from core.models import Job
    from django.contrib.contenttypes.models import ContentType

    from ..models import ForwardSync
    from .config_backup import CONFIG_BACKUP_FAILURE_CATEGORIES
    from .config_backup import CONFIG_BACKUP_STAGES

    empty = {
        "last_run_status": None,
        "last_run_at": None,
        "last_failure_stage": None,
        "last_failure_category": None,
        "last_skipped_reason": None,
        "last_result": None,
        "config_backup_jobs_found": 0,
    }
    try:
        jobs = list(
            Job.objects.filter(
                object_type=ContentType.objects.get_for_model(ForwardSync),
                object_id=sync.pk,
                name__icontains="config backup",
            ).order_by("-created", "-pk")[:_CONFIG_BACKUP_JOB_HISTORY]
        )
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001 - a health check must never fail a page
        return empty
    if not jobs:
        return empty
    job = jobs[0]
    empty["config_backup_jobs_found"] = len(jobs)
    data = job.data if isinstance(job.data, dict) else {}
    stage = data.get("stage")
    category = data.get("failure_category")
    if category is not None and not (
        category in CONFIG_BACKUP_FAILURE_CATEGORIES
        or re.fullmatch(r"http_\d{3}", str(category))
        or re.fullmatch(r"other:[A-Za-z_][A-Za-z0-9_]*", str(category))
    ):
        category = "other"
    return {
        "last_run_status": str(job.status or "") or None,
        "last_run_at": job.completed or job.created,
        "last_failure_stage": stage if stage in CONFIG_BACKUP_STAGES else None,
        "last_failure_category": category,
        "last_skipped_reason": _safe_token(data.get("skipped_reason")),
        "last_result": _last_fetch_result(jobs),
        "config_backup_jobs_found": len(jobs),
    }


# Recent config backup jobs read for the latest run that actually fetched.
_CONFIG_BACKUP_JOB_HISTORY = 10
# The counts a backup run records, and nothing else: no configuration text and
# no names ever reach this dict.
_CONFIG_BACKUP_RESULT_NUMBERS = (
    "pages",
    "rows",
    "written",
    "unchanged",
    "unmapped",
    "unmanaged_written",
    "unmanaged_unchanged",
    "scoped_devices",
    "scoped_without_config",
    "files_in_folder",
    "duration_seconds",
)


def _safe_token(value):
    """A short plain token, or None: reasons and ids, never free text."""
    import re

    text = str(value or "").strip()
    return text if re.fullmatch(r"[A-Za-z0-9 ._:/-]{1,80}", text) else None


def _last_fetch_result(jobs):
    """Counts from the latest run that fetched configurations from Forward.

    A run that found the snapshot already backed up records zeros, and reading
    those as "the last backup wrote nothing" would hide the run that did the
    work, so the newest job with rows is the one reported.
    """
    for job in jobs:
        data = job.data if isinstance(job.data, dict) else {}
        try:
            rows = int(data.get("rows") or 0)
        except (TypeError, ValueError):
            continue
        if rows <= 0:
            continue
        result = {}
        for key in _CONFIG_BACKUP_RESULT_NUMBERS:
            value = data.get(key)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                result[key] = value
        result["snapshot_id"] = _safe_token(data.get("snapshot_id"))
        result["commit"] = _safe_token(data.get("commit"))
        result["pushed"] = bool(data.get("pushed"))
        result["completed_at"] = job.completed or job.created
        return result
    return None


def _config_backup_failure_sentence(state):
    from .config_backup import CONFIG_BACKUP_FAILURE_CATEGORIES

    category = state.get("last_failure_category")
    if not category:
        return None
    if category.startswith("http_"):
        reason = f"the remote answered HTTP {category[5:]}"
    elif category.startswith("other:"):
        reason = f"an unexpected {category[6:]}"
    else:
        reason = CONFIG_BACKUP_FAILURE_CATEGORIES.get(category, category)
    stage = state.get("last_failure_stage") or "an unknown stage"
    sentence = f"the last backup failed at {stage}: {reason}"
    if state.get("proxy_applies") and category in (
        "non_git_response",
        "redirect",
        "proxy_connect",
        "http_403",
    ):
        sentence += (
            " - NetBox applies a proxy to this url; check it allows the repository"
        )
    elif not state.get("proxy_applies") and category in (
        "connection_refused",
        "timeout",
        "dns",
    ):
        sentence += (
            " - no NetBox proxy applies to this url; if NetBox reaches the "
            "repository through a proxy, set HTTP_PROXIES"
        )
    return sentence


def config_backup_shortfall_sentence(state):
    """Say in plain words how many managed devices got a file, and why not all.

    Forward returns a configuration only for devices it collected one from, so a
    device whose collection failed or is unsupported has no file however the
    backup is set up. This is the sentence an operator otherwise asks a person
    to work out from a device count and a file count.
    """
    result = state.get("last_result")
    if not result:
        return None
    scoped = result.get("scoped_devices")
    without = result.get("scoped_without_config")
    if scoped is None or without is None:
        # An older run recorded no scope: fall back on what it wrote or found
        # unchanged against the managed devices there are now.
        scoped = state.get("in_scope_devices_now")
        mapped = int(result.get("written", 0)) + int(result.get("unchanged", 0))
        if not scoped:
            return None
        without = max(0, scoped - mapped)
    scoped, without = int(scoped), int(without)
    returned = scoped - without
    if scoped == 0:
        return None
    if without == 0:
        sentence = (
            f"Forward returned a configuration for all {scoped:,} managed devices "
            "in the last backup."
        )
    else:
        sentence = (
            f"Forward returned a configuration for {returned:,} of {scoped:,} "
            f"managed devices in the last backup; {without:,} have no collected "
            "configuration in that snapshot (their collection failed or is not "
            "supported), so no file exists for them."
        )
    files = result.get("files_in_folder")
    if isinstance(files, (int, float)) and int(files) != returned:
        sentence += (
            f" The backup folder held {int(files):,} files after that run, "
            "which also counts files left from earlier runs."
        )
    unmapped = int(result.get("unmapped", 0) or 0)
    if unmapped:
        sentence += (
            f" {unmapped:,} configuration(s) came back for names with no NetBox "
            "device in this sync and were not written."
        )
    return sentence


def _config_backup_delivery_check(sync, state=None):
    """Is the chain from our commit to Validity's compliance run joined up?

    Three separate things must agree for a backed-up configuration to reach
    Validity, and every one of them succeeds independently while delivering
    nothing if another is wrong:

      1. the data source carries a `device_config_path` custom field, and it
         renders to the paths this plugin writes;
      2. some tenant's `data_source` custom field - or a data source marked
         `default` - binds devices to that data source;
      3. the data source has actually synced since the last push.

    Get any of them wrong and the backup job reports success, the repository
    holds the configurations, and Validity shows nothing. That is precisely
    the failure this check exists to name, because nothing else in either
    product will. Returns None when config backup is not enabled.
    """
    if state is None:
        state = config_backup_delivery_state(sync)
    if state is None:
        return None

    if not state["data_source_exists"]:
        return _check(
            name="Config backup delivery",
            status="warn",
            message=(
                "Config backup names a data source that no longer exists; "
                "no configuration is being written."
            ),
        )

    problems = []
    if state["last_synced"] is None:
        problems.append(
            f"data source “{state['data_source_name']}” has never synced, so "
            "its files are not visible to anything reading it"
        )

    if state["validity_installed"]:
        expected_prefix = state["_expected_prefix"]
        if not state["device_config_path_set"]:
            problems.append(
                "Validity is installed but the data source has no "
                "`device_config_path`, so Validity cannot locate any device's "
                "configuration - set it to "
                f"`{state['_expected_device_config_path']}`"
            )
        elif not state["device_config_path_matches_prefix"]:
            problems.append(
                "the data source's `device_config_path` "
                f"(“{state['_device_config_path']}”) does not match where this "
                f"plugin writes (`{expected_prefix}<device name>.cfg`) - set it "
                f"to `{state['_expected_device_config_path']}`"
            )
        if (
            not state["tenant_binding_check_errored"]
            and state["bound_via_tenant_or_default"] is False
        ):
            problems.append(
                "no tenant binds devices to this data source and no data "
                "source is marked `default`, so Validity will not read it "
                "for any device"
            )

    failure = (
        _config_backup_failure_sentence(state)
        if state.get("last_run_status") in ("errored", "failed")
        else None
    )
    if failure:
        problems.insert(0, failure)

    shortfall = config_backup_shortfall_sentence(state)
    if problems:
        message = "Config backup is enabled but " + "; ".join(problems) + "."
        if shortfall:
            message += " " + shortfall
        return _check(name="Config backup delivery", status="warn", message=message)
    message = (
        f"Config backup writes to “{state['data_source_name']}”, which "
        "has synced at least once and is reachable by its consumers. "
        "Whether that sync is newer than the most recent backup commit "
        "is not checked here."
    )
    if shortfall:
        message += " " + shortfall
    return _check(name="Config backup delivery", status="pass", message=message)


def _json_ready_result(result):
    if not result:
        return None
    ready = dict(result)
    completed = ready.get("completed_at")
    ready["completed_at"] = completed.isoformat() if completed else None
    return ready


def config_backup_card(state):
    """What the Health tab's config backup card shows, or ``enabled: False``.

    Everything an operator needs to answer "why are there fewer files than
    devices" without a shell: the last fetching run's counts, the sentence that
    explains the gap, and the exact Validity path for the folder in use.
    """
    if state is None:
        return {"enabled": False}
    return {
        "enabled": True,
        "data_source_exists": state["data_source_exists"],
        "last_run_status": state["last_run_status"],
        "last_run_at": (
            state["last_run_at"].isoformat() if state["last_run_at"] else None
        ),
        "last_skipped_reason": state["last_skipped_reason"],
        "config_backup_jobs_found": state["config_backup_jobs_found"],
        "last_result": _json_ready_result(state["last_result"]),
        "in_scope_devices_now": state["in_scope_devices_now"],
        "shortfall": config_backup_shortfall_sentence(state),
        "path_prefix_customized": state["path_prefix_customized"],
        "path_prefix_valid": state["path_prefix_valid"],
        "expected_device_config_path": state["expected_device_config_path"],
        "validity_installed": state["validity_installed"],
        "device_config_path_set": state["device_config_path_set"],
        "device_config_path_matches_prefix": state["device_config_path_matches_prefix"],
    }


def config_backup_delivery_bundle_payload(sync):
    """Value-free export of `config_backup_delivery_state`.

    No data source name, no `device_config_path` text - pks, booleans and a
    timestamp only. Answers exactly what blocked a customer's own delivery
    chain (an unset `branch` parameter, a data source that never synced, a
    missing Validity binding) without a diagnostic script.
    """
    state = config_backup_delivery_state(sync)
    if state is None:
        return {"enabled": False}
    return {
        "enabled": True,
        "data_source_pk": state["data_source_pk"],
        "data_source_exists": state["data_source_exists"],
        "branch_parameter_set": state["branch_parameter_set"],
        "last_synced": (
            state["last_synced"].isoformat() if state["last_synced"] else None
        ),
        "validity_installed": state["validity_installed"],
        "device_config_path_set": state["device_config_path_set"],
        "device_config_path_matches_prefix": state["device_config_path_matches_prefix"],
        # Whether the folder differs from the default, and whether it is usable;
        # never the folder itself.
        "path_prefix_customized": state["path_prefix_customized"],
        "path_prefix_valid": state["path_prefix_valid"],
        "in_scope_devices_now": state["in_scope_devices_now"],
        # The latest run that fetched from Forward: counts, ids and timestamps.
        # `null` with `config_backup_jobs_found: 0` means no backup job row
        # exists for this sync (never run, or removed by job retention), not
        # that the backup produced nothing.
        "config_backup_jobs_found": state["config_backup_jobs_found"],
        "last_skipped_reason": state["last_skipped_reason"],
        "last_result": _json_ready_result(state["last_result"]),
        "shortfall": config_backup_shortfall_sentence(state),
        "bound_via_tenant_or_default": state["bound_via_tenant_or_default"],
        "tenant_binding_check_errored": state["tenant_binding_check_errored"],
        # How config backup reaches the repository - never the url or proxy.
        "url_scheme": state["url_scheme"],
        "credentials_set": state["credentials_set"],
        "proxy_applies": state["proxy_applies"],
        "proxy_kind": state["proxy_kind"],
        "proxy_config_errored": state["proxy_config_errored"],
        "env_proxy_set": state["env_proxy_set"],
        # The latest run, as closed tokens.
        "last_run_status": state["last_run_status"],
        "last_run_at": (
            state["last_run_at"].isoformat() if state["last_run_at"] else None
        ),
        "last_failure_stage": state["last_failure_stage"],
        "last_failure_category": state["last_failure_category"],
    }


def _site_relabel_duplicates_check(sync):
    """A standing prompt when duplicate devices left by a site relabel exist.

    The repair is an operator action on Scope Reconciliation; without this the
    only sign of a backlog was a card on that page, and a card that rendered
    only when something was mergeable - so an estate whose every pair was held
    showed nothing anywhere. Local reads only; the per-pair protecting scan is
    skipped here and done by the merge itself.
    """
    from django.urls import reverse

    from .scope_reconciliation import site_relabel_held_by_reason
    from .scope_reconciliation import site_relabel_pairs

    try:
        report = site_relabel_pairs(sync, check_protecting=False)
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001 - a health page must render regardless
        return None
    pair_count = len(report["pairs"])
    held = site_relabel_held_by_reason(report)
    if not pair_count and not held:
        return None
    parts = []
    if pair_count:
        parts.append(
            f"{pair_count} duplicate device pair(s) left by a Forward site "
            "relabel are ready to merge: Scope Reconciliation -> Merge "
            "site-relabel duplicates keeps the older device (its primary IP "
            "and history) at the site Forward reports, and deletes the copy."
        )
    for entry in held:
        parts.append(f"{entry['count']} held because {entry['remedy']}.")
    check = _check(
        name="Site-relabel duplicates", status="warn", message=" ".join(parts)
    )
    check["url"] = reverse(
        "plugins:forward_netbox:forwardsync_scope_reconciliation",
        kwargs={"pk": sync.pk},
    )
    check["url_label"] = "Open Scope Reconciliation"
    return check


def _query_signature_drift_check(sync):
    """Warn when a map's PUBLISHED query no longer accepts what we send.

    `pip install -U` never rewrites a query already published into a
    customer's Forward org - so a release that changes a bundled query's
    `@query` parameter list breaks every execution against the stale
    published copy with an HTTP 400
    (`Provided argument, 'x' is not a parameter to the given query`), and
    the operator sees only "dependency preview query validation failed for
    N model(s)", never why. `parameter_signature_drift` (used by the
    on-demand "Export Live Query Drift Check") already computes this; this
    surfaces its last STORED result (`ForwardNQEMap.last_live_drift`, no
    live Forward call here) as a standing Health warning so an operator
    finds out before their next sync fails, not after.

    Returns None when no map has ever been checked, or every checked map's
    signature still matches.
    """
    mismatched = []
    checked_count = 0
    for query_map in sync.get_maps():
        stored = query_map.last_live_drift or {}
        if not stored:
            continue
        checked_count += 1
        if stored.get("status") == "live_query_id_parameter_mismatch":
            mismatched.append(query_map)
    if not checked_count:
        return None
    if not mismatched:
        return _check(
            name="Published query signatures",
            status="pass",
            message=(
                f"{checked_count} checked map(s) still accept the "
                "parameters this release sends."
            ),
        )
    names = ", ".join(sorted(m.model_string for m in mismatched)[:5])
    if len(mismatched) > 5:
        names += ", …"
    return _check(
        name="Published query signatures",
        status="danger",
        message=(
            f"{len(mismatched)} map(s) ({names}) are bound to a published "
            "query whose parameters no longer match what this release "
            "sends - every execution against it will fail with HTTP 400. "
            "Run Publish Bundled Queries to republish the current version."
        ),
    )


def _base_variant_conflict_check(sync):
    """Warn when a base query and its opt-in variant are both enabled.

    The alias/rules variants replace their base for the same NetBox model, so
    running both emits duplicate/conflicting rows (device_type churn). A design
    partner had both the base and the alias-aware device map enabled. Returns
    None when there is no conflict.
    """
    enabled_files = set()
    for query_map in sync.get_maps():
        if not getattr(query_map, "enabled", True):
            continue
        if not sync.is_model_enabled(query_map.model_string):
            continue
        query_default, _reason = builtin_query_default_for_map(query_map)
        if query_default:
            enabled_files.add(str(query_default.get("filename")))
    conflicts = [
        label
        for base, variant, label in _BASE_VARIANT_QUERY_PAIRS
        if base in enabled_files and variant in enabled_files
    ]
    if not conflicts:
        return None
    joined = ", ".join(conflicts)
    return _check(
        name="Conflicting query variants",
        status="warn",
        message=(
            f"Both the base and the opt-in variant are enabled for: {joined}. "
            "The variant replaces the base for the same model, so running both "
            "double-applies rows and churns — disable one of each pair."
        ),
    )


def _database_tables_check():
    """Fail loudly when an installed app's tables were never migrated.

    Branch provisioning replicates every branchable table with CREATE TABLE
    LIKE; a plugin in PLUGINS whose migrations were never applied kills the
    sync mid-provision. Surface it on the Health page with the remedy.
    """
    try:
        report = missing_branch_table_report()
    except Exception:  # noqa: BLE001 - diagnostics must never break Health
        return None
    if not report:
        return _check(
            name="Database tables",
            status="pass",
            message="Every branch-replicated table exists in the database.",
        )
    detail = "; ".join(f"{app}: {', '.join(tables)}" for app, tables in report.items())
    return _check(
        name="Database tables",
        status="fail",
        message=(
            f"Installed apps have missing database tables ({detail}) — branch "
            "provisioning will fail. This one genuinely needs an "
            "administrator: ask them to apply the migrations for those apps, "
            "or to remove the plugin from PLUGINS if it is not wanted."
        ),
    )


def _ingestion_url(ingestion):
    return ingestion.get_absolute_url()


def _run_size_check(sync):
    """Say so when a run is far larger than this model normally sees.

    Two sources, both local reads so this is safe on every sync-page load: a
    hold the merge step recorded on the ingestion's job (Auto merge stopped this
    run for review), and otherwise the latest run's applied counts compared with
    what earlier runs applied. The table-size comparison needs live counts and
    only runs at merge time and in the evidence section.
    """
    from .health_evidence import applied_change_history
    from .health_evidence import _job_statistics
    from .run_size_anomaly import assess_run_size
    from .run_size_anomaly import describe_finding
    from .run_size_anomaly import HOLD_JOB_DATA_KEY

    latest = sync.last_ingestion
    if latest is None:
        return None
    job = latest.job
    hold = (getattr(job, "data", None) or {}).get(HOLD_JOB_DATA_KEY)
    if hold and latest.can_queue_merge:
        sentences = " ".join(
            describe_finding(finding) for finding in hold.get("findings") or ()
        )
        check = _check(
            name="Run held for review",
            status="warn",
            message=(
                "Auto merge held this run instead of merging it: "
                f"{sentences} Open the ingestion and review its changes. Merge "
                "them from there if they are expected, or delete the "
                "ingestion to discard them."
            ),
        )
        check["url"] = _ingestion_url(latest)
        check["url_label"] = "Review the held ingestion"
        return check
    statistics = _job_statistics(job)
    models = {
        model: {"changes": counts.get("applied", 0), "existing_rows": None}
        for model, counts in statistics.items()
    }
    findings = assess_run_size(models, history=applied_change_history(sync))
    if not findings:
        return None
    check = _check(
        name="Unusually large run",
        status="warn",
        message=(
            " ".join(describe_finding(finding) for finding in findings)
            + " If that is not expected, compare the model's NetBox row count "
            "with Forward's in Health before the next sync."
        ),
    )
    check["url"] = _ingestion_url(latest)
    check["url_label"] = "Open the ingestion"
    return check


def _baseline_never_completed_check(sync):
    """Every run is a full run when no baseline was ever promoted."""
    latest = sync.last_ingestion
    if latest is None or sync.latest_baseline_ingestion() is not None:
        return None
    finished = sync.forwardingestion_set.filter(job__completed__isnull=False).count()
    if finished < 2:
        return None
    check = _check(
        name="Baseline never completed",
        status="warn",
        message=(
            f"{finished} runs have finished but none has been promoted to a "
            "baseline, so every run is a full run that re-derives everything. "
            "A failed row blocks promotion: open the latest ingestion and "
            "resolve or accept the failures listed there."
        ),
    )
    check["url"] = _ingestion_url(latest)
    check["url_label"] = "Open the ingestion"
    return check


def _row_count_gap_check(sync, row_counts):
    """NetBox far below Forward means earlier runs never loaded the model."""
    from .run_size_anomaly import MIN_ESTABLISHED_ROWS

    if sync.last_ingestion is None:
        return None
    gaps = []
    for entry in row_counts.get("models") or ():
        forward = entry.get("forward_rows")
        netbox = entry.get("netbox_rows")
        if (
            isinstance(forward, int)
            and isinstance(netbox, int)
            and forward >= MIN_ESTABLISHED_ROWS
            and netbox * 2 < forward
        ):
            gaps.append(
                f"{entry['model']}: NetBox holds {netbox:,} of the {forward:,} "
                "rows Forward reports"
            )
    if not gaps:
        return None
    return _check(
        name="NetBox holds far fewer rows than Forward",
        status="warn",
        message=(
            "; ".join(gaps)
            + ". The next run will create the difference. If that is not "
            "expected, check the model's map and scope before running it."
        ),
    )


def sync_health_summary(sync, *, include_evidence=False):
    """Everything Health knows about a sync.

    ``include_evidence`` adds live row counts and the recent-ingestion evidence,
    which run aggregate queries over large tables. The Health tab and the
    support bundle ask for them; the sync page, which builds this on every load
    for its attention banner, does not.
    """
    from .ownership import ownership_finalization_summary

    optional_plugin_capabilities = integration_capability_summary()
    all_maps = list(sync.get_maps())
    maps = [
        query_map
        for query_map in all_maps
        if sync.is_model_enabled(query_map.model_string)
    ]
    latest_ingestion = sync.last_ingestion
    ownership_finalization = ownership_finalization_summary(
        sync,
        generation=getattr(latest_ingestion, "pk", None),
    )
    validation_run = sync.latest_validation_run
    query_mode_counts = Counter(query_map.execution_mode for query_map in maps)
    raw_maps = [query_map for query_map in maps if query_map.execution_mode == "query"]
    data_file_maps = [
        query_map for query_map in maps if _looks_data_file_dependent(query_map)
    ]
    model_summary = _model_summary(sync, all_maps)
    apply_engines = _apply_engine_summary(sync, model_summary["enabled_models"])
    fetch_contracts = _fetch_contract_summary(model_summary["enabled_models"])
    delete_wave = _delete_wave_summary(latest_ingestion)
    throughput = _throughput_summary(sync, latest_ingestion)
    dependency_preflight = _dependency_preflight_summary(
        sync,
        model_summary["enabled_models"],
    )
    density_learning = _density_learning_summary(sync)
    collection_gap = _collection_gap_summary(sync)
    out_of_scope = _out_of_scope_summary(sync)
    uncovered = _uncovered_summary(sync)
    quarantine_cadence = _quarantine_cadence_summary(sync)
    latest_ingestion_summary = _ingestion_summary(latest_ingestion) or {}
    dependency_lookup_cache = latest_ingestion_summary.get(
        "dependency_lookup_cache", {}
    )
    dependency_parent_coverage = latest_ingestion_summary.get(
        "dependency_parent_coverage", {}
    )
    api_usage = _api_usage_summary(
        latest_ingestion_summary.get("forward_api_usage", {})
    )
    query_drift = [local_query_binding_drift(query_map) for query_map in maps]
    _elevate_optin_pinned_query_drift(
        query_drift, getattr(getattr(sync, "source", None), "parameters", None) or {}
    )
    query_drift_summary = _query_drift_summary(query_drift)
    next_run = _next_run_expectation(sync, maps, raw_maps)
    checks = _health_checks(
        sync=sync,
        maps=maps,
        model_summary=model_summary,
        query_drift=query_drift,
        query_drift_summary=query_drift_summary,
        raw_maps=raw_maps,
        data_file_maps=data_file_maps,
        validation_run=validation_run,
        latest_ingestion=latest_ingestion,
        dependency_preflight=dependency_preflight,
        delete_wave=delete_wave,
        throughput=throughput,
        next_run=next_run,
    )
    optin_feature_check = _optin_feature_map_state_check(sync)
    if optin_feature_check is not None:
        checks.append(optin_feature_check)
    site_rules_check = _site_rules_map_state_check(sync)
    if site_rules_check is not None:
        checks.append(site_rules_check)
    fast_path_check = _fast_path_runtime_check()
    if fast_path_check is not None:
        checks.append(fast_path_check)
    config_backup_state = config_backup_delivery_state(sync)
    config_backup_check = _config_backup_delivery_check(sync, config_backup_state)
    if config_backup_check is not None:
        checks.append(config_backup_check)
    site_relabel_check = _site_relabel_duplicates_check(sync)
    if site_relabel_check is not None:
        checks.append(site_relabel_check)
    run_size_check = _run_size_check(sync)
    if run_size_check is not None:
        checks.append(run_size_check)
    baseline_check = _baseline_never_completed_check(sync)
    if baseline_check is not None:
        checks.append(baseline_check)
    row_counts = {}
    recent_ingestions = {}
    if include_evidence:
        from .health_evidence import recent_ingestions_evidence
        from .health_evidence import row_count_evidence

        row_counts = row_count_evidence(sync, model_summary["enabled_models"])
        recent_ingestions = recent_ingestions_evidence(sync)
        row_count_gap_check = _row_count_gap_check(sync, row_counts)
        if row_count_gap_check is not None:
            checks.append(row_count_gap_check)
    query_signature_drift_check = _query_signature_drift_check(sync)
    if query_signature_drift_check is not None:
        checks.append(query_signature_drift_check)
    variant_conflict_check = _base_variant_conflict_check(sync)
    if variant_conflict_check is not None:
        checks.append(variant_conflict_check)
    database_tables_check = _database_tables_check()
    if database_tables_check is not None:
        checks.append(database_tables_check)
    query_contract_preflight = _persisted_query_contract_preflight(maps)
    if query_contract_preflight["issues"]:
        checks.append(
            _check(
                name="Query execution contracts",
                status=_query_contract_preflight_status(
                    query_contract_preflight["issues"]
                ),
                message=_query_contract_preflight_message(
                    query_contract_preflight["issues"]
                ),
            )
        )
    if ownership_finalization["required_domains"]:
        if ownership_finalization["complete"]:
            ownership_status = "pass"
            ownership_message = (
                "Durable ownership reconciliation is current for the latest ingestion."
            )
        elif ownership_finalization["failed_domains"]:
            ownership_status = "fail"
            ownership_message = (
                "Durable ownership reconciliation failed for the latest ingestion; "
                "inspect the ownership finalization and support-bundle evidence."
            )
        else:
            ownership_status = "warn"
            ownership_message = (
                "Durable ownership reconciliation is pending for the latest ingestion."
            )
        checks.append(
            _check(
                name="Ownership reconciliation",
                status=ownership_status,
                message=ownership_message,
            )
        )

    return {
        "source": _source_summary(sync),
        "runtime": _runtime_summary(sync),
        "models": model_summary,
        "apply_engines": apply_engines,
        "fetch_contracts": fetch_contracts,
        "dependency_preflight": dependency_preflight,
        "delete_wave": delete_wave,
        "throughput": throughput,
        "density_learning": density_learning,
        "collection_gap": collection_gap,
        "out_of_scope": out_of_scope,
        "uncovered": uncovered,
        # Counts that look wrong but may not be, each with a reason and the next
        # action. Heavier than the rest, so only where the evidence is wanted.
        "explained_findings": _explained_findings(sync) if include_evidence else [],
        # How the device numbers fit together, from the stored scope report, so no
        # Forward call and only where the evidence is wanted.
        "reconciliation": _reconciliation(sync) if include_evidence else None,
        "quarantine_cadence": quarantine_cadence,
        "ownership_finalization": ownership_finalization,
        "dependency_lookup_cache": dependency_lookup_cache,
        "dependency_parent_coverage": dependency_parent_coverage,
        "optional_plugin_capabilities": optional_plugin_capabilities,
        "optional_plugin_capabilities_ui": {
            key.split(".", 1)[0]: value
            for key, value in optional_plugin_capabilities.items()
        },
        "query_drift_summary": query_drift_summary,
        "query_contract_preflight": query_contract_preflight,
        "analysis_summary": (
            latest_ingestion.get_analysis_summary()
            if latest_ingestion is not None
            else {}
        ),
        "query_path_resolution": (
            _query_path_resolution_summary_impl(latest_ingestion)
            if latest_ingestion is not None
            else {}
        ),
        "query_modes": {
            "query": query_mode_counts.get("query", 0),
            "query_id": query_mode_counts.get("query_id", 0),
            "query_path": query_mode_counts.get("query_path", 0),
            "diff_capable": len(maps) - len(raw_maps),
            "maps": [_query_map_summary(query_map) for query_map in maps],
            "raw_query_maps": [_query_map_summary(query_map) for query_map in raw_maps],
            "data_file_maps": [
                _query_map_summary(query_map) for query_map in data_file_maps
            ],
            "local_drift": query_drift,
        },
        "latest_validation": _validation_summary(validation_run),
        "latest_ingestion": latest_ingestion_summary,
        "api_usage": api_usage,
        "next_run": next_run,
        "checks": checks,
        "config_backup": config_backup_card(config_backup_state),
        "evidence_included": include_evidence,
        "row_counts": row_counts,
        "recent_ingestions": recent_ingestions,
    }


_CONTRACT_ISSUE_REMEDIATION = {
    "unresolved_full_commit": (
        "no commit is stored on the map. This is the normal state for a map "
        "bound by query ID or repository path, because head is resolved at "
        "sync time and not persisted, so it does not by itself mean the model "
        "will be skipped. Pin a commit only if you need the revision frozen"
    ),
    "identical_full_diff_commit": (
        "the full and diff contracts point at the same commit, so a diff would "
        "re-execute the full query. Re-resolve the diff contract"
    ),
    "missing_diff_source_hash": (
        "a diff commit is pinned with no source hash to verify it against. "
        "Re-resolve the diff contract so its source is attested"
    ),
}


# `unresolved_full_commit` here means "no commit stored on the map", which is the
# normal resting state for a query-ID or path binding: head is resolved during
# the sync and never written back. It is NOT the runtime execution contract's
# reason code of the same name, which does mean the model was refused.
#
# Proven by a customer bundle: 32 of 32 maps reported this both while the sync
# applied nothing AND after the same sync applied 24,748 changes. A signal that
# is identical when broken and when healthy cannot gate a sync, and reporting it
# as a failure sent an investigation down the wrong path.
_NON_BLOCKING_CONTRACT_ISSUES = {"unresolved_full_commit"}


def _query_contract_preflight_status(issues):
    """`fail` only for issues that actually stop a sync."""
    if any(
        str(issue.get("type") or "") not in _NON_BLOCKING_CONTRACT_ISSUES
        for issue in issues
    ):
        return "fail"
    return "info"


def _query_contract_preflight_message(issues):
    """One actionable line per distinct problem, not a wall of identical rows.

    A customer whose every map reported `unresolved_full_commit` saw only
    "correct the reported type-only contract issues" against 32 rows that all
    said the same thing, with no indication of which maps, what was wrong, or
    what to do about it. The reason codes here describe *persisted map state*
    and deliberately share their names with the runtime execution contract, so
    the message says which one it is.
    """
    grouped = {}
    for issue in issues:
        grouped.setdefault(str(issue.get("type") or "unknown"), []).append(
            str(issue.get("model") or "")
        )
    parts = []
    for issue_type, models in sorted(grouped.items()):
        named = sorted({model for model in models if model})
        sample = ", ".join(named[:3])
        if len(named) > 3:
            sample += f", +{len(named) - 3} more"
        remediation = _CONTRACT_ISSUE_REMEDIATION.get(
            issue_type, "review the map's persisted execution contract"
        )
        parts.append(f"{len(models)} map(s) [{sample}]: {remediation}.")
    blocking = _query_contract_preflight_status(issues) == "fail"
    lead = (
        "Enabled NQE maps have persisted execution contract issues that will "
        "skip those models. "
        if blocking
        else "Enabled NQE maps have no stored commit. This is informational: "
        "head is resolved at sync time. "
    )
    return lead + " ".join(parts)


def _persisted_query_contract_preflight(maps):
    issues = []
    for query_map in maps:
        full_commit_id = str(getattr(query_map, "commit_id", "") or "").strip()
        diff_commit_id = str(getattr(query_map, "diff_commit_id", "") or "").strip()
        if query_map.execution_mode != "query" and (
            not full_commit_id or full_commit_id == "head"
        ):
            issues.append(
                {
                    "map_id": query_map.pk,
                    "model": query_map.model_string,
                    "type": "unresolved_full_commit",
                }
            )
        if diff_commit_id and diff_commit_id == full_commit_id:
            issues.append(
                {
                    "map_id": query_map.pk,
                    "model": query_map.model_string,
                    "type": "identical_full_diff_commit",
                }
            )
        if (
            diff_commit_id
            and not str(getattr(query_map, "diff_source_sha256", "") or "").strip()
        ):
            issues.append(
                {
                    "map_id": query_map.pk,
                    "model": query_map.model_string,
                    "type": "missing_diff_source_hash",
                }
            )
    return {
        "consistent": not issues,
        "issue_count": len(issues),
        "issues": issues,
    }


def live_source_health_check(sync):
    source = sync.source
    parameters = source.parameters or {}
    configured_network_id = str(parameters.get("network_id") or "").strip()
    result = {
        "source": {
            "id": source.pk,
            "name": source.name,
            "status": source.status,
            "url": source.url,
            "type": source.type,
        },
        "reachable": False,
        "configured_network_id_present": bool(configured_network_id),
        "configured_network_visible": None,
        "network_count": None,
        "latest_processed_snapshot_available": None,
        "checks": [],
    }
    try:
        client = source.get_client()
        networks = get_networks(client)
    except Exception as exc:
        logger.warning("Forward API health lookup failed (%s)", type(exc).__name__)
        result["checks"].append(
            _check(
                name="Forward API reachability",
                status="fail",
                message="Forward API lookup failed. Review server logs and source connectivity.",
            )
        )
        return result

    result["reachable"] = True
    result["network_count"] = len(networks)
    result["checks"].append(
        _check(
            name="Forward API reachability",
            status="pass",
            message=f"Forward API returned {len(networks)} visible network(s).",
        )
    )
    if not configured_network_id:
        result["checks"].append(
            _check(
                name="Configured network",
                status="warn",
                message="No Forward network is configured on this source.",
            )
        )
        return result

    result["configured_network_visible"] = any(
        str(network.get("id") or "").strip() == configured_network_id
        for network in networks
    )
    result["checks"].append(
        _check(
            name="Configured network",
            status="pass" if result["configured_network_visible"] else "fail",
            message=(
                "Configured Forward network is visible to this source."
                if result["configured_network_visible"]
                else "Configured Forward network was not returned by Forward."
            ),
        )
    )
    if not result["configured_network_visible"]:
        return result

    try:
        get_latest_processed_snapshot_id(client, configured_network_id)
    except Exception as exc:
        logger.warning(
            "Latest processed snapshot health lookup failed (%s)",
            type(exc).__name__,
        )
        result["latest_processed_snapshot_available"] = False
        result["checks"].append(
            _check(
                name="Latest processed snapshot",
                status="fail",
                message=(
                    "latestProcessed snapshot lookup failed. Review server logs and "
                    "the configured network."
                ),
            )
        )
        return result

    result["latest_processed_snapshot_available"] = True
    result["checks"].append(
        _check(
            name="Latest processed snapshot",
            status="pass",
            message="latestProcessed snapshot is available for the configured network.",
        )
    )
    return result


def live_data_file_health_check(sync):
    maps = [
        query_map
        for query_map in sync.get_maps()
        if sync.is_model_enabled(query_map.model_string)
    ]
    required_data_files = _required_data_files(maps)
    result = {
        "enabled_data_file_map_count": len(
            [query_map for query_map in maps if _looks_data_file_dependent(query_map)]
        ),
        "required_data_files": sorted(required_data_files),
        "snapshot_selector": sync.get_snapshot_id(),
        "checks": [],
        "results": [],
    }
    if not required_data_files:
        result["checks"].append(
            _check(
                name="Data-file freshness",
                status="pass",
                message="No enabled maps require Forward NQE data files.",
            )
        )
        return result

    network_id = sync.get_network_id()
    if not network_id:
        result["checks"].append(
            _check(
                name="Data-file freshness",
                status="fail",
                message="No Forward network is configured on this source.",
            )
        )
        return result

    client = sync.source.get_client()
    try:
        resolved_snapshot_id = resolve_snapshot_id(sync, client=client)
    except Exception as exc:
        logger.warning(
            "Selected snapshot health resolution failed (%s)", type(exc).__name__
        )
        result["checks"].append(
            _check(
                name="Data-file freshness",
                status="fail",
                message=(
                    "Could not resolve the selected Forward snapshot. Review server "
                    "logs and source connectivity."
                ),
            )
        )
        return result

    for data_file_name in sorted(required_data_files):
        probe = DATA_FILE_PROBES[data_file_name]
        probe_result = _probe_data_file(
            client=client,
            network_id=network_id,
            snapshot_id=resolved_snapshot_id,
            data_file_name=data_file_name,
            extension=probe["extension"],
            label=probe["label"],
        )
        result["results"].append(probe_result)

    missing = [item for item in result["results"] if item["status"] != "present"]
    result["checks"].append(
        _check(
            name="Data-file freshness",
            status="pass" if not missing else "warn",
            message=(
                "Every enabled data-file-backed map has rows visible in the selected snapshot."
                if not missing
                else (
                    f"{len(missing)} required data file(s) are missing, empty, or "
                    "not visible in the selected snapshot."
                )
            ),
        )
    )
    return result


def _required_data_files(query_maps):
    required = set()
    for query_map in query_maps:
        haystack = " ".join(
            str(value or "").lower()
            for value in (query_map.name, query_map.query_path, query_map.query)
        )
        for data_file_name, probe in DATA_FILE_PROBES.items():
            if any(hint in haystack for hint in probe["hints"]):
                required.add(data_file_name)
    return required


def _probe_data_file(
    *,
    client,
    network_id,
    snapshot_id,
    data_file_name,
    extension,
    label,
):
    query = _data_file_probe_query(data_file_name=data_file_name, extension=extension)
    try:
        rows = run_nqe_query(
            client,
            query=query,
            network_id=network_id,
            snapshot_id=snapshot_id,
            limit=1,
        )
    except Exception as exc:
        logger.warning(
            "Forward NQE data-file health probe failed for %s (%s)",
            data_file_name,
            type(exc).__name__,
        )
        return {
            "data_file": data_file_name,
            "label": label,
            "status": "lookup_failed",
            "value_present": False,
            "row_count": None,
            "message": (
                "Forward NQE could not read this data-file extension from the "
                "selected snapshot. Review server logs and source connectivity."
            ),
        }

    row = rows[0] if rows else {}
    value_present = bool(row.get("value_present"))
    row_count = row.get("row_count")
    if value_present and row_count is not None and int(row_count) > 0:
        status = "present"
        message = f"{label} is visible in the selected snapshot."
    elif value_present:
        status = "empty"
        message = f"{label} is visible in the selected snapshot but has no rows."
    else:
        status = "not_captured"
        message = (
            f"{label} is defined but no value is captured in the selected snapshot; "
            "run or reprocess a Forward snapshot after uploading the data file."
        )
    return {
        "data_file": data_file_name,
        "label": label,
        "status": status,
        "value_present": value_present,
        "row_count": row_count,
        "message": message,
    }


def _data_file_probe_query(*, data_file_name, extension):
    return f"""
foreach x in fromTo(1, 1)
let data_file = network.extensions.{extension}
select {{
  data_file: "{data_file_name}",
  value_present: isPresent(data_file.value),
  row_count: if isPresent(data_file.value) then length(data_file.value) else 0
}}
""".strip()


def _source_summary(sync):
    return _source_summary_impl(sync)


def _runtime_summary(sync):
    return _runtime_summary_impl(sync)


def _model_summary(sync, maps):
    return _model_summary_impl(sync, maps)


def _apply_engine_summary(sync, model_strings):
    return _apply_engine_summary_impl(sync, model_strings)


def _fetch_contract_summary(model_strings):
    return _fetch_contract_summary_impl(model_strings)


def _density_learning_summary(sync):
    return _density_learning_summary_impl(sync)


def _job_data_count_trend(sync, count_key):
    """Delta in a reconciliation count since the previous tag reconciliation.

    The ``tag_forward_backfilled_devices`` job records ``total_backfilled`` and
    ``total_out_of_scope`` in its ``job.data`` on every run, so the last two
    completed runs give a cheap growth signal without extra storage. Returns
    ``{previous, latest, delta}`` (delta can be negative when the bucket shrinks)
    or ``None`` when there is no prior run to compare against.
    """
    from core.choices import JobStatusChoices
    from core.models import Job
    from django.contrib.contenttypes.models import ContentType

    try:
        content_type = ContentType.objects.get_for_model(sync.__class__)
        history = list(
            Job.objects.filter(
                object_type=content_type,
                object_id=sync.pk,
                status=JobStatusChoices.STATUS_COMPLETED,
                data__has_key=count_key,
            )
            .order_by("-created", "-pk")
            .values_list("data", flat=True)[:2]
        )
    except Exception:  # pragma: no cover - defensive; trend is best-effort
        return None
    counts = [
        entry.get(count_key)
        for entry in history
        if isinstance(entry, dict) and isinstance(entry.get(count_key), int)
    ]
    if len(counts) < 2:
        return None
    return {"previous": counts[1], "latest": counts[0], "delta": counts[0] - counts[1]}


def _backfilled_count_trend(sync):
    return _job_data_count_trend(sync, "total_backfilled")


def _collection_gap_summary(sync):
    """Collection-gap signal from the persisted ``forward-backfilled`` tag.

    Counts devices the Tag backfilled devices action flagged (in scope but not
    freshly collected in the latest snapshot). Uses the stored tag — a cheap DB
    count — rather than a live Forward query, so it never blocks the health
    summary. A non-zero count usually points at a Forward collection gap
    (unreachable / canceled collection), not a plugin problem.
    """
    from dcim.models import Device

    from .scope_reconciliation import BACKFILLED_TAG_SLUG

    count = Device.objects.filter(tags__slug=BACKFILLED_TAG_SLUG).count()
    if count == 0:
        return {
            "available": True,
            "status": "info",
            "backfilled_count": 0,
            "trend_delta": None,
            "tag_slug": BACKFILLED_TAG_SLUG,
            "message": (
                "No devices flagged forward-backfilled. Run Tag backfilled devices "
                "from Scope Reconciliation to refresh this signal."
            ),
        }
    trend = _backfilled_count_trend(sync)
    growing = bool(trend and trend["delta"] > 0)
    trend_note = ""
    if trend and trend["delta"] > 0:
        trend_note = (
            f" Up {trend['delta']} since the previous reconciliation "
            f"({trend['previous']} -> {trend['latest']}) — collection is degrading."
        )
    elif trend and trend["delta"] < 0:
        trend_note = (
            f" Down {abs(trend['delta'])} since the previous reconciliation "
            f"({trend['previous']} -> {trend['latest']}) — collection is recovering."
        )
    return {
        "available": True,
        # A growing gap is worse than a steady one: escalate so it stands out.
        "status": "danger" if growing else "warn",
        "backfilled_count": count,
        "trend_delta": trend["delta"] if trend else None,
        "tag_slug": BACKFILLED_TAG_SLUG,
        "message": (
            f"{count} device(s) tagged forward-backfilled — in scope but not "
            "freshly collected in the latest snapshot. Open Scope Reconciliation "
            "for the per-reason breakdown (auth vs timeout vs incomplete setup) "
            "and fix Forward collection for these devices, or filter the device "
            f"list by the forward-backfilled tag.{trend_note}"
        ),
    }


def _out_of_scope_summary(sync):
    """Out-of-scope orphan signal from the persisted ``forward-out-of-scope`` tag.

    Counts NetBox devices that match none of the sync's included Forward tags
    (the removable orphans), using the stored tag — a cheap DB count, no live
    Forward query. The mirror of the backfilled signal: backfilled devices are in
    scope and kept; these are out of scope and removable via Scope Reconciliation
    -> Prune orphans.
    """
    from dcim.models import Device

    from .scope_reconciliation import OUT_OF_SCOPE_TAG_SLUG

    count = Device.objects.filter(tags__slug=OUT_OF_SCOPE_TAG_SLUG).count()
    if count == 0:
        return {
            "available": True,
            "status": "info",
            "out_of_scope_count": 0,
            "trend_delta": None,
            "tag_slug": OUT_OF_SCOPE_TAG_SLUG,
            "message": (
                "No NetBox devices are out of scope. Run Tag backfilled devices "
                "from Scope Reconciliation to refresh this signal."
            ),
        }
    trend = _job_data_count_trend(sync, "total_out_of_scope")
    trend_note = ""
    if trend and trend["delta"] > 0:
        trend_note = (
            f" Up {trend['delta']} since the previous reconciliation "
            f"({trend['previous']} -> {trend['latest']})."
        )
    elif trend and trend["delta"] < 0:
        trend_note = (
            f" Down {abs(trend['delta'])} since the previous reconciliation "
            f"({trend['previous']} -> {trend['latest']})."
        )
    return {
        "available": True,
        # Escalate on growth, as the collection-gap signal does. This was a
        # fixed `warn`, which made a steadily growing orphan set look no
        # different from a stable one.
        "status": "danger" if trend and trend["delta"] > 0 else "warn",
        "out_of_scope_count": count,
        "trend_delta": trend["delta"] if trend else None,
        "tag_slug": OUT_OF_SCOPE_TAG_SLUG,
        "message": (
            f"{count} NetBox device(s) tagged forward-out-of-scope — they match "
            "none of the sync's included Forward tags. Review and remove them via "
            "Scope Reconciliation -> Prune orphans, or filter the device list by "
            f"the forward-out-of-scope tag.{trend_note}"
        ),
    }


def _quarantine_cadence_summary(sync):
    """What the absence quarantine actually means on THIS sync's schedule.

    The defaults - three runs AND 72 hours - were a guess at one deployment's
    cadence, recorded as such in three release plans. They are tunable per
    source without a release, but nothing showed an operator what they add up
    to on their own interval: on an hourly sync the runs threshold is met in
    three hours and the 72-hour one binds; on a weekly sync three runs is three
    weeks and the runs threshold binds. This says which, and how long a
    disabled device is actually protected before the prune will believe it is
    gone. Informational: nothing here is a defect, and a schedule with no
    interval (manual runs only) says so rather than guessing.
    """
    from .scope_reconciliation import absence_quarantine_thresholds

    runs, hours = absence_quarantine_thresholds(sync)
    interval_minutes = getattr(sync, "interval", None)
    if not interval_minutes:
        return {
            "available": True,
            "status": "info",
            "required_runs": runs,
            "required_hours": hours,
            "interval_minutes": None,
            "effective_hours": None,
            "binding": None,
            "message": (
                f"The prune believes an absence after {runs} consecutive runs "
                f"AND {hours} hours. This sync has no recurrence interval, so "
                "the runs half depends on when syncs are started by hand; the "
                f"{hours}-hour half always applies."
            ),
        }
    runs_hours = round(runs * int(interval_minutes) / 60, 1)
    effective = max(float(hours), runs_hours)
    binding = "hours" if float(hours) >= runs_hours else "runs"
    return {
        "available": True,
        "status": "info",
        "required_runs": runs,
        "required_hours": hours,
        "interval_minutes": int(interval_minutes),
        "effective_hours": effective,
        "binding": binding,
        "message": (
            f"The prune believes an absence after {runs} consecutive runs AND "
            f"{hours} hours. At this sync's {int(interval_minutes)}-minute "
            f"interval, {runs} runs is {runs_hours} hours, so the "
            f"{'hours' if binding == 'hours' else 'runs'} threshold binds and a "
            f"device disabled in Forward is protected for about {effective} "
            "hours before it becomes prune-eligible. Both thresholds are source "
            "parameters (device_tag_prune_absence_runs / _hours)."
        ),
    }


def _reconciliation(sync):
    from .reconciliation_strip import reconciliation_strip

    try:
        return reconciliation_strip(sync)
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001 - the strip must never break Health
        logger.exception("Could not build the device reconciliation strip.")
        return None


def _explained_findings(sync):
    from .explained_findings import explained_findings

    try:
        return explained_findings(sync)
    except JobTimeoutException:
        raise
    except Exception:  # noqa: BLE001 - an explanation must never break Health
        logger.exception("Could not build the explained findings.")
        return []


def _uncovered_summary(sync):
    """Uncovered-device signal from the persisted ``forward-uncovered`` tag.

    Devices this sync created that the current Forward tag-scope result no
    longer covers. This is the count that GROWS: a device disabled in Forward
    drops out of the result and, since the absence quarantine, is kept rather
    than pruned, so it accumulates here by design. "It keeps growing" was a
    customer's actual complaint, and until this signal existed nothing warned
    when it did - the bucket had a count on one page and no trend anywhere.

    Cheap DB count of the stored tag, no live Forward query, like its two
    siblings. Escalates on growth like the collection-gap signal does.
    """
    from dcim.models import Device

    from .scope_reconciliation import UNCOVERED_TAG_SLUG

    count = Device.objects.filter(tags__slug=UNCOVERED_TAG_SLUG).count()
    if count == 0:
        return {
            "available": True,
            "status": "info",
            "uncovered_count": 0,
            "trend_delta": None,
            "tag_slug": UNCOVERED_TAG_SLUG,
            "message": (
                "No devices flagged forward-uncovered. Run Tag backfilled devices "
                "from Scope Reconciliation to refresh this signal."
            ),
        }
    trend = _job_data_count_trend(sync, "total_uncovered")
    growing = bool(trend and trend["delta"] > 0)
    trend_note = ""
    if growing:
        trend_note = (
            f" Up {trend['delta']} since the previous reconciliation "
            f"({trend['previous']} -> {trend['latest']}) — more of this sync's "
            "devices are leaving the Forward result than returning to it."
        )
    elif trend and trend["delta"] < 0:
        trend_note = (
            f" Down {abs(trend['delta'])} since the previous reconciliation "
            f"({trend['previous']} -> {trend['latest']})."
        )
    return {
        "available": True,
        "status": "danger" if growing else "warn",
        "uncovered_count": count,
        "trend_delta": trend["delta"] if trend else None,
        "tag_slug": UNCOVERED_TAG_SLUG,
        "message": (
            f"{count} device(s) tagged forward-uncovered — created by this sync "
            "but absent from the current Forward tag-scope result. Open Scope "
            "Reconciliation for the split by cause (gone from Forward, in "
            "Forward but untagged, or a custom-command source), or filter the "
            f"device list by the forward-uncovered tag.{trend_note} This is not "
            "the Scope page's total of devices with no include tag, which also "
            "includes devices this sync never created and does not manage; the "
            'Scope page\'s "Uncovered: created by this sync" row is this figure.'
        ),
    }


def _dependency_preflight_summary(sync, enabled_models):
    return _dependency_preflight_summary_impl(sync, enabled_models)


def _delete_wave_summary(latest_ingestion):
    return _delete_wave_summary_impl(latest_ingestion)


def _throughput_summary(sync, latest_ingestion):
    return _throughput_summary_impl(sync, latest_ingestion)


def _query_map_summary(query_map):
    return _query_map_summary_impl(query_map)


def _validation_summary(validation_run):
    return _validation_summary_impl(validation_run)


def _ingestion_summary(ingestion):
    return _ingestion_summary_impl(ingestion)


def _api_usage_summary(raw_summary):
    raw_summary = raw_summary if isinstance(raw_summary, dict) else {}
    if not raw_summary:
        return {"available": False, "counters": {}, "budget": {}}
    budget = raw_summary.get("budget") or {}
    counters = {
        key: value
        for key, value in raw_summary.items()
        if key not in {"budget", "step_query_parameters"}
    }
    return {
        "available": True,
        "counters": counters,
        "budget": dict(budget) if isinstance(budget, dict) else {},
        "step_query_parameters": list(raw_summary.get("step_query_parameters") or []),
    }


def _next_run_expectation(sync, maps, raw_maps):
    reasons = []
    blockers = []
    if sync.get_snapshot_id() != LATEST_PROCESSED_SNAPSHOT:
        reasons.append("snapshot_selector_is_fixed")
        blockers.append(
            {
                "reason": "snapshot_selector_is_fixed",
                "scope": "sync",
                "message": (
                    "The sync is pinned to a fixed snapshot selector, so the next "
                    "run cannot be treated as a latestProcessed diff candidate."
                ),
            }
        )
    if not maps:
        reasons.append("no_enabled_maps")
        blockers.append(
            {
                "reason": "no_enabled_maps",
                "scope": "sync",
                "message": "No enabled NQE maps are available for this sync.",
            }
        )
    if raw_maps:
        reasons.append("raw_query_maps_cannot_use_forward_diffs")
        blockers.extend(
            {
                "reason": "raw_query_maps_cannot_use_forward_diffs",
                "scope": "map",
                "map": query_map.name,
                "model": query_map.model_string,
                "execution_mode": query_map.execution_mode,
                "message": (
                    "Raw query text maps cannot use Forward nqe-diffs; bind this "
                    "map by repository path or direct query ID for diff eligibility."
                ),
            }
            for query_map in raw_maps
        )

    baseline = sync.latest_baseline_ingestion()
    if baseline is None:
        reasons.append("no_baseline_ready_ingestion")
        blockers.append(
            {
                "reason": "no_baseline_ready_ingestion",
                "scope": "sync",
                "message": (
                    "No successful baseline-ready ingestion is available for this sync."
                ),
            }
        )

    if reasons:
        mode = "full_or_reconciliation"
        message = (
            "The next run is expected to use a full or reconciliation path before "
            "it can rely on Forward diffs."
        )
    else:
        mode = "diff_eligible"
        message = (
            "The next run is eligible to use Forward diffs if the resolved latest "
            "snapshot differs from the recorded baseline snapshot."
        )
    return {
        "mode": mode,
        "message": message,
        "reasons": reasons,
        "blockers": blockers,
        "baseline_ingestion": baseline.pk if baseline else None,
        "baseline_snapshot_id": baseline.snapshot_id if baseline else "",
    }


def _health_checks(
    *,
    sync,
    maps,
    model_summary,
    query_drift,
    query_drift_summary,
    raw_maps,
    data_file_maps,
    validation_run,
    latest_ingestion,
    dependency_preflight,
    delete_wave,
    throughput,
    next_run,
):
    return _health_checks_impl(
        sync=sync,
        maps=maps,
        model_summary=model_summary,
        query_drift=query_drift,
        query_drift_summary=query_drift_summary,
        raw_maps=raw_maps,
        data_file_maps=data_file_maps,
        validation_run=validation_run,
        latest_ingestion=latest_ingestion,
        dependency_preflight=dependency_preflight,
        delete_wave=delete_wave,
        throughput=throughput,
        next_run=next_run,
        branching_available_fn=_branching_available,
    )


def _query_fetch_concurrency_check(sync):
    return _query_fetch_concurrency_check_impl(sync)


def _query_drift_check_status(query_drift):
    return _query_drift_check_status_impl(query_drift)


def _query_drift_check_message(query_drift):
    return _query_drift_check_message_impl(query_drift)


def _query_drift_summary(query_drift):
    status_counts = {}
    remediation_actions = {}
    remediation_action_codes = {}
    for item in query_drift or []:
        if not isinstance(item, dict):
            continue
        status = str(item.get("status") or "unknown").strip() or "unknown"
        status_counts[status] = status_counts.get(status, 0) + 1
        remediation = str(item.get("remediation") or "").strip()
        if remediation and item.get("severity") != "pass":
            remediation_actions[remediation] = (
                remediation_actions.get(remediation, 0) + 1
            )
        remediation_action = str(item.get("remediation_action") or "").strip()
        if remediation_action and item.get("severity") != "pass":
            remediation_action_codes[remediation_action] = (
                remediation_action_codes.get(remediation_action, 0) + 1
            )
    remediation_action_list = [
        {"message": message, "count": count}
        for message, count in sorted(
            remediation_actions.items(), key=lambda item: (-item[1], item[0])
        )
    ]
    remediation_action_code_list = [
        {"action": action, "count": count}
        for action, count in sorted(
            remediation_action_codes.items(), key=lambda item: (-item[1], item[0])
        )
    ]
    total = sum(status_counts.values())
    return {
        "available": bool(total),
        "total_maps": total,
        "status_counts": dict(sorted(status_counts.items())),
        "remediation_actions": remediation_action_list,
        "remediation_action_codes": remediation_action_code_list,
        "warn_count": sum(
            1
            for item in query_drift or []
            if str((item or {}).get("severity") or "") == "warn"
        ),
        "info_count": sum(
            1
            for item in query_drift or []
            if str((item or {}).get("severity") or "") == "info"
        ),
        "pass_count": sum(
            1
            for item in query_drift or []
            if str((item or {}).get("severity") or "") == "pass"
        ),
    }


def _branching_available():
    try:
        import netbox_branching  # noqa: F401
    except Exception:
        return False
    return True


def _validation_check_status(validation_run):
    return _validation_check_status_impl(validation_run)


def _validation_check_message(validation_run):
    return _validation_check_message_impl(validation_run)


def _ingestion_check_status(ingestion):
    return _ingestion_check_status_impl(ingestion)


def _ingestion_check_message(ingestion):
    return _ingestion_check_message_impl(ingestion)


def _recommendation_status(recommendation):
    return _recommendation_status_impl(recommendation)


def _timeout_check(sync):
    return _timeout_check_impl(sync)


def _looks_data_file_dependent(query_map):
    haystack = " ".join(
        str(value or "").lower()
        for value in (
            query_map.name,
            query_map.query_path,
            query_map.query,
        )
    )
    return any(hint in haystack for hint in DATA_FILE_HINTS)


def _check(*, name, status, message):
    return _check_impl(name=name, status=status, message=message)
