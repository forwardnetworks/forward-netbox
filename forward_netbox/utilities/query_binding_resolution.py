import hashlib
import logging
from dataclasses import dataclass

from django.apps import apps
from django.db import transaction
from rq.timeouts import JobTimeoutException

from ..models import ForwardNQEMap
from ..ports.forward_api import add_org_nqe_query
from ..ports.forward_api import commit_org_nqe_queries
from ..ports.forward_api import edit_org_nqe_query
from ..ports.forward_api import get_committed_nqe_query
from ..ports.forward_api import get_nqe_query_history
from ..ports.forward_api import get_nqe_repository_query_index
from ..ports.forward_api import has_nqe_library_write_permission
from ..ports.plugin_integrations import optional_integration_for_model
from .query_execution_contract import declared_query_parameters
from .query_registry import BUILTIN_SEEDED_QUERY_MAPS
from .query_registry import get_query_specs
from .query_registry import indexed_query_for_spec
from .query_registry import query_contract_summary_for_maps
from .query_registry import read_builtin_query_source
from .query_registry import read_compiled_builtin_query_source

logger = logging.getLogger(__name__)

NQE_LIBRARY_WRITE_PERMISSION_MESSAGE = (
    "This source login lacks NQE-library write permission (needs Forward "
    "Network Operator or equivalent). Use 'Resolve to Query ID' for read-only "
    "binding instead."
)


class NQELibraryWritePermissionError(Exception):
    """Raised before a publish when the Forward login cannot write NQE."""


@dataclass(frozen=True)
class NQEMapBinding:
    model_string: str
    query_name: str
    query_filename: str
    query_path: str
    query_repository: str
    query_id: str = ""
    commit_id: str = ""
    map_id: int | None = None
    matched: bool = False
    skipped_reason: str = ""


def builtin_filename_to_query_default() -> dict[str, dict]:
    return {
        str(query_default["filename"]): query_default
        for query_default in BUILTIN_SEEDED_QUERY_MAPS
    }


def builtin_query_defaults_by_model() -> dict[str, list[dict]]:
    query_defaults_by_model: dict[str, list[dict]] = {}
    for query_default in BUILTIN_SEEDED_QUERY_MAPS:
        query_defaults_by_model.setdefault(
            str(query_default["model_string"]),
            [],
        ).append(query_default)
    return query_defaults_by_model


def builtin_query_defaults_for_validation(
    query_defaults: list[dict] | None = None,
) -> list[dict]:
    selected_query_defaults = list(query_defaults or BUILTIN_SEEDED_QUERY_MAPS)
    filtered_query_defaults = []
    for query_default in selected_query_defaults:
        model_string = str(query_default.get("model_string") or "").strip()
        integration = optional_integration_for_model(model_string)
        if integration and not apps.is_installed(integration.app_label):
            continue
        filtered_query_defaults.append(query_default)
    return filtered_query_defaults


def query_filename_from_path(query_path: str) -> str:
    return f"{str(query_path).rstrip('/').rsplit('/', 1)[-1]}.nqe"


def query_path_from_filename(directory: str, filename: str) -> str:
    directory = str(directory or "/").strip() or "/"
    if not directory.startswith("/"):
        directory = f"/{directory}"
    directory = directory.rstrip("/")
    query_name = str(filename).removesuffix(".nqe")
    return f"{directory}/{query_name}" if directory else f"/{query_name}"


def normalize_query_source(query: str) -> str:
    return "\n".join(line.rstrip() for line in str(query).strip().splitlines()).strip()


def binding_matches_current_reference(
    query_map: ForwardNQEMap,
    binding: NQEMapBinding,
) -> bool:
    if query_map.query_id and query_map.query_id == binding.query_id:
        return True
    if query_map.name and query_map.name == binding.query_name:
        return True
    if query_map.query_path and not query_map.query_id:
        return (
            query_map.query_path == binding.query_path
            or query_filename_from_path(query_map.query_path) == binding.query_filename
        )
    if query_map.query:
        return normalize_query_source(query_map.query) == normalize_query_source(
            read_builtin_query_source(binding.query_filename)
        )
    return False


def local_query_binding_drift(query_map: ForwardNQEMap) -> dict:
    query_default, skipped_reason = builtin_query_default_for_map(query_map)
    mode = query_map.execution_mode
    if query_default is None:
        return _query_drift_result(
            query_map,
            status="unknown",
            severity="warn",
            message=skipped_reason,
        )

    expected_filename = str(query_default["filename"])
    expected_name = str(query_default["name"])
    if mode == "query":
        current_query = normalize_query_source(query_map.query)
        bundled_query = normalize_query_source(
            read_builtin_query_source(expected_filename)
        )
        if current_query == bundled_query:
            return _query_drift_result(
                query_map,
                status="bundled_raw_match",
                severity="pass",
                message="Raw query text matches the bundled NQE source.",
                remediation="No change needed.",
                expected_filename=expected_filename,
                expected_name=expected_name,
            )
        return _query_drift_result(
            query_map,
            status="bundled_raw_modified",
            severity="warn",
            message=(
                "Raw query text differs from the bundled NQE source; diffs require "
                "a repository path or direct query ID."
            ),
            remediation=(
                "Switch the map to a repository path or direct query ID before "
                "relying on diff execution."
            ),
            remediation_action="restore_builtin_query_binding",
            expected_filename=expected_filename,
            expected_name=expected_name,
        )

    if mode == "query_path":
        current_filename = query_filename_from_path(query_map.query_path)
        return _query_drift_result(
            query_map,
            status="legacy_repository_path_binding",
            severity="warn",
            message=(
                "This legacy map is bound by repository path. Folder and path "
                "changes must not be used as durable query identity."
            ),
            remediation=(
                "Use Resolve to Query ID to store the existing Forward query ID "
                "without publishing or changing the Forward org library."
            ),
            remediation_action="resolve_to_query_id",
            expected_filename=expected_filename,
            expected_name=expected_name,
            current_filename=current_filename,
        )

    if mode == "query_id":
        return _query_drift_result(
            query_map,
            status="direct_query_id_unverified",
            severity="info",
            message=(
                "Direct query IDs are org-specific and cannot be compared to the "
                "bundled query source without a live Forward repository lookup."
            ),
            remediation=(
                "Run a live drift check to verify the query ID and source. Moving "
                "the query to another folder does not require rebinding: "
                "verification reads the path recorded on each commit, so commits "
                "predating a move still resolve. Deleting or replacing the query "
                "behind this ID does require rebinding."
            ),
            expected_filename=expected_filename,
            expected_name=expected_name,
        )

    return _query_drift_result(
        query_map,
        status="unknown_execution_mode",
        severity="warn",
        message=f"Unknown query execution mode `{mode}`.",
        remediation="Reset the map to a supported execution mode.",
        expected_filename=expected_filename,
        expected_name=expected_name,
    )


def live_query_binding_drifts(*, client, query_maps) -> list[dict]:
    """Check multiple maps while reusing each visible repository index."""
    repository_query_indexes: dict[str, dict] = {}
    repository_query_index_errors: set[str] = set()
    return [
        live_query_binding_drift(
            client=client,
            query_map=query_map,
            repository_query_indexes=repository_query_indexes,
            repository_query_index_errors=repository_query_index_errors,
        )
        for query_map in query_maps
    ]


def live_query_binding_drift(
    *,
    client,
    query_map: ForwardNQEMap,
    repository_query_indexes: dict[str, dict] | None = None,
    repository_query_index_errors: set[str] | None = None,
) -> dict:
    local_result = local_query_binding_drift(query_map)
    query_default, skipped_reason = builtin_query_default_for_map(query_map)
    if query_default is None:
        return {
            **local_result,
            "live_checked": False,
            "live_status": "not_checkable",
            "live_message": skipped_reason,
        }

    mode = query_map.execution_mode
    if mode == "query":
        return {
            **local_result,
            "live_checked": False,
            "live_status": "not_required",
            "live_message": "Raw bundled query text is checked locally.",
            "remediation": local_result.get("remediation", ""),
        }
    if mode == "query_path":
        repository = query_map.query_repository or "org"
        query_path = query_map.query_path
        requested_commit_id = query_map.commit_id or "head"
        query_index = None
        if (
            requested_commit_id == "head"
            and repository_query_indexes is not None
            and repository_query_index_errors is not None
        ):
            if repository in repository_query_index_errors:
                return _live_lookup_failed_result(local_result)
            query_index = repository_query_indexes.get(repository)
            if query_index is None:
                try:
                    query_index = get_nqe_repository_query_index(
                        client,
                        repository=repository,
                        directory="/",
                    )
                except JobTimeoutException:
                    raise
                except Exception as exc:
                    repository_query_index_errors.add(repository)
                    return _live_lookup_failed(local_result, exc)
                repository_query_indexes[repository] = query_index
        try:
            committed_query = get_committed_nqe_query(
                client,
                repository=repository,
                query_path=query_path,
                commit_id=requested_commit_id,
                **({"query_index": query_index} if query_index is not None else {}),
            )
        except JobTimeoutException:
            raise
        except Exception as exc:
            return _live_lookup_failed(local_result, exc)
        return _live_drift_result_from_committed_query(
            local_result,
            query_default=query_default,
            committed_query=committed_query,
            repository=repository,
            query_path=query_path,
            requested_commit_id=requested_commit_id,
        )
    if mode == "query_id":
        return _live_drift_for_query_id(
            client=client,
            query_map=query_map,
            query_default=query_default,
            local_result=local_result,
            repository_query_indexes=repository_query_indexes,
            repository_query_index_errors=repository_query_index_errors,
        )
    return {
        **local_result,
        "live_checked": False,
        "live_status": "unknown_execution_mode",
        "live_message": f"Unknown query execution mode `{mode}`.",
        "remediation": local_result.get("remediation", ""),
    }


def _live_lookup_failed(local_result: dict, exc: Exception) -> dict:
    logger.warning("Forward query repository lookup failed (%s)", type(exc).__name__)
    return _live_lookup_failed_result(local_result)


def _live_lookup_failed_result(local_result: dict) -> dict:
    return {
        **local_result,
        "severity": "warn",
        "live_checked": True,
        "live_status": "live_lookup_failed",
        "live_message": (
            "Forward query repository lookup failed. Review server logs and "
            "repository connectivity."
        ),
        "remediation": (
            "Retry after fixing Forward repository connectivity. Query execution "
            "continues to use the stored query ID."
        ),
    }


def _live_drift_for_query_id(
    *,
    client,
    query_map: ForwardNQEMap,
    query_default: dict,
    local_result: dict,
    repository_query_indexes: dict[str, dict] | None = None,
    repository_query_index_errors: set[str] | None = None,
) -> dict:
    if repository_query_indexes is None:
        repository_query_indexes = {}
    if repository_query_index_errors is None:
        repository_query_index_errors = set()
    matches = []
    lookup_errors = []
    for repository in ("org", "fwd"):
        if (
            repository_query_index_errors is not None
            and repository in repository_query_index_errors
        ):
            lookup_errors.append(repository)
            continue
        query_index = (
            repository_query_indexes.get(repository)
            if repository_query_indexes is not None
            else None
        )
        if query_index is None:
            try:
                query_index = get_nqe_repository_query_index(
                    client,
                    repository=repository,
                    directory="/",
                )
            except JobTimeoutException:
                raise
            except Exception as exc:
                logger.warning(
                    "Forward query ID lookup failed in %s repository (%s)",
                    repository,
                    type(exc).__name__,
                )
                if repository_query_index_errors is not None:
                    repository_query_index_errors.add(repository)
                lookup_errors.append(repository)
                continue
            if repository_query_indexes is not None:
                repository_query_indexes[repository] = query_index
        for query in query_index.get("by_query_id", {}).get(query_map.query_id, []):
            matches.append((repository, query))

    if not matches:
        message = (
            "Direct query ID was not found in the visible Forward query repositories."
        )
        if lookup_errors:
            message = (
                f"{message} Repository lookup failed for: "
                f"{', '.join(sorted(lookup_errors))}. Review server logs."
            )
        return {
            **local_result,
            "severity": "warn",
            "live_checked": True,
            "live_status": "direct_query_id_not_found",
            "live_message": message,
            "remediation": (
                "Publish or rebind the map to a visible Forward query ID, then "
                "retry the live check."
            ),
            "remediation_action": "publish_bundled_queries",
        }

    repository, query = sorted(
        matches,
        key=lambda match: (
            match[0],
            str(match[1].get("path") or ""),
        ),
    )[0]
    query_path = str(query.get("path") or "").strip()
    commit_id = str(query.get("lastCommitId") or "").strip() or "head"
    try:
        committed_query = get_committed_nqe_query(
            client,
            repository=repository,
            query_path=query_path,
            commit_id=query_map.commit_id or commit_id,
            require_source_code=True,
            **(
                {
                    "query_index": repository_query_indexes.get(repository),
                }
                if (query_map.commit_id or commit_id) == "head"
                else {}
            ),
        )
    except JobTimeoutException:
        raise
    except Exception as exc:
        return _live_lookup_failed(local_result, exc)
    return _live_drift_result_from_committed_query(
        local_result,
        query_default=query_default,
        committed_query=committed_query,
        repository=repository,
        query_path=query_path,
        requested_commit_id=query_map.commit_id or commit_id,
    )


def parameter_signature_drift(expected_filename: str, source_code: str) -> dict:
    """Compare the PUBLISHED query's parameter list to the bundled one.

    Source-text comparison already told us a published query differs from the
    bundled one. It could not tell us the difference that actually breaks a
    sync: the plugin derives the parameters it SENDS from the bundled file, and
    sends them to whatever the map is bound to. When a release adds a parameter
    and the published copy is not republished, Forward rejects every execution
    with `Provided argument, 'x' is not a parameter to the given query` - an
    HTTP 400 per model, on a deployment where nothing had changed but a
    `pip install`.

    That is exactly what happened: two queries went from one parameter to seven
    and two models failed on every run until the org library was republished.
    The drift check reported "source differs", which is true of any
    republished-late query and reads as routine.

    Both halves of this already existed - the signature parser, and the fetch
    of the committed source - and had simply never been pointed at each other.
    It costs no API call: the caller is holding both strings.
    """
    bundled = declared_query_parameters(
        read_compiled_builtin_query_source(expected_filename)
    )
    published = declared_query_parameters(source_code)
    if bundled is None or published is None:
        return {}
    bundled_names = [parameter.name for parameter in bundled]
    published_names = [parameter.name for parameter in published]
    missing = [name for name in bundled_names if name not in published_names]
    unexpected = [name for name in published_names if name not in bundled_names]
    return {
        "declared_parameters_local": bundled_names,
        "declared_parameters_live": published_names,
        "parameter_signature_matches": not missing and not unexpected,
        # The ones the sync will send that the published query will refuse.
        "missing_parameters": missing,
        "unexpected_parameters": unexpected,
    }


def _live_drift_result_from_committed_query(
    local_result: dict,
    *,
    query_default: dict,
    committed_query: dict,
    repository: str,
    query_path: str,
    requested_commit_id: str,
) -> dict:
    query_filename = query_filename_from_path(query_path)
    expected_filename = str(query_default["filename"])
    query_id = str(committed_query.get("queryId") or "").strip()
    last_commit = committed_query.get("lastCommit") or {}
    commit_id = str(
        committed_query.get("lastCommitId") or last_commit.get("id") or ""
    ).strip()
    source_code = _committed_query_source(committed_query)
    source_matches = None
    if source_code:
        source_matches = normalize_query_source(source_code) == normalize_query_source(
            read_compiled_builtin_query_source(expected_filename)
        )

    signature = parameter_signature_drift(expected_filename, source_code)

    mode = str(local_result.get("mode") or "")
    if mode == "query_path":
        status = "legacy_repository_path_binding"
        severity = "warn"
        message = (
            "The legacy repository path resolved successfully, but the map must "
            "be rebound to the returned query ID."
        )
    elif signature.get("parameter_signature_matches") is False:
        # Ranked above `source_modified` deliberately. A differing body is
        # usually benign drift; a differing PARAMETER LIST is a guaranteed
        # HTTP 400 on the next sync, and the two must not read alike.
        status = "live_query_id_parameter_mismatch"
        severity = "danger"
        missing = ", ".join(signature.get("missing_parameters") or ())
        message = (
            "The published Forward query declares different parameters from "
            "the bundled query this release sends. Every execution will be "
            "rejected until it is republished"
            + (f" (not declared there: {missing})." if missing else ".")
        )
    elif source_matches is True:
        status = "live_query_id_source_match"
        severity = "pass"
        message = "Forward query ID source matches the bundled compiled NQE."
    elif source_matches is False:
        status = "live_query_id_source_modified"
        severity = "warn"
        message = "Forward query ID source differs from the bundled compiled NQE."
    else:
        status = "live_query_id_source_unavailable"
        severity = "info"
        message = (
            "Forward query ID was found, but the API response did not "
            "include source code for comparison."
        )

    return {
        **local_result,
        "status": status,
        "severity": severity,
        "live_checked": True,
        "live_status": status,
        "live_message": message,
        "live_repository": repository,
        # Reduced for the same reason as the local path above: an org
        # repository path carries the customer's own folder names, and the
        # leaf plus a digest correlates two reports just as well.
        "live_query_path_leaf": query_filename_from_path(query_path),
        "live_query_path_sha256": (
            hashlib.sha256(query_path.encode("utf-8")).hexdigest() if query_path else ""
        ),
        "live_query_id": query_id,
        "live_commit_id": commit_id,
        "requested_commit_id": requested_commit_id or "",
        "source_matches_bundled": source_matches,
        **signature,
        "current_filename": query_filename,
        "remediation": local_result.get("remediation", ""),
    }


def _committed_query_source(committed_query: dict) -> str:
    for key in ("sourceCode", "source", "query"):
        value = committed_query.get(key)
        if value:
            return str(value)
    return ""


# Friendly, non-alarming display labels for the raw drift status codes (the raw
# code is kept for keying/counting; only the badge text changes). "unverified"
# is expected + non-blocking for org-managed direct query IDs, so it should not
# read like an error.
_QUERY_DRIFT_STATUS_LABELS = {
    "direct_query_id_unverified": "Direct ID (fixed)",
    "direct_query_id_optin_stale_risk": "Direct ID - can't verify locally",
}


def _query_drift_result(
    query_map: ForwardNQEMap,
    *,
    status: str,
    severity: str,
    message: str,
    remediation: str = "",
    remediation_action: str = "",
    expected_filename: str = "",
    expected_name: str = "",
    current_filename: str = "",
) -> dict:
    commit_binding = _commit_binding_summary(query_map)
    return {
        "map_id": query_map.pk,
        "name": query_map.name,
        "model": query_map.model_string,
        "mode": query_map.execution_mode,
        "status": status,
        "status_label": _QUERY_DRIFT_STATUS_LABELS.get(
            status, status.replace("_", " ").capitalize()
        ),
        "severity": severity,
        "message": message,
        "remediation": remediation,
        "remediation_action": remediation_action,
        "expected_name": expected_name,
        "expected_filename": expected_filename,
        "current_filename": current_filename,
        "query_repository": query_map.query_repository or "",
        # The identifiers, not booleans saying they exist. This had it exactly
        # backwards: it exported the PATH verbatim - which embeds an
        # organisation's own folder names - while reducing the query and
        # commit ids to `true`/`false`. The ids are opaque Forward handles that
        # disclose nothing, and naming the query that failed is the entire
        # point of the report. So the ids go out and the path is reduced to its
        # leaf plus a digest, which is enough to correlate two reports without
        # carrying the folder names.
        "query_path_leaf": query_filename_from_path(query_map.query_path or ""),
        "query_path_sha256": (
            hashlib.sha256((query_map.query_path or "").encode("utf-8")).hexdigest()
            if query_map.query_path
            else ""
        ),
        "query_id": query_map.query_id or "",
        "commit_id": query_map.commit_id or "",
        "has_query_id": bool(query_map.query_id),
        "has_commit_id": bool(query_map.commit_id),
        "commit_binding": commit_binding["status"],
        "commit_message": commit_binding["message"],
    }


def _commit_binding_summary(query_map: ForwardNQEMap) -> dict:
    mode = query_map.execution_mode
    if mode == "query":
        return {
            "status": "raw_query_not_applicable",
            "message": "Raw query text is stored in NetBox; Forward commit pinning does not apply.",
        }
    if query_map.commit_id:
        return {
            "status": "pinned_commit",
            "message": (
                "This map is pinned to a Forward query commit; live drift checks "
                "verify that revision."
            ),
        }
    return {
        "status": "latest_commit",
        "message": (
            "This map resolves the latest committed Forward query revision at sync "
            "time; pin a commit when reproducible query source is required."
        ),
    }


def builtin_query_default_for_map(query_map: ForwardNQEMap) -> tuple[dict | None, str]:
    filename_to_query_default = builtin_filename_to_query_default()
    query_defaults_by_model = builtin_query_defaults_by_model()

    if query_map.query_path:
        query_filename = query_filename_from_path(query_map.query_path)
        query_default = filename_to_query_default.get(query_filename)
        if (
            query_default
            and str(query_default["model_string"]) == query_map.model_string
        ):
            return query_default, ""
        if not query_map.query_id:
            return None, "Current repository query path does not match a bundled map."

    if query_map.query:
        current_query = normalize_query_source(query_map.query)
        source_matches = [
            query_default
            for query_default in query_defaults_by_model.get(query_map.model_string, [])
            if normalize_query_source(
                read_builtin_query_source(str(query_default["filename"]))
            )
            == current_query
        ]
        if len(source_matches) == 1:
            return source_matches[0], ""

    name_matches = [
        query_default
        for query_default in query_defaults_by_model.get(query_map.model_string, [])
        if str(query_default["name"]) == query_map.name
    ]
    if len(name_matches) == 1:
        return name_matches[0], ""

    model_matches = query_defaults_by_model.get(query_map.model_string, [])
    if len(model_matches) == 1:
        return model_matches[0], ""

    if model_matches:
        return (
            None,
            "Multiple bundled queries target this NetBox model; restore it "
            "individually or bind it by repository path first.",
        )
    return None, "No bundled query targets this NetBox model."


def build_nqe_map_bindings(
    *,
    client,
    repository: str,
    directory: str,
    pin_commit: bool = False,
    query_index: dict | None = None,
) -> list[NQEMapBinding]:
    filename_to_query_default = builtin_filename_to_query_default()
    bindings = []
    if query_index is None:
        query_index = get_nqe_repository_query_index(
            client,
            repository=repository,
            directory=directory,
        )
    for query in query_index.get("rows") or []:
        query_path = str(query.get("path") or "").strip()
        query_id = str(query.get("queryId") or "").strip()
        if not query_path or not query_id:
            continue
        query_filename = query_filename_from_path(query_path)
        query_default = filename_to_query_default.get(query_filename)
        if not query_default:
            continue
        bindings.append(
            NQEMapBinding(
                model_string=str(query_default["model_string"]),
                query_name=str(query_default["name"]),
                query_filename=query_filename,
                query_path=query_path,
                query_repository=repository,
                query_id=query_id,
                commit_id=(
                    str(query.get("lastCommitId") or "").strip() if pin_commit else ""
                ),
            )
        )
    return bindings


def _committed_query_by_path(client, query_path: str, existing_query: dict | None):
    existing_query = dict(existing_query or {})
    query_id = str(
        existing_query.get("queryId") or existing_query.get("query_id") or ""
    ).strip()
    commit_id = str(
        existing_query.get("lastCommitId")
        or existing_query.get("commitId")
        or existing_query.get("last_commit_id")
        or ""
    ).strip()
    if query_id and commit_id:
        existing_query["queryId"] = query_id
        existing_query["lastCommitId"] = commit_id
        existing_query["path"] = str(existing_query.get("path") or query_path).strip()
        return existing_query
    if query_id and not commit_id:
        try:
            history = get_nqe_query_history(client, query_id)
        except JobTimeoutException:
            raise
        except Exception:
            history = []
        if history:
            latest_history_entry = history[-1] or {}
            latest_commit = str(
                latest_history_entry.get("id")
                or latest_history_entry.get("commitId")
                or ""
            ).strip()
            if latest_commit:
                existing_query["queryId"] = query_id
                existing_query["lastCommitId"] = latest_commit
                existing_query["path"] = str(
                    existing_query.get("path") or query_path
                ).strip()
                return existing_query
    try:
        query = get_committed_nqe_query(
            client,
            repository="org",
            query_path=query_path,
            commit_id="head",
        )
    except JobTimeoutException:
        raise
    except Exception:
        return existing_query or {}
    last_commit = query.get("lastCommit") or {}
    resolved_query_id = str(query.get("queryId") or "").strip()
    resolved_commit_id = str(
        query.get("lastCommitId") or last_commit.get("id") or ""
    ).strip()
    if resolved_query_id and not resolved_commit_id:
        try:
            history = get_nqe_query_history(client, resolved_query_id)
        except JobTimeoutException:
            raise
        except Exception:
            history = []
        if history:
            latest_history_entry = history[-1] or {}
            resolved_commit_id = str(
                latest_history_entry.get("id")
                or latest_history_entry.get("commitId")
                or ""
            ).strip()
    if resolved_query_id and resolved_commit_id:
        return {
            "queryId": resolved_query_id,
            "lastCommitId": resolved_commit_id,
            "path": str(query.get("path") or query_path).strip(),
            "query": _committed_query_source(query),
        }
    return existing_query or {}


def publish_builtin_nqe_map_queries(
    *,
    client,
    directory: str,
    queryset=None,
    overwrite: bool = False,
    commit_message: str = "",
    pin_commit: bool = False,
    publish_all_when_empty: bool = False,
) -> list[NQEMapBinding]:
    queryset = (
        queryset
        if queryset is not None
        else ForwardNQEMap.objects.select_related("netbox_model")
    )
    selected_maps = list(queryset.select_related("netbox_model"))
    map_query_paths = {}
    publish_filenames = []
    results = []
    if not selected_maps and publish_all_when_empty:
        publish_filenames = [
            str(query_default["filename"])
            for query_default in builtin_query_defaults_for_validation()
        ]
    for query_map in selected_maps:
        query_default, skipped_reason = builtin_query_default_for_map(query_map)
        if query_default is None:
            results.append(
                NQEMapBinding(
                    model_string=query_map.model_string,
                    query_name=query_map.name,
                    query_filename="",
                    query_path="",
                    query_repository="org",
                    map_id=query_map.pk,
                    skipped_reason=skipped_reason,
                )
            )
            continue
        filename = str(query_default["filename"])
        map_query_paths[query_map.pk] = query_path_from_filename(directory, filename)
        if filename not in publish_filenames:
            publish_filenames.append(filename)

    if not map_query_paths and not publish_filenames:
        return results
    if (
        has_nqe_library_write_permission(
            client,
        )
        is not True
    ):
        raise NQELibraryWritePermissionError(NQE_LIBRARY_WRITE_PERMISSION_MESSAGE)

    query_index = get_nqe_repository_query_index(
        client, repository="org", directory=directory
    )
    existing_by_path = query_index.get("by_path", {})
    changed_paths = []
    for filename in publish_filenames:
        query_path = query_path_from_filename(directory, filename)
        source_code = read_compiled_builtin_query_source(filename)
        existing_query = existing_by_path.get(query_path)
        if existing_query and not overwrite:
            continue
        if existing_query:
            committed_query = _committed_query_by_path(
                client,
                query_path,
                existing_query,
            )
            if _committed_query_source(committed_query).strip() == source_code.strip():
                continue
            edit_org_nqe_query(
                client,
                query_path=query_path,
                source_code=source_code,
                query_id=committed_query.get("queryId"),
                commit_id=committed_query.get("lastCommitId"),
            )
        else:
            add_org_nqe_query(client, query_path=query_path, source_code=source_code)
        changed_paths.append(query_path)

    commit_id = ""
    if changed_paths:
        commit_id = commit_org_nqe_queries(
            client,
            query_paths=changed_paths,
            message=commit_message,
        )

    binding_query_index = query_index
    if changed_paths:
        binding_query_index = get_nqe_repository_query_index(
            client, repository="org", directory=directory
        )

    bindings = build_nqe_map_bindings(
        client=client,
        repository="org",
        directory=directory,
        pin_commit=pin_commit,
        query_index=binding_query_index,
    )
    if commit_id and pin_commit:
        bindings = [
            NQEMapBinding(
                model_string=binding.model_string,
                query_name=binding.query_name,
                query_filename=binding.query_filename,
                query_path=binding.query_path,
                query_repository=binding.query_repository,
                query_id=binding.query_id,
                commit_id=binding.commit_id or commit_id,
            )
            for binding in bindings
        ]
    return [
        *results,
        *apply_explicit_nqe_map_bindings(
            bindings,
            query_path_by_map_id=map_query_paths,
            queryset=ForwardNQEMap.objects.filter(
                pk__in=map_query_paths.keys()
            ).select_related("netbox_model"),
            preserve_existing_commit_pin=not pin_commit,
        ),
    ]


@transaction.atomic
def resolve_nqe_map_query_ids(*, client, queryset=None) -> list[NQEMapBinding]:
    """Persist query IDs using only read-only repository metadata."""
    queryset = (
        queryset
        if queryset is not None
        else ForwardNQEMap.objects.select_related("netbox_model")
    )
    selected_maps = list(queryset.select_related("netbox_model"))
    query_indexes: dict[str, dict] = {}
    query_index_errors: dict[str, str] = {}
    results = []

    for query_map in selected_maps:
        if query_map.query_id:
            results.append(
                NQEMapBinding(
                    model_string=query_map.model_string,
                    query_name=query_map.name,
                    query_filename="",
                    query_path=query_map.query_path,
                    query_repository=query_map.query_repository,
                    query_id=query_map.query_id,
                    commit_id=query_map.commit_id,
                    map_id=query_map.pk,
                    skipped_reason="Map already uses a query ID.",
                )
            )
            continue
        if not query_map.query_path:
            results.append(
                NQEMapBinding(
                    model_string=query_map.model_string,
                    query_name=query_map.name,
                    query_filename="",
                    query_path="",
                    query_repository=query_map.query_repository,
                    map_id=query_map.pk,
                    skipped_reason="Map is not bound by repository path.",
                )
            )
            continue

        specs = get_query_specs(query_map.model_string, maps=[query_map])
        if len(specs) != 1:
            results.append(
                NQEMapBinding(
                    model_string=query_map.model_string,
                    query_name=query_map.name,
                    query_filename="",
                    query_path=query_map.query_path,
                    query_repository=query_map.query_repository,
                    map_id=query_map.pk,
                    skipped_reason=(
                        "Map did not produce exactly one repository query "
                        "specification."
                    ),
                )
            )
            continue

        spec = specs[0]
        repository = spec.query_repository or "org"
        if repository not in query_indexes and repository not in query_index_errors:
            try:
                query_index = get_nqe_repository_query_index(
                    client,
                    repository=repository,
                    directory="/",
                )
            except JobTimeoutException:
                raise
            except Exception as exc:  # noqa: BLE001 - report type only
                query_index_errors[repository] = type(exc).__name__
            else:
                query_indexes[repository] = (
                    query_index if isinstance(query_index, dict) else {}
                )

        if repository in query_index_errors:
            results.append(
                NQEMapBinding(
                    model_string=query_map.model_string,
                    query_name=query_map.name,
                    query_filename="",
                    query_path=query_map.query_path,
                    query_repository=repository,
                    map_id=query_map.pk,
                    skipped_reason=(
                        "Read-only repository lookup failed "
                        f"({query_index_errors[repository]})."
                    ),
                )
            )
            continue

        indexed_query = indexed_query_for_spec(
            spec,
            query_indexes.get(repository, {}),
        )
        resolved_query_id = str((indexed_query or {}).get("queryId") or "").strip()
        if not resolved_query_id:
            results.append(
                NQEMapBinding(
                    model_string=query_map.model_string,
                    query_name=query_map.name,
                    query_filename="",
                    query_path=query_map.query_path,
                    query_repository=repository,
                    map_id=query_map.pk,
                    skipped_reason=(
                        "No unique repository match was found by exact path, "
                        "filename, or query intent."
                    ),
                )
            )
            continue

        resolved_query_path = str(
            indexed_query.get("path") or query_map.query_path
        ).strip()
        resolved_commit_id = str(
            query_map.commit_id
            or indexed_query.get("commitId")
            or indexed_query.get("lastCommitId")
            or (indexed_query.get("lastCommit") or {}).get("id")
            or ""
        ).strip()
        binding = NQEMapBinding(
            model_string=query_map.model_string,
            query_name=query_map.name,
            query_filename=query_filename_from_path(resolved_query_path),
            query_path=resolved_query_path,
            query_repository=repository,
            query_id=resolved_query_id,
            commit_id=resolved_commit_id,
            map_id=query_map.pk,
        )
        _save_query_id_binding(
            query_map,
            binding,
            preserve_existing_commit_pin=True,
        )
        results.append(
            NQEMapBinding(
                model_string=binding.model_string,
                query_name=binding.query_name,
                query_filename=binding.query_filename,
                query_path=binding.query_path,
                query_repository=binding.query_repository,
                query_id=binding.query_id,
                commit_id=query_map.commit_id,
                map_id=query_map.pk,
                matched=True,
            )
        )
    return results


def builtin_query_repository_sync_summary(
    *,
    client,
    repository: str = "org",
    directory: str = "/forward_netbox_validation/",
    query_defaults: list[dict] | None = None,
) -> dict:
    selected_query_defaults = builtin_query_defaults_for_validation(query_defaults)
    selected_models = sorted(
        {
            str(query_default["model_string"])
            for query_default in selected_query_defaults
        }
    )
    query_contract_summary = query_contract_summary_for_maps(
        selected_query_defaults,
        selected_models,
    )

    normalized_directory = str(directory or "/").strip() or "/"
    if not normalized_directory.startswith("/"):
        normalized_directory = f"/{normalized_directory}"
    normalized_directory = normalized_directory.rstrip("/") or "/"

    try:
        query_index = get_nqe_repository_query_index(
            client,
            repository=repository,
            directory=normalized_directory,
        )
    except JobTimeoutException:
        raise
    except Exception as exc:
        logger.warning("Validation query index lookup failed (%s)", type(exc).__name__)
        return {
            "status": "fail",
            "gate_status": "unproved",
            "gate_message": (
                "Validation org query folder does not prove bundled NQE freshness."
            ),
            "repository": repository,
            "directory": normalized_directory,
            "query_count": len(selected_query_defaults),
            "published_count": 0,
            "matched_count": 0,
            "missing_count": len(selected_query_defaults),
            "stale_count": 0,
            "source_unavailable_count": 0,
            "lookup_error_count": 1,
            "remediation_action_counts": {"fix_forward_repository_lookup": 1},
            "query_contract_summary": query_contract_summary,
            "matched": [],
            "missing": [],
            "stale": [],
            "source_unavailable": [],
            "lookup_errors": [
                {
                    "code": "query_index_lookup_failed",
                    "message": (
                        "Forward repository query index lookup failed. Review server "
                        "logs and repository connectivity."
                    ),
                    "repository": repository,
                    "directory": normalized_directory,
                }
            ],
            "gaps": [
                {
                    "code": "query_index_lookup_failed",
                    "message": (
                        "Forward repository query index lookup failed. Review server "
                        "logs and repository connectivity."
                    ),
                    "repository": repository,
                    "directory": normalized_directory,
                    "remediation": (
                        "Fix Forward repository connectivity or credentials before "
                        "gating the validation org query sync."
                    ),
                },
                *query_contract_summary.get("gaps", []),
            ],
        }

    if not isinstance(query_index, dict):
        query_index = {}
    query_index_by_path = query_index.get("by_path") or {}
    matched = []
    missing = []
    stale = []
    source_unavailable = []
    lookup_errors = []

    for query_default in selected_query_defaults:
        filename = str(query_default["filename"])
        expected_path = query_path_from_filename(normalized_directory, filename)
        expected_source = read_compiled_builtin_query_source(filename)
        query_entry = query_index_by_path.get(expected_path)
        if not query_entry:
            missing.append(
                {
                    "code": "missing_published_query_path",
                    "query_name": query_default["name"],
                    "filename": filename,
                    "expected_path": expected_path,
                    "message": (
                        "Bundled query path was not found in the validation org "
                        "repository folder."
                    ),
                    "remediation": (
                        "Publish the bundled query set to the validation org "
                        "folder and re-run the gate."
                    ),
                }
            )
            continue

        committed_query_basis = _committed_query_by_path(
            client, expected_path, query_entry
        )
        requested_commit_id = (
            str(
                committed_query_basis.get("lastCommitId")
                or (committed_query_basis.get("lastCommit") or {}).get("id")
                or query_entry.get("lastCommitId")
                or (query_entry.get("lastCommit") or {}).get("id")
                or "head"
            ).strip()
            or "head"
        )
        try:
            committed_query = get_committed_nqe_query(
                client,
                repository=repository,
                query_path=expected_path,
                commit_id=requested_commit_id,
                query_index=query_index,
            )
        except JobTimeoutException:
            raise
        except Exception as exc:
            logger.warning(
                "Published Forward query lookup failed for %s (%s)",
                expected_path,
                type(exc).__name__,
            )
            lookup_errors.append(
                {
                    "code": "published_query_lookup_failed",
                    "query_name": query_default["name"],
                    "filename": filename,
                    "expected_path": expected_path,
                    "message": (
                        f"Forward repository lookup failed for `{expected_path}`. "
                        "Review server logs and repository connectivity."
                    ),
                    "remediation": (
                        "Fix Forward repository connectivity or republish the "
                        "bundled query set."
                    ),
                }
            )
            continue

        source_code = _committed_query_source(committed_query)
        if not source_code:
            source_unavailable.append(
                {
                    "code": "published_query_source_unavailable",
                    "query_name": query_default["name"],
                    "filename": filename,
                    "expected_path": expected_path,
                    "live_query_id": str(committed_query.get("queryId") or "").strip(),
                    "live_commit_id": str(
                        committed_query.get("commitId")
                        or committed_query.get("lastCommitId")
                        or (committed_query.get("lastCommit") or {}).get("id")
                        or ""
                    ).strip(),
                    "message": (
                        "Forward repository query was found, but the API response "
                        "did not include source text for comparison."
                    ),
                    "remediation": (
                        "Republish the bundled query set or fix the repository "
                        "API response so query source can be verified."
                    ),
                }
            )
            continue

        source_matches = normalize_query_source(source_code) == normalize_query_source(
            expected_source
        )
        if not source_matches:
            stale.append(
                {
                    "code": "published_query_source_modified",
                    "query_name": query_default["name"],
                    "filename": filename,
                    "expected_path": expected_path,
                    "live_query_id": str(committed_query.get("queryId") or "").strip(),
                    "live_commit_id": str(
                        committed_query.get("commitId")
                        or committed_query.get("lastCommitId")
                        or (committed_query.get("lastCommit") or {}).get("id")
                        or ""
                    ).strip(),
                    "message": (
                        "Forward repository query source differs from the bundled "
                        "compiled NQE source."
                    ),
                    "remediation": (
                        "Republish the bundled query set into the validation org "
                        "folder and re-run the gate."
                    ),
                }
            )
            continue

        matched.append(
            {
                "query_name": query_default["name"],
                "filename": filename,
                "expected_path": expected_path,
                "live_query_id": str(committed_query.get("queryId") or "").strip(),
                "live_commit_id": str(
                    committed_query.get("commitId")
                    or committed_query.get("lastCommitId")
                    or (committed_query.get("lastCommit") or {}).get("id")
                    or ""
                ).strip(),
                "source_matches": True,
            }
        )

    gaps = [
        *query_contract_summary.get("gaps", []),
        *missing,
        *stale,
        *source_unavailable,
        *lookup_errors,
    ]
    remediation_action_counts = _remediation_action_counts(gaps)
    return {
        "status": "pass" if not gaps else "fail",
        "gate_status": "proved" if not gaps else "unproved",
        "gate_message": (
            "Validation org query folder matches bundled compiled NQE source."
            if not gaps
            else "Validation org query folder does not prove bundled NQE freshness."
        ),
        "repository": repository,
        "directory": normalized_directory,
        "query_count": len(selected_query_defaults),
        "published_count": len(matched),
        "matched_count": len(matched),
        "missing_count": len(missing),
        "stale_count": len(stale),
        "source_unavailable_count": len(source_unavailable),
        "lookup_error_count": len(lookup_errors),
        "remediation_action_counts": remediation_action_counts,
        "query_contract_summary": query_contract_summary,
        "matched": matched,
        "missing": missing,
        "stale": stale,
        "source_unavailable": source_unavailable,
        "lookup_errors": lookup_errors,
        "gaps": gaps,
    }


def _remediation_action_counts(gaps: list[dict]) -> dict[str, int]:
    action_by_code = {
        "missing_published_query_path": "publish_bundled_queries",
        "published_query_source_modified": "publish_bundled_queries",
        "published_query_source_unavailable": "publish_bundled_queries",
        "published_query_lookup_failed": "fix_forward_repository_lookup",
        "query_index_lookup_failed": "fix_forward_repository_lookup",
    }
    counts: dict[str, int] = {}
    for gap in gaps or []:
        action = action_by_code.get(str((gap or {}).get("code") or "").strip())
        if not action:
            action = "fix_query_contract"
        counts[action] = counts.get(action, 0) + 1
    return counts


@transaction.atomic
def apply_nqe_map_bindings(
    bindings: list[NQEMapBinding],
    *,
    queryset=None,
) -> list[NQEMapBinding]:
    queryset = (
        queryset
        if queryset is not None
        else ForwardNQEMap.objects.select_related("netbox_model")
    )
    bindings_by_model: dict[str, list[NQEMapBinding]] = {}
    for binding in bindings:
        bindings_by_model.setdefault(binding.model_string, []).append(binding)

    applied = []
    for query_map in queryset.select_related("netbox_model"):
        candidates = bindings_by_model.get(query_map.model_string, [])
        if not candidates:
            applied.append(
                NQEMapBinding(
                    model_string=query_map.model_string,
                    query_name=query_map.name,
                    query_filename="",
                    query_path="",
                    query_repository="",
                    map_id=query_map.pk,
                    skipped_reason="No repository query matched this NetBox model.",
                )
            )
            continue

        if len(candidates) == 1:
            binding = candidates[0]
        else:
            reference_matches = [
                candidate
                for candidate in candidates
                if binding_matches_current_reference(query_map, candidate)
            ]
            if len(reference_matches) != 1:
                applied.append(
                    NQEMapBinding(
                        model_string=query_map.model_string,
                        query_name=query_map.name,
                        query_filename="",
                        query_path="",
                        query_repository="",
                        map_id=query_map.pk,
                        skipped_reason=(
                            "Multiple repository queries matched this NetBox model; "
                            "edit the map individually or pre-bind it by path."
                        ),
                    )
                )
                continue
            binding = reference_matches[0]

        _save_query_id_binding(
            query_map,
            binding,
            preserve_existing_commit_pin=True,
        )
        applied.append(
            NQEMapBinding(
                model_string=binding.model_string,
                query_name=binding.query_name,
                query_filename=binding.query_filename,
                query_path=binding.query_path,
                query_repository=binding.query_repository,
                commit_id=query_map.commit_id,
                map_id=query_map.pk,
                matched=True,
            )
        )
    return applied


@transaction.atomic
def restore_builtin_raw_query_bindings(*, queryset=None) -> list[NQEMapBinding]:
    queryset = (
        queryset
        if queryset is not None
        else ForwardNQEMap.objects.select_related("netbox_model")
    )
    restored = []
    for query_map in queryset.select_related("netbox_model"):
        query_default, skipped_reason = builtin_query_default_for_map(query_map)
        if query_default is None:
            restored.append(
                NQEMapBinding(
                    model_string=query_map.model_string,
                    query_name=query_map.name,
                    query_filename="",
                    query_path="",
                    query_repository="",
                    map_id=query_map.pk,
                    skipped_reason=skipped_reason,
                )
            )
            continue

        query_filename = str(query_default["filename"])
        query_map.query_id = ""
        query_map.query_repository = ""
        query_map.query_path = ""
        query_map.query = read_builtin_query_source(query_filename)
        query_map.commit_id = ""
        query_map.full_clean()
        query_map.save(
            update_fields=[
                "query_id",
                "query_repository",
                "query_path",
                "query",
                "commit_id",
            ]
        )
        restored.append(
            NQEMapBinding(
                model_string=str(query_default["model_string"]),
                query_name=str(query_default["name"]),
                query_filename=query_filename,
                query_path="",
                query_repository="",
                map_id=query_map.pk,
                matched=True,
            )
        )
    return restored


@transaction.atomic
def apply_explicit_nqe_map_bindings(
    bindings: list[NQEMapBinding],
    *,
    query_path_by_map_id: dict[int, str],
    queryset=None,
    preserve_existing_commit_pin: bool = False,
) -> list[NQEMapBinding]:
    queryset = (
        queryset
        if queryset is not None
        else ForwardNQEMap.objects.select_related("netbox_model")
    )
    bindings_by_path = {binding.query_path: binding for binding in bindings}
    applied = []
    for query_map in queryset.select_related("netbox_model"):
        query_path = (query_path_by_map_id.get(query_map.pk) or "").strip()
        if not query_path:
            applied.append(
                NQEMapBinding(
                    model_string=query_map.model_string,
                    query_name=query_map.name,
                    query_filename="",
                    query_path="",
                    query_repository="",
                    map_id=query_map.pk,
                    skipped_reason="No repository query path was selected.",
                )
            )
            continue

        binding = bindings_by_path.get(query_path)
        if binding is None:
            applied.append(
                NQEMapBinding(
                    model_string=query_map.model_string,
                    query_name=query_map.name,
                    query_filename="",
                    query_path=query_path,
                    query_repository="",
                    map_id=query_map.pk,
                    skipped_reason="Selected query path was not found in the repository folder.",
                )
            )
            continue

        if binding.model_string != query_map.model_string:
            applied.append(
                NQEMapBinding(
                    model_string=query_map.model_string,
                    query_name=query_map.name,
                    query_filename=binding.query_filename,
                    query_path=binding.query_path,
                    query_repository=binding.query_repository,
                    map_id=query_map.pk,
                    skipped_reason=(
                        f"Selected query targets {binding.model_string}, "
                        f"not {query_map.model_string}."
                    ),
                )
            )
            continue

        _save_query_id_binding(
            query_map,
            binding,
            preserve_existing_commit_pin=preserve_existing_commit_pin,
        )
        applied.append(
            NQEMapBinding(
                model_string=binding.model_string,
                query_name=binding.query_name,
                query_filename=binding.query_filename,
                query_path=binding.query_path,
                query_repository=binding.query_repository,
                commit_id=query_map.commit_id,
                map_id=query_map.pk,
                matched=True,
            )
        )
    return applied


def _save_query_id_binding(
    query_map: ForwardNQEMap,
    binding: NQEMapBinding,
    *,
    preserve_existing_commit_pin: bool,
) -> None:
    commit_id = binding.commit_id
    if preserve_existing_commit_pin and query_map.commit_id:
        commit_id = query_map.commit_id
    query_map.query_id = binding.query_id
    query_map.query_repository = binding.query_repository
    query_map.query_path = binding.query_path
    query_map.query = ""
    query_map.commit_id = commit_id
    query_map.full_clean()
    query_map.save(
        update_fields=[
            "query_id",
            "query_repository",
            "query_path",
            "query",
            "commit_id",
        ]
    )
