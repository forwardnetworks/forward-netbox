# Shared fixtures for the public tests of the audits that need Forward's complete
# result: a fake Forward API and a sync with its NQE maps.
from unittest.mock import Mock
from unittest.mock import patch

from dcim.models import Site
from django.db import transaction
from django.test import TestCase
from extras.models import Tag
from ipam.models import Prefix
from ipam.models import VLAN
from ipam.models import VRF

from forward_netbox.choices import FORWARD_SUPPORTED_MODELS
from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardNQEMap
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.models import ForwardWorkloadState
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.utilities.dependency_preview import _dependency_dry_run_payload
from forward_netbox.utilities.forward_api import LATEST_PROCESSED_SNAPSHOT
from forward_netbox.utilities.query_fetch import ForwardQueryFetcher
from forward_netbox.utilities.scope_ipam_audit import audit_global_ipam_scope
from forward_netbox.utilities.scope_ipam_audit import DELETE_ELIGIBLE_TAG_SLUG
from forward_netbox.utilities.scope_ipam_audit import tag_delete_eligible_ipam
from forward_netbox.utilities.workload_state import (
    stage_and_promote_noop_workload_states,
)


MODELS = ("ipam.prefix", "ipam.vlan", "ipam.vrf")


MODEL_CLASSES = {"ipam.prefix": Prefix, "ipam.vlan": VLAN, "ipam.vrf": VRF}


SITE = "dc1"


BASELINE_SNAPSHOT = "snapshot-1"


CURRENT_SNAPSHOT = "snapshot-2"


FAIL = "fail"


DIFF_ONLY = "diff-only"


def vlan_row(vid, name=None):
    return {
        "site": SITE,
        "site_slug": SITE,
        "vid": vid,
        "name": name or f"v{vid}",
        "status": "active",
    }


def prefix_row(number, status="active"):
    return {"prefix": f"10.{number}.0.0/24", "vrf": None, "status": status}


class FakeForward:
    """Forward as the fetch sees it. ``full`` maps a map key to rows or an outcome."""

    def __init__(self):
        self.latest = CURRENT_SNAPSHOT
        self.full = {}
        self.diffs = {}
        self.diff_calls = []

    def _key(self, query=None, query_id=None):
        if query_id:
            return query_id
        for key in self.full:
            if f"// map:{key}\n" in (query or ""):
                return key
        raise AssertionError(f"unexpected query: {query!r}")

    def run_nqe_query(self, *, query=None, query_id=None, **kwargs):
        from forward_netbox.exceptions import ForwardQueryError

        answer = self.full[self._key(query, query_id)]
        if answer in (FAIL, DIFF_ONLY):
            raise ForwardQueryError("Forward could not run the query.")
        return [dict(row) for row in answer]

    def run_nqe_diff(self, *, query_id=None, **kwargs):
        self.diff_calls.append(query_id)
        return [dict(change) for change in self.diffs.get(query_id, [])]

    def get_snapshots(self, network_id, **kwargs):
        return [
            {
                "id": snapshot_id,
                "state": "PROCESSED",
                "created_at": "2026-01-01T00:00:00Z",
                "processed_at": "2026-01-01T00:00:00Z",
                "label": "",
            }
            for snapshot_id in (self.latest, BASELINE_SNAPSHOT)
        ]

    def get_latest_processed_snapshot(self, network_id):
        return {
            "id": self.latest,
            "state": "PROCESSED",
            "createdAt": "2026-01-01T00:00:00Z",
            "processedAt": "2026-01-01T00:00:00Z",
        }

    def get_latest_processed_snapshot_id(self, network_id):
        return self.latest

    def get_snapshot_metrics(self, snapshot_id):
        return {}

    def get_committed_nqe_query(self, *, query_path, **kwargs):
        query_id = "Q_" + query_path.rsplit("/", 1)[-1]
        return {
            "queryId": query_id,
            "path": query_path,
            "intent": "",
            "repository": "org",
            "lastCommitId": "d1",
            "sourceCode": 'select {name: "x"}',
        }

    def get_nqe_query_history(self, query_id):
        return [{"id": "d1", "commitId": "d1", "lastCommitId": "d1", "path": ""}]


FORWARDED_CALLS = {
    "forward_netbox.utilities.query_fetch_execution": (
        "get_snapshots",
        "get_latest_processed_snapshot",
        "get_snapshot_metrics",
        "run_nqe_query",
        "run_nqe_diff",
    ),
    "forward_netbox.utilities.sync_facade": ("get_latest_processed_snapshot_id",),
    "forward_netbox.utilities.forward_api": ("get_snapshots",),
    "forward_netbox.utilities.query_registry": (
        "get_committed_nqe_query",
        "get_nqe_query_history",
    ),
}


class CompleteResultAuditTestCase(TestCase):
    def setUp(self):
        for module, names in FORWARDED_CALLS.items():
            for name in names:
                patcher = patch(
                    f"{module}.{name}",
                    side_effect=lambda client, *args, __name=name, **kwargs: getattr(
                        client, __name
                    )(*args, **kwargs),
                )
                patcher.start()
                self.addCleanup(patcher.stop)
        self.forward = FakeForward()
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="audit-source",
            type="saas",
            url="https://fwd.app",
            parameters={"network_id": "network"},
        )
        parameters = {model: model in MODELS for model in FORWARD_SUPPORTED_MODELS}
        parameters["snapshot_id"] = LATEST_PROCESSED_SNAPSHOT
        self.sync = ForwardSync.objects.create(
            name="audit-sync", source=source, parameters=parameters
        )
        ForwardNQEMap.objects.all().update(enabled=False)
        self.site = Site.objects.create(name=SITE, slug=SITE)
        self.maps = {}

    # Forward side

    def add_map(self, model, key, rows=()):
        """A map that runs its own query text, narrowed against earlier runs."""
        self.forward.full[key] = rows if isinstance(rows, str) else list(rows)
        self.maps[key] = ForwardNQEMap.objects.create(
            name=f"map-{key}",
            netbox_model=self._content_type(model),
            query=(
                f"// map:{key}\n@query\n"
                "f(forward_netbox_shard_keys: List<String>) =\n"
                'select {name: "x"}'
            ),
            parameters={"forward_netbox_shard_keys": []},
        )

    def add_diff_map(self, model, key, rows=()):
        """A published map Forward can also answer with a diff."""
        query_id = f"Q_{key}"
        self.forward.full[query_id] = rows if isinstance(rows, str) else list(rows)
        self.maps[key] = ForwardNQEMap.objects.create(
            name=f"map-{key}",
            netbox_model=self._content_type(model),
            query="",
            query_id=query_id,
            query_repository="org",
            query_path=f"/netbox/{key}",
            diff_commit_id="d1",
        )
        return query_id

    def refuse_map(self, key):
        """Give the map a parameter it has no value for: preflight rejects it."""
        ForwardNQEMap.objects.filter(pk=self.maps[key].pk).update(
            query=(
                f"// map:{key}\n@query\nf(needed: String) =\nselect {{name: needed}}"
            ),
            parameters={},
        )

    def _content_type(self, model):
        from django.contrib.contenttypes.models import ContentType

        app_label, name = model.split(".")
        return ContentType.objects.get(app_label=app_label, model=name)

    def standard_maps(self, rows_by_model):
        for model in MODELS:
            self.add_map(model, model.split(".")[1], rows_by_model.get(model, ()))

    # Runs

    def sync_fetch(self):
        fetcher = ForwardQueryFetcher(self.sync, self.forward, Mock())
        context = fetcher.resolve_context()
        workloads = fetcher.fetch_workloads(context, include_diagnostics=False)
        return fetcher, workloads

    def save_synced_run(self, snapshot_id=BASELINE_SNAPSHOT):
        latest, self.forward.latest = self.forward.latest, snapshot_id
        fetcher, _ = self.sync_fetch()
        self.assertEqual(
            [r.failure_reason for r in fetcher.model_results if r.failure_count], []
        )
        ingestion = ForwardIngestion.objects.create(
            sync=self.sync,
            snapshot_selector=LATEST_PROCESSED_SNAPSHOT,
            snapshot_id=snapshot_id,
            model_results=[result.as_dict() for result in fetcher.model_results],
        )
        stage_and_promote_noop_workload_states(
            ingestion, fetcher.pending_workload_states
        )
        self.forward.latest = latest

    def audit(self):
        return audit_global_ipam_scope(self.sync, self.forward, Mock())

    def tag(self):
        return tag_delete_eligible_ipam(self.sync, self.forward, Mock())

    # NetBox side

    def vlans(self, *vids):
        return {
            vid: VLAN.objects.create(vid=vid, name=f"v{vid}", site=self.site)
            for vid in vids
        }

    def prefixes(self, *numbers):
        return {
            n: Prefix.objects.create(prefix=prefix_row(n)["prefix"]) for n in numbers
        }

    def vrfs(self, *numbers):
        return {n: VRF.objects.create(name=f"vrf{n}") for n in numbers}

    def pre_tag(self, *objects):
        tag, _ = Tag.objects.get_or_create(
            slug=DELETE_ELIGIBLE_TAG_SLUG,
            defaults={"name": "Forward: delete-eligible"},
        )
        for obj in objects:
            obj.tags.add(tag)

    def tagged(self, model):
        return set(
            MODEL_CLASSES[model]
            .objects.filter(tags__slug=DELETE_ELIGIBLE_TAG_SLUG)
            .values_list("pk", flat=True)
        )

    def netbox_snapshot(self):
        return {
            model: (
                sorted(
                    (obj.pk, str(obj), str(obj.last_updated))
                    for obj in cls.objects.all()
                ),
                sorted(self.tagged(model)),
            )
            for model, cls in MODEL_CLASSES.items()
        }

    def state_snapshot(self):
        return list(ForwardWorkloadState.objects.order_by("pk").values())

    def sync_outcome(self):
        _, workloads = self.sync_fetch()
        return sorted(
            (
                w.model_string,
                w.query_name,
                w.sync_mode,
                sorted(map(repr, w.upsert_rows)),
                sorted(map(repr, w.delete_rows)),
            )
            for w in workloads
        )

    def preview_outcome(self):
        payload = _dependency_dry_run_payload(self.sync, client=self.forward)
        return _without_clocks(payload)

    # Assertions

    def result(self, payload, model):
        return next(r for r in payload["results"] if r["model"] == model)

    def assertMeasured(self, payload, model, stale):
        result = self.result(payload, model)
        self.assertIs(result.get("measured"), True, result)
        self.assertEqual(
            sorted(result["stale_pks"]), sorted(obj.pk for obj in stale), model
        )
        self.assertEqual(result["stale_count"], len(stale), model)

    def assertNotMeasured(self, payload, model):
        result = self.result(payload, model)
        self.assertIs(result.get("measured"), False, result)
        self.assertIsNone(result["stale_count"])
        self.assertEqual(result["stale_pks"], [])
        self.assertEqual(result["stale_sample"], [])
        self.assertTrue(result.get("reason"))

    def assertSkipped(self, payload, model):
        self.assertIn(model, [entry["model"] for entry in payload["skipped"]])
        self.assertNotIn(model, payload["models_tagged"])

    def assertTagged(self, model, objects):
        self.assertEqual(self.tagged(model), {obj.pk for obj in objects}, model)

    def assertUnmeasuredLeavesTags(self, model, tags_before):
        self.assertNotMeasured(self.audit(), model)
        self.assertSkipped(self.tag(), model)
        self.assertEqual(self.tagged(model), tags_before, model)

    def rolled_back(self):
        return _Rollback()


class _Rollback:
    def __enter__(self):
        self.atomic = transaction.atomic()
        self.atomic.__enter__()

    def __exit__(self, *exc):
        transaction.set_rollback(True)
        return self.atomic.__exit__(*exc)


_CLOCK_MARKS = ("_ms", "seconds", "runtime", "elapsed", "_at", "timestamp", "queries")


def _without_clocks(value):
    if isinstance(value, dict):
        return {
            key: _without_clocks(item)
            for key, item in value.items()
            if not any(mark in str(key) for mark in _CLOCK_MARKS)
        }
    if isinstance(value, (list, tuple)):
        return [_without_clocks(item) for item in value]
    return value
