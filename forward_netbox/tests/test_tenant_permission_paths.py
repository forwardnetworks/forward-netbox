# The published constraint paths cover every plugin model, and two users holding real
# NetBox permissions built from them see none of each other's rows.
import ast
import json
import pathlib
import re
import unittest

from core.models import Job
from core.models import ObjectType
from dcim.models import Device
from dcim.models import Site
from django.apps import apps
from django.contrib.auth import get_user_model
from django.test import RequestFactory
from django.test import SimpleTestCase
from django.urls import NoReverseMatch
from django.urls import reverse
from netbox.context import current_request
from users.models import ObjectPermission

from forward_netbox.jobs import ScopeReconciliationJob
from forward_netbox.models import ForwardChange
from forward_netbox.models import ForwardChangeComment
from forward_netbox.models import ForwardChangeCriterion
from forward_netbox.models import ForwardDeviceAnalysis
from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardIngestionIssue
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.models import ForwardValidationRun
from forward_netbox.tests.test_tenant_scope import _Base
from forward_netbox.utilities.bundle_diagnostics import _duplicate_device_names

HAS_JOB_ACCESS = any(field.name == "access" for field in Job._meta.get_fields())
PACKAGE = pathlib.Path(__file__).resolve().parent.parent
REFERENCE = PACKAGE.parent / "docs" / "02_Reference" / "tenant-permissions.md"
ROW = re.compile(r"^\| `(forward\w+)` \| (?:`(\{.*\})`|(shared)) \|$", re.M)


JOB_ROW = re.compile(r"^\| `core\.job` \(view\) \| `(\{.*\})` \|$", re.M)


def published_job_constraint():
    """The published ``core.job`` constraint, or None when the table has no row."""
    match = JOB_ROW.search(REFERENCE.read_text())
    return json.loads(match.group(1)) if match else None


def published():
    """``{model name: constraint path, or None for shared reference data}``."""
    paths = {}
    for name, constraint, _shared in ROW.findall(REFERENCE.read_text()):
        paths[name] = (
            next(iter(json.loads(constraint.replace("<id>", "0"))))
            if constraint
            else None
        )
    return paths


def unlisted(model_names, paths):
    return sorted(set(model_names) - set(paths))


class PublishedPathTest(SimpleTestCase):
    def test_every_plugin_model_has_a_path_or_is_shared(self):
        names = [
            model._meta.model_name
            for model in apps.get_app_config("forward_netbox").get_models()
            if not model._meta.auto_created
        ]

        self.assertEqual(unlisted(names, published()), [])
        self.assertEqual(sorted(set(published()) - set(names)), [])

    def test_a_model_with_no_published_path_is_reported(self):
        self.assertEqual(
            unlisted(["forwardnewthing"], published()), ["forwardnewthing"]
        )

    def test_every_published_path_resolves(self):
        for name, path in published().items():
            if path is None:
                continue
            with self.subTest(model=name):
                model = apps.get_model("forward_netbox", name)
                str(model.objects.filter(**{path: 1}).query)


# --- the static scan -------------------------------------------------------------

SCANNED = [
    "views.py",
    "template_content.py",
    "forms.py",
    "filtersets.py",
    "api/views.py",
    "api/change_views.py",
    "graphql/types.py",
    "graphql/schema.py",
    "graphql/filters.py",
    "utilities/bundle_diagnostics.py",
]
WATCHED = {"Device", "Interface", "IPAddress", "ObjectChange", "Job"}
# Reviewed reads that need no restriction of their own, by (file, function).
ALLOWED = {
    # The sync's own jobs, reached through a sync the user may already view.
    **{
        ("views.py", name): "Job"
        for name in (
            "_latest_dependency_preview_bundle_payload",
            "_operator_action_jobs_bundle_payload",
            "_change_log_writers_bundle_payload",
            "_catalogue_cleanup_payload",
            "_stale_row_cleanup_payload",
            "_last_site_relabel_repair",
            "_latest_module_readiness_job",
            "get",
        )
    },
    ("utilities/bundle_diagnostics.py", "_scope_trend"): "Job",
    ("utilities/bundle_diagnostics.py", "_scope_trend_reports"): "Job",
    # Primary keys the view has already checked against the user's permissions.
    ("views.py", "post"): "Device Interface IPAddress",
    # Devices bound to a sync the user may view, then restricted by the caller.
    ("views.py", "missing_devices"): "Device",
}


def unrestricted(source):
    """``(function, model, line)`` of each watched read with no restriction."""
    tree = ast.parse(source)
    parents = {
        child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)
    }
    found = []
    for node in ast.walk(tree):
        if not (
            isinstance(node, ast.Attribute)
            and node.attr == "objects"
            and isinstance(node.value, ast.Name)
            and node.value.id in WATCHED
        ):
            continue
        top, chain, function = node, [], ""
        while top in parents:
            parent = parents[top]
            if isinstance(parent, ast.Attribute):
                chain.append(parent.attr)
            elif isinstance(parent, ast.Call):
                name = getattr(parent.func, "id", "")
                if name == "user_visible":
                    chain.append("restrict")
                elif parent.func is not top:
                    break
            else:
                break
            top = parent
        while top in parents:
            top = parents[top]
            if isinstance(top, ast.FunctionDef):
                function = top.name
                break
        if "restrict" not in chain and function:
            found.append((function, node.value.id, node.lineno))
    return found


class StaticScanTest(SimpleTestCase):
    def test_no_core_read_is_unrestricted_outside_the_reviewed_list(self):
        offences = [
            f"{name}:{line} {function} {model}"
            for name in SCANNED
            for function, model, line in unrestricted((PACKAGE / name).read_text())
            if model not in ALLOWED.get((name, function), "").split()
        ]

        self.assertEqual(offences, [])

    def test_the_scan_sees_an_unrestricted_read(self):
        source = "def f():\n    return Device.objects.filter(pk=1)\n"

        self.assertEqual(unrestricted(source), [("f", "Device", 2)])


# --- real permissions ------------------------------------------------------------


class TwoUserSurfaceTest(_Base):
    def setUp(self):
        super().setUp()
        self.second_tenant()
        self.rows = {key: self.rows_of(key) for key in ("a", "b")}
        self.user = get_user_model().objects.create_user(username="bob")
        self.grant(self.user, self.b)
        self.client.force_login(self.user)

    def rows_of(self, key):
        sync = self.sync_a if key == "a" else self.sync_b
        owner = self.a if key == "a" else self.b
        device = self.device(f"{key}-dev", owner)
        ingestion = ForwardIngestion.objects.create(sync=sync)
        change = ForwardChange.objects.create(source=sync.source, title=f"{key}-change")
        return {
            ForwardSource: sync.source,
            ForwardSync: sync,
            ForwardIngestion: ingestion,
            ForwardIngestionIssue: ForwardIngestionIssue.objects.create(
                ingestion=ingestion, message="m", exception="E"
            ),
            ForwardValidationRun: ForwardValidationRun.objects.create(sync=sync),
            ForwardDeviceAnalysis: ForwardDeviceAnalysis.objects.create(
                sync=sync, device=device
            ),
            ForwardChange: change,
            ForwardChangeCriterion: ForwardChangeCriterion.objects.create(
                change=change, name=f"{key}-criterion", query_path="/q"
            ),
            ForwardChangeComment: ForwardChangeComment.objects.create(
                change=change, body="b"
            ),
            Device: device,
        }

    def grant(self, user, own):
        """View permissions built from the published table, and nothing wider."""
        constraints = {
            model: {path: own.pk} if path else None
            for name, path in published().items()
            for model in [apps.get_model("forward_netbox", name)]
        }
        constraints[Device] = {"tenant": own.pk}
        for model, constraint in constraints.items():
            permission = ObjectPermission.objects.create(
                name=f"{user.username}-{model._meta.model_name}",
                actions=["view"],
                constraints=constraint,
            )
            permission.object_types.add(ObjectType.objects.get_for_model(model))
            permission.users.add(user)

    def test_the_published_paths_hide_the_other_tenants_rows(self):
        for model, theirs in self.rows["a"].items():
            with self.subTest(model=model._meta.label_lower):
                seen = set(
                    model.objects.restrict(self.user, "view").values_list(
                        "pk", flat=True
                    )
                )
                self.assertNotIn(theirs.pk, seen)
                self.assertIn(self.rows["b"][model].pk, seen)

    def urls(self, model, pk):
        name = model._meta.model_name
        for route in (
            f"plugins:forward_netbox:{name}",
            f"plugins:forward_netbox:{name}_changelog",
        ):
            try:
                yield reverse(route, args=[pk])
            except NoReverseMatch:
                pass
        try:
            yield reverse(f"plugins-api:forward_netbox-api:{name}-detail", args=[pk])
        except NoReverseMatch:
            pass

    def test_no_view_or_viewset_returns_the_other_tenants_object(self):
        for model, theirs in self.rows["a"].items():
            if model is Device:
                continue
            for url in self.urls(model, theirs.pk):
                with self.subTest(url=url):
                    self.assertEqual(self.client.get(url).status_code, 404)
            for url in self.urls(model, self.rows["b"][model].pk):
                with self.subTest(own=url):
                    self.assertNotIn(self.client.get(url).status_code, (403, 404))

    def test_the_support_bundle_reads_only_what_the_user_may_view(self):
        other = Site.objects.create(name="a-two", slug="a-two", tenant=self.a)
        self.device("A-DEV", self.a, site=other)
        everything = _duplicate_device_names(self.sync_b)
        self.assertEqual(everything["distinct_duplicated_names"], 1)
        request = RequestFactory().get("/")
        request.user = self.user
        token = current_request.set(request)
        try:
            seen = _duplicate_device_names(self.sync_b)
        finally:
            current_request.reset(token)

        self.assertEqual(seen["distinct_duplicated_names"], 0)

    def test_graphql_lists_only_the_users_own_changes(self):
        response = self.client.post(
            "/graphql/",
            data=json.dumps({"query": "{ forward_change_list { id } }"}),
            content_type="application/json",
        )

        ids = {int(row["id"]) for row in response.json()["data"]["forward_change_list"]}
        self.assertEqual(ids, {self.rows["b"][ForwardChange].pk})


class TwoUserJobTest(_Base):
    """A job has no tenant: the published ``core.job`` row is what separates them.

    On NetBox 4.7 that row alone decides who reads a job.
    """

    def setUp(self):
        super().setUp()
        self.second_tenant()
        users = get_user_model().objects
        self.alice = users.create_user(username="alice")
        self.bob = users.create_user(username="bob")
        self.operator = users.create_user(username="operator")
        self.theirs = self.job(self.sync_a, self.alice)
        self.mine = self.job(self.sync_b, self.bob)
        self.operators = self.job(self.sync_b, self.operator)
        self.permit(ForwardSync, {"source__tenant": self.b.pk})
        self.client.force_login(self.bob)

    def job(self, sync, user):
        return ScopeReconciliationJob.enqueue(instance=sync, user=user)

    def permit(self, model, constraint):
        permission = ObjectPermission.objects.create(
            name=f"bob-{model._meta.model_name}",
            actions=["view"],
            constraints=constraint,
        )
        permission.object_types.add(ObjectType.objects.get_for_model(model))
        permission.users.add(self.bob)

    def visible(self):
        bob = get_user_model().objects.get(pk=self.bob.pk)
        return set(Job.objects.restrict(bob, "view").values_list("pk", flat=True))

    def urls(self, job):
        yield reverse("core:job", args=[job.pk])
        yield reverse("core:job_log", args=[job.pk])
        yield reverse("core-api:job-detail", args=[job.pk])

    def test_the_published_job_constraint_hides_the_other_tenants_jobs(self):
        constraint = published_job_constraint()
        self.assertIsNotNone(constraint, "no core.job row is published")
        self.permit(Job, constraint)

        self.assertEqual(self.visible(), {self.mine.pk})
        for url in self.urls(self.theirs):
            with self.subTest(url=url):
                self.assertEqual(self.client.get(url).status_code, 404)
        for url in self.urls(self.mine):
            with self.subTest(own=url):
                self.assertEqual(self.client.get(url).status_code, 200)
        listed = self.client.get(reverse("core-api:job-list")).json()["results"]
        self.assertEqual({row["id"] for row in listed}, {self.mine.pk})
        page = self.client.get(reverse("core:job_list")).content.decode()
        self.assertIn(reverse("core:job", args=[self.mine.pk]), page)
        self.assertNotIn(reverse("core:job", args=[self.theirs.pk]), page)
        tab = "plugins:forward_netbox:forwardsync_jobs"
        self.assertEqual(
            self.client.get(reverse(tab, args=[self.sync_a.pk])).status_code, 404
        )
        own = self.client.get(reverse(tab, args=[self.sync_b.pk])).content.decode()
        self.assertIn(reverse("core:job", args=[self.mine.pk]), own)
        # As documented: a job another user started on bob's own sync is hidden.
        self.assertNotIn(reverse("core:job", args=[self.operators.pk]), own)

    @unittest.skipIf(HAS_JOB_ACCESS, "NetBox 4.8 also restricts by the job's object")
    def test_without_the_constraint_4_7_shows_the_other_tenants_jobs(self):
        self.permit(Job, None)

        self.assertIn(self.theirs.pk, self.visible())
        response = self.client.get(
            reverse("core-api:job-detail", args=[self.theirs.pk])
        )
        self.assertEqual(response.status_code, 200)
