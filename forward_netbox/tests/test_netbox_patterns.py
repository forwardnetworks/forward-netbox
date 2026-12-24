# NetBox 4.8's recommended plugin patterns (forward-netbox-private issue #54).
from pathlib import Path
from unittest.mock import patch

from core.models import ObjectType
from django.apps import apps
from django.contrib.auth import get_user_model
from django.db.models import ProtectedError
from django.db.models import RestrictedError
from django.test import TestCase
from django.urls import reverse
from netbox.registry import registry
from netbox.search.backends import search_backend

from forward_netbox.models import ForwardChangePolicy
from forward_netbox.models import ForwardChangeValidationPolicy
from forward_netbox.models import ForwardDriftPolicy
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.views import ForwardSyncDeleteView

PACKAGE = Path(__file__).resolve().parents[1]


class ContentSecurityPolicyReadyTest(TestCase):
    """A policy that refuses inline script must not switch anything off."""

    def test_no_template_or_python_module_carries_an_inline_script_or_handler(self):
        offenders = []
        paths = list((PACKAGE / "templates").rglob("*.html"))
        paths += [PACKAGE / "widgets.py", PACKAGE / "forms.py", PACKAGE / "views.py"]
        for path in paths:
            text = path.read_text()
            for marker in ("<script>", "onsubmit=", "onclick=", "onchange=", "hx-on"):
                if marker in text:
                    offenders.append(f"{path.name}: {marker}")
        self.assertEqual(offenders, [])

    def test_every_page_that_asks_for_confirmation_loads_the_script(self):
        templates = PACKAGE / "templates" / "forward_netbox"
        asking = {
            path.relative_to(templates).as_posix()
            for path in templates.rglob("*.html")
            if "data-forward-confirm=" in path.read_text()
        }
        self.assertTrue(asking)
        # A partial is loaded by the page that includes it.
        loaders = {"partials/ingestion_merge_button.html": "forwardingestion.html"}
        for name in asking:
            page = templates / loaders.get(name, name)
            self.assertIn("forward_netbox/js/confirm.js", page.read_text(), name)


class RegistrationTest(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_superuser(
            username="patterns-admin", password="TestPassword123!", email="a@b.c"
        )
        self.client.force_login(self.user)

    def test_global_search_finds_a_record_and_indexes_no_parameter(self):
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="zanzibar-source",
            type="saas",
            url="https://fwd.app",
            parameters={
                "username": "quokka@example.test",
                "password": "x",
                "network_id": "n",
            },
        )
        search_backend.cache([source])
        found = [r.object.pk for r in search_backend.search("zanzibar", self.user)]
        self.assertIn(source.pk, found)
        self.assertEqual(list(search_backend.search("quokka", self.user)), [])

    def test_search_hides_a_record_from_a_user_who_may_not_view_it(self):
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="zanzibar-source",
            type="saas",
            url="https://fwd.app",
            parameters={"username": "u", "password": "x", "network_id": "n"},
        )
        search_backend.cache([source])
        nobody = get_user_model().objects.create_user(username="nobody")
        self.assertEqual(list(search_backend.search("zanzibar", nobody)), [])

    def test_no_core_or_branching_filterset_is_replaced(self):
        for label in ("core.objectchange", "netbox_branching.changediff"):
            registered = registry["filtersets"].get(label)
            if registered is not None:
                self.assertFalse(
                    registered.__module__.startswith("forward_netbox"), label
                )

    def test_every_plugin_list_page_offers_a_filter_form_that_renders(self):
        for name in (
            "forwardsource",
            "forwardsync",
            "forwardnqemap",
            "forwardingestion",
            "forwardingestionissue",
            "forwarddriftpolicy",
            "forwardvalidationrun",
            "forwarddeviceanalysis",
            "forwardchange",
            "forwardchangepolicy",
            "forwardchangevalidationpolicy",
            "forwardchangevalidationrun",
        ):
            with self.subTest(name=name):
                response = self.client.get(
                    reverse(f"plugins:forward_netbox:{name}_list")
                )
                self.assertEqual(response.status_code, 200)
                self.assertIsNotNone(response.context["filter_form"])
                self.assertIn(
                    f"forward_netbox.{name}", set(registry["filtersets"]), name
                )

    def test_a_filter_form_value_narrows_the_list(self):
        ForwardDriftPolicy.objects.create(name="on-policy", enabled=True)
        ForwardDriftPolicy.objects.create(name="off-policy", enabled=False)
        response = self.client.get(
            reverse("plugins:forward_netbox:forwarddriftpolicy_list"),
            {"enabled": "false"},
        )
        rows = [row.record.name for row in response.context["table"].rows]
        self.assertEqual(rows, ["off-policy"])

    def test_internal_bookkeeping_models_are_not_public_object_types(self):
        public = {
            (t.app_label, t.model)
            for t in ObjectType.objects.public().filter(app_label="forward_netbox")
        }
        for model in (
            "forwardworkloadstate",
            "forwarddeviceidentity",
            "forwardownershipreconciliation",
            "forwardmergeattempt",
        ):
            self.assertNotIn(("forward_netbox", model), public)
        for model in ("forwardsource", "forwardsync", "forwardchange"):
            self.assertIn(("forward_netbox", model), public)

    def test_the_plugin_names_its_author(self):
        config = apps.get_app_config("forward_netbox")
        self.assertTrue(config.author)
        self.assertIn("@", config.author_email)

    def test_the_rest_api_says_where_each_record_is(self):
        policy = ForwardDriftPolicy.objects.create(name="api-policy")
        response = self.client.get(
            reverse("plugins-api:forward_netbox-api:forwarddriftpolicy-list"),
            HTTP_ACCEPT="application/json",
        )
        url = response.json()["results"][0]["url"]
        self.assertTrue(url.endswith(f"/drift-policy/{policy.pk}/"), url)


class BulkImportTest(TestCase):
    CASES = (
        (ForwardDriftPolicy, "name,enabled\nimported,true"),
        (ForwardChangePolicy, "name,min_pre_approvals\nimported,2"),
        (ForwardChangeValidationPolicy, "name,min_score\nimported,50"),
    )

    def url(self, model):
        return reverse(f"plugins:forward_netbox:{model._meta.model_name}_bulk_import")

    def post(self, model, data):
        return self.client.post(
            self.url(model),
            {"data": data, "format": "csv", "csv_delimiter": "auto"},
        )

    def test_a_user_with_add_permission_imports_a_row(self):
        user = get_user_model().objects.create_superuser(
            username="import-admin", password="TestPassword123!", email="i@b.c"
        )
        self.client.force_login(user)
        for model, data in self.CASES:
            with self.subTest(model=model.__name__):
                self.post(model, data)
                row = model.objects.get(name="imported")
                # Columns left out keep the model's defaults.
                given = data.split("\n")[0].split(",")
                for field in model._meta.concrete_fields:
                    if field.has_default() and field.name not in given:
                        if field.name == "custom_field_data":
                            continue
                        self.assertEqual(
                            getattr(row, field.name),
                            field.get_default(),
                            field.name,
                        )

    def test_a_user_without_add_permission_is_refused(self):
        self.client.force_login(
            get_user_model().objects.create_user(username="import-nobody")
        )
        for model, data in self.CASES:
            with self.subTest(model=model.__name__):
                self.assertEqual(self.post(model, data).status_code, 403)
                self.assertFalse(model.objects.filter(name="imported").exists())


class SyncDeleteRefusalTest(TestCase):
    """A protected or restricted dependant refuses the delete, not the page."""

    def setUp(self):
        self.client.force_login(
            get_user_model().objects.create_superuser("delete-admin")
        )
        self.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="delete-source",
            url="https://fwd.app",
            type="saas",
        )
        self.sync = ForwardSync.objects.create(name="delete-sync", source=self.source)
        self.url = reverse(
            "plugins:forward_netbox:forwardsync_delete", args=[self.sync.pk]
        )

    def test_dependants_redirect_back_to_the_sync(self):
        for error in (ProtectedError, RestrictedError):
            with self.subTest(error=error.__name__):
                with patch.object(
                    ForwardSyncDeleteView,
                    "_get_dependent_objects",
                    side_effect=error("in use", {self.source}),
                ):
                    response = self.client.get(self.url)
                self.assertRedirects(
                    response,
                    self.sync.get_absolute_url(),
                    fetch_redirect_response=False,
                )
                self.assertTrue(ForwardSync.objects.filter(pk=self.sync.pk).exists())


class SourceApiCreateTest(TestCase):
    """The Forward base URL is writable as `forward_url`; `url` is NetBox's."""

    def setUp(self):
        self.client.force_login(get_user_model().objects.create_superuser("api-admin"))

    def test_post_creates_a_source_with_its_url(self):
        response = self.client.post(
            reverse("plugins-api:forward_netbox-api:forwardsource-list"),
            {
                "name": "api-source",
                "type": "saas",
                "forward_url": "https://fwd.app",
                "tenant": default_tenant().pk,
                "parameters": {"username": "u", "password": "p"},
            },
            content_type="application/json",
        )
        self.assertEqual(response.status_code, 201, response.content)
        self.assertEqual(
            ForwardSource.objects.get(name="api-source").url, "https://fwd.app"
        )
        data = response.json()
        self.assertEqual(data["forward_url"], "https://fwd.app")
        self.assertIn("/api/plugins/forward/source/", data["url"])
