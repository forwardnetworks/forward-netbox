# The tenant on a Forward source: who may set it, the refusal without one, the upgrade from
# a single tenant and reassignment.
import json
import uuid
from io import StringIO
from unittest.mock import patch

from core.choices import JobStatusChoices
from core.models import Job
from core.models import ObjectChange
from core.models import ObjectType
from dcim.models import Site
from django.contrib.auth import get_user_model
from django.contrib.contenttypes.models import ContentType
from django.core.exceptions import ValidationError
from django.core.management import call_command
from django.core.management.base import CommandError
from django.db import connection
from django.db import IntegrityError
from django.db import transaction
from django.db.migrations.executor import MigrationExecutor
from django.db.models.deletion import ProtectedError
from django.test import Client
from django.test import TestCase
from django.test import TransactionTestCase
from django.urls import reverse
from extras.models import Tag
from ipam.models import VRF
from netbox.context_managers import event_tracking
from rest_framework.test import APIClient
from tenancy.models import Tenant
from users.models import ObjectPermission
from utilities.request import NetBoxFakeRequest

from forward_netbox.jobs import sync_forwardsync
from forward_netbox.models import ForwardAdoptedRow
from forward_netbox.models import ForwardDeviceIdentity
from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardManagedDeviceTag
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.ports.exceptions import ForwardTenantMissingError
from forward_netbox.utilities import tenancy

PASSWORD = "not-a-real-secret"


def tenant(name):
    return Tenant.objects.get_or_create(slug=name, defaults={"name": name})[0]


def source(name, owner, **parameters):
    return ForwardSource.objects.create(
        name=name,
        tenant=owner,
        type="saas",
        url="https://fwd.app",
        parameters={
            "username": f"{name}-login",
            "password": PASSWORD,
            "network_id": f"{name}-network",
            **parameters,
        },
    )


def sync_of(forward_source, name=None):
    return ForwardSync.objects.create(
        name=name or f"{forward_source.name}-sync", source=forward_source
    )


def admin(name="tenancy-admin"):
    user, _ = get_user_model().objects.get_or_create(
        username=name, defaults={"is_superuser": True}
    )
    return user


def tracked(user, request_id, make):
    """Run ``make`` as a sync write: one change-log entry under ``request_id``."""
    request = NetBoxFakeRequest(
        {
            "META": {},
            "POST": {},
            "GET": {},
            "FILES": {},
            "user": user,
            "path": "",
            "id": request_id,
        }
    )
    with event_tracking(request):
        return make()


def created_by(sync, make):
    request_id = uuid.uuid4()
    ForwardIngestion.objects.create(sync=sync, change_request_id=request_id)
    return tracked(admin(), request_id, make)


def grant(user, model, actions, constraints=None):
    permission = ObjectPermission.objects.create(
        name=f"{user.username}-{model._meta.model_name}-{'-'.join(actions)}",
        actions=list(actions),
        constraints=constraints,
    )
    permission.object_types.add(ObjectType.objects.get_for_model(model))
    permission.users.add(user)


def backfill(*, accept=None):
    out = StringIO()
    options = {"accept_leftovers": accept} if accept else {}
    try:
        call_command("forward_tenant_backfill", stdout=out, **options)
        failed = False
    except CommandError:
        failed = True
    reports = [json.loads(line) for line in out.getvalue().splitlines()]
    return {report["source"]: report for report in reports}, failed


def include_tag(forward_source, name="core"):
    tag = Tag.objects.create(name=name, slug=name)
    ForwardManagedDeviceTag.objects.create(tag=tag, claim_type="scope")
    return tag


class TenantMissingTest(TestCase):
    """A run needs a tenant."""

    def setUp(self):
        self.alice = tenant("alice")
        self.sync = sync_of(source("alice-source", self.alice))

    def _run(self, run=lambda sync: sync.sync()):
        with patch.object(ForwardSource, "get_client"), patch(
            "forward_netbox.utilities.single_branch_executor."
            "ForwardSingleBranchExecutor"
        ) as executor, patch.object(ForwardSync, "clean"):
            executor.return_value.run.return_value = []
            run(self.sync)
        return executor

    def test_a_sync_uses_the_tenant_and_creates_none(self):
        before = Tenant.objects.count()

        executor = self._run()

        executor.return_value.run.assert_called_once()
        self.assertEqual(self.sync.source.tenant, self.alice)
        self.assertEqual(Tenant.objects.count(), before)

    def test_the_plugin_never_creates_a_tenant(self):
        self.sync.source.tenant = None
        before = Tenant.objects.count()

        with self.assertRaisesMessage(ForwardTenantMissingError, "tenant_missing"):
            self._run()

        self.assertEqual(Tenant.objects.count(), before)

    def test_a_missing_or_unresolvable_tenant_writes_nothing(self):
        for tenant_id in (None, 10**9):
            self.sync.source.tenant_id = tenant_id
            changes = ObjectChange.objects.count()
            with self.assertRaisesMessage(ForwardTenantMissingError, "tenant_missing"):
                self._run()
            self.assertEqual(ObjectChange.objects.count(), changes)

    def test_the_scheduled_job_refuses_too(self):
        job = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=self.sync.pk,
            name="alice-source-sync - scheduled",
            user=admin(),
            status=JobStatusChoices.STATUS_SCHEDULED,
            interval=60,
            job_id=uuid.uuid4(),
        )
        changes = ObjectChange.objects.count()

        with patch.object(Tenant.objects, "filter", return_value=Tenant.objects.none()):
            sync_forwardsync(job)

        job.refresh_from_db()
        self.assertEqual(job.status, JobStatusChoices.STATUS_ERRORED)
        self.assertEqual(ForwardIngestion.objects.count(), 0)
        self.assertEqual(ObjectChange.objects.count(), changes)

    def test_nothing_is_created_updated_or_deleted(self):
        self.sync.source.tenant = None
        stored = ForwardSync.objects.values().get(pk=self.sync.pk)

        with self.assertRaisesMessage(ForwardTenantMissingError, "tenant_missing"):
            self._run()

        self.assertEqual(ForwardSync.objects.values().get(pk=self.sync.pk), stored)
        self.assertEqual(ForwardIngestion.objects.count(), 0)

    def test_a_job_of_a_deleted_or_deactivated_user_runs_nothing(self):
        for gone in ("deactivated", "deleted"):
            user = get_user_model().objects.create(username=f"{gone}-scheduler")
            self.sync.user = admin()
            self.sync.save()
            job = Job.objects.create(
                object_type=ContentType.objects.get_for_model(ForwardSync),
                object_id=self.sync.pk,
                name="scheduled",
                user=user,
                status=JobStatusChoices.STATUS_PENDING,
                job_id=uuid.uuid4(),
            )
            if gone == "deleted":
                user.delete()
            else:
                user.is_active = False
                user.save()
            job = Job.objects.get(pk=job.pk)

            with patch.object(ForwardSync, "sync") as run:
                sync_forwardsync(job)

            run.assert_not_called()
            job.refresh_from_db()
            self.assertEqual(job.status, JobStatusChoices.STATUS_ERRORED)


class SourceTenantPermissionTest(TestCase):
    """Who may set the tenant, with real object permissions."""

    def setUp(self):
        self.a = tenant("tenant-a")
        self.b = tenant("tenant-b")
        self.user_a = get_user_model().objects.create(username="user-a")
        self.user_b = get_user_model().objects.create(username="user-b")
        for user, own in ((self.user_a, self.a), (self.user_b, self.b)):
            grant(user, Tenant, ["view"], {"pk": own.pk})
            grant(user, ForwardSource, ["view", "add", "change"], {"tenant": own.pk})

    def client_of(self, user):
        client = APIClient()
        client.force_login(user)
        return client

    def payload(self, name, owner):
        return {
            "name": name,
            "tenant": owner.pk,
            "type": "saas",
            "forward_url": "https://fwd.app",
            "parameters": {
                "username": "someone",
                "password": PASSWORD,
                "network_id": "network",
            },
        }

    def post(self, user, name, owner):
        return self.client_of(user).post(
            reverse("plugins-api:forward_netbox-api:forwardsource-list"),
            self.payload(name, owner),
            format="json",
        )

    def patch_tenant(self, user, forward_source, owner):
        return self.client_of(user).patch(
            reverse(
                "plugins-api:forward_netbox-api:forwardsource-detail",
                args=[forward_source.pk],
            ),
            {"tenant": owner.pk},
            format="json",
        )

    def post_form(self, user, name, owner):
        """The add page, which restricts the tenant choice to what the user sees."""
        client = Client()
        client.force_login(user)
        with patch.object(ForwardSource, "validate_connection"):
            return client.post(
                reverse("plugins:forward_netbox:forwardsource_add"),
                {
                    "name": name,
                    "tenant": owner.pk,
                    "type": "saas",
                    "username": "user@example.com",
                    "password": PASSWORD,
                    "network_id": "test-network",
                    "timeout": 1200,
                    "nqe_page_size": 10000,
                    "device_tag_include_match": "any",
                },
            )

    def test_a_user_creates_a_source_in_their_own_tenant(self):
        response = self.post_form(self.user_a, "mine", self.a)

        self.assertEqual(response.status_code, 302, response.content[:2000])
        self.assertEqual(ForwardSource.objects.get(name="mine").tenant, self.a)
        with self.assertRaises(ProtectedError):
            self.a.delete()

    def test_a_user_cannot_create_a_source_in_another_tenant(self):
        response = self.post(self.user_a, "theirs", self.b)

        self.assertEqual(response.status_code, 400, response.content)
        self.assertIn("tenant", response.json())
        page = self.post_form(self.user_a, "theirs", self.b)
        self.assertEqual(page.status_code, 200)
        self.assertIn("tenant", page.context["form"].errors)
        self.assertFalse(ForwardSource.objects.filter(name="theirs").exists())

    def test_a_user_cannot_move_a_synced_source(self):
        mine = source("mine", self.a)
        ForwardIngestion.objects.create(sync=sync_of(mine))

        response = self.patch_tenant(self.user_a, mine, self.b)

        self.assertEqual(response.status_code, 400, response.content)
        mine.refresh_from_db()
        self.assertEqual(mine.tenant, self.a)

    def test_an_administrator_may_choose_any_tenant(self):
        response = self.post_form(admin(), "for-b", self.b)

        self.assertEqual(response.status_code, 302, response.content[:2000])
        self.assertEqual(ForwardSource.objects.get(name="for-b").tenant, self.b)

    def test_the_owner_edits_before_the_first_sync(self):
        mine = source("mine", self.a)

        response = self.patch_tenant(self.user_a, mine, self.a)

        self.assertEqual(response.status_code, 200, response.content)

    def test_the_helper_actions_do_not_load_another_tenants_source(self):
        mine = source("a-source", self.a)
        for user in (self.user_a, self.user_b):
            grant(user, ForwardSync, ["view"], {"source__tenant": self.a.pk})
        from forward_netbox.models import ForwardNQEMap

        grant(self.user_a, ForwardNQEMap, ["view"])
        grant(self.user_b, ForwardNQEMap, ["view"])
        url = reverse(
            "plugins-api:forward_netbox-api:forwardnqemap-available-query-folders"
        )
        with patch.object(ForwardSource, "get_client") as client:
            theirs = self.client_of(self.user_b).get(url, {"source_id": mine.pk})
            client.assert_not_called()
            self.client_of(self.user_a).get(url, {"source_id": mine.pk})
            client.assert_called()

        self.assertEqual(theirs.json()["results"], [])

    def test_no_source_row_or_credential_crosses_tenants(self):
        mine = source("a-source", self.a)
        sync = sync_of(mine)
        ForwardIngestion.objects.create(sync=sync)
        from forward_netbox.models import ForwardChange

        ForwardChange.objects.create(title="a-change", source=mine)
        for model, path in (
            (ForwardSync, "source__tenant"),
            (ForwardIngestion, "sync__source__tenant"),
            (ForwardChange, "source__tenant"),
        ):
            grant(self.user_b, model, ["view"], {path: self.b.pk})
        client = self.client_of(self.user_b)

        for route in ("forwardsource", "forwardsync", "forwardingestion"):
            body = client.get(
                reverse(f"plugins-api:forward_netbox-api:{route}-list")
            ).json()
            self.assertEqual(body["results"], [], route)
        response = client.get(
            reverse("plugins-api:forward_netbox-api:forwardchange-list")
        )
        self.assertEqual(response.json()["results"], [])
        detail = client.get(
            reverse(
                "plugins-api:forward_netbox-api:forwardsource-detail", args=[mine.pk]
            )
        )
        self.assertEqual(detail.status_code, 404)
        graphql = client.post(
            "/graphql/",
            {"query": "{ forward_source_list { name parameters } }"},
            format="json",
        )
        self.assertNotIn("a-source", graphql.content.decode())


class RequiredTenantTest(TestCase):
    """A source has a required tenant."""

    def test_a_source_without_a_tenant_is_refused(self):
        forward_source = ForwardSource(
            name="no-tenant",
            type="saas",
            url="https://fwd.app",
            parameters={"username": "u", "password": PASSWORD},
        )

        with self.assertRaises(ValidationError) as raised:
            forward_source.full_clean()

        self.assertIn("tenant", raised.exception.error_dict)
        with self.assertRaises(IntegrityError), transaction.atomic():
            forward_source.save()

    def test_a_source_with_a_tenant_saves(self):
        forward_source = source("with-tenant", tenant("tenant-a"))

        forward_source.full_clean()

        self.assertEqual(
            ForwardSource.objects.get(pk=forward_source.pk).tenant.slug, "tenant-a"
        )


class SyncTenantColumnTest(TestCase):
    """A sync's tenant is its source's, held by the database."""

    def setUp(self):
        self.a = tenant("tenant-a")
        self.b = tenant("tenant-b")
        self.source = source("one", self.a)
        self.sync = sync_of(self.source)

    def _one_sided(self, queryset, **values):
        with self.assertRaises(IntegrityError), transaction.atomic():
            queryset.update(**values)
            connection.check_constraints()

    def test_the_database_refuses_a_sync_in_another_tenant(self):
        self._one_sided(ForwardSync.objects.filter(pk=self.sync.pk), tenant=self.b)

    def test_a_one_sided_update_of_the_source_is_refused(self):
        self._one_sided(ForwardSource.objects.filter(pk=self.source.pk), tenant=self.b)

    def test_a_syncs_tenant_always_equals_its_sources(self):
        self.assertEqual(self.sync.tenant, self.a)
        other = source("two", self.a)
        ForwardSync.objects.update_or_create(
            pk=self.sync.pk, defaults={"source": other}
        )
        other.reassign_tenant(self.a)
        self.sync.refresh_from_db()
        self.assertEqual(self.sync.tenant_id, self.sync.source.tenant_id)

    def test_a_reassignment_satisfies_the_composite_key(self):
        self.source.reassign_tenant(self.b)

        connection.check_constraints()
        self.sync.refresh_from_db()
        self.assertEqual(self.sync.tenant, self.b)


class BackfillTest(TestCase):
    """The upgrade backfill and reassignment."""

    def setUp(self):
        self.unassigned = tenant("forward-unassigned")
        self.source = source(
            "upgraded",
            self.unassigned,
            device_tag_include_tags=["core"],
            apply_device_scope_tags=True,
        )
        self.sync = sync_of(self.source)
        self.tag = include_tag(self.source)
        self.created = created_by(
            self.sync, lambda: Site.objects.create(name="made", slug="made")
        )

    def test_proven_rows_are_stamped_tags_renamed_and_the_rest_listed(self):
        by_hand = Site.objects.create(name="by-hand", slug="by-hand")

        reports, failed = backfill()

        self.assertTrue(failed)
        report = reports[self.source.pk]
        self.assertEqual(report["leftover_rows"], {"dcim.site": [by_hand.pk]})
        self.created.refresh_from_db()
        by_hand.refresh_from_db()
        self.assertEqual(self.created.tenant, self.unassigned)
        self.assertIsNone(by_hand.tenant)
        self.tag.refresh_from_db()
        self.assertEqual(self.tag.name, f"t{self.unassigned.pk}-core")
        self.assertEqual(self.tag.slug, f"t{self.unassigned.pk}-core")
        self.assertEqual(
            ForwardManagedDeviceTag.objects.get(claim_type="scope").tag_id,
            self.tag.pk,
        )

    def test_completion_cannot_be_set_through_the_api(self):
        Site.objects.create(name="by-hand", slug="by-hand")
        client = APIClient()
        client.force_login(admin())

        client.patch(
            reverse(
                "plugins-api:forward_netbox-api:forwardsource-detail",
                args=[self.source.pk],
            ),
            {"tenant_backfill": {"completed_at": "2026-01-01T00:00:00Z"}},
            format="json",
        )

        self.source.refresh_from_db()
        self.assertFalse(tenancy.backfill_complete(self.source))

    def test_an_open_report_refuses_until_an_administrator_accepts_it(self):
        Site.objects.create(name="by-hand", slug="by-hand")

        reports, failed = backfill()
        self.source.refresh_from_db()
        self.assertTrue(failed)
        self.assertFalse(reports[self.source.pk]["complete"])
        self.assertFalse(tenancy.backfill_complete(self.source))

        reports, failed = backfill(accept=admin().username)
        self.source.refresh_from_db()
        self.assertFalse(failed)
        self.assertTrue(tenancy.backfill_complete(self.source))
        self.assertEqual(self.source.tenant_backfill["accepted_by"], admin().username)
        self.assertEqual(self.source.tenant_backfill["leftover_count"], 1)

    def test_a_reassignment_restamps_created_and_adopted_rows(self):
        adopted = VRF.objects.create(name="adopted", tenant=self.unassigned)
        ForwardAdoptedRow.objects.create(
            sync=self.sync,
            content_type=ContentType.objects.get_for_model(VRF),
            object_id=adopted.pk,
        )
        _, failed = backfill()
        self.assertFalse(failed)
        c = tenant("tenant-c")
        self.source.refresh_from_db()

        self.source.reassign_tenant(c)

        for row in (self.created, adopted, self.sync, self.tag):
            row.refresh_from_db()
        self.assertEqual(self.created.tenant, c)
        self.assertEqual(adopted.tenant, c)
        self.assertEqual(self.sync.tenant, c)
        self.assertEqual(self.tag.name, f"t{c.pk}-core")

    def test_a_second_tenant_waits_for_the_backfill(self):
        b = tenant("tenant-b")
        with self.assertRaises(ValidationError):
            source("second", b)
        self.assertFalse(ForwardSource.objects.filter(name="second").exists())

        _, failed = backfill()

        self.assertFalse(failed)
        self.assertEqual(source("second", b).tenant, b)

    def test_sources_that_share_a_row_cannot_be_split(self):
        other = source("other", self.unassigned)
        other_sync = sync_of(other)
        shared = VRF.objects.create(name="shared", tenant=self.unassigned)
        for sync in (self.sync, other_sync):
            ForwardAdoptedRow.objects.create(
                sync=sync,
                content_type=ContentType.objects.get_for_model(VRF),
                object_id=shared.pk,
            )
        backfill()
        other.refresh_from_db()

        with self.assertRaises(ValidationError):
            other.reassign_tenant(tenant("tenant-b"))

        other.refresh_from_db()
        shared.refresh_from_db()
        self.assertEqual(other.tenant, self.unassigned)
        self.assertEqual(shared.tenant, self.unassigned)

    def test_unassigned_counts_only_while_it_owns_a_source(self):
        self.assertEqual(tenancy.owning_tenant_count(), 1)
        self.source.reassign_tenant(tenant("tenant-a"))

        self.assertTrue(Tenant.objects.filter(pk=self.unassigned.pk).exists())
        self.assertEqual(tenancy.owning_tenant_count(), 1)

    def test_a_scope_tag_keeps_its_name_until_the_backfill(self):
        self.assertEqual(tenancy.scope_tag_name(self.source, "core"), "core")


class UpgradeMigrationTest(TransactionTestCase):
    """The migration gives existing sources `Forward (unassigned)`."""

    def test_an_existing_source_and_sync_get_the_unassigned_tenant(self):
        executor = MigrationExecutor(connection)
        latest = executor.loader.graph.leaf_nodes("forward_netbox")
        try:
            executor.migrate([("forward_netbox", "0069_vmware_nqe_map_choices")])
            apps = (
                MigrationExecutor(connection)
                .loader.project_state(
                    [("forward_netbox", "0069_vmware_nqe_map_choices")]
                )
                .apps
            )
            old = apps.get_model("forward_netbox", "ForwardSource").objects.create(
                name="old", url="https://fwd.app"
            )
            apps.get_model("forward_netbox", "ForwardSync").objects.create(
                name="old-sync", source=old
            )

            executor = MigrationExecutor(connection)
            executor.migrate(latest)

            forward_source = ForwardSource.objects.get(name="old")
            self.assertEqual(forward_source.tenant.name, "Forward (unassigned)")
            self.assertEqual(
                ForwardSync.objects.get(name="old-sync").tenant,
                forward_source.tenant,
            )
            self.assertFalse(ForwardDeviceIdentity.objects.exists())
        finally:
            MigrationExecutor(connection).migrate(latest)
