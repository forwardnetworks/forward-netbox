# Readers that take a missing row as evidence read Forward's complete result.
#
# Only the Forward API is faked (the fake of complete_result_fixtures);
# the contract resolution, the fetch and the saved workload state are the real ones.
# Each test first saves a synced run, the way a merged sync leaves the state, so the
# sync's own fetch would now return only what changed since.
#
#   - The apply-identity audit reports a NetBox object as "would delete" only when
#     no current Forward row names it.
#   - The routing catalogue cleanup deletes a definition only when no in-scope
#     device holds it in the current Forward result. A Forward diff names only the
#     rows that changed, so it cannot say that.
import uuid
from unittest.mock import Mock
from unittest.mock import patch

from core.models import ObjectChange
from dcim.models import Device
from dcim.models import DeviceRole
from dcim.models import DeviceType
from dcim.models import Manufacturer
from dcim.models import Site
from django.apps import apps
from django.contrib.contenttypes.models import ContentType

from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardSource
from forward_netbox.tests.complete_result_fixtures import (
    CompleteResultAuditTestCase,
)
from forward_netbox.tests.complete_result_fixtures import FAIL
from forward_netbox.utilities.apply_identity_audit import audit_apply_identity
from forward_netbox.utilities.query_fetch import ForwardQueryFetcher
from forward_netbox.utilities.routing_catalogue_cleanup import (
    prune_out_of_scope_catalogue,
)
from forward_netbox.utilities.sync import ForwardSyncRunner
from forward_netbox.utilities.sync_routing_policy import (
    apply_netbox_routing_prefixlistentry,
)

PL = "netbox_routing.prefixlistentry"
IN_SCOPE = "edge-in-1"
OUT_OF_SCOPE = "edge-out-1"


def site_row(number):
    return {"name": f"Site {number}", "slug": f"site-{number}"}


def prefix_list_row(name, device, sequence=10, prefix="10.0.0.0/8"):
    return {
        "name": name,
        "device": device,
        "device_count": 1,
        "list_name": name,
        "family": 4,
        "sequence": sequence,
        "action": "permit",
        "prefix": prefix,
        "ge": None,
        "le": None,
        "eq": None,
        "os": "OS.IOS_XE",
    }


class _Fixture(CompleteResultAuditTestCase):
    MODELS_ON = ()

    def setUp(self):
        super().setUp()
        # Only the models under test are synced; the base fixture's IPAM models
        # have no map here.
        self.sync.parameters = {
            **self.sync.parameters,
            **{model: False for model in ("ipam.prefix", "ipam.vlan", "ipam.vrf")},
            **{model: True for model in self.MODELS_ON},
        }
        self.sync.save()
        patcher = patch.object(ForwardSource, "get_client", return_value=self.forward)
        patcher.start()
        self.addCleanup(patcher.stop)


class ApplyIdentityAuditTest(_Fixture):
    MODELS_ON = ("dcim.site",)

    def setUp(self):
        super().setUp()
        # The base fixture's IPAM site; this test owns the site table.
        self.site.delete()

    def test_after_a_synced_run_nothing_forward_still_has_is_would_delete(self):
        self.add_map("dcim.site", "site", [site_row(1), site_row(2)])
        self.save_synced_run()
        Site.objects.create(**site_row(1))
        Site.objects.create(**site_row(2))
        gone = Site.objects.create(name="Site 9", slug="site-9")

        payload = audit_apply_identity(self.sync, models=["dcim.site"])

        [result] = payload["results"]
        self.assertEqual(result["forward_rows"], 2)
        self.assertEqual(result["would_delete_count"], 1)
        self.assertEqual(result["would_delete_sample"], [f"{gone} (slug=site-9)"])
        self.assertEqual(result["would_create_count"], 0)

    def test_a_failed_map_is_not_reported_as_deletes(self):
        # `add_map` returns nothing; the map is addressed by its key.
        self.add_map("dcim.site", "site", [site_row(1)])
        self.save_synced_run()
        Site.objects.create(**site_row(1))
        self.forward.full["site"] = FAIL

        with self.assertRaises(RuntimeError):
            audit_apply_identity(self.sync, models=["dcim.site"])


class CatalogueCleanupAfterADiffTest(_Fixture):
    MODELS_ON = (PL,)

    def setUp(self):
        super().setUp()
        # The device-tag scope keeps one device; resolving it is a Forward read.
        patcher = patch.object(
            ForwardQueryFetcher,
            "_resolve_scoped_tag_scope",
            return_value=({IN_SCOPE}, set(), {}, False),
        )
        patcher.start()
        self.addCleanup(patcher.stop)
        site = Site.objects.create(name="Edge", slug="edge")
        maker = Manufacturer.objects.create(name="Edge M", slug="edge-m")
        kind = DeviceType.objects.create(manufacturer=maker, model="E", slug="e")
        role = DeviceRole.objects.create(name="Edge R", slug="edge-r")
        for name in (IN_SCOPE, OUT_OF_SCOPE):
            Device.objects.create(name=name, site=site, device_type=kind, role=role)
        self.request_id = uuid.uuid4()
        ForwardIngestion.objects.create(
            sync=self.sync, change_request_id=self.request_id
        )

    def entry_made_by_this_sync(self, row):
        runner = ForwardSyncRunner(
            sync=self.sync, ingestion=None, client=None, logger_=Mock()
        )
        entry = apply_netbox_routing_prefixlistentry(runner, row)
        ObjectChange.objects.create(
            request_id=self.request_id,
            user_name="forward",
            changed_object_type=ContentType.objects.get_for_model(type(entry)),
            changed_object_id=entry.pk,
            object_repr=str(entry),
            action="create",
        )
        return entry

    def test_a_definition_an_in_scope_device_still_holds_is_not_deleted(self):
        shared = prefix_list_row("PL-SHARED", IN_SCOPE)
        shared_out = prefix_list_row("PL-SHARED", OUT_OF_SCOPE)
        other = prefix_list_row("PL-OTHER", IN_SCOPE)
        key = self.add_diff_map(PL, "pl", [shared, shared_out, other])
        self.save_synced_run()
        kept = self.entry_made_by_this_sync(shared)
        # The next snapshot changes the out-of-scope device's copy and another
        # in-scope list. The in-scope device's PL-SHARED is as it was.
        changed_out = prefix_list_row("PL-SHARED", OUT_OF_SCOPE, prefix="10.9.0.0/16")
        changed_other = prefix_list_row("PL-OTHER", IN_SCOPE, prefix="10.8.0.0/16")
        self.forward.full[key] = [shared, changed_out, changed_other]
        self.forward.diffs[key] = [
            {"type": "MODIFIED", "before": shared_out, "after": changed_out},
            {"type": "MODIFIED", "before": other, "after": changed_other},
        ]
        # The premise: the sync's own fetch answers this map with the diff.
        self.sync_fetch()
        self.assertIn(key, self.forward.diff_calls)

        # The cleanup's other guard, a name a sync's saved state still asserts,
        # would hold this entry by itself; it is off here so the test measures
        # the scope read alone, as test_routing_catalogue_cleanup does.
        with patch(
            "forward_netbox.utilities.routing_catalogue_cleanup."
            "_asserted_definition_names",
            return_value=set(),
        ):
            result = prune_out_of_scope_catalogue(self.sync)

        # Measured, not refused: a refusal also deletes nothing.
        self.assertNotIn("refused", result[PL])
        self.assertEqual(result[PL].get("deleted_entries", 0), 0)
        PrefixListEntry = apps.get_model("netbox_routing", "PrefixListEntry")
        self.assertTrue(PrefixListEntry.objects.filter(pk=kept.pk).exists())

    def test_a_failed_map_refuses_the_cleanup(self):
        from forward_netbox.utilities.routing_catalogue_cleanup import (
            CatalogueCleanupRefused,
        )

        key = self.add_diff_map(PL, "pl", [prefix_list_row("PL-GONE", OUT_OF_SCOPE)])
        self.save_synced_run()
        kept = self.entry_made_by_this_sync(prefix_list_row("PL-GONE", OUT_OF_SCOPE))
        self.forward.full[key] = FAIL

        with self.assertRaises(CatalogueCleanupRefused):
            prune_out_of_scope_catalogue(self.sync)

        PrefixListEntry = apps.get_model("netbox_routing", "PrefixListEntry")
        self.assertTrue(PrefixListEntry.objects.filter(pk=kept.pk).exists())
