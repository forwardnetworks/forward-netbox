import json
from io import StringIO
from unittest.mock import Mock
from unittest.mock import patch

from dcim.models import Device
from dcim.models import DeviceRole
from dcim.models import DeviceType
from dcim.models import Manufacturer
from dcim.models import Site
from django.core.management import call_command
from django.db import connection
from django.test import TestCase
from django.test import TransactionTestCase
from extras.models import Tag

from forward_netbox.models import ForwardDeviceTagClaim
from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardPreservedDeviceTagAssignment
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.utilities.ownership import reconcile_sync_scope_tag_claims


class ForwardDeviceScopeReconciliationAuditCommandTest(TestCase):
    def setUp(self):
        # `run_nqe_query` is a module-level free function imported by name
        # into scope_reconciliation.py (forward-sdk migration step 6c),
        # called as `run_nqe_query(client, ...)` rather than
        # `client.run_nqe_query(...)`. Every test below still configures
        # behavior via `client.run_nqe_query.return_value = ...` /
        # `.side_effect = ...` (a Mock attribute) exactly as before the
        # free-function conversion, so the patch just forwards the
        # free-function call onto that same attribute unchanged.
        patcher = patch(
            "forward_netbox.utilities.scope_reconciliation.run_nqe_query",
            side_effect=lambda client, *args, **kwargs: client.run_nqe_query(
                *args, **kwargs
            ),
        )
        patcher.start()
        self.addCleanup(patcher.stop)

        self.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="recon-source",
            type="saas",
            url="https://fwd.app",
            status="ready",
            parameters={
                "username": "user@example.com",
                "password": "secret",
                "verify": True,
                "network_id": "net-1",
                "device_tag_include_tags": ["Prod_Core"],
                "device_tag_include_match": "any",
                # These cases are about WHICH devices the prune deletes and what
                # blocks it, not about how long an absence must persist first.
                # With the quarantine on, every one of them would be held for
                # want of an absence row and would check its expectations
                # against a prune that never ran.
                "device_tag_prune_absence_runs": 0,
                "device_tag_prune_absence_hours": 0,
            },
        )
        self.sync = ForwardSync.objects.create(
            name="recon-sync",
            source=self.source,
            parameters={"snapshot_id": "latestProcessed"},
        )
        mfr = Manufacturer.objects.create(name="MfrR", slug="mfr-r")
        self.dt = DeviceType.objects.create(manufacturer=mfr, model="dt-r", slug="dt-r")
        self.role = DeviceRole.objects.create(name="RoleR", slug="role-r")
        self.site = Site.objects.create(name="SiteR", slug="site-r")

    def _make_devices(self, *names):
        for name in names:
            Device.objects.create(
                name=name, device_type=self.dt, role=self.role, site=self.site
            )

    def _claim_scope(self, *names):
        ingestion = ForwardIngestion.objects.create(
            sync=self.sync,
            snapshot_id="prior-snapshot",
            baseline_ready=True,
        )
        reconcile_sync_scope_tag_claims(
            self.sync,
            {name: ["Prod_Core"] for name in names},
            generation=ingestion.pk,
            snapshot_id=ingestion.snapshot_id,
        )

    def _run(self, rows, **kwargs):
        client = Mock()
        client.run_nqe_query = Mock(return_value=rows)
        out = StringIO()
        with (
            patch.object(ForwardSource, "get_client", return_value=client),
            patch.object(ForwardSync, "resolve_snapshot_id", return_value="snap-1"),
        ):
            call_command(
                "forward_device_scope_reconciliation_audit",
                "--sync-name",
                "recon-sync",
                stdout=out,
                stderr=StringIO(),
                **kwargs,
            )
        return json.loads(out.getvalue())

    def test_clean_when_netbox_matches_scope(self):
        self._make_devices("dev-a", "dev-b")
        rows = [
            {"name": "dev-a", "completed": True},
            {"name": "dev-b", "completed": True},
        ]
        payload = self._run(rows)
        self.assertEqual(payload["netbox_device_count"], 2)
        self.assertEqual(payload["forward_in_scope_completed"], 2)
        self.assertEqual(payload["netbox_out_of_scope"], 0)
        self.assertEqual(payload["remediation"], "")

    def test_unowned_netbox_device_is_not_classified_by_this_sync(self):
        self._make_devices("dev-a", "owned-by-another-source")

        payload = self._run([{"name": "dev-a", "completed": True}])

        self.assertEqual(payload["netbox_out_of_scope"], 0)
        self.assertEqual(payload["out_of_scope_sample"], [])
        self.assertTrue(Device.objects.filter(name="owned-by-another-source").exists())

    def test_reports_out_of_scope_and_backfilled(self):
        # dev-a/dev-b completed in scope, dev-c tagged but backfilled, dev-d stale.
        self._make_devices("dev-a", "dev-b", "dev-c", "dev-d")
        self._claim_scope("dev-d")
        rows = [
            {"name": "dev-a", "completed": True},
            {"name": "dev-b", "completed": True},
            {"name": "dev-c", "completed": False},
        ]
        payload = self._run(rows)
        self.assertEqual(payload["forward_in_scope_completed"], 2)
        self.assertEqual(payload["forward_tagged_backfilled"], 1)
        self.assertEqual(payload["netbox_present_backfilled"], 1)
        self.assertEqual(payload["netbox_out_of_scope"], 1)
        self.assertEqual(payload["out_of_scope_sample"], ["dev-d"])
        self.assertEqual(payload["present_backfilled_sample"], ["dev-c"])
        self.assertIn("device_tag_prune_out_of_scope", payload["remediation"])

    def test_scope_claim_input_excludes_absent_backfilled_devices(self):
        self.source.parameters = {
            **self.source.parameters,
            "apply_device_scope_tags": True,
        }
        self.source.save(update_fields=["parameters"])
        self._make_devices("dev-present")
        rows = [
            {
                "name": "dev-present",
                "completed": True,
                "tagNames": ["Prod_Core"],
            },
            {
                "name": "dev-absent-backfilled",
                "completed": False,
                "tagNames": ["Prod_Core"],
            },
        ]
        client = Mock()
        client.run_nqe_query = Mock(return_value=rows)
        with (
            patch.object(ForwardSource, "get_client", return_value=client),
            patch.object(ForwardSync, "resolve_snapshot_id", return_value="snap-1"),
        ):
            from forward_netbox.utilities.scope_reconciliation import (
                compute_scope_reconciliation,
            )

            report = compute_scope_reconciliation(self.sync)

        self.assertEqual(report["scope_tag_targets_missing_in_netbox"], 1)
        self.assertEqual(
            report["scope_tag_targets_missing_sample"],
            ["dev-absent-backfilled"],
        )
        self.assertEqual(
            report["_matched_include_tags_by_name"],
            {"dev-present": ["Prod_Core"]},
        )

    def test_fail_on_drift_exits_nonzero(self):
        self._make_devices("dev-a", "dev-stale")
        self._claim_scope("dev-stale")
        rows = [{"name": "dev-a", "completed": True}]
        with self.assertRaises(SystemExit):
            self._run(rows, **{"fail_on_drift": True})

    def test_backfill_reason_breakdown_and_staleness(self):
        # Two in-scope devices fail collection with different reasons; the audit
        # must surface the per-reason breakdown and a per-device stale age so an
        # operator never needs a manual Forward probe to diagnose the gap.
        self._make_devices("dev-ok", "dev-auth", "dev-timeout")
        rows = [
            {"name": "dev-ok", "completed": True},
            {
                "name": "dev-auth",
                "completed": False,
                "reason": "DeviceSnapshotResult.collectionFailed"
                "(DeviceCollectionError.AUTHENTICATION_FAILED)",
                "backfillTime": "2020-01-01T00:00:00Z",
            },
            {
                "name": "dev-timeout",
                "completed": False,
                "reason": "DeviceSnapshotResult.collectionFailed"
                "(DeviceCollectionError.CONNECTION_TIMEOUT)",
                "backfillTime": "2020-01-01T00:00:00Z",
            },
        ]
        payload = self._run(rows)
        self.assertEqual(
            payload["backfilled_reason_breakdown"],
            {"AUTHENTICATION_FAILED": 1, "CONNECTION_TIMEOUT": 1},
        )
        detail = {d["name"]: d for d in payload["present_backfilled_detail_sample"]}
        self.assertEqual(detail["dev-auth"]["reason"], "AUTHENTICATION_FAILED")
        self.assertEqual(detail["dev-timeout"]["reason"], "CONNECTION_TIMEOUT")
        self.assertGreater(detail["dev-auth"]["stale_days"], 0)

    def test_backfill_reason_defaults_unknown_without_reason(self):
        # Older payloads (no reason/backfillTime) must not break: reason -> unknown,
        # stale_days -> None.
        self._make_devices("dev-a", "dev-c")
        rows = [
            {"name": "dev-a", "completed": True},
            {"name": "dev-c", "completed": False},
        ]
        payload = self._run(rows)
        self.assertEqual(payload["backfilled_reason_breakdown"], {"unknown": 1})
        detail = payload["present_backfilled_detail_sample"][0]
        self.assertEqual(detail["reason"], "unknown")
        self.assertIsNone(detail["stale_days"])

    def test_prune_orphans_dry_run_keeps_devices(self):
        # dev-a completed in scope, dev-c tagged-but-backfilled, dev-d stale.
        self._make_devices("dev-a", "dev-c", "dev-d")
        self._claim_scope("dev-d")
        rows = [
            {"name": "dev-a", "completed": True},
            {"name": "dev-c", "completed": False},
        ]
        payload = self._run(rows, **{"prune_orphans": True})
        self.assertTrue(payload["prune_requested"])
        self.assertFalse(payload["prune_applied"])
        self.assertEqual(payload["prune_candidate_count"], 1)
        self.assertNotIn("pruned_device_count", payload)
        # Nothing deleted in a dry run.
        self.assertTrue(Device.objects.filter(name="dev-d").exists())
        self.assertTrue(Device.objects.filter(name="dev-c").exists())

    def test_prune_orphans_refuses_on_empty_forward_scope(self):
        # Forward returned 0 scoped devices (failed/empty query) — pruning would
        # treat every NetBox device as an orphan, so it must refuse and delete
        # nothing.
        self._make_devices("dev-a", "dev-b")
        with self.assertRaises(SystemExit):
            self._run([], **{"prune_orphans": True, "apply": True})
        self.assertEqual(Device.objects.count(), 2)

    def test_prune_orphans_apply_deletes_only_out_of_scope(self):
        self._make_devices("dev-a", "dev-c", "dev-d")
        self._claim_scope("dev-d")
        rows = [
            {"name": "dev-a", "completed": True},
            {"name": "dev-c", "completed": False},
        ]
        payload = self._run(rows, **{"prune_orphans": True, "apply": True})
        self.assertTrue(payload["prune_applied"])
        self.assertEqual(payload["pruned_device_count"], 1)
        # Only the untagged stale device is gone; in-scope and backfilled remain.
        self.assertFalse(Device.objects.filter(name="dev-d").exists())
        self.assertTrue(Device.objects.filter(name="dev-a").exists())
        self.assertTrue(Device.objects.filter(name="dev-c").exists())

    def test_prune_blocks_device_still_claimed_by_another_sync(self):
        from forward_netbox.utilities.scope_reconciliation import prune_orphan_devices

        self._make_devices("dev-live", "dev-shared")
        self._claim_scope("dev-shared")
        other_source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="other-recon-source",
            type="saas",
            url="https://fwd.app",
            parameters={
                "network_id": "net-2",
                "device_tag_include_tags": ["Prod_Core"],
            },
        )
        other_sync = ForwardSync.objects.create(
            name="other-recon-sync",
            source=other_source,
            parameters={"snapshot_id": "latestProcessed"},
        )
        other_ingestion = ForwardIngestion.objects.create(
            sync=other_sync,
            snapshot_id="other-snapshot",
            baseline_ready=True,
        )
        reconcile_sync_scope_tag_claims(
            other_sync,
            {"dev-shared": ["Prod_Core"]},
            generation=other_ingestion.pk,
            snapshot_id=other_ingestion.snapshot_id,
        )
        shared = Device.objects.get(name="dev-shared")
        report = {
            "_out_of_scope": {"dev-shared"},
            "_out_of_scope_pks": [shared.pk],
            "_device_tagged_names": {"dev-live"},
            "_tagged_names": {"dev-live"},
            "_absence_kinds": {"dev-shared": "absent"},
        }

        result = prune_orphan_devices(self.sync, report=report)

        self.assertEqual(result["pruned_device_count"], 0)
        self.assertEqual(result["ownership_blocked_device_count"], 1)
        self.assertTrue(Device.objects.filter(pk=shared.pk).exists())
        self.assertEqual(
            ForwardDeviceTagClaim.objects.filter(device=shared).count(),
            2,
        )

    def test_out_of_scope_pks_track_device_identity(self):
        from forward_netbox.utilities.scope_reconciliation import (
            compute_scope_reconciliation,
        )

        self._make_devices("dev-a", "dev-d")
        self._claim_scope("dev-d")
        rows = [{"name": "dev-a", "completed": True}]
        client = Mock()
        client.run_nqe_query = Mock(return_value=rows)
        with (
            patch.object(ForwardSource, "get_client", return_value=client),
            patch.object(ForwardSync, "resolve_snapshot_id", return_value="snap-1"),
        ):
            report = compute_scope_reconciliation(self.sync)

        dev_d = Device.objects.get(name="dev-d")
        self.assertEqual(report["_out_of_scope"], {"dev-d"})
        # Identity-aware: the out-of-scope set is resolved to the exact device PK.
        self.assertEqual(list(report["_out_of_scope_pks"]), [dev_d.pk])

    def test_endpoint_import_protects_endpoint_devices_from_orphan_set(self):
        from forward_netbox.utilities.scope_reconciliation import (
            compute_scope_reconciliation,
        )

        self.source.parameters = {
            **self.source.parameters,
            "sync_endpoints": True,
            "device_tag_exclude_tags": ["Blocked"],
            "scope_endpoints_by_include_tags": False,
        }
        self.source.save(update_fields=["parameters"])
        self._make_devices("dev-a", "endpoint-a", "dev-stale")
        self._claim_scope("dev-stale")
        client = Mock()
        client.run_nqe_query.side_effect = [
            [{"name": "dev-a", "completed": True}],
            [{"name": "endpoint-a"}],
        ]
        with (
            patch.object(ForwardSource, "get_client", return_value=client),
            patch.object(ForwardSync, "resolve_snapshot_id", return_value="snap-1"),
        ):
            report = compute_scope_reconciliation(self.sync)

        self.assertEqual(report["forward_in_scope_completed"], 1)
        self.assertEqual(report["forward_in_scope_endpoints"], 1)
        self.assertEqual(report["_tagged_names"], {"dev-a", "endpoint-a"})
        self.assertEqual(report["_device_tagged_names"], {"dev-a"})
        self.assertEqual(report["_out_of_scope"], {"dev-stale"})
        endpoint_query = client.run_nqe_query.call_args_list[1].kwargs["query"]
        self.assertIn("foreach endpoint in network.endpoints", endpoint_query)
        self.assertIn("where !isEmpty(endpoint.snmpOutputs)", endpoint_query)
        self.assertIn('where !("Blocked" in endpoint.tagNames)', endpoint_query)
        self.assertNotIn('"Prod_Core" in endpoint.tagNames', endpoint_query)
        self.assertIn("endpoint.profileName", endpoint_query)
        self.assertIn("where !isCimc", endpoint_query)

    def test_endpoint_import_can_require_include_scope_tags(self):
        from forward_netbox.utilities.scope_reconciliation import (
            compute_scope_reconciliation,
        )

        self.source.parameters = {
            **self.source.parameters,
            "sync_endpoints": True,
            "scope_endpoints_by_include_tags": True,
        }
        self.source.save(update_fields=["parameters"])
        client = Mock()
        client.run_nqe_query.side_effect = [
            [{"name": "dev-a", "completed": True}],
            [{"name": "endpoint-a"}],
        ]
        with (
            patch.object(ForwardSource, "get_client", return_value=client),
            patch.object(ForwardSync, "resolve_snapshot_id", return_value="snap-1"),
        ):
            report = compute_scope_reconciliation(self.sync)

        self.assertEqual(report["forward_in_scope_endpoints"], 1)
        endpoint_query = client.run_nqe_query.call_args_list[1].kwargs["query"]
        self.assertIn('where ("Prod_Core" in endpoint.tagNames)', endpoint_query)

    def test_endpoint_scope_probe_failure_aborts_reconciliation(self):
        from forward_netbox.exceptions import ForwardQueryError
        from forward_netbox.utilities.scope_reconciliation import (
            compute_scope_reconciliation,
        )

        self.source.parameters = {**self.source.parameters, "sync_endpoints": True}
        self.source.save(update_fields=["parameters"])
        client = Mock()
        client.run_nqe_query.side_effect = [
            [{"name": "dev-a", "completed": True}],
            ForwardQueryError("endpoint probe failed"),
        ]
        with (
            patch.object(ForwardSource, "get_client", return_value=client),
            patch.object(ForwardSync, "resolve_snapshot_id", return_value="snap-1"),
            self.assertRaisesRegex(ForwardQueryError, "endpoint probe failed"),
        ):
            compute_scope_reconciliation(self.sync)

    def test_endpoint_only_scope_does_not_bypass_prune_guard(self):
        from forward_netbox.utilities.scope_reconciliation import (
            compute_scope_reconciliation,
        )
        from forward_netbox.utilities.scope_reconciliation import EmptyForwardScopeError
        from forward_netbox.utilities.scope_reconciliation import prune_orphan_devices

        self.source.parameters = {**self.source.parameters, "sync_endpoints": True}
        self.source.save(update_fields=["parameters"])
        self._make_devices("endpoint-a", "dev-stale")
        self._claim_scope("dev-stale")
        client = Mock()
        client.run_nqe_query.side_effect = [[], [{"name": "endpoint-a"}]]
        with (
            patch.object(ForwardSource, "get_client", return_value=client),
            patch.object(ForwardSync, "resolve_snapshot_id", return_value="snap-1"),
        ):
            report = compute_scope_reconciliation(self.sync)

        self.assertEqual(report["_tagged_names"], {"endpoint-a"})
        self.assertEqual(report["_device_tagged_names"], set())
        self.assertEqual(report["_out_of_scope"], {"dev-stale"})
        with self.assertRaises(EmptyForwardScopeError):
            prune_orphan_devices(self.sync, report=report)
        self.assertTrue(Device.objects.filter(name="dev-stale").exists())

    def test_endpoint_only_scope_does_not_bypass_command_prune_guard(self):
        self._make_devices("endpoint-a", "dev-stale")
        report = {
            "netbox_out_of_scope": 1,
            "out_of_scope_sample": ["dev-stale"],
            "_tagged_names": {"endpoint-a"},
            "_device_tagged_names": set(),
            "_out_of_scope": {"dev-stale"},
        }
        with (
            patch(
                "forward_netbox.management.commands."
                "forward_device_scope_reconciliation_audit."
                "compute_scope_reconciliation",
                return_value=report,
            ),
            self.assertRaises(SystemExit),
        ):
            call_command(
                "forward_device_scope_reconciliation_audit",
                "--sync-name",
                "recon-sync",
                "--prune-orphans",
                "--apply",
                stdout=StringIO(),
                stderr=StringIO(),
            )

        self.assertTrue(Device.objects.filter(name="dev-stale").exists())

    def test_prune_preserves_device_with_customer_owned_tag_assignment(self):
        from forward_netbox.utilities.scope_reconciliation import prune_orphan_devices

        self._make_devices("dev-live", "dev-preserved")
        self._claim_scope("dev-preserved")
        preserved = Device.objects.get(name="dev-preserved")
        tag = Tag.objects.create(
            name="Customer Scope",
            slug="customer-scope",
            color="9e9e9e",
        )
        preserved.tags.add(tag)
        ForwardPreservedDeviceTagAssignment.objects.create(
            device=preserved,
            tag=tag,
        )
        report = {
            "_out_of_scope": {preserved.name},
            "_out_of_scope_pks": [preserved.pk],
            "_device_tagged_names": {"dev-live"},
            "_tagged_names": {"dev-live"},
            "_absence_kinds": {preserved.name: "absent"},
        }

        result = prune_orphan_devices(self.sync, report=report)

        self.assertEqual(result["pruned_device_count"], 0)
        self.assertEqual(result["ownership_blocked_device_count"], 1)
        self.assertEqual(result["protected_device_count"], 0)
        self.assertNotIn("protected_by_model", result)
        self.assertTrue(Device.objects.filter(pk=preserved.pk).exists())
        self.assertTrue(
            ForwardDeviceTagClaim.objects.filter(
                sync=self.sync,
                device=preserved,
                claim_type="scope",
            ).exists()
        )


class RoutingDanglingAuditCommandTest(TransactionTestCase):
    """Exercise the read-only audit with and without the routing plugin."""

    def test_skips_cleanly_without_plugin(self):
        out = StringIO()
        with patch(
            "forward_netbox.utilities." "routing_dangling_audit.apps.is_installed",
            return_value=False,
        ):
            call_command("forward_routing_dangling_audit", stdout=out)
        payload = json.loads(out.getvalue())
        self.assertEqual(payload["skipped"], "netbox_routing is not installed")

    def test_reports_danglers_with_plugin(self):
        from django.apps import apps as django_apps

        if not django_apps.is_installed("netbox_routing"):
            self.skipTest("netbox_routing is not installed")
        from django.contrib.contenttypes.models import ContentType

        from dcim.models import Device
        from ipam.models import ASN, RIR

        from forward_netbox.utilities.bulk_delete import (
            DEVICE_GENERIC_RELATION_GUARD_TRIGGER,
        )

        BGPRouter = django_apps.get_model("netbox_routing", "bgprouter")
        device_ct = ContentType.objects.get_for_model(Device)
        asn = ASN.objects.create(
            asn=64513,
            rir=RIR.objects.create(name="Routing Audit Test"),
        )
        table_name = connection.ops.quote_name(BGPRouter._meta.db_table)
        trigger_name = connection.ops.quote_name(DEVICE_GENERIC_RELATION_GUARD_TRIGGER)
        with connection.cursor() as cursor:
            cursor.execute(f"ALTER TABLE {table_name} DISABLE TRIGGER {trigger_name}")
        try:
            # Seed a pre-0042 legacy row; current writes are guarded by the trigger.
            BGPRouter.objects.create(
                asn=asn,
                assigned_object_type=device_ct,
                assigned_object_id=999999,
            )
        finally:
            with connection.cursor() as cursor:
                cursor.execute(
                    f"ALTER TABLE {table_name} ENABLE TRIGGER {trigger_name}"
                )
        out = StringIO()
        call_command("forward_routing_dangling_audit", stdout=out)
        payload = json.loads(out.getvalue())
        self.assertGreaterEqual(payload["dangling"]["bgprouter"], 1)


class OutOfScopeAbsenceClassificationTest(TestCase):
    """Out-of-scope membership is decided by absence, and three very different
    situations produce it. The panel used to say only "absent from the result",
    which is what made a customer's accurate report look like a bug and what
    makes Prune orphans dangerous when a query has merely narrowed."""

    def setUp(self):
        patcher = patch(
            "forward_netbox.utilities.scope_reconciliation.run_nqe_query",
            side_effect=lambda client, *args, **kwargs: client.run_nqe_query(
                *args, **kwargs
            ),
        )
        patcher.start()
        self.addCleanup(patcher.stop)

        self.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="absence-source",
            type="saas",
            url="https://fwd.app",
            status="ready",
            parameters={
                "username": "user@example.com",
                "password": "secret",
                "verify": True,
                "network_id": "net-1",
                "device_tag_include_tags": ["Prod_Core"],
                "device_tag_include_match": "any",
            },
        )
        self.sync = ForwardSync.objects.create(
            name="absence-sync",
            source=self.source,
            parameters={"snapshot_id": "latestProcessed"},
        )
        mfr = Manufacturer.objects.create(name="MfrA", slug="mfr-a")
        self.dt = DeviceType.objects.create(manufacturer=mfr, model="dt-a", slug="dt-a")
        self.role = DeviceRole.objects.create(name="RoleA", slug="role-a")
        self.site = Site.objects.create(name="SiteA", slug="site-a")

    def _make_devices(self, *names):
        for name in names:
            Device.objects.create(
                name=name, device_type=self.dt, role=self.role, site=self.site
            )

    def _claim_scope(self, *names):
        ingestion = ForwardIngestion.objects.create(
            sync=self.sync, snapshot_id="prior-snapshot", baseline_ready=True
        )
        reconcile_sync_scope_tag_claims(
            self.sync,
            {name: ["Prod_Core"] for name in names},
            generation=ingestion.pk,
            snapshot_id=ingestion.snapshot_id,
        )

    def _report(self, scope_rows, census_rows):
        from forward_netbox.utilities.scope_reconciliation import (
            compute_scope_reconciliation,
        )

        client = Mock()
        # Scope query, then the census: its device half and its endpoint half.
        # The endpoint half runs whether or not endpoint sync is on, so an
        # endpoint-derived device never reads as `absent` and prunable.
        client.run_nqe_query = Mock(side_effect=[scope_rows, census_rows, []])
        with patch.object(ForwardSync, "resolve_snapshot_id", return_value="snap-1"):
            with patch.object(ForwardSource, "get_client", return_value=client):
                return compute_scope_reconciliation(self.sync), client

    def test_each_kind_of_absence_is_counted_separately(self):
        self._make_devices("in-scope", "gone", "untagged", "custom")
        self._claim_scope("in-scope", "gone", "untagged", "custom")
        scope_rows = [{"name": "in-scope", "completed": True}]
        census_rows = [
            {"name": "in-scope", "vendor": "Vendor.CISCO"},
            # `gone` is deliberately absent from the census.
            {"name": "untagged", "vendor": "Vendor.ARISTA"},
            {"name": "custom", "vendor": "Vendor.FORWARD_CUSTOM"},
        ]

        report, _client = self._report(scope_rows, census_rows)

        absence = report["out_of_scope_absence"]
        self.assertTrue(absence["available"])
        self.assertEqual(absence["absent_from_snapshot"], 1)
        self.assertEqual(absence["present_untagged"], 1)
        self.assertEqual(absence["vendor_excluded"], 1)
        self.assertEqual(absence["absent_from_snapshot_sample"], ["gone"])
        self.assertEqual(absence["present_untagged_sample"], ["untagged"])

    def test_an_endpoint_derived_orphan_says_which_endpoint_rule_excludes_it(self):
        # A console server imported as an SNMP endpoint, later tagged in
        # Forward with something other than the include tags: Forward still
        # has it, so it is `untagged`, never `absent` - and the report says
        # the tag is the reason.
        from forward_netbox.utilities.scope_reconciliation import (
            compute_scope_reconciliation,
        )

        self.source.parameters["sync_endpoints"] = True
        self.source.parameters["scope_endpoints_by_include_tags"] = True
        self.source.save()
        self.sync.refresh_from_db()
        self._make_devices("in-scope", "cons-1")
        self._claim_scope("in-scope", "cons-1")
        client = Mock()
        client.run_nqe_query = Mock(
            side_effect=[
                [{"name": "in-scope", "completed": True}],  # device scope
                [],  # endpoint scope (sync_endpoints on)
                [{"name": "in-scope", "vendor": "Vendor.CISCO"}],  # census: devices
                [
                    {
                        "name": "cons-1",
                        "has_snmp": True,
                        "cimc": False,
                        "console": True,
                        "tags": ["Console"],
                    }
                ],  # census: endpoints
            ]
        )
        with patch.object(ForwardSync, "resolve_snapshot_id", return_value="snap-1"):
            with patch.object(ForwardSource, "get_client", return_value=client):
                report = compute_scope_reconciliation(self.sync)

        absence = report["out_of_scope_absence"]
        self.assertEqual(absence["absent_from_snapshot"], 0)
        self.assertEqual(absence["present_untagged"], 1)
        self.assertEqual(
            [(row["reason"], row["count"]) for row in absence["endpoint_detail"]],
            [("endpoint_untagged", 1)],
        )

    def test_no_orphans_costs_no_extra_query(self):
        # A converged sync must not pay an NQE execution for a classification
        # of nothing - Forward engineering has objected to call volume before.
        self._make_devices("in-scope")
        self._claim_scope("in-scope")

        report, client = self._report([{"name": "in-scope", "completed": True}], [])

        self.assertEqual(report["netbox_out_of_scope"], 0)
        self.assertEqual(client.run_nqe_query.call_count, 1)
        self.assertTrue(report["out_of_scope_absence"]["available"])

    def test_the_classification_query_sees_what_the_scope_query_filtered_out(self):
        self._make_devices("in-scope", "custom")
        self._claim_scope("in-scope", "custom")

        _report, client = self._report(
            [{"name": "in-scope", "completed": True}],
            [{"name": "custom", "vendor": "Vendor.FORWARD_CUSTOM"}],
        )

        census_query = client.run_nqe_query.call_args_list[1].kwargs["query"]
        self.assertNotIn("FORWARD_CUSTOM", census_query)
        self.assertNotIn("tagNames", census_query)

    def test_a_failed_classification_never_fails_the_report(self):
        # This report is what an operator reads before deciding to delete
        # devices. An advisory extra must not be able to take it away.
        self._make_devices("in-scope", "gone")
        self._claim_scope("in-scope", "gone")
        client = Mock()
        client.run_nqe_query = Mock(
            side_effect=[
                [{"name": "in-scope", "completed": True}],
                RuntimeError("boom"),
            ]
        )
        from forward_netbox.utilities.scope_reconciliation import (
            compute_scope_reconciliation,
        )

        with patch.object(ForwardSync, "resolve_snapshot_id", return_value="snap-1"):
            with patch.object(ForwardSource, "get_client", return_value=client):
                report = compute_scope_reconciliation(self.sync)

        self.assertEqual(report["netbox_out_of_scope"], 1)
        self.assertFalse(report["out_of_scope_absence"]["available"])


class UntaggedDeviceOwnershipSplitTest(TestCase):
    """ "Carries neither include tag" covers two opposite situations.

    A deployment reported 407 such devices while orphans read 0 - which is not a
    contradiction: an orphan is a device this sync PREVIOUSLY CLAIMED and no
    longer sees, so a device it never claimed is not an orphan of it. Until the
    two are separated an operator cannot act, because one is ours to fix and the
    other is not ours to reason about.
    """

    def setUp(self):
        patcher = patch(
            "forward_netbox.utilities.scope_reconciliation.run_nqe_query",
            side_effect=lambda client, *args, **kwargs: client.run_nqe_query(
                *args, **kwargs
            ),
        )
        patcher.start()
        self.addCleanup(patcher.stop)

        self.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="untagged-source",
            type="saas",
            url="https://fwd.app",
            status="ready",
            parameters={
                "username": "user@example.com",
                "password": "secret",
                "verify": True,
                "network_id": "net-1",
                "device_tag_include_tags": ["Prod_Core"],
                "device_tag_include_match": "any",
            },
        )
        self.sync = ForwardSync.objects.create(
            name="untagged-sync",
            source=self.source,
            parameters={"snapshot_id": "latestProcessed"},
        )
        mfr = Manufacturer.objects.create(name="MfrU", slug="mfr-u")
        self.dt = DeviceType.objects.create(manufacturer=mfr, model="dt-u", slug="dt-u")
        self.role = DeviceRole.objects.create(name="RoleU", slug="role-u")
        self.site = Site.objects.create(name="SiteU", slug="site-u")

    def _device(self, name):
        return Device.objects.create(
            name=name, device_type=self.dt, role=self.role, site=self.site
        )

    def _report(self, rows):
        from forward_netbox.utilities.scope_reconciliation import (
            compute_scope_reconciliation,
        )

        client = Mock()
        client.run_nqe_query = Mock(return_value=rows)
        with patch.object(ForwardSync, "resolve_snapshot_id", return_value="snap-1"):
            with patch.object(ForwardSource, "get_client", return_value=client):
                return compute_scope_reconciliation(self.sync)

    def test_a_device_this_sync_created_is_reported_as_owned(self):
        from forward_netbox.models import ForwardDeviceIdentity, ForwardIngestion

        owned = self._device("ours-but-untagged")
        ingestion = ForwardIngestion.objects.create(
            sync=self.sync, snapshot_id="snap-1"
        )
        ForwardDeviceIdentity.objects.create(
            sync=self.sync,
            source_device_key="ours-but-untagged",
            device=owned,
            ingestion_id=ingestion.pk,
            snapshot_id="snap-1",
        )

        report = self._report([{"name": "in-scope", "completed": True}])

        self.assertEqual(report["unmanaged"]["owned_untagged"], 1)
        self.assertEqual(report["unmanaged"]["unclaimed"], 0)
        self.assertEqual(
            report["unmanaged"]["owned_untagged_sample"], ["ours-but-untagged"]
        )

    def test_a_device_this_sync_never_claimed_is_reported_separately(self):
        self._device("someone-elses")

        report = self._report([{"name": "in-scope", "completed": True}])

        self.assertEqual(report["unmanaged"]["owned_untagged"], 0)
        self.assertEqual(report["unmanaged"]["unclaimed"], 1)

    def test_the_split_is_reported_even_though_orphans_are_zero(self):
        # The customer's exact shape, and the reason this exists.
        self._device("untagged-a")
        self._device("untagged-b")

        report = self._report([{"name": "in-scope", "completed": True}])

        self.assertEqual(report["netbox_out_of_scope"], 0)
        self.assertEqual(report["unmanaged"]["untagged_total"], 2)

    def test_a_tagged_device_is_not_counted(self):
        self._device("in-scope")

        report = self._report([{"name": "in-scope", "completed": True}])

        self.assertEqual(report["unmanaged"]["untagged_total"], 0)
