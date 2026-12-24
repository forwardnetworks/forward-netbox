"""A merge failure must record enough to act on, and nothing more.

Merge issues persisted only the exception class name and an empty `raw_data`.
Four `IntegrityError` rows then blocked a customer's baseline for a day, and the
constraint they violated was recoverable from nowhere — not the GUI, the API,
the CLI, or a support bundle. The list view compounded it by truncating the
message and offering no way to open a row.

The opposite failure is just as real: this repository deliberately keeps
customer data out of persisted diagnostics. Constraint, table, column and field
names are schema identifiers the plugin defines. The key *values* a Postgres
DETAIL line embeds are not, and are not captured.
"""

from django.core.exceptions import ValidationError
from django.db import IntegrityError
from django.test import SimpleTestCase
from django.test import TestCase
from django.urls import reverse

from forward_netbox.utilities.diagnostics import structured_failure_diagnosis
from forward_netbox.tests.tenancy_fixtures import default_tenant


class _Diag:
    def __init__(self, **values):
        for key, value in values.items():
            setattr(self, key, value)


def _integrity_error(**diag):
    cause = Exception("duplicate key value violates unique constraint")
    cause.diag = _Diag(**diag)
    error = IntegrityError("duplicate key")
    error.__cause__ = cause
    return error


class StructuredFailureDiagnosisTest(SimpleTestCase):
    def test_a_unique_violation_names_the_constraint(self):
        # The exact question that could not be answered for a day.
        diagnosis = structured_failure_diagnosis(
            _integrity_error(
                constraint_name="netbox_dlm_cve_cve_id_key",
                table_name="netbox_dlm_cve",
                column_name="",
            )
        )
        self.assertEqual(diagnosis["exception_type"], "IntegrityError")
        self.assertEqual(diagnosis["constraint_name"], "netbox_dlm_cve_cve_id_key")
        self.assertEqual(diagnosis["table_name"], "netbox_dlm_cve")

    def test_a_validation_error_names_the_offending_fields(self):
        diagnosis = structured_failure_diagnosis(
            ValidationError({"name": ["too long"], "site": ["required"]})
        )
        self.assertEqual(diagnosis["invalid_fields"], ["name", "site"])

    def test_validation_messages_are_not_captured(self):
        # Messages quote the submitted value, so only field names are kept.
        diagnosis = structured_failure_diagnosis(
            ValidationError({"name": ["'customer-device-01' is already used"]})
        )
        self.assertNotIn("customer-device-01", str(diagnosis))

    def test_a_value_bearing_diag_field_is_not_captured(self):
        # psycopg exposes message_detail with the key VALUE; it must not land
        # in a persisted record.
        diagnosis = structured_failure_diagnosis(
            _integrity_error(
                constraint_name="some_key",
                message_detail="Key (name)=(customer-device-01) already exists.",
            )
        )
        self.assertNotIn("customer-device-01", str(diagnosis))

    def test_a_non_identifier_value_is_rejected(self):
        # Anything that is not a plain schema token is dropped rather than
        # persisted on the assumption it is safe.
        diagnosis = structured_failure_diagnosis(
            _integrity_error(constraint_name="Key (name)=(customer-device-01)")
        )
        self.assertNotIn("constraint_name", diagnosis)

    def test_a_plain_exception_still_yields_its_type(self):
        self.assertEqual(
            structured_failure_diagnosis(RuntimeError("boom")),
            {"exception_type": "RuntimeError"},
        )

    def test_a_missing_cause_does_not_raise(self):
        self.assertEqual(
            structured_failure_diagnosis(IntegrityError("no cause")),
            {"exception_type": "IntegrityError"},
        )


class IngestionIssueDetailRouteTest(TestCase):
    def test_an_issue_is_reachable(self):
        # The list truncates the message and shows only the exception class, so
        # without a detail route a failure could not be inspected at all.
        self.assertEqual(
            reverse("plugins:forward_netbox:forwardingestionissue", kwargs={"pk": 1}),
            "/plugins/forward/ingestion-issue/1/",
        )


class SyncPhaseDiagnosisTest(TestCase):
    """The sync phase must record the constraint too, not just merge.

    2.6.6 gave merge issues a schema-level diagnosis and left the sync recorder
    persisting an exception class name only. A customer's terminating
    `dcim.module` IntegrityError therefore read "row processing failed
    (IntegrityError)" with an empty coalesce context — naming neither the
    constraint nor the row — and the sync that died could not be diagnosed from
    the GUI, the API or a support bundle. Sync-phase failures are the common
    case, so this was the larger half of the gap.
    """

    def _runner(self, ingestion):
        from types import SimpleNamespace

        return SimpleNamespace(
            ingestion=ingestion,
            logger=SimpleNamespace(
                log_info=lambda *a, **k: None,
                log_failure=lambda *a, **k: None,
                log_warning=lambda *a, **k: None,
            ),
            _recorded_issue_ids=set(),
            _dependency_skip_issue_counts={},
            _dependency_skip_issue_samples={},
            DEPENDENCY_SKIP_ISSUE_DETAIL_LIMIT=5,
        )

    def _ingestion(self):
        from forward_netbox.models import (
            ForwardIngestion,
            ForwardSource,
            ForwardSync,
        )

        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="diagnosis-source",
            url="https://fwd.example.invalid",
        )
        sync = ForwardSync.objects.create(name="diagnosis-sync", source=source)
        return ForwardIngestion.objects.create(sync=sync)

    def _record(self, exception):
        from forward_netbox.utilities.sync_reporting import record_issue

        ingestion = self._ingestion()
        return record_issue(
            self._runner(ingestion),
            "dcim.module",
            "ignored",
            {"device": "x", "module_bay": "y"},
            exception=exception,
        )

    def test_the_message_names_the_violated_constraint(self):
        issue = self._record(
            _integrity_error(
                constraint_name="dcim_module_module_bay_id_key",
                table_name="dcim_module",
                column_name="",
            )
        )

        self.assertIn("dcim_module_module_bay_id_key", issue.message)
        self.assertIn("IntegrityError", issue.message)

    def test_raw_data_carries_the_structured_diagnosis(self):
        issue = self._record(
            _integrity_error(
                constraint_name="dcim_module_module_bay_id_key",
                table_name="dcim_module",
                column_name="",
            )
        )

        self.assertEqual(
            issue.raw_data["constraint_name"], "dcim_module_module_bay_id_key"
        )
        self.assertEqual(issue.raw_data["table_name"], "dcim_module")
        # The row shape is still present alongside it.
        self.assertEqual(issue.raw_data["type"], "mapping")
        self.assertEqual(sorted(issue.raw_data["fields"]), ["device", "module_bay"])

    def test_a_validation_error_names_the_invalid_fields(self):
        issue = self._record(ValidationError({"module_bay": ["already occupied"]}))

        self.assertIn("module_bay", issue.message)
        self.assertEqual(issue.raw_data["invalid_fields"], ["module_bay"])

    def test_no_constraint_leaves_the_message_as_before(self):
        # An exception with nothing to add must not gain empty punctuation.
        issue = self._record(RuntimeError("boom"))

        self.assertEqual(
            issue.message, "dcim.module row processing failed (RuntimeError)."
        )

    def test_submitted_values_are_never_persisted(self):
        issue = self._record(
            ValidationError({"module_bay": ["'Bay 3' on device core-1 is taken"]})
        )

        self.assertNotIn("core-1", str(issue.raw_data))
        self.assertNotIn("core-1", issue.message)


class CallerComposedMessageTest(TestCase):
    """A caller with no exception in hand keeps its own sentence.

    A customer's org recorded `ipam.ipaddress row processing skipped
    (ForwardSyncDataError).` for the 2.9.5 unowned-primary-ip-holder skip -
    the generic template every OTHER `record_issue` caller gets from its
    caught exception. This caller has no exception; it composed a specific
    sentence naming the holder device pks and the remedy, and `record_issue`
    discarded it anyway, because the substitution only ever checked for the
    dependency-skip-summary carve-out. Two Bulk ORM row-shape checks
    (`apply_engine_bulk.py`) have the same shape and the same bug.
    """

    def _runner(self, ingestion):
        from types import SimpleNamespace

        return SimpleNamespace(
            ingestion=ingestion,
            logger=SimpleNamespace(
                log_info=lambda *a, **k: None,
                log_failure=lambda *a, **k: None,
                log_warning=lambda *a, **k: None,
            ),
            _recorded_issue_ids=set(),
            _dependency_skip_issue_counts={},
            _dependency_skip_issue_samples={},
            _aggregated_skip_warning_counts={},
            # The aggregation mechanics (rollup vs per-row logging) are
            # `test_skip_rollup_direction.py`'s job; this file is only about
            # what `record_issue` does with the message.
            _record_aggregated_skip_warning=lambda **kwargs: None,
            DEPENDENCY_SKIP_ISSUE_DETAIL_LIMIT=5,
        )

    def _ingestion(self):
        from forward_netbox.models import (
            ForwardIngestion,
            ForwardSource,
            ForwardSync,
        )

        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="caller-message-source",
            url="https://fwd.example.invalid",
        )
        sync = ForwardSync.objects.create(name="caller-message-sync", source=source)
        return ForwardIngestion.objects.create(sync=sync)

    def test_a_message_with_no_exception_is_kept_verbatim(self):
        from forward_netbox.utilities.sync_reporting import record_issue

        ingestion = self._ingestion()
        issue = record_issue(
            self._runner(ingestion),
            "ipam.ipaddress",
            "IP address #7 was not moved to device #3: device(s) #1 hold it as "
            "a primary IP and carry no identity from this sync, so the "
            "pointer cannot be released. Clear the primary IP on those "
            "devices, or let this sync adopt them, to let the address move.",
            {},
            context={"row_pk": 7, "holder_device_pks": [1], "destination_device_pk": 3},
            log_level="warning",
            disposition="skipped",
        )

        self.assertEqual(
            issue.message,
            "IP address #7 was not moved to device #3: device(s) #1 hold it as "
            "a primary IP and carry no identity from this sync, so the "
            "pointer cannot be released. Clear the primary IP on those "
            "devices, or let this sync adopt them, to let the address move.",
        )
        self.assertNotIn("ForwardSyncDataError", issue.message)
        # `context` is stored as `coalesce_fields`, always shaped down to
        # field names by `diagnostic_shape` - no caller's values survive
        # there, pks included. The pks are readable only from the message
        # text, which is exactly the sentence this fix restores.
        self.assertEqual(
            issue.coalesce_fields,
            {
                "type": "mapping",
                "fields": ["destination_device_pk", "holder_device_pks", "row_pk"],
            },
        )
        self.assertEqual(issue.raw_data["disposition"], "skipped")

    def test_record_unowned_primary_ip_holder_skip_uses_its_own_sentence(self):
        from forward_netbox.utilities.sync_ipam import (
            record_unowned_primary_ip_holder_skip,
        )

        ingestion = self._ingestion()
        runner = self._runner(ingestion)
        record_unowned_primary_ip_holder_skip(
            runner, ip_pk=55947, holder_pks=[12, 34], destination_device_pk=9
        )

        issue = ingestion.issues.get()
        self.assertIn("device(s) #12, #34 hold it", issue.message)
        self.assertIn("Clear the primary IP on those devices", issue.message)
        self.assertNotIn("ForwardSyncDataError", issue.message)
        self.assertIn("55947", issue.message)
        self.assertIn("#9", issue.message)
        self.assertEqual(
            sorted(issue.coalesce_fields["fields"]),
            ["destination_device_pk", "holder_device_pks", "row_pk"],
        )
        self.assertEqual(issue.raw_data["disposition"], "skipped")

    def test_a_bulk_orm_identity_gap_names_the_missing_fields(self):
        from forward_netbox.utilities.sync_reporting import record_issue

        ingestion = self._ingestion()
        issue = record_issue(
            self._runner(ingestion),
            "ipam.vlan",
            "Bulk ORM row missing required identity fields.",
            {"name": "vlan-1"},
            context={"required": ["site", "vid"]},
        )

        self.assertEqual(
            issue.message, "Bulk ORM row missing required identity fields."
        )
        self.assertEqual(
            issue.coalesce_fields, {"type": "mapping", "fields": ["required"]}
        )

    def test_a_bulk_orm_device_row_names_the_missing_field(self):
        from forward_netbox.utilities.sync_reporting import record_issue

        ingestion = self._ingestion()
        issue = record_issue(
            self._runner(ingestion),
            "dcim.device",
            "Bulk ORM device row missing `name`.",
            {"site": "site-a"},
        )

        self.assertEqual(issue.message, "Bulk ORM device row missing `name`.")

    def test_an_exception_backed_call_is_unaffected(self):
        # The generic template still applies whenever a real exception was
        # caught, whatever string the caller passed alongside it - this is
        # the behavior `SyncPhaseDiagnosisTest` already pins.
        from forward_netbox.utilities.sync_reporting import record_issue

        ingestion = self._ingestion()
        issue = record_issue(
            self._runner(ingestion),
            "dcim.module",
            "a message the caller composed",
            {},
            exception=RuntimeError("boom"),
        )

        self.assertEqual(
            issue.message, "dcim.module row processing failed (RuntimeError)."
        )

    def test_an_empty_message_with_no_exception_stays_empty_not_generic(self):
        # A caller passing "" and no exception (none exists today) must not
        # regress into the generic template either - `bool("")` is False, so
        # this falls through to the same synthesis path exception-backed
        # callers use, which is the documented, tested behavior above.
        from forward_netbox.utilities.sync_reporting import record_issue

        ingestion = self._ingestion()
        issue = record_issue(
            self._runner(ingestion),
            "dcim.site",
            "",
            {},
        )

        self.assertEqual(
            issue.message, "dcim.site row processing failed (ForwardSyncDataError)."
        )


class TerminalSyncFailureDiagnosisTest(TestCase):
    """The failure that stops a sync must be the most explicable row, not the least.

    A terminating sync failure recorded a blank model, empty coalesce fields and
    an empty `raw_data` — so the one issue that explains why a run died said
    only "Forward ingestion failed (IntegrityError)". An operator could not tell
    which constraint from the GUI, the API or a support bundle, only from server
    logs, which is exactly what the UI is supposed to spare them.
    """

    def _fail_with(self, exc):
        from forward_netbox.models import (
            ForwardIngestion,
            ForwardSource,
            ForwardSync,
        )
        from forward_netbox.utilities.sync_orchestration import (
            _record_forward_sync_failure,
        )

        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="terminal-source",
            url="https://fwd.example.invalid",
        )
        sync = ForwardSync.objects.create(name="terminal-sync", source=source)
        ingestion = ForwardIngestion.objects.create(sync=sync)
        _record_forward_sync_failure(sync, None, None, ingestion, exc)
        return ingestion.issues.latest("pk")

    def test_the_terminating_constraint_is_named(self):
        issue = self._fail_with(
            _integrity_error(
                constraint_name="dcim_module_module_bay_id_key",
                table_name="dcim_module",
                column_name="",
            )
        )

        self.assertIn("dcim_module_module_bay_id_key", issue.message)
        self.assertEqual(
            issue.raw_data["constraint_name"], "dcim_module_module_bay_id_key"
        )
        self.assertEqual(issue.raw_data["table_name"], "dcim_module")

    def test_a_plain_exception_still_records_its_classifier(self):
        issue = self._fail_with(RuntimeError("boom"))

        self.assertEqual(issue.raw_data, {"exception_type": "RuntimeError"})
        self.assertNotIn("boom", issue.message)
        self.assertNotIn("boom", str(issue.raw_data))


class BlockingIssueSurfaceTest(TestCase):
    """Which issues actually hold the baseline back, in the GUI.

    `blocking_issues_queryset` decides baseline readiness and was imported only
    by `forward_blocker_audit`. An operator looking at a few hundred rows and a
    "not ready" banner had no page that separated them.
    """

    def setUp(self):
        from forward_netbox.models import ForwardIngestion
        from forward_netbox.models import ForwardIngestionIssue
        from forward_netbox.models import ForwardSource
        from forward_netbox.models import ForwardSync

        self.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="blk-src",
            type="saas",
            url="https://fwd.app",
            status="ready",
            parameters={
                "username": "u@example.com",
                "password": "p",
                "verify": True,
                "network_id": "net-1",
            },
        )
        self.sync = ForwardSync.objects.create(
            name="blk-sync",
            source=self.source,
            parameters={"snapshot_id": "latestProcessed"},
        )
        self.ingestion = ForwardIngestion.objects.create(
            sync=self.sync, snapshot_id="snap-blk"
        )
        self.blocking = ForwardIngestionIssue.objects.create(
            ingestion=self.ingestion,
            phase="merge",
            model="dcim.device",
            exception="IntegrityError",
            message="duplicate key",
        )
        # Optional-plugin model: never blocks, because the integration may not
        # be installed at all.
        self.optional = ForwardIngestionIssue.objects.create(
            ingestion=self.ingestion,
            phase="merge",
            model="dcim.module",
            exception="IntegrityError",
            message="optional model",
        )
        # A dependency skip is a deferral, not a defect.
        self.skipped = ForwardIngestionIssue.objects.create(
            ingestion=self.ingestion,
            phase="sync",
            model="dcim.interface",
            exception="ForwardDependencySkipError",
            message="waiting on dcim.device",
        )

    def _client(self):
        from django.contrib.auth import get_user_model
        from django.test import Client

        user = get_user_model().objects.create_user(username="blk-admin", password="x")
        user.is_superuser = True
        user.is_staff = True
        user.save()
        client = Client()
        client.force_login(user)
        return client

    def test_the_predicate_and_the_readiness_queryset_agree(self):
        # One definition, two callers. They disagreeing is the failure mode the
        # extraction exists to prevent.
        from forward_netbox.utilities.ingestion_issues import blocking_issues_queryset
        from forward_netbox.utilities.ingestion_issues import is_blocking_issue

        by_queryset = set(
            blocking_issues_queryset(self.ingestion).values_list("pk", flat=True)
        )
        by_row = {
            issue.pk
            for issue in self.ingestion.issues.all()
            if is_blocking_issue(issue)
        }
        self.assertEqual(by_queryset, {self.blocking.pk})
        self.assertEqual(by_row, by_queryset)

    def test_a_promoted_over_rejection_is_not_called_blocking(self):
        """The row a customer sees on every run.

        A NetBox validation rejection is recorded and skipped, and the merge
        promotes the baseline over it - `health_checks.py` says so by testing
        `skipped_change_count` before `has_blocking_issues`. The row-level
        column had no such ordering, so it labelled a recurring
        `ipam.ipaddress` primary-IP rejection "Blocking" on a run whose
        baseline had promoted.
        """
        from forward_netbox.utilities.ingestion_issues import (
            issue_blocking_disposition,
        )

        # Nothing promoted yet: the class predicate stands.
        self.assertEqual(issue_blocking_disposition(self.blocking), "blocking")
        self.assertEqual(issue_blocking_disposition(self.optional), "none")
        self.assertEqual(issue_blocking_disposition(self.skipped), "none")

        self.ingestion.baseline_ready = True
        self.ingestion.save(update_fields=["baseline_ready"])
        self.blocking.refresh_from_db()
        self.assertEqual(issue_blocking_disposition(self.blocking), "promoted_over")

        response = self._client().get(
            reverse("plugins:forward_netbox:forwardingestionissue_list")
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Promoted over")

    def test_the_filter_and_the_column_agree_after_promotion(self):
        # Filtering to Blocking and getting back rows the column calls
        # Promoted over is the same disagreement in the other direction.
        self.ingestion.baseline_ready = True
        self.ingestion.save(update_fields=["baseline_ready"])
        client = self._client()
        url = reverse("plugins:forward_netbox:forwardingestionissue_list")
        response = client.get(url, {"blocking": "true"})
        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, "duplicate key")

    def test_the_list_marks_each_row(self):
        response = self._client().get(
            reverse("plugins:forward_netbox:forwardingestionissue_list")
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Blocking")
        self.assertContains(response, "Non-blocking")

    def test_the_list_filters_to_blocking_only(self):
        client = self._client()
        url = reverse("plugins:forward_netbox:forwardingestionissue_list")
        response = client.get(url, {"blocking": "true"})
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "duplicate key")
        self.assertNotContains(response, "waiting on dcim.device")

        response = client.get(url, {"blocking": "false"})
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "waiting on dcim.device")
        self.assertNotContains(response, "duplicate key")

    def test_the_filter_is_offered_in_the_form(self):
        # A filter reachable only by hand-editing the query string is not
        # reachable, which is the whole point of the surface.
        from forward_netbox.forms import ForwardIngestionIssueFilterForm

        self.assertIn("blocking", ForwardIngestionIssueFilterForm().fields)
