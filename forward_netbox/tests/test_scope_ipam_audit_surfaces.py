# A model the stale IPAM audit could not measure must read "not measured"
# wherever its result is shown: the audit page, the support bundle and the
# command. None of them may let it pass as "nothing stale".
import json
from io import StringIO
from unittest.mock import Mock
from unittest.mock import patch

from core.choices import JobStatusChoices
from core.models import Job
from dcim.models import Interface
from django.apps import apps
from django.contrib.contenttypes.models import ContentType
from django.contrib.messages import get_messages
from django.core.management import call_command
from django.db import connection
from django.db.models import SET_NULL
from django.db.models.signals import post_migrate
from django.test import TestCase
from django.test.utils import CaptureQueriesContext
from django.urls import reverse
from django.utils import timezone
from extras.models import Tag
from ipam.models import VLAN

from forward_netbox.jobs import _tag_delete_eligible_ipam_work
from forward_netbox.management.commands.forward_scope_ipam_audit import (
    Command as AuditCommand,
)
from forward_netbox.management.commands.forward_tag_delete_eligible import (
    Command as TagCommand,
)
from forward_netbox.models import ForwardSync
from forward_netbox.tests import test_audit_report_views as views_tests
from forward_netbox.utilities.audit_reports import AUDIT_REPORTS
from forward_netbox.utilities.scope_ipam_audit import delete_eligible_remediation
from forward_netbox.utilities.scope_ipam_audit import (
    rewrite_delete_eligible_description_after_upgrade,
)
from forward_netbox.utilities.scope_ipam_audit import tag_delete_eligible_ipam
from forward_netbox.views import _audit_reports_bundle_payload
from forward_netbox.views import _operator_action_jobs_bundle_payload

COMMAND = "forward_netbox.management.commands.forward_scope_ipam_audit"


def measured(model, stale):
    return {
        "model": model,
        "measured": True,
        "forward_rows": 4,
        "netbox_count": 5,
        "unmatchable_count": 0,
        "stale_count": stale,
        "stale_sample": [f"sample-{model}"] if stale else [],
        "stale_pks": list(range(1, stale + 1)),
    }


def unmeasured(model, reason, detail=""):
    result = {
        "model": model,
        "measured": False,
        "reason": reason,
        "forward_rows": None,
        "netbox_count": 7,
        "unmatchable_count": None,
        "stale_count": None,
        "stale_sample": [],
        "stale_pks": [],
    }
    if detail:
        result["detail"] = detail
    return result


def report(*results):
    return {
        "models_audited": [result["model"] for result in results],
        "results": list(results),
        "total_stale": sum(r["stale_count"] for r in results if r["measured"]),
        "not_measured": [r["model"] for r in results if not r["measured"]],
    }


PARTLY = report(
    measured("ipam.prefix", 2),
    unmeasured("ipam.vlan", "forward_fetch_failed", "refused-detail-text"),
)
NOTHING = report(
    unmeasured("ipam.vlan", "forward_fetch_failed"),
    unmeasured("ipam.vrf", "empty_forward_fetch"),
)
CLEAN = report(measured("ipam.prefix", 0), measured("ipam.vlan", 0))


def earlier_version_report():
    """What a release without the complete-result comparison stored."""
    old = {k: v for k, v in measured("ipam.vlan", 1).items() if k != "measured"}
    return {"models_audited": ["ipam.vlan"], "results": [old], "total_stale": 1}


def summary_of(payload):
    sections = AUDIT_REPORTS["global_ipam"].present(payload)
    return {row["label"]: row["value"] for row in sections["summary"]}


class _Base(TestCase):
    # The audit page's fixtures, without re-running that module's tests.
    setUp = views_tests.AuditReportViewTest.setUp
    _client = views_tests.AuditReportViewTest._client
    _job = views_tests.AuditReportViewTest._job
    _report_url = views_tests.AuditReportViewTest._report_url


class AuditPageShowsNotMeasuredTest(_Base):
    def _page(self, payload):
        self._job(
            AUDIT_REPORTS["global_ipam"],
            {"audit": "global_ipam", "payload": payload},
            status=JobStatusChoices.STATUS_COMPLETED,
        )
        return self._client().get(self._report_url("global_ipam"))

    def test_summary_names_each_unmeasured_model_and_why(self):
        summary = summary_of(PARTLY)
        self.assertEqual(summary["Stale objects"], 2)
        self.assertEqual(summary["Not measured"], "ipam.vlan (forward_fetch_failed)")

    def test_nothing_measured_is_not_a_stale_count_of_zero(self):
        self.assertEqual(summary_of(NOTHING)["Stale objects"], "Not measured")

    def test_a_clean_result_says_nothing_is_unmeasured(self):
        summary = summary_of(CLEAN)
        self.assertEqual(summary["Stale objects"], 0)
        self.assertNotIn("Not measured", summary)

    def test_page_marks_the_model_row(self):
        response = self._page(PARTLY)
        self.assertContains(response, "Not measured")
        self.assertContains(response, "refused-detail-text")
        self.assertNotContains(response, ">None<")

    def test_a_result_from_before_this_check_says_run_it_again(self):
        self.assertContains(self._page(earlier_version_report()), "Run the audit again")

    def test_an_earlier_version_result_is_not_shown_as_measured(self):
        sections = AUDIT_REPORTS["global_ipam"].present(earlier_version_report())
        self.assertIn("Earlier version", str(sections["tables"][0]["rows"]))
        self.assertNotIn("'Measured'", str(sections["tables"][0]["rows"]))


class SupportBundleCarriesNotMeasuredTest(_Base):
    def _bundle(self, payload):
        self._job(
            AUDIT_REPORTS["global_ipam"],
            {"audit": "global_ipam", "payload": payload},
            status=JobStatusChoices.STATUS_COMPLETED,
        )
        entry = _audit_reports_bundle_payload(self.sync)["global_ipam"]
        return {row["label"]: row["value"] for row in entry["summary"]}, entry

    def test_bundle_has_the_unmeasured_models_under_the_page_label(self):
        summary, entry = self._bundle(PARTLY)
        self.assertEqual(summary["Not measured"], "ipam.vlan (forward_fetch_failed)")
        self.assertEqual(summary["Stale objects"], 2)
        # Free text from a failed fetch can name objects; it stays on the page.
        self.assertNotIn("refused-detail-text", json.dumps(entry))

    def test_bundle_says_not_measured_where_the_page_does(self):
        summary, _ = self._bundle(NOTHING)
        self.assertEqual(summary["Stale objects"], "Not measured")

    def test_bundle_carries_no_stale_count_from_an_earlier_version(self):
        summary, _ = self._bundle(earlier_version_report())
        self.assertEqual(
            summary["Stale objects"], "Earlier version: run the audit again"
        )


class CommandDoesNotPassAnUnmeasuredModelTest(_Base):
    def _run(self, payload, *args):
        out = StringIO()
        code = 0
        with patch(
            f"{COMMAND}.audit_global_ipam_scope",
            return_value=json.loads(json.dumps(payload)),
        ), patch.object(type(self.source), "get_client", return_value=Mock()):
            try:
                call_command(
                    "forward_scope_ipam_audit",
                    "--sync-id",
                    str(self.sync.pk),
                    *args,
                    stdout=out,
                )
            except SystemExit as exc:
                code = exc.code
        return code, json.loads(out.getvalue())

    def test_fail_on_stale_fails_when_nothing_could_be_measured(self):
        code, printed = self._run(NOTHING, "--fail-on-stale")
        self.assertEqual(code, 1)
        self.assertIn("not measured", printed["remediation"])
        self.assertIn("ipam.vlan", printed["remediation"])

    def test_remediation_covers_stale_and_unmeasured_together(self):
        _, printed = self._run(PARTLY)
        self.assertIn("2 NetBox global IPAM object(s)", printed["remediation"])
        self.assertIn("not measured", printed["remediation"])

    def test_printed_advice_carries_the_scope_and_delete_cautions(self):
        _, printed = self._run(PARTLY)
        advice = printed["remediation"]
        self.assertIn("found only on devices the device-tag filters leave out", advice)
        self.assertIn("removes it from the interfaces that use it", advice)
        self.assertIn("Check each object", advice)

    def test_fail_on_stale_passes_a_fully_measured_clean_result(self):
        code, printed = self._run(CLEAN, "--fail-on-stale")
        self.assertEqual(code, 0)
        self.assertEqual(printed["remediation"], "")

    def test_without_the_flag_the_command_reports_and_exits_zero(self):
        code, _ = self._run(NOTHING)
        self.assertEqual(code, 0)


def tag_report(eligible, skipped=()):
    return {
        "tag_slug": "forward-delete-eligible",
        "models_tagged": ["ipam.prefix"],
        "skipped": [{"model": m, "reason": "forward_fetch_failed"} for m in skipped],
        "results": [],
        "total_eligible": eligible,
    }


class TagCommandSaysWhatItDidNotMeasureTest(_Base):
    def _remediation(self, payload):
        out = StringIO()
        command = "forward_netbox.management.commands.forward_tag_delete_eligible"
        with patch(
            f"{command}.tag_delete_eligible_ipam", return_value=payload
        ), patch.object(type(self.source), "get_client", return_value=Mock()):
            call_command(
                "forward_tag_delete_eligible",
                "--sync-id",
                str(self.sync.pk),
                stdout=out,
            )
        return json.loads(out.getvalue())["remediation"]

    def test_nothing_eligible_with_a_skipped_model_is_not_silent(self):
        text = self._remediation(tag_report(0, skipped=["ipam.vlan", "ipam.vrf"]))
        self.assertIn("ipam.vlan, ipam.vrf not measured", text)
        self.assertIn("tags there were left unchanged", text)
        self.assertNotIn("object(s) are tagged", text)

    def test_eligible_and_skipped_are_both_reported(self):
        text = self._remediation(tag_report(2, skipped=["ipam.vlan"]))
        self.assertIn("2 NetBox global IPAM object(s) are tagged", text)
        self.assertIn("ipam.vlan not measured", text)

    def test_a_clean_run_has_nothing_to_say(self):
        self.assertEqual(self._remediation(tag_report(0)), "")


class DeleteAdviceMatchesNetBoxTest(TestCase):
    def test_netbox_does_not_refuse_to_delete_a_vlan_an_interface_uses(self):
        on_delete = Interface._meta.get_field("untagged_vlan").remote_field.on_delete
        self.assertIs(on_delete, SET_NULL)

    def test_advice_does_not_promise_that_netbox_will_refuse(self):
        advice = delete_eligible_remediation(tag_report(2))
        self.assertNotIn("will be refused", advice)
        self.assertIn("removes it from the interfaces that use it", advice)
        self.assertIn("Check each object", advice)


class StaleMeansNotOnAScopedDeviceTest(TestCase):
    """Device tags choose devices; IPAM follows them, and every verdict says so."""

    PHRASE = "found only on devices the device-tag filters leave out"

    def test_page_note_says_it(self):
        note = AUDIT_REPORTS["global_ipam"].present(CLEAN)["note"]
        self.assertIn(self.PHRASE, str(note))

    def test_tag_advice_says_it(self):
        self.assertIn(self.PHRASE, delete_eligible_remediation(tag_report(2)))

    def test_command_help_says_it(self):
        for command in (AuditCommand, TagCommand):
            with self.subTest(command=command.__module__):
                self.assertIn(self.PHRASE, command.help)


class TagJobSaysWhatItDidNotMeasureTest(_Base):
    def _job_data(self, payload):
        job = Mock(object_id=self.sync.pk)
        with patch(
            "forward_netbox.utilities.scope_ipam_audit.tag_delete_eligible_ipam",
            return_value=payload,
        ), patch.object(type(self.source), "get_client", return_value=Mock()):
            _tag_delete_eligible_ipam_work(job)
        return job.data

    def test_job_data_names_each_unmeasured_model(self):
        data = self._job_data(tag_report(2, skipped=["ipam.vlan"]))
        self.assertIn("ipam.vlan not measured", data["remediation"])
        self.assertIn("tags there were left unchanged", data["remediation"])

    def test_clean_job_has_nothing_to_say(self):
        self.assertEqual(self._job_data(tag_report(0))["remediation"], "")


class ExistingTagStopsInvitingDeletionTest(TestCase):
    """An install that ran an earlier release already has the tag, and its
    description is what an operator reads when filtering by it."""

    def _run(self, fetch_rows):
        Tag.objects.create(
            name="Forward: delete-eligible",
            slug="forward-delete-eligible",
            color="00ff00",
            description="absent from the latest Forward fetch. Review and delete",
        )
        VLAN.objects.create(vid=10, name="ten")
        sync = Mock()
        sync.get_model_strings.return_value = ["ipam.vlan"]
        tag_delete_eligible_ipam(
            sync, Mock(), Mock(), models=["ipam.vlan"], fetch_rows=fetch_rows
        )
        return Tag.objects.get(slug="forward-delete-eligible")

    def test_old_description_is_replaced(self):
        tag = self._run(lambda *args: [{"vid": 999, "name": "other", "site": None}])
        self.assertNotIn("latest Forward fetch", tag.description)
        self.assertIn("Review before deleting", tag.description)
        self.assertEqual(tag.color, "00ff00")

    def test_it_is_replaced_even_when_nothing_can_be_measured(self):
        tag = self._run(lambda *args: [])
        self.assertIn("Review before deleting", tag.description)

    def test_a_run_that_fails_does_not_bring_the_old_text_back(self):
        def fails(*args):
            raise RuntimeError("source unreachable")

        with self.assertRaises(RuntimeError):
            self._run(fails)
        tag = Tag.objects.get(slug="forward-delete-eligible")
        self.assertIn("Review before deleting", tag.description)


class UpgradeRewritesTheOldTagTextTest(TestCase):
    """The operator may never run the tag action again after upgrading."""

    OLD = "absent from the latest Forward fetch. Review and delete manually"

    def _upgrade(self, app_label):
        config = apps.get_app_config(app_label)
        post_migrate.send(
            sender=config,
            app_config=config,
            verbosity=0,
            interactive=False,
            using="default",
            plan=[],
            apps=apps,
        )

    def _tag(self):
        return Tag.objects.create(
            name="Forward: delete-eligible",
            slug="forward-delete-eligible",
            description=self.OLD,
        )

    def test_upgrade_replaces_the_old_text_and_warns_about_old_tags(self):
        tag = self._tag()
        self._upgrade("forward_netbox")
        tag.refresh_from_db()
        self.assertNotIn("latest Forward fetch", tag.description)
        self.assertIn("Review before deleting", tag.description)
        self.assertIn("3.0.19 or earlier may be wrong", tag.description)
        self.assertIn("run Tag delete-eligible IPAM again", tag.description)
        # `update()` does not validate, so check the length NetBox allows.
        Tag._meta.get_field("description").run_validators(tag.description)

    def test_upgrade_without_a_tag_table_does_not_fail_or_write(self):
        tag = self._tag()
        with patch.object(
            type(connection.introspection), "table_names", return_value=[]
        ):
            rewrite_delete_eligible_description_after_upgrade("default")
        tag.refresh_from_db()
        self.assertEqual(tag.description, self.OLD)

    def test_upgrade_reads_no_tag_columns(self):
        """A column this code expects may not exist yet during `migrate`."""
        self._tag()
        with CaptureQueriesContext(connection) as queries:
            rewrite_delete_eligible_description_after_upgrade("default")
        about_tags = [
            q["sql"] for q in queries.captured_queries if '"extras_tag"' in q["sql"]
        ]
        self.assertTrue(about_tags)
        self.assertEqual([q for q in about_tags if q.startswith("SELECT")], [])

    def test_another_apps_upgrade_leaves_it(self):
        tag = self._tag()
        self._upgrade("extras")
        tag.refresh_from_db()
        self.assertEqual(tag.description, self.OLD)

    def test_upgrade_creates_no_tag(self):
        self._upgrade("forward_netbox")
        self.assertFalse(Tag.objects.filter(slug="forward-delete-eligible").exists())


class BundleMarksAnEarlierTagRunTest(_Base):
    MARK = "Earlier version: run the tag action again"

    def _exported(self, data):
        now = timezone.now()
        Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=self.sync.pk,
            name=f"{self.sync.name} - tag delete-eligible IPAM",
            status=JobStatusChoices.STATUS_COMPLETED,
            job_id="123e4567-e89b-12d3-a456-426614174777",
            created=now,
            data=data,
        )
        actions = _operator_action_jobs_bundle_payload(self.sync)
        return actions["tag_delete_eligible_ipam"]["data"]

    def test_a_run_without_advice_is_marked(self):
        old = {k: v for k, v in tag_report(3).items() if k != "skipped"}
        self.assertEqual(self._exported(old)["version_note"], self.MARK)

    def test_a_current_run_is_not_marked(self):
        # A clean current run stores empty advice.
        data = self._exported({**tag_report(0), "remediation": ""})
        self.assertNotIn("version_note", data)

    def test_a_failed_run_is_not_marked(self):
        data = self._exported({"error": "boom", "error_type": "RuntimeError"})
        self.assertNotIn("version_note", data)


class TagButtonDoesNotInviteBlindDeletionTest(_Base):
    def test_queued_message_warns_about_unmeasured_models(self):
        url = reverse(
            "plugins:forward_netbox:forwardsync_tag_delete_eligible_ipam",
            kwargs={"pk": self.sync.pk},
        )
        with patch(
            "forward_netbox.utilities.sync_facade.enqueue_button_job",
            return_value=Mock(pk=7),
        ):
            response = self._client().post(url)
        text = " ".join(str(m) for m in get_messages(response.wsgi_request))
        self.assertIn("not measured keeps its old tags", text)
