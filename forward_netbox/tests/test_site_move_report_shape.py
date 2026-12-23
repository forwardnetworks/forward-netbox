# The report names what it read, and reads only what the sync owns. Written from the
# requirement:
#   - a many-to-many's hidden through table is not a "kind" of its own;
#   - the report says when the stored Forward report it read was made;
#   - the VLAN list names the site, not its id;
#   - a sync that does not sync VLANs says so, instead of blaming Forward's result.
from unittest import mock

from extras.models import ConfigContext

from forward_netbox.models import ForwardSync
from forward_netbox.tests.site_move_fixtures import fetcher
from forward_netbox.tests.site_move_fixtures import forward_rows
from forward_netbox.tests.site_move_fixtures import SiteMoveFixture
from forward_netbox.utilities import site_move_leftovers as leftovers
from forward_netbox.utilities.scope_ipam_audit import site_move_audit


class ReportShapeTest(SiteMoveFixture):
    def test_a_many_to_many_through_table_is_not_a_kind_of_its_own(self):
        context = ConfigContext.objects.create(name="cc", data={})
        context.sites.add(self.old_site)

        report = leftovers.build_report(self.sync, report=self.scope_report)

        for model, _attname in leftovers._site_relations():
            self.assertFalse(model._meta.auto_created, model)
        self.assertNotIn("extras.configcontext_sites", report["kinds"])

    def test_the_report_carries_when_the_stored_forward_report_was_made(self):
        report = leftovers.build_report(
            self.sync,
            report={**self.scope_report, "_generated_at": "2026-12-03T10:00:00Z"},
        )

        self.assertEqual(report["as_of"], "2026-12-03T10:00:00Z")


class RemovableListShapeTest(SiteMoveFixture):
    def removable(self):
        return leftovers.removable_vlans(
            self.sync,
            audit=site_move_audit(),
            fetch_rows=fetcher(forward_rows(("live-site", 1))),
        )

    def test_a_listed_vlan_names_its_site(self):
        self.vlan(self.old_site, 100)
        self.vlan(self.old_site, 101, created_by="person")

        result = self.removable()

        self.assertEqual(
            [entry["site_name"] for entry in result["removable"]], ["Old Site"]
        )
        self.assertEqual([entry["site_name"] for entry in result["kept"]], ["Old Site"])

    def test_a_sync_that_does_not_sync_vlans_says_so(self):
        self.vlan(self.old_site, 100)

        with mock.patch.object(
            ForwardSync, "get_model_strings", return_value=["dcim.site"]
        ):
            result = self.removable()

        self.assertEqual(result["removable"], [])
        self.assertFalse(result["complete"])
        self.assertEqual(result["reason"], "ipam.vlan is not synced by this sync")
