# What keeps a VLAN, and the moment it is tested. Written from the requirement: a VLAN
# is deleted only when nothing uses it at the moment the person confirms, whatever they
# were shown earlier.
#   - a many-to-many reverse (an interface's tagged VLANs) and a journal entry keep a
#     VLAN, and the reason says what holds it;
#   - something attached after the list was read, but before the delete, keeps the VLAN
#     and is left pointing at it.
from unittest import mock

from core.models import ObjectType
from dcim.models import Device
from dcim.models import DeviceRole
from dcim.models import DeviceType
from dcim.models import Interface
from dcim.models import Manufacturer
from extras.models import JournalEntry
from ipam.models import Prefix
from ipam.models import VLAN

from forward_netbox.tests.site_move_fixtures import fetcher
from forward_netbox.tests.site_move_fixtures import forward_rows
from forward_netbox.tests.site_move_fixtures import SiteMoveFixture
from forward_netbox.utilities import site_move_leftovers as leftovers
from forward_netbox.utilities.scope_ipam_audit import site_move_audit


class UseChecksTest(SiteMoveFixture):
    def removable(self):
        return leftovers.removable_vlans(
            self.sync,
            audit=site_move_audit(),
            fetch_rows=fetcher(forward_rows(("live-site", 1))),
        )

    def interface(self):
        manufacturer = Manufacturer.objects.create(name="M", slug="m")
        device_type = DeviceType.objects.create(
            manufacturer=manufacturer, model="T", slug="t"
        )
        role = DeviceRole.objects.create(name="r", slug="r")
        device = Device.objects.create(
            name="dev-1", site=self.live_site, device_type=device_type, role=role
        )
        return Interface.objects.create(
            device=device, name="eth0", type="1000base-t", mode="tagged"
        )

    def test_a_vlan_an_interface_carries_tagged_is_kept_and_says_so(self):
        vlan = self.vlan(self.old_site, 100)
        self.interface().tagged_vlans.add(vlan)

        result = self.removable()

        self.assertEqual(result["removable"], [])
        self.assertIn("Interface", self.kept(result)[vlan.pk])

    def test_a_vlan_with_a_journal_entry_is_kept_and_says_so(self):
        vlan = self.vlan(self.old_site, 100)
        JournalEntry.objects.create(assigned_object=vlan, comments="a note")

        result = self.removable()

        self.assertEqual(result["removable"], [])
        self.assertIn("Journal entry", self.kept(result)[vlan.pk])


class ConfirmTestsAtTheMomentOfDeletionTest(SiteMoveFixture):
    def test_a_prefix_attached_after_the_list_was_read_keeps_the_vlan(self):
        vlan = self.vlan(self.old_site, 100)
        prefix = Prefix.objects.create(prefix="10.0.0.0/24")
        real_survey = leftovers._survey

        def survey_then_attach(*args, **kwargs):
            # The list was just read and said this VLAN is removable; now a prefix
            # starts pointing at it before the delete.
            result = real_survey(*args, **kwargs)
            Prefix.objects.filter(pk=prefix.pk).update(vlan=vlan)
            return result

        with mock.patch.object(leftovers, "_survey", survey_then_attach):
            result = leftovers.confirm_removal(
                self.sync,
                self.alice,
                [vlan.pk],
                audit=site_move_audit(),
                fetch_rows=fetcher(forward_rows(("live-site", 1))),
            )

        self.assertEqual(result["deleted"], [])
        self.assertTrue(VLAN.objects.filter(pk=vlan.pk).exists())
        prefix.refresh_from_db()
        self.assertEqual(prefix.vlan_id, vlan.pk)
        reason = {entry["pk"]: entry["reason"] for entry in result["kept"]}[vlan.pk]
        self.assertIn("Prefix", reason)


class BranchChangeDiffTest(SiteMoveFixture):
    def removable(self):
        return leftovers.removable_vlans(
            self.sync,
            audit=site_move_audit(),
            fetch_rows=fetcher(forward_rows(("live-site", 1))),
        )

    def diff_for(self, vlan, status):
        from netbox_branching.models import Branch
        from netbox_branching.models import ChangeDiff

        branch = Branch(name=f"branch-{status}", status=status)
        branch.save(provision=False)
        return ChangeDiff.objects.create(
            branch=branch,
            object_type=ObjectType.objects.get_for_model(VLAN),
            object_id=vlan.pk,
            object_repr=str(vlan),
            action="update",
        )

    def test_a_vlan_a_diff_in_an_open_branch_names_is_kept_and_not_deleted(self):
        vlan = self.vlan(self.old_site, 100)
        self.diff_for(vlan, "ready")

        result = self.removable()
        self.assertEqual(result["removable"], [])
        self.assertEqual(
            self.kept(result)[vlan.pk], "in use by a pending branch change"
        )

        confirmed = leftovers.confirm_removal(
            self.sync,
            self.alice,
            [vlan.pk],
            audit=site_move_audit(),
            fetch_rows=fetcher(forward_rows(("live-site", 1))),
        )
        self.assertEqual(confirmed["deleted"], [])
        self.assertTrue(VLAN.objects.filter(pk=vlan.pk).exists())

    def test_a_diff_in_a_merged_branch_does_not_keep_a_vlan(self):
        vlan = self.vlan(self.old_site, 100)
        self.diff_for(vlan, "merged")

        self.assertEqual(self.removable_pks(self.removable()), {vlan.pk})
