# What keeps a VLAN, and what does not (the rule: "nothing in NetBox uses it, whether
# through a direct, hidden or generic relation. Its own tags and change history are not
# uses").
#
# Written from that requirement and from what NetBox writes for every object, not from
# the implementation. NetBox keeps rows that point at every VLAN without anybody using
# it: the search index (one cached value per indexed field, written after the
# transaction commits, so a TestCase never sees it unless the test writes it), the
# notifications its event rules send, and the jobs it has finished. Treating those as
# uses means no VLAN is ever removable in production. The rule applied here: a row is a
# use when deleting the VLAN would lose something a person made or something still
# waiting to happen. A bookmark, a subscription and a custom field a person set are
# kept; a job still waiting to run is kept; a finished job is a record.
import uuid

from core.models import Job
from core.models import ObjectType
from dcim.models import Site
from extras.models import Bookmark
from extras.models import CachedValue
from extras.models import CustomField
from extras.models import Notification
from extras.models import Subscription
from ipam.models import VLAN

from forward_netbox.tests.site_move_fixtures import fetcher
from forward_netbox.tests.site_move_fixtures import forward_rows
from forward_netbox.tests.site_move_fixtures import SiteMoveFixture
from forward_netbox.utilities import site_move_leftovers as leftovers
from forward_netbox.utilities.scope_ipam_audit import site_move_audit


class BookkeepingFixture(SiteMoveFixture):
    def setUp(self):
        super().setUp()
        self.vlan_type = ObjectType.objects.get_for_model(VLAN)

    def removable(self):
        return leftovers.removable_vlans(
            self.sync,
            audit=site_move_audit(),
            fetch_rows=fetcher(forward_rows(("live-site", 1))),
        )

    def confirm(self, pks):
        return leftovers.confirm_removal(
            self.sync,
            self.alice,
            pks,
            audit=site_move_audit(),
            fetch_rows=fetcher(forward_rows(("live-site", 1))),
        )

    def search_index(self, vlan):
        """The rows NetBox's search index holds for a VLAN (name and number)."""
        for field, value, weight in (("name", vlan.name, 100), ("vid", vlan.vid, 100)):
            CachedValue.objects.create(
                object_type=self.vlan_type,
                object_id=vlan.pk,
                field=field,
                type=type(value).__name__,
                value=str(value),
                weight=weight,
            )

    def notification(self, vlan):
        Notification.objects.create(
            object_type=self.vlan_type,
            object_id=vlan.pk,
            user=self.alice,
            event_type="object_updated",
            object_repr=str(vlan),
        )

    def job(self, vlan, status):
        Job.objects.create(
            object_type=self.vlan_type,
            object_id=vlan.pk,
            name="a job about this VLAN",
            status=status,
            job_id=uuid.uuid4(),
            user=self.alice,
        )


class BookkeepingRowsAreNotUsesTest(BookkeepingFixture):
    def test_a_search_index_entry_does_not_keep_a_vlan(self):
        vlan = self.vlan(self.old_site, 100)
        self.search_index(vlan)

        result = self.removable()

        self.assertIn(vlan.pk, self.removable_pks(result), self.kept(result))

    def test_a_notification_does_not_keep_a_vlan(self):
        vlan = self.vlan(self.old_site, 100)
        self.notification(vlan)

        result = self.removable()

        self.assertIn(vlan.pk, self.removable_pks(result), self.kept(result))

    def test_a_finished_job_does_not_keep_a_vlan(self):
        vlan = self.vlan(self.old_site, 100)
        for status in ("completed", "errored", "failed"):
            self.job(vlan, status)

        result = self.removable()

        self.assertIn(vlan.pk, self.removable_pks(result), self.kept(result))

    def test_confirming_deletes_a_vlan_that_has_only_bookkeeping_rows(self):
        # What every VLAN of a real NetBox looks like: indexed, maybe notified about.
        vlan = self.vlan(self.old_site, 100)
        self.search_index(vlan)
        self.notification(vlan)
        self.job(vlan, "completed")

        result = self.confirm([vlan.pk])

        self.assertEqual(result["deleted"], [vlan.pk], result["kept"])
        self.assertFalse(VLAN.objects.filter(pk=vlan.pk).exists())


class WhatAPersonMadeKeepsAVlanTest(BookkeepingFixture):
    def test_a_bookmark_keeps_a_vlan(self):
        vlan = self.vlan(self.old_site, 100)
        Bookmark.objects.create(
            object_type=self.vlan_type, object_id=vlan.pk, user=self.alice
        )

        result = self.removable()

        self.assertEqual(result["removable"], [])
        self.assertIn("Bookmark", self.kept(result)[vlan.pk])

    def test_a_subscription_keeps_a_vlan(self):
        vlan = self.vlan(self.old_site, 100)
        Subscription.objects.create(
            object_type=self.vlan_type, object_id=vlan.pk, user=self.alice
        )

        result = self.removable()

        self.assertEqual(result["removable"], [])
        self.assertIn("Subscription", self.kept(result)[vlan.pk])

    def test_a_job_waiting_to_run_keeps_a_vlan(self):
        vlan = self.vlan(self.old_site, 100)
        self.job(vlan, "pending")

        result = self.removable()

        self.assertEqual(result["removable"], [])
        self.assertIn(vlan.pk, self.kept(result))

        confirmed = self.confirm([vlan.pk])
        self.assertEqual(confirmed["deleted"], [])
        self.assertTrue(VLAN.objects.filter(pk=vlan.pk).exists())

    def object_field(self, name, kind):
        field = CustomField.objects.create(
            name=name, type=kind, related_object_type=self.vlan_type
        )
        field.object_types.set([ObjectType.objects.get_for_model(Site)])
        return field

    def test_an_object_custom_field_naming_the_vlan_keeps_it(self):
        vlan = self.vlan(self.old_site, 100)
        self.object_field("uplink_vlan", "object")
        Site.objects.filter(pk=self.live_site.pk).update(
            custom_field_data={"uplink_vlan": vlan.pk}
        )

        result = self.removable()

        self.assertEqual(result["removable"], [])
        self.assertIn("Site", self.kept(result)[vlan.pk])

        confirmed = self.confirm([vlan.pk])
        self.assertEqual(confirmed["deleted"], [])
        self.assertTrue(VLAN.objects.filter(pk=vlan.pk).exists())

    def test_a_multi_object_custom_field_naming_the_vlan_keeps_it(self):
        vlan = self.vlan(self.old_site, 100)
        other = self.vlan(self.old_site, 101)
        self.object_field("carried_vlans", "multiobject")
        Site.objects.filter(pk=self.live_site.pk).update(
            custom_field_data={"carried_vlans": [vlan.pk]}
        )

        result = self.removable()

        self.assertEqual(self.removable_pks(result), {other.pk})
        self.assertIn("Site", self.kept(result)[vlan.pk])
