# The removal acts as the person who confirmed it (the rule: "records each delete in
# NetBox's change log under the person who confirmed"). NetBox grants permissions per
# object: a person may hold `ipam.delete_vlan` only for the VLANs a constraint selects.
# Written from that requirement: the list offers, and the removal deletes, only VLANs
# that person may delete, and lists only VLANs they may see.
#
# `confirm_removal` keeps its sealed signature, whose tests call it with users that
# hold no permission at all, so the check is asked for with `restrict=True`; the
# removal job, the one production caller, always asks for it (last test).
from core.models import ObjectType
from ipam.models import VLAN
from users.models import ObjectPermission
from users.models import User

from forward_netbox.tests.site_move_fixtures import fetcher
from forward_netbox.tests.site_move_fixtures import forward_rows
from forward_netbox.tests.site_move_fixtures import SiteMoveJobFixture
from forward_netbox.utilities import site_move_leftovers as leftovers
from forward_netbox.utilities.scope_ipam_audit import site_move_audit


class ConstrainedDeletePermissionTest(SiteMoveJobFixture):
    def setUp(self):
        super().setUp()
        vlan_type = ObjectType.objects.get_for_model(VLAN)
        self.carol = User.objects.create(username="carol")
        # Carol may see every VLAN numbered below 200, and delete only VLAN 101.
        view = ObjectPermission.objects.create(
            name="see low vlans", actions=["view"], constraints={"vid__lt": 200}
        )
        view.object_types.add(vlan_type)
        view.users.add(self.carol)
        delete = ObjectPermission.objects.create(
            name="delete vlan 101", actions=["delete"], constraints={"vid": 101}
        )
        delete.object_types.add(vlan_type)
        delete.users.add(self.carol)
        self.not_hers = self.vlan(self.old_site, 100)
        self.hers = self.vlan(self.old_site, 101)

    def fetch(self):
        return fetcher(forward_rows(("live-site", 1)))

    def confirm(self, user):
        return leftovers.confirm_removal(
            self.sync,
            user,
            [self.not_hers.pk, self.hers.pk],
            audit=site_move_audit(),
            restrict=True,
            fetch_rows=self.fetch(),
        )

    def test_the_list_offers_only_vlans_the_person_may_delete(self):
        result = leftovers.removable_vlans(
            self.sync, audit=site_move_audit(), user=self.carol, fetch_rows=self.fetch()
        )

        self.assertEqual(self.removable_pks(result), {self.hers.pk})
        self.assertIn("not allowed to delete", self.kept(result)[self.not_hers.pk])

    def test_the_list_leaves_out_vlans_the_person_may_not_see(self):
        hidden = self.vlan(self.old_site, 300)

        result = leftovers.removable_vlans(
            self.sync, audit=site_move_audit(), user=self.carol, fetch_rows=self.fetch()
        )

        listed = self.removable_pks(result) | set(self.kept(result))
        self.assertNotIn(hidden.pk, listed)

    def test_confirming_deletes_only_vlans_the_person_may_delete(self):
        result = self.confirm(self.carol)

        self.assertEqual(result["deleted"], [self.hers.pk])
        self.assertTrue(VLAN.objects.filter(pk=self.not_hers.pk).exists())
        self.assertFalse(VLAN.objects.filter(pk=self.hers.pk).exists())
        kept = {entry["pk"]: entry["reason"] for entry in result["kept"]}
        self.assertIn("not allowed to delete", kept[self.not_hers.pk])

    def test_a_person_with_no_vlan_permission_deletes_nothing(self):
        result = self.confirm(User.objects.create(username="nobody"))

        self.assertEqual(result["deleted"], [])
        self.assertEqual(VLAN.objects.filter(site=self.old_site).count(), 2)

    def test_the_removal_job_deletes_only_what_its_user_may_delete(self):
        # A preview a superuser ran lists both; Carol confirms it.
        preview = self.run_preview()
        self.assertEqual(
            {entry["pk"] for entry in preview.data["removable"]},
            {self.not_hers.pk, self.hers.pk},
        )

        job = self.run_removal(preview.pk, user=self.carol)

        self.assertEqual(job.data["deleted"], [self.hers.pk])
        self.assertTrue(VLAN.objects.filter(pk=self.not_hers.pk).exists())
