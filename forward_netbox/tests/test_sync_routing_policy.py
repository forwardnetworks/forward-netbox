# Routing policy: prefix lists, community lists and route maps, parsed from
# device configuration because Forward has no structured policy model.
#
# Two things are pinned here that the destination model forces. netbox-routing
# names policy objects globally, so the queries build a catalogue: the
# definition most devices share owns the bare name and each divergent one is
# `<name>@<device>`; rows arrive carrying that stored `name`, and two devices
# defining `TO-DMZ` differently never overwrite each other.
# And netbox-routing 0.4.3's `PrefixListEntry.clean()` rejects the normal
# `ge X le Y` pair, so the adapter predicts that and stores the entry without
# bounds rather than letting the merge reject it on every run.
#
# The parse fixtures are syntax examples captured from real IOS-XE, NX-OS and
# EOS configurations with names and addresses replaced - never inventory.
from unittest.mock import Mock

from dcim.models import Device
from dcim.models import DeviceRole
from dcim.models import DeviceType
from dcim.models import Manufacturer
from dcim.models import Site
from django.test import SimpleTestCase
from django.test import TestCase

from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.utilities.drift_comparison import compare_model_rows
from forward_netbox.utilities.sync import ForwardSyncRunner
from forward_netbox.utilities.sync_routing_policy import (
    apply_netbox_routing_communitylistentry,
)
from forward_netbox.utilities.sync_routing_policy import (
    apply_netbox_routing_prefixlistentry,
)
from forward_netbox.utilities.sync_routing_policy import (
    apply_netbox_routing_routemapentry,
)
from forward_netbox.utilities.sync_routing_policy import COMMUNITY_LIST_MODEL
from forward_netbox.utilities.sync_routing_policy import community_value
from forward_netbox.utilities.sync_routing_policy import (
    delete_netbox_routing_communitylistentry,
)
from forward_netbox.utilities.sync_routing_policy import (
    delete_netbox_routing_prefixlistentry,
)
from forward_netbox.utilities.sync_routing_policy import (
    delete_netbox_routing_routemapentry,
)
from forward_netbox.utilities.sync_routing_policy import EXPANDED_COMMUNITY_LIST_REASON
from forward_netbox.utilities.sync_routing_policy import new_link_index
from forward_netbox.utilities.sync_routing_policy import NON_NUMERIC_COMMUNITY_REASON
from forward_netbox.utilities.sync_routing_policy import parse_route_map_clauses
from forward_netbox.utilities.sync_routing_policy import policy_object_name
from forward_netbox.utilities.sync_routing_policy import prefix_length_bounds
from forward_netbox.utilities.sync_routing_policy import PREFIX_LIST_MODEL
from forward_netbox.utilities.sync_routing_policy import ROUTE_MAP_LINK_FALLBACK_REASON
from forward_netbox.utilities.sync_routing_policy import route_map_link_names
from forward_netbox.utilities.sync_routing_policy import (
    ROUTE_MAP_LINK_UNRESOLVED_REASON,
)
from forward_netbox.utilities.sync_routing_policy import ROUTE_MAP_MODEL
from forward_netbox.utilities.sync_routing_policy import (
    UNREPRESENTABLE_PREFIX_BOUNDS_REASON,
)


def _routing(model_name):
    from forward_netbox.utilities.sync_primitives import optional_model

    return optional_model("netbox_routing", model_name, "netbox_routing.routemapentry")


class PrefixLengthBoundsTest(SimpleTestCase):
    """What netbox-routing 0.4.3 will and will not validate."""

    def test_no_bounds_is_representable(self):
        self.assertEqual(prefix_length_bounds("10.0.0.0/8"), (None, None, True))

    def test_le_alone_longer_than_the_prefix_is_kept(self):
        self.assertEqual(prefix_length_bounds("0.0.0.0/0", le=32), (None, 32, True))

    def test_eq_becomes_an_equal_pair(self):
        # NX-OS `eq 32`; the plugin's check is strictly `ge < le`, so equal passes.
        self.assertEqual(prefix_length_bounds("0.0.0.0/0", eq=32), (32, 32, True))

    def test_the_normal_ge_below_le_pair_is_not_representable(self):
        # `ip prefix-list X seq 5 permit 10.0.0.0/8 ge 24 le 32` - the most
        # common IOS form - is rejected by the plugin's clean().
        self.assertEqual(
            prefix_length_bounds("10.0.0.0/8", ge=24, le=32), (None, None, False)
        )

    def test_a_bound_not_longer_than_the_prefix_is_not_representable(self):
        self.assertEqual(
            prefix_length_bounds("10.0.0.0/24", le=24), (None, None, False)
        )

    def test_a_v6_boundary_is_128(self):
        self.assertEqual(prefix_length_bounds("2001:db8::/32", le=64), (None, 64, True))
        self.assertEqual(
            prefix_length_bounds("2001:db8::/32", le=129), (None, None, False)
        )


class CommunityValueTest(SimpleTestCase):
    def test_numeric_forms_are_accepted(self):
        self.assertEqual(community_value("64101:102"), "64101:102")
        self.assertEqual(community_value("65000:1:2"), "65000:1:2")
        self.assertEqual(community_value('"65004:17100"'), "65004:17100")

    def test_well_known_names_and_patterns_are_not(self):
        self.assertIsNone(community_value("no-export"))
        self.assertIsNone(community_value("internet"))
        self.assertIsNone(community_value("65...:[14]0010"))
        self.assertIsNone(community_value(""))


class RouteMapClauseParserTest(SimpleTestCase):
    """Clause shapes captured from IOS-XE, NX-OS and EOS route maps."""

    def test_match_prefix_list_keys_on_the_full_clause_head(self):
        parsed = parse_route_map_clauses(["match ip address prefix-list PL-OUT"])
        self.assertEqual(parsed["match"], {"ip_address_prefix_list": ["PL-OUT"]})
        self.assertIsNone(parsed["set"])

    def test_match_as_path_takes_the_list_name_as_a_value(self):
        # `as-path` is a sub-verb only for `set as-path prepend`.
        parsed = parse_route_map_clauses(["match as-path LOCAL_ONLY"])
        self.assertEqual(parsed["match"], {"as_path": ["LOCAL_ONLY"]})

    def test_set_as_path_prepend_keys_on_prepend(self):
        parsed = parse_route_map_clauses(["set as-path prepend 65000 65000"])
        self.assertEqual(parsed["set"], {"as_path_prepend": ["65000", "65000"]})

    def test_qualifiers_become_flags(self):
        parsed = parse_route_map_clauses(
            ["match community CL-A exact-match", "set community 64101:102 additive"]
        )
        self.assertEqual(
            parsed["match"], {"community": ["CL-A"], "community_exact_match": True}
        )
        self.assertEqual(
            parsed["set"], {"community": ["64101:102"], "community_additive": True}
        )

    def test_continue_and_description_are_fields_not_json(self):
        parsed = parse_route_map_clauses(["continue 1600", "description Send routes"])
        self.assertEqual(parsed["flow_control"], 1600)
        self.assertEqual(parsed["description"], "Send routes")
        self.assertIsNone(parsed["match"])

    def test_unknown_clauses_are_kept_verbatim(self):
        parsed = parse_route_map_clauses(["on-match next"])
        self.assertEqual(parsed["match"], {"other": ["on-match next"]})

    def test_an_empty_stanza_is_empty(self):
        parsed = parse_route_map_clauses([])
        self.assertEqual(
            parsed,
            {"match": None, "set": None, "flow_control": None, "description": ""},
        )


class RouteMapLinkNamesTest(SimpleTestCase):
    def test_prefix_list_and_community_clauses_name_their_lists(self):
        parsed = parse_route_map_clauses(
            [
                "match ip address prefix-list PL-A PL-B",
                "match ipv6 address prefix-list PL6",
                "match ip next-hop prefix-list NH",
                "match community CL-A exact-match",
                "match community CL-A",
                "match tag 100",
                "set community 64101:1",
            ]
        )
        self.assertEqual(
            route_map_link_names(parsed),
            {
                "match_prefix_list": ["PL-A", "PL-B", "PL6", "NH"],
                "match_community_list": ["CL-A"],
            },
        )
        self.assertEqual(
            route_map_link_names({"match": None}),
            {"match_prefix_list": [], "match_community_list": []},
        )


class RoutingPolicyAdapterTest(TestCase):
    def setUp(self):
        self.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="pol-source",
            type="saas",
            url="https://forward.example.com",
            status="ready",
            parameters={
                "username": "u@example.com",
                "password": "p",
                "verify": True,
                "network_id": "net-1",
            },
        )
        self.sync = ForwardSync.objects.create(
            name="pol-sync",
            source=self.source,
            parameters={"snapshot_id": "latestProcessed"},
        )
        site = Site.objects.create(name="Pol Site", slug="pol-site")
        mfr = Manufacturer.objects.create(name="Pol Mfr", slug="pol-mfr")
        dtype = DeviceType.objects.create(
            manufacturer=mfr, model="Pol DT", slug="pol-dt"
        )
        role = DeviceRole.objects.create(name="Pol Role", slug="pol-role")
        for name in ("pol-a", "pol-b"):
            Device.objects.create(
                name=name, site=site, device_type=dtype, role=role, status="active"
            )

    def _runner(self):
        return ForwardSyncRunner(
            sync=self.sync, ingestion=None, client=None, logger_=Mock()
        )

    # --- prefix lists ------------------------------------------------------

    def _pl_row(self, **extra):
        row = {
            "name": "PL-OUT",
            "device": "pol-a",
            "device_count": 3,
            "list_name": "PL-OUT",
            "family": 4,
            "sequence": 10,
            "action": "permit",
            "prefix": "10.0.0.0/8",
            "ge": None,
            "le": None,
            "eq": None,
            "os": "OS.IOS_XE",
        }
        row.update(extra)
        return row

    def test_a_prefix_list_entry_creates_its_list_and_custom_prefix(self):
        entry = apply_netbox_routing_prefixlistentry(
            self._runner(), self._pl_row(le=32)
        )

        self.assertEqual(entry.prefix_list.name, "PL-OUT")
        self.assertEqual(entry.prefix_list.family, 4)
        self.assertEqual(
            entry.prefix_list.description,
            "PL-OUT defined identically on 3 device(s), e.g. pol-a (Forward)",
        )
        self.assertEqual(str(entry.assigned_prefix.prefix), "10.0.0.0/8")
        self.assertEqual((entry.ge, entry.le), (None, 32))
        self.assertEqual(entry.action, "permit")

    def test_a_divergent_variant_is_its_own_list_with_a_variant_description(self):
        # The query names the variant `PL-OUT@pol-b`; the adapter stores it
        # beside the canonical `PL-OUT` rather than over it.
        runner = self._runner()
        apply_netbox_routing_prefixlistentry(runner, self._pl_row(prefix="10.0.0.0/8"))
        apply_netbox_routing_prefixlistentry(
            runner,
            self._pl_row(
                name="PL-OUT@pol-b",
                device="pol-b",
                device_count=1,
                prefix="192.168.0.0/16",
            ),
        )

        PrefixList = _routing("PrefixList")
        self.assertEqual(
            sorted(PrefixList.objects.values_list("name", flat=True)),
            ["PL-OUT", "PL-OUT@pol-b"],
        )
        variant = PrefixList.objects.get(name="PL-OUT@pol-b")
        self.assertEqual(
            variant.description,
            "PL-OUT: variant defined identically on 1 device(s), e.g. pol-b (Forward)",
        )
        # A shared prefix value is one CustomPrefix; a different one is another.
        self.assertEqual(_routing("CustomPrefix").objects.count(), 2)

    def test_ge_below_le_is_stored_without_bounds_and_rolled_up(self):
        runner = self._runner()
        entry = apply_netbox_routing_prefixlistentry(runner, self._pl_row(ge=24, le=32))

        self.assertEqual((entry.ge, entry.le), (None, None))
        self.assertEqual(entry.description, "10.0.0.0/8 ge 24 le 32")
        self.assertEqual(
            runner._aggregated_skip_warning_counts.get(
                (PREFIX_LIST_MODEL, UNREPRESENTABLE_PREFIX_BOUNDS_REASON)
            ),
            1,
        )
        # The stored row passes the plugin's own validation, which is the point.
        entry.full_clean()

    def test_eq_is_stored_as_an_equal_pair_and_validates(self):
        entry = apply_netbox_routing_prefixlistentry(
            self._runner(), self._pl_row(prefix="0.0.0.0/0", eq=32)
        )
        self.assertEqual((entry.ge, entry.le), (32, 32))
        entry.full_clean()

    def test_an_applied_prefix_list_entry_compares_unchanged(self):
        rows = [self._pl_row(le=32), self._pl_row(sequence=20, prefix="172.16.0.0/12")]
        runner = self._runner()
        for row in rows:
            apply_netbox_routing_prefixlistentry(runner, row)

        result = compare_model_rows(None, PREFIX_LIST_MODEL, rows)

        self.assertEqual(result["creates"], 0)
        self.assertEqual(result["updates"], 0)

    def test_deleting_the_last_entry_removes_the_empty_list(self):
        runner = self._runner()
        apply_netbox_routing_prefixlistentry(runner, self._pl_row())
        apply_netbox_routing_prefixlistentry(runner, self._pl_row(sequence=20))

        self.assertTrue(delete_netbox_routing_prefixlistentry(runner, self._pl_row()))
        self.assertEqual(_routing("PrefixList").objects.count(), 1)
        self.assertTrue(
            delete_netbox_routing_prefixlistentry(runner, self._pl_row(sequence=20))
        )
        self.assertEqual(_routing("PrefixList").objects.count(), 0)

    def test_a_delete_finds_a_parent_stored_under_another_spelling(self):
        # The write path matches parents case-insensitively; the delete path
        # was exact-only, so an entry under a parent stored as "pl-out" was
        # never deleted for a row naming "PL-OUT" - silently, every run.
        runner = self._runner()
        apply_netbox_routing_prefixlistentry(runner, self._pl_row())
        _routing("PrefixList").objects.update(name="pl-out")

        self.assertTrue(delete_netbox_routing_prefixlistentry(runner, self._pl_row()))
        self.assertEqual(_routing("PrefixListEntry").objects.count(), 0)

    def test_outside_scope_entries_are_matched_by_parent_name_in_any_case(self):
        from forward_netbox.utilities.routing_catalogue_cleanup import (
            outside_scope_entry_queryset,
        )

        runner = self._runner()
        apply_netbox_routing_prefixlistentry(runner, self._pl_row())
        apply_netbox_routing_prefixlistentry(runner, self._pl_row(sequence=20))
        apply_netbox_routing_prefixlistentry(
            runner, self._pl_row(name="PL-KEEP", list_name="PL-KEEP")
        )

        self.assertEqual(
            outside_scope_entry_queryset(PREFIX_LIST_MODEL, {"pl-out"}).count(), 2
        )
        self.assertEqual(
            outside_scope_entry_queryset(PREFIX_LIST_MODEL, set()).count(), 0
        )

    def test_deleting_an_unknown_entry_is_a_no_op(self):
        self.assertFalse(
            delete_netbox_routing_prefixlistentry(self._runner(), self._pl_row())
        )

    # --- community lists ---------------------------------------------------

    def _cl_row(self, **extra):
        row = {
            "name": "CL-A",
            "device": "pol-a",
            "device_count": 2,
            "list_name": "CL-A",
            "form": "standard",
            "sequence": None,
            "action": "permit",
            "community": "64101:102",
            "os": "OS.IOS_XE",
        }
        row.update(extra)
        return row

    def test_a_community_list_entry_creates_its_list_and_community(self):
        entry = apply_netbox_routing_communitylistentry(self._runner(), self._cl_row())

        self.assertEqual(entry.community_list.name, "CL-A")
        self.assertEqual(entry.community.community, "64101:102")
        self.assertEqual(entry.action, "permit")

    def test_a_community_value_is_shared_across_lists(self):
        runner = self._runner()
        apply_netbox_routing_communitylistentry(runner, self._cl_row())
        apply_netbox_routing_communitylistentry(
            runner, self._cl_row(name="CL-A@pol-b", device="pol-b", device_count=1)
        )

        self.assertEqual(_routing("Community").objects.count(), 1)
        self.assertEqual(_routing("CommunityList").objects.count(), 2)

    def test_an_expanded_list_is_skipped_and_rolled_up(self):
        runner = self._runner()
        outcome = apply_netbox_routing_communitylistentry(
            runner, self._cl_row(form="expanded", community="65...:[14]0010")
        )

        self.assertIs(outcome, False)
        self.assertEqual(_routing("CommunityList").objects.count(), 0)
        self.assertEqual(
            runner._aggregated_skip_warning_counts.get(
                (COMMUNITY_LIST_MODEL, EXPANDED_COMMUNITY_LIST_REASON)
            ),
            1,
        )

    def test_a_well_known_community_is_skipped_and_rolled_up(self):
        runner = self._runner()
        outcome = apply_netbox_routing_communitylistentry(
            runner, self._cl_row(community="no-export")
        )

        self.assertIs(outcome, False)
        self.assertEqual(
            runner._aggregated_skip_warning_counts.get(
                (COMMUNITY_LIST_MODEL, NON_NUMERIC_COMMUNITY_REASON)
            ),
            1,
        )

    def test_an_applied_community_list_entry_compares_unchanged(self):
        rows = [self._cl_row(), self._cl_row(community="64101:103")]
        runner = self._runner()
        for row in rows:
            apply_netbox_routing_communitylistentry(runner, row)

        result = compare_model_rows(None, COMMUNITY_LIST_MODEL, rows)

        self.assertEqual(result["creates"], 0)
        self.assertEqual(result["updates"], 0)

    def test_deleting_the_last_entry_removes_the_empty_community_list(self):
        runner = self._runner()
        apply_netbox_routing_communitylistentry(runner, self._cl_row())

        self.assertTrue(
            delete_netbox_routing_communitylistentry(runner, self._cl_row())
        )
        self.assertEqual(_routing("CommunityList").objects.count(), 0)
        # The community value is a fleet-wide catalogue row; it stays.
        self.assertEqual(_routing("Community").objects.count(), 1)

    # --- route maps --------------------------------------------------------

    def _rm_row(self, **extra):
        row = {
            "name": "RM-OUT",
            "device": "pol-a",
            "device_count": 5,
            "map_name": "RM-OUT",
            "sequence": 10,
            "action": "permit",
            "clauses": [
                "match ip address prefix-list PL-OUT",
                "set community 64101:102 additive",
            ],
            "os": "OS.NXOS",
        }
        row.update(extra)
        return row

    def test_a_route_map_entry_creates_its_map_and_carries_the_clauses(self):
        entry = apply_netbox_routing_routemapentry(self._runner(), self._rm_row())

        self.assertEqual(entry.route_map.name, "RM-OUT")
        self.assertEqual(entry.sequence, 10)
        self.assertEqual(entry.match, {"ip_address_prefix_list": ["PL-OUT"]})
        self.assertEqual(
            entry.set, {"community": ["64101:102"], "community_additive": True}
        )
        self.assertIsNone(entry.flow_control)

    def test_continue_lands_in_flow_control(self):
        entry = apply_netbox_routing_routemapentry(
            self._runner(), self._rm_row(clauses=["continue 20", "description x"])
        )
        self.assertEqual(entry.flow_control, 20)
        self.assertEqual(entry.description, "x")
        self.assertIsNone(entry.match)

    def test_a_changed_clause_is_an_update_not_a_duplicate(self):
        runner = self._runner()
        apply_netbox_routing_routemapentry(runner, self._rm_row())
        apply_netbox_routing_routemapentry(
            runner, self._rm_row(clauses=["match tag 12345"])
        )

        RouteMapEntry = _routing("RouteMapEntry")
        self.assertEqual(RouteMapEntry.objects.count(), 1)
        self.assertEqual(RouteMapEntry.objects.get().match, {"tag": ["12345"]})

    def test_an_applied_route_map_entry_compares_unchanged(self):
        rows = [self._rm_row(), self._rm_row(sequence=20, action="deny", clauses=[])]
        runner = self._runner()
        for row in rows:
            apply_netbox_routing_routemapentry(runner, row)

        result = compare_model_rows(None, ROUTE_MAP_MODEL, rows)

        self.assertEqual(result["creates"], 0)
        self.assertEqual(result["updates"], 0)

    def test_deleting_the_last_entry_removes_the_empty_route_map(self):
        runner = self._runner()
        apply_netbox_routing_routemapentry(runner, self._rm_row())

        self.assertTrue(delete_netbox_routing_routemapentry(runner, self._rm_row()))
        self.assertEqual(_routing("RouteMap").objects.count(), 0)

    # --- route-map links ---------------------------------------------------

    def _links(self, entry):
        return {
            "prefix": sorted(entry.match_prefix_list.values_list("name", flat=True)),
            "community": sorted(
                entry.match_community_list.values_list("name", flat=True)
            ),
        }

    def _import_lists(self, runner, *, variants=False):
        rows = [self._pl_row(has_variants=variants, holder_devices=[])]
        if variants:
            rows.append(
                self._pl_row(
                    name="PL-OUT@pol-b",
                    device="pol-b",
                    device_count=1,
                    has_variants=True,
                    holder_devices=["pol-b"],
                    prefix="10.1.0.0/16",
                )
            )
        for row in rows:
            apply_netbox_routing_prefixlistentry(runner, row)
        apply_netbox_routing_communitylistentry(
            runner, self._cl_row(has_variants=False, holder_devices=[])
        )

    def test_an_entry_links_the_lists_it_matches(self):
        runner = self._runner()
        self._import_lists(runner)
        entry = apply_netbox_routing_routemapentry(
            runner,
            self._rm_row(
                clauses=[
                    "match ip address prefix-list PL-OUT",
                    "match community CL-A",
                ]
            ),
        )
        self.assertEqual(
            self._links(entry), {"prefix": ["PL-OUT"], "community": ["CL-A"]}
        )
        self.assertEqual(entry.match["ip_address_prefix_list"], ["PL-OUT"])
        self.assertEqual(runner._aggregated_skip_warning_counts, {})

    def test_the_variant_the_entry_device_holds_is_linked(self):
        runner = self._runner()
        self._import_lists(runner, variants=True)
        on_b = apply_netbox_routing_routemapentry(runner, self._rm_row(device="pol-b"))
        on_a = apply_netbox_routing_routemapentry(
            runner, self._rm_row(name="RM-OUT@pol-a", device="pol-a", sequence=10)
        )
        self.assertEqual(self._links(on_b)["prefix"], ["PL-OUT@pol-b"])
        self.assertEqual(self._links(on_a)["prefix"], ["PL-OUT"])
        # The configured name, not the catalogue spelling, stays in the JSON.
        self.assertEqual(on_b.match["ip_address_prefix_list"], ["PL-OUT"])
        self.assertEqual(runner._aggregated_skip_warning_counts, {})

    def test_the_index_the_executor_hands_over_outlives_one_item_runner(self):
        # A sync builds one runner per plan item; the list items run before
        # the route-map item. The first acceptance run linked 2,287 entries to
        # the shared definition because each runner had a private index.
        from types import SimpleNamespace

        from forward_netbox.utilities.plan_item_apply import (
            _routing_policy_link_index,
        )

        executor = SimpleNamespace()
        index = _routing_policy_link_index(executor)
        self.assertIs(_routing_policy_link_index(executor), index)

        lists = self._runner()
        lists._routing_policy_link_index = index
        self._import_lists(lists, variants=True)
        maps = self._runner()
        maps._routing_policy_link_index = index
        entry = apply_netbox_routing_routemapentry(maps, self._rm_row(device="pol-b"))
        self.assertEqual(self._links(entry)["prefix"], ["PL-OUT@pol-b"])
        self.assertEqual(maps._aggregated_skip_warning_counts, {})
        self.assertEqual(
            set(new_link_index()), {"prefixlist", "communitylist", "routemap"}
        )

    def test_a_route_map_row_records_the_devices_holding_its_variant(self):
        # A BGP peer links to the route-map definition ITS device holds, which
        # is only knowable if the route-map rows say who holds each variant.
        runner = self._runner()
        row = self._rm_row(device="pol-b")
        row.update(
            {
                "name": "RM-X@pol-b",
                "map_name": "RM-X",
                "holder_devices": ["pol-a", "pol-c"],
            }
        )

        apply_netbox_routing_routemapentry(runner, row)

        index = runner._routing_policy_link_index["routemap"]
        self.assertIn("rm-x", index["seen"])
        self.assertEqual(
            index["holders"]["rm-x"], {"pol-a": "RM-X@pol-b", "pol-c": "RM-X@pol-b"}
        )

    def test_a_list_not_fetched_this_run_falls_back_to_the_shared_definition(self):
        self._import_lists(self._runner(), variants=True)
        runner = self._runner()  # a fresh run with no list rows
        entry = apply_netbox_routing_routemapentry(runner, self._rm_row(device="pol-b"))
        self.assertEqual(self._links(entry)["prefix"], ["PL-OUT"])
        self.assertEqual(
            runner._aggregated_skip_warning_counts.get(
                (ROUTE_MAP_MODEL, ROUTE_MAP_LINK_FALLBACK_REASON)
            ),
            1,
        )

    def test_an_existing_link_is_kept_when_the_list_rows_are_absent(self):
        # A diff run or a preview sees no list rows; a converged link to a
        # variant must neither churn to the shared definition nor read as
        # drift.
        runner = self._runner()
        self._import_lists(runner, variants=True)
        apply_netbox_routing_routemapentry(runner, self._rm_row(device="pol-b"))

        later = self._runner()
        entry = apply_netbox_routing_routemapentry(later, self._rm_row(device="pol-b"))
        self.assertEqual(self._links(entry)["prefix"], ["PL-OUT@pol-b"])
        self.assertEqual(later._aggregated_skip_warning_counts, {})

        result = compare_model_rows(
            None, ROUTE_MAP_MODEL, [self._rm_row(device="pol-b")]
        )
        self.assertEqual((result["creates"], result["updates"]), (0, 0))

    def test_an_unimported_list_leaves_no_link_and_names_the_reason(self):
        runner = self._runner()
        entry = apply_netbox_routing_routemapentry(
            runner, self._rm_row(clauses=["match ip address prefix-list PL-NOPE"])
        )
        self.assertEqual(self._links(entry)["prefix"], [])
        self.assertEqual(entry.match["ip_address_prefix_list"], ["PL-NOPE"])
        self.assertEqual(
            runner._aggregated_skip_warning_counts.get(
                (ROUTE_MAP_MODEL, ROUTE_MAP_LINK_UNRESOLVED_REASON)
            ),
            1,
        )

    def test_a_link_only_change_is_a_change_and_is_drift(self):
        runner = self._runner()
        self._import_lists(runner)
        apply_netbox_routing_routemapentry(runner, self._rm_row())
        RouteMapEntry = _routing("RouteMapEntry")
        RouteMapEntry.objects.get().match_prefix_list.clear()

        result = compare_model_rows(None, ROUTE_MAP_MODEL, [self._rm_row()])
        self.assertEqual((result["creates"], result["updates"]), (0, 1))

        again = self._runner()
        self._import_lists(again)
        entry = apply_netbox_routing_routemapentry(again, self._rm_row())
        self.assertEqual(self._links(entry)["prefix"], ["PL-OUT"])

    def test_a_dropped_match_removes_the_link(self):
        runner = self._runner()
        self._import_lists(runner)
        apply_netbox_routing_routemapentry(runner, self._rm_row())
        entry = apply_netbox_routing_routemapentry(
            runner, self._rm_row(clauses=["match tag 12345"])
        )
        self.assertEqual(self._links(entry)["prefix"], [])

    def test_a_converged_entry_issues_no_link_write(self):
        runner = self._runner()
        self._import_lists(runner)
        apply_netbox_routing_routemapentry(runner, self._rm_row())
        RouteMapEntry = _routing("RouteMapEntry")
        through = RouteMapEntry.match_prefix_list.through
        before = list(through.objects.values_list("pk", flat=True))

        again = self._runner()
        self._import_lists(again)
        apply_netbox_routing_routemapentry(again, self._rm_row())
        self.assertEqual(list(through.objects.values_list("pk", flat=True)), before)

    def test_the_stored_name_is_the_catalogue_name_the_query_decided(self):
        self.assertEqual(policy_object_name({"name": "TO-DMZ@leaf-1"}), "TO-DMZ@leaf-1")
        self.assertEqual(policy_object_name({}), "")


class AcceptanceRunFindingsTest(TestCase):
    """What the first live sync against a real fleet rejected, pinned."""

    def setUp(self):
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="pol2-source",
            type="saas",
            url="https://forward.example.com",
            status="ready",
            parameters={
                "username": "u",
                "password": "p",
                "verify": True,
                "network_id": "n",
            },
        )
        self.sync = ForwardSync.objects.create(
            name="pol2-sync",
            source=source,
            parameters={"snapshot_id": "latestProcessed"},
        )

    def _runner(self):
        return ForwardSyncRunner(
            sync=self.sync, ingestion=None, client=None, logger_=Mock()
        )

    def test_an_nx_os_65535_tail_is_skipped_with_a_reason_not_failed(self):
        runner = self._runner()
        outcome = apply_netbox_routing_routemapentry(
            runner,
            {
                "name": "RM-OUT",
                "device": "pol-a",
                "device_count": 1,
                "map_name": "RM-OUT",
                "sequence": 65535,
                "action": "deny",
                "clauses": [],
            },
        )
        self.assertIs(outcome, False)
        self.assertEqual(
            runner._aggregated_skip_warning_counts.get(
                (ROUTE_MAP_MODEL, "sequence-out-of-range")
            ),
            1,
        )
        self.assertEqual(_routing("RouteMap").objects.count(), 0)

    def test_an_upper_case_ipv6_prefix_resolves_the_same_custom_prefix(self):
        # `CustomPrefix.prefix` is unique on the network value; the config
        # text `2A04:9140::/36` must find the row stored as `2a04:9140::/36`.
        runner = self._runner()
        row = {
            "name": "PL-V6",
            "device": "pol-a",
            "device_count": 1,
            "list_name": "PL-V6",
            "family": 6,
            "sequence": 5,
            "action": "permit",
            "prefix": "2A04:9140::/36",
            "ge": None,
            "le": None,
            "eq": None,
        }
        apply_netbox_routing_prefixlistentry(runner, row)
        apply_netbox_routing_prefixlistentry(
            runner,
            {
                **row,
                "name": "PL-V6@pol-b",
                "device": "pol-b",
                "prefix": "2a04:9140::/36",
            },
        )
        self.assertEqual(_routing("CustomPrefix").objects.count(), 1)
        self.assertEqual(_routing("PrefixListEntry").objects.count(), 2)

    def test_a_differently_cased_stored_name_is_renamed_not_duplicated(self):
        # The catalogue's chosen spelling can change between runs; the
        # plugin's uniqueness is case-insensitive, so the stored row must be
        # found and renamed rather than collided with.
        runner = self._runner()
        row = {
            "name": "PL-Out",
            "device": "pol-a",
            "device_count": 2,
            "list_name": "PL-Out",
            "family": 4,
            "sequence": 5,
            "action": "permit",
            "prefix": "10.0.0.0/8",
            "ge": None,
            "le": None,
            "eq": None,
        }
        apply_netbox_routing_prefixlistentry(runner, row)
        apply_netbox_routing_prefixlistentry(
            self._runner(), {**row, "name": "PL-OUT", "list_name": "PL-OUT"}
        )
        PrefixList = _routing("PrefixList")
        self.assertEqual(PrefixList.objects.count(), 1)
        self.assertEqual(PrefixList.objects.get().name, "PL-OUT")
        self.assertEqual(_routing("PrefixListEntry").objects.count(), 1)
