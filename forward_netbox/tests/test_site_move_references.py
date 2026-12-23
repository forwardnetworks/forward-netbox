# Everything that still points at an old site, and Prune orphans reading the same list.
#
# Written from the requirement, not the implementation. Decision 1: the report shows
# "everything that still points at" a site the newest stored Forward report does not
# name. Decision 5: Prune orphans "uses the same reference check as the report". The
# documentation then tells the operator to prune once the report is empty, so anything
# the report leaves out is deleted or cut with the site:
#   - a many-to-many scope (a config context, a change-validation policy) loses the
#     site, and a scope that held only that site becomes no scope at all, which applies
#     to everything;
#   - a generic relation a person made (a journal entry) is deleted with the site.
# Bookkeeping rows NetBox keeps for every site (its search index, its change history,
# its tags) point at the site without using it; a site with only those is still empty.
from core.models import ObjectType
from dcim.models import Site
from extras.models import CachedValue
from extras.models import ConfigContext
from extras.models import JournalEntry
from extras.models import Tag
from ipam.models import Prefix

from forward_netbox.models import ForwardChangeValidationPolicy
from forward_netbox.tests.site_move_fixtures import SiteMoveFixture
from forward_netbox.utilities import site_move_leftovers as leftovers
from forward_netbox.utilities.scope_reconciliation import prune_orphan_sites


class ReferenceFixture(SiteMoveFixture):
    def site(self, slug):
        return Site.objects.create(name=slug.replace("-", " ").title(), slug=slug)

    def config_context(self, site, name="cc"):
        context = ConfigContext.objects.create(name=name, data={"ntp": "10.0.0.1"})
        context.sites.add(site)
        return context

    def validation_policy(self, site, name="policy"):
        policy = ForwardChangeValidationPolicy.objects.create(name=name)
        policy.sites.add(site)
        return policy

    def journal(self, site):
        return JournalEntry.objects.create(
            assigned_object=site, created_by=self.alice, comments="cabinet keys"
        )

    def bookkeeping(self, site):
        """The rows NetBox keeps for any site: index, change record, a tag."""
        site_type = ObjectType.objects.get_for_model(Site)
        CachedValue.objects.create(
            object_type=site_type,
            object_id=site.pk,
            field="name",
            type="str",
            value=site.name,
            weight=100,
        )
        self.record_creation(site, self.run.change_request_id)
        site.tags.add(Tag.objects.create(name=f"t-{site.slug}", slug=f"t-{site.slug}"))

    def report(self):
        return leftovers.build_report(self.sync, report=self.scope_report)

    def prune(self):
        return prune_orphan_sites(self.sync, report=self.scope_report)


class ReportListsEveryReferenceTest(ReferenceFixture):
    def test_a_config_context_scoped_to_the_site_is_listed(self):
        self.config_context(self.old_site)

        report = self.report()

        self.assertEqual([site["slug"] for site in report["sites"]], ["old-site"])
        self.assertEqual(report["kinds"]["extras.configcontext"]["count"], 1)

    def test_a_validation_policy_scoped_to_the_site_is_listed(self):
        self.validation_policy(self.old_site)

        report = self.report()

        self.assertEqual([site["slug"] for site in report["sites"]], ["old-site"])
        kind = report["kinds"]["forward_netbox.forwardchangevalidationpolicy"]
        self.assertEqual(kind["count"], 1)
        self.assertTrue(kind["label"])

    def test_a_journal_entry_on_the_site_is_listed(self):
        self.journal(self.old_site)

        report = self.report()

        self.assertEqual([site["slug"] for site in report["sites"]], ["old-site"])
        self.assertEqual(report["kinds"]["extras.journalentry"]["count"], 1)

    def test_bookkeeping_rows_alone_are_not_listed(self):
        self.bookkeeping(self.old_site)

        report = self.report()

        self.assertEqual(report["sites"], [])
        self.assertEqual(report["kinds"], {})

    def test_a_prefix_scoped_to_the_site_counts_once(self):
        # A prefix names its site twice: its scope (generic) and the site it caches.
        Prefix.objects.create(
            prefix="10.9.0.0/24", scope=self.old_site, status="active"
        )

        report = self.report()

        self.assertEqual(report["kinds"]["ipam.prefix"]["count"], 1)

    def test_the_bundle_carries_the_new_kinds_under_the_same_labels(self):
        self.config_context(self.old_site)
        self.validation_policy(self.old_site)
        self.journal(self.old_site)

        report = self.report()
        bundle = leftovers.bundle_section(self.sync, report=self.scope_report)

        self.assertTrue(leftovers.bundle_matches_report(report, bundle))
        self.assertEqual(len(report["kinds"]), 3)


class PruneKeepsWhatTheReportListsTest(ReferenceFixture):
    def test_prune_keeps_a_site_a_config_context_names(self):
        context = self.config_context(self.old_site)

        self.prune()

        self.assertTrue(Site.objects.filter(pk=self.old_site.pk).exists())
        self.assertEqual(list(context.sites.all()), [self.old_site])

    def test_prune_keeps_a_site_a_validation_policy_names(self):
        policy = self.validation_policy(self.old_site)

        self.prune()

        self.assertTrue(Site.objects.filter(pk=self.old_site.pk).exists())
        self.assertEqual(list(policy.sites.all()), [self.old_site])

    def test_prune_keeps_a_site_with_a_journal_entry(self):
        entry = self.journal(self.old_site)

        self.prune()

        self.assertTrue(Site.objects.filter(pk=self.old_site.pk).exists())
        self.assertTrue(JournalEntry.objects.filter(pk=entry.pk).exists())

    def test_prune_still_removes_a_site_with_only_bookkeeping_rows(self):
        self.bookkeeping(self.old_site)

        result = self.prune()

        self.assertFalse(Site.objects.filter(pk=self.old_site.pk).exists())
        self.assertEqual(result["pruned_site_count"], 1)

    def test_prune_removes_exactly_the_sites_the_report_does_not_list(self):
        # One site per kind of reference, two with none (one with only bookkeeping
        # rows). Whatever the report lists, prune keeps; whatever it leaves out among
        # the candidate sites, prune removes. Both answers come from shipped code.
        empty = self.site("empty-site")
        bookkept = self.site("bookkept-site")
        self.bookkeeping(bookkept)
        by_context = self.site("context-site")
        self.config_context(by_context, name="cc-2")
        by_policy = self.site("policy-site")
        self.validation_policy(by_policy, name="policy-2")
        by_journal = self.site("journal-site")
        self.journal(by_journal)
        by_prefix = self.site("prefix-site")
        Prefix.objects.create(prefix="10.8.0.0/24", scope=by_prefix, status="active")
        candidates = {
            site.pk
            for site in (
                self.old_site,
                empty,
                bookkept,
                by_context,
                by_policy,
                by_journal,
                by_prefix,
            )
        }

        listed = {site["pk"] for site in self.report()["sites"]}
        self.prune()
        remaining = set(
            Site.objects.filter(pk__in=candidates).values_list("pk", flat=True)
        )

        self.assertEqual(remaining, listed)
        self.assertEqual(
            listed, {by_context.pk, by_policy.pk, by_journal.pk, by_prefix.pk}
        )
