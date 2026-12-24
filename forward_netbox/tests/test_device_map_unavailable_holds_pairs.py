# A duplicate device pair is merged (the newer copy deleted) only on the proof of
# a complete device map. When one of the sync's device maps did not answer, the
# map's rows are only part of Forward's answer, and the stored report says so
# (`forward_site_source.available` False). Every pair is then held, with a reason
# an operator can read, instead of being proven from that part.
#
# The report is made by the real producer (the Scope Reconciliation job's work),
# with Forward faked at the client and the fetch, as in
# test_site_move_stored_scope_report; here the fetch returns rows and also reports
# one map failed.
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import patch

from dcim.models import Site

from forward_netbox.tests.test_site_move_stored_scope_report import (
    StoredScopeReportFixture,
)
from forward_netbox.utilities.scope_reconciliation import (
    site_relabel_held_by_reason,
)
from forward_netbox.utilities.scope_reconciliation import site_relabel_pairs


def _partly_failed_fetcher(rows):
    """One device map answered with ``rows``; another failed."""

    class _Fetcher:
        def __init__(self, sync, client, logger):
            self.model_results = []

        def resolve_context(self):
            return SimpleNamespace(snapshot_id="snap-1")

        def fetch_workloads(self, context, **kwargs):
            self.model_results = [
                SimpleNamespace(failure_count=0, failure_reason=""),
                SimpleNamespace(failure_count=1, failure_reason="query-failed"),
            ]
            return [SimpleNamespace(upsert_rows=list(rows))]

    return _Fetcher


class DuplicatePairNeedsACompleteDeviceMapTest(StoredScopeReportFixture):
    def setUp(self):
        super().setUp()
        self.stale = Site.objects.create(name="Stale Copy", slug="stale-copy")
        self.current = Site.objects.create(name="Current Copy", slug="current-copy")
        self.older = self.device("core-1", self.stale)
        self.newer = self.device("core-1", self.current)
        self.device("sw-1", self.live_site)
        self.located = [("core-1", "Current Copy"), ("sw-1", "Live Site")]
        self.mapped = [("core-1", self.current), ("sw-1", self.live_site)]

    one_map_fails = False

    @contextmanager
    def forward_faked(self, located, mapped, *, map_fails=False):
        with super().forward_faked(located, mapped, map_fails=map_fails):
            if not self.one_map_fails:
                yield
                return
            rows = [
                {"name": name, "site": site.name, "site_slug": site.slug}
                for name, site in mapped
            ]
            with patch(
                "forward_netbox.utilities.query_fetch.ForwardQueryFetcher",
                _partly_failed_fetcher(rows),
            ):
                yield

    def test_with_every_map_answering_the_pair_is_proven(self):
        # The setup does make a pair the proof accepts, so the hold below is
        # the map's doing.
        self.store_report(self.located, self.mapped)

        result = site_relabel_pairs(self.sync)

        self.assertEqual(
            [(pair["older_pk"], pair["newer_pk"]) for pair in result["pairs"]],
            [(self.older.pk, self.newer.pk)],
        )

    def test_with_one_map_failed_the_pair_is_held_with_a_reason(self):
        self.one_map_fails = True
        job = self.store_report(self.located, self.mapped)
        self.assertFalse(job.data["forward_site_source"]["available"])

        result = site_relabel_pairs(self.sync)

        self.assertEqual(result["pairs"], [])
        [held] = result["held"]
        self.assertEqual(set(held["members"]), {self.older.pk, self.newer.pk})
        # What the Scope page shows for it: the reason and what to do.
        [shown] = site_relabel_held_by_reason(result)
        self.assertEqual(shown["reason"], held["reason"])
        self.assertIn("device map", shown["remedy"])
        self.assertIn("did not answer", shown["remedy"])
