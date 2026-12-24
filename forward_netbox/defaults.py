# Plain values the models use as defaults and comparisons. They live in the domain so the
# models need nothing from the use-case or adapter layers to name them.
DEFAULT_MAX_CHANGES_PER_STAGING_ITEM = 10000
LATEST_PROCESSED_SNAPSHOT = "latestProcessed"
# How far a model's row count may fall below the last successful ingestion
# before the run is refused. Deliberately loose: the guard exists to stop a
# silent collapse, not to audit ordinary churn. On a multi-thousand-device
# estate the routine causes of shrinkage - a decommissioned rack, a handful of
# devices Forward failed to collect, one retired site - move the count by single
# digit percentages, while the failure this stands in front of (a narrowed
# `where` clause on an unpinned query head, or an emptied collection region) is
# a step change of tens of percent. A tighter default would fire on ordinary
# weeks, and a guard that fires on ordinary weeks gets turned off.
DEFAULT_MAX_ROW_SHRINK_PERCENT = 30
# The Forward client's limits, selectors and states that use cases and forms name. Their
# values do not change; the client's modules import them through `ports/defaults.py`.
DEFAULT_FORWARD_API_TIMEOUT_SECONDS = 1200
MAX_NQE_PAGE_SIZE = 10000
DEFAULT_NQE_PAGE_SIZE = 10000
DEFAULT_NQE_FETCH_ALL_MAX_PAGES = 5000
MAX_NQE_FETCH_ALL_MAX_PAGES = 200000
DEFAULT_NQE_IDENTICAL_FULL_PAGE_STREAK_LIMIT = 25
MAX_NQE_IDENTICAL_FULL_PAGE_STREAK_LIMIT = 1000
DEFAULT_FORWARD_API_REQUESTS_PER_MINUTE = 0
DEFAULT_FORWARD_SAAS_API_REQUESTS_PER_MINUTE = 1800
FORWARD_SAAS_API_HARD_BLOCK_REQUESTS_PER_MINUTE = 2000
MAX_FORWARD_API_REQUESTS_PER_MINUTE = 60000
# Exponential async polling starts at 0.1s, preserving fast-query latency, and
# uses this value only as the slow-query plateau. At the default 1200-poll
# budget, a 5s ceiling permits about 100 minutes before the poll-count guard;
# an enabled per-workload deadline remains the authoritative wall-clock guard.
DEFAULT_NQE_ASYNC_POLL_INTERVAL_SECONDS = 5.0
DEFAULT_NQE_ASYNC_MAX_POLLS = 1200
MAX_NQE_ASYNC_POLL_INTERVAL_SECONDS = 60.0
MAX_NQE_ASYNC_MAX_POLLS = 10000
LATEST_COLLECTED_SNAPSHOT = "latestCollected"
DEFAULT_QUERY_FETCH_CONCURRENCY = 10
MAX_QUERY_FETCH_CONCURRENCY = 16
DEFAULT_QUERY_DIAGNOSTICS_ENABLED = True
NETWORK_MAPS_OK = "ok"
NETWORK_MAPS_REFUSED = "refused"
NETWORK_MAPS_ERROR = "error"
