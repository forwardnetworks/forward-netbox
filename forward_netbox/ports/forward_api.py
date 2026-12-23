# The port the use cases, the API views and the commands call to reach the Forward client, so
# they import no adapter.
#
# The implementation is the client's facade module, registered at start-up from
# `forward_netbox/__init__.py`. Each function here looks its operation up on the registered
# implementation when it is called and hands it every argument unchanged, so a test that
# replaces a function on the facade still changes what runs. An empty registry refuses: it
# does not look for the facade itself. The constants are the domain's, re-exported.
from typing import Any
from typing import Protocol

from ..defaults import DEFAULT_FORWARD_API_TIMEOUT_SECONDS  # noqa: F401 - re-exported
from ..defaults import (  # noqa: F401 - re-exported
    DEFAULT_FORWARD_SAAS_API_REQUESTS_PER_MINUTE,
)
from ..defaults import DEFAULT_NQE_PAGE_SIZE  # noqa: F401 - re-exported
from ..defaults import DEFAULT_QUERY_FETCH_CONCURRENCY  # noqa: F401 - re-exported
from ..defaults import (  # noqa: F401 - re-exported
    FORWARD_SAAS_API_HARD_BLOCK_REQUESTS_PER_MINUTE,
)
from ..defaults import LATEST_COLLECTED_SNAPSHOT  # noqa: F401 - re-exported
from ..defaults import LATEST_PROCESSED_SNAPSHOT  # noqa: F401 - re-exported
from ..defaults import MAX_FORWARD_API_REQUESTS_PER_MINUTE  # noqa: F401 - re-exported
from ..defaults import MAX_NQE_ASYNC_MAX_POLLS  # noqa: F401 - re-exported
from ..defaults import MAX_NQE_ASYNC_POLL_INTERVAL_SECONDS  # noqa: F401 - re-exported
from ..defaults import MAX_NQE_FETCH_ALL_MAX_PAGES  # noqa: F401 - re-exported
from ..defaults import (  # noqa: F401 - re-exported
    MAX_NQE_IDENTICAL_FULL_PAGE_STREAK_LIMIT,
)
from ..defaults import MAX_NQE_PAGE_SIZE  # noqa: F401 - re-exported
from ..defaults import MAX_QUERY_FETCH_CONCURRENCY  # noqa: F401 - re-exported
from ..defaults import NETWORK_MAPS_ERROR  # noqa: F401 - re-exported
from ..defaults import NETWORK_MAPS_OK  # noqa: F401 - re-exported


class ForwardApiNotRegistered(RuntimeError):
    """No Forward client implementation was registered."""


class ForwardApi(Protocol):
    def ForwardClient(self, source, **kwargs) -> Any:  # noqa: N802 - the facade's name
        """Build a client for a Forward source."""
        raise NotImplementedError

    def add_org_nqe_query(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def build_device_tag_scope_where(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def build_endpoint_device_eligibility_where(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def build_endpoint_tag_scope_where(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def commit_org_nqe_queries(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def edit_org_nqe_query(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def get_classic_device_collection(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def get_committed_nqe_query(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def get_configured_device_tags(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def get_device_management_ips(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def get_device_mgmt_tags(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def get_latest_collected_snapshot_id(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def get_latest_processed_snapshot(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def get_latest_processed_snapshot_id(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def get_network_maps(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def get_networks(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def get_nqe_query_history(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def get_nqe_repository_query_index(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def get_snapshot_data_file_hashes(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def get_snapshot_metrics(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def get_snapshots(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def has_nqe_library_write_permission(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def resolve_nqe_query_reference(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def run_nqe_diff(self, *args, **kwargs) -> Any:
        raise NotImplementedError

    def run_nqe_query(self, *args, **kwargs) -> Any:
        raise NotImplementedError


_registered = None


def register(implementation) -> None:
    """Make `implementation` what `get()` returns, replacing any earlier one."""
    global _registered
    _registered = implementation


def clear() -> None:
    global _registered
    _registered = None


def get() -> ForwardApi:
    if _registered is None:
        raise ForwardApiNotRegistered("no Forward client implementation is registered")
    return _registered


def forward_client(source, **kwargs):
    return get().ForwardClient(source, **kwargs)


def add_org_nqe_query(*args, **kwargs):
    return get().add_org_nqe_query(*args, **kwargs)


def build_device_tag_scope_where(*args, **kwargs):
    return get().build_device_tag_scope_where(*args, **kwargs)


def build_endpoint_device_eligibility_where(*args, **kwargs):
    return get().build_endpoint_device_eligibility_where(*args, **kwargs)


def build_endpoint_tag_scope_where(*args, **kwargs):
    return get().build_endpoint_tag_scope_where(*args, **kwargs)


def commit_org_nqe_queries(*args, **kwargs):
    return get().commit_org_nqe_queries(*args, **kwargs)


def edit_org_nqe_query(*args, **kwargs):
    return get().edit_org_nqe_query(*args, **kwargs)


def get_classic_device_collection(*args, **kwargs):
    return get().get_classic_device_collection(*args, **kwargs)


def get_committed_nqe_query(*args, **kwargs):
    return get().get_committed_nqe_query(*args, **kwargs)


def get_configured_device_tags(*args, **kwargs):
    return get().get_configured_device_tags(*args, **kwargs)


def get_device_management_ips(*args, **kwargs):
    return get().get_device_management_ips(*args, **kwargs)


def get_device_mgmt_tags(*args, **kwargs):
    return get().get_device_mgmt_tags(*args, **kwargs)


def get_latest_collected_snapshot_id(*args, **kwargs):
    return get().get_latest_collected_snapshot_id(*args, **kwargs)


def get_latest_processed_snapshot(*args, **kwargs):
    return get().get_latest_processed_snapshot(*args, **kwargs)


def get_latest_processed_snapshot_id(*args, **kwargs):
    return get().get_latest_processed_snapshot_id(*args, **kwargs)


def get_network_maps(*args, **kwargs):
    return get().get_network_maps(*args, **kwargs)


def get_networks(*args, **kwargs):
    return get().get_networks(*args, **kwargs)


def get_nqe_query_history(*args, **kwargs):
    return get().get_nqe_query_history(*args, **kwargs)


def get_nqe_repository_query_index(*args, **kwargs):
    return get().get_nqe_repository_query_index(*args, **kwargs)


def get_snapshot_data_file_hashes(*args, **kwargs):
    return get().get_snapshot_data_file_hashes(*args, **kwargs)


def get_snapshot_metrics(*args, **kwargs):
    return get().get_snapshot_metrics(*args, **kwargs)


def get_snapshots(*args, **kwargs):
    return get().get_snapshots(*args, **kwargs)


def has_nqe_library_write_permission(*args, **kwargs):
    return get().has_nqe_library_write_permission(*args, **kwargs)


def resolve_nqe_query_reference(*args, **kwargs):
    return get().resolve_nqe_query_reference(*args, **kwargs)


def run_nqe_diff(*args, **kwargs):
    return get().run_nqe_diff(*args, **kwargs)


def run_nqe_query(*args, **kwargs):
    return get().run_nqe_query(*args, **kwargs)
