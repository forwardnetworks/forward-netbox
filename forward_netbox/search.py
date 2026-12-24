# Global search indexes (NetBox imports this module when the plugin loads). Only
# user-facing configuration and change records are indexed; no credential, parameter
# or collected value is. Search results are limited by object view permission.
from netbox.search import register_search
from netbox.search import SearchIndex

from .ports.models import ForwardChange
from .ports.models import ForwardChangePolicy
from .ports.models import ForwardChangeValidationPolicy
from .ports.models import ForwardDriftPolicy
from .ports.models import ForwardNQEMap
from .ports.models import ForwardSource
from .ports.models import ForwardSync


@register_search
class ForwardSourceIndex(SearchIndex):
    model = ForwardSource
    fields = (
        ("name", 100),
        ("url", 300),
        ("description", 500),
        ("comments", 5000),
    )
    display_attrs = ("type", "status", "description")


@register_search
class ForwardSyncIndex(SearchIndex):
    model = ForwardSync
    fields = (("name", 100),)
    display_attrs = ("source", "status")


@register_search
class ForwardNQEMapIndex(SearchIndex):
    model = ForwardNQEMap
    fields = (
        ("name", 100),
        ("query_path", 300),
        ("query_id", 300),
    )
    display_attrs = ("netbox_model", "enabled")


@register_search
class ForwardDriftPolicyIndex(SearchIndex):
    model = ForwardDriftPolicy
    fields = (("name", 100),)
    display_attrs = ("enabled", "baseline_mode")


@register_search
class ForwardChangeIndex(SearchIndex):
    model = ForwardChange
    fields = (
        ("title", 100),
        ("ref", 100),
        ("summary", 500),
        ("description", 500),
        ("comments", 5000),
    )
    display_attrs = ("ref", "state", "verdict", "source")


@register_search
class ForwardChangePolicyIndex(SearchIndex):
    model = ForwardChangePolicy
    fields = (
        ("name", 100),
        ("description", 500),
        ("comments", 5000),
    )
    display_attrs = ("enabled", "description")


@register_search
class ForwardChangeValidationPolicyIndex(SearchIndex):
    model = ForwardChangeValidationPolicy
    fields = (
        ("name", 100),
        ("description", 500),
        ("comments", 5000),
    )
    display_attrs = ("enabled", "description")
