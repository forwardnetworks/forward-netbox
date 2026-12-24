# The runtime the raw-SQL engines were validated on, for tests that need it.
#
# On NetBox 4.8 the COPY/SQL apply engine, the set-based merge and the
# fast baseline load stay gated off, because they were validated on NetBox 4.7 / Branching 1.2 and
# nobody has run them on 4.8. Their decision logic is still tested, against the runtime they
# name; `validated_runtime` presents that runtime to the version probes, never touching the code
# under test. A test that runs the engine's SQL on the real database cannot do that: it is
# skipped on any other runtime, with `ENGINE_SQL_SKIP_REASON`, until a release re-validates it.
import unittest
from contextlib import contextmanager
from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import patch

from django.conf import settings

from forward_netbox.ports.version_series import series_matches
from forward_netbox.utilities.validated_runtime import VALIDATED_BRANCHING_SERIES
from forward_netbox.utilities.validated_runtime import VALIDATED_NETBOX_SERIES
from forward_netbox.utilities.validated_runtime import VALIDATED_OPTIONAL_DISTRIBUTIONS

ENGINE_SQL_SKIP_REASON = "the raw-SQL engines are validated on NetBox 4.7 only"

OPTIONAL_PLUGINS_ABSENT_SKIP_REASON = (
    "netbox-validity cannot load on NetBox 4.8 and is absent from the runtime"
)


def _release_version():
    release = getattr(settings, "RELEASE", None)
    return str(
        getattr(release, "version", None) or getattr(settings, "VERSION", "") or ""
    )


def runs_on_validated_netbox():
    return series_matches(_release_version(), VALIDATED_NETBOX_SERIES)


skip_unless_engines_validated = unittest.skipUnless(
    runs_on_validated_netbox(), ENGINE_SQL_SKIP_REASON
)


def _validated_distribution_version(distribution):
    if distribution == "netboxlabs-netbox-branching":
        return f"{VALIDATED_BRANCHING_SERIES}.0"
    versions = VALIDATED_OPTIONAL_DISTRIBUTIONS.get(distribution)
    return sorted(versions)[-1] if versions else None


@contextmanager
def validated_runtime():
    """NetBox, Branching and the optional distributions read as the validated versions."""
    with ExitStack() as stack:
        stack.enter_context(
            patch(
                "django.conf.settings.RELEASE",
                SimpleNamespace(version=f"{VALIDATED_NETBOX_SERIES}.0"),
                create=True,
            )
        )
        for target in (
            "forward_netbox.utilities.fast_baseline._distribution_version",
            "forward_netbox.utilities.apply_engine_decision._installed_distribution_version",
            "forward_netbox.utilities.merge_set_based._installed_distribution_version",
        ):
            stack.enter_context(patch(target, _validated_distribution_version))
        yield
