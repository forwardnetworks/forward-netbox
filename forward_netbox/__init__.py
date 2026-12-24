from netbox.plugins import PluginConfig

# The netbox-branching release series each NetBox series loads against. Declared with
# min_version and max_version below; a NetBox series not listed here is refused.
BRANCHING_SERIES_BY_NETBOX = {"4.7": "1.2", "4.8": "1.3"}


class NetboxForwardConfig(PluginConfig):
    name = "forward_netbox"
    verbose_name = "Forward"
    description = "Sync Forward data into NetBox using built-in NQE queries."
    version = "26.12.0"
    author = "Craig Johnson"
    author_email = "craigjohnson@forwardnetworks.com"
    base_url = "forward"
    min_version = "4.7.0"
    max_version = "4.8.99"
    graphql_schema = "graphql.schema.schema"
    # Show the Forward Network Maps panel on Site pages (one cached, short
    # timeout read per source); set False where the Forward login has no maps
    # access or the pages should not call Forward at all.
    default_settings = {"network_maps_panel": True}

    def ready(self):
        super().ready()
        _register_model_hooks()
        _register_job_timeouts()
        from . import signals  # noqa: F401
        from .change_control.branch_gate import register_branch_gate
        from .change_control.events import register_event_types

        from django.db.models.signals import pre_migrate

        from .utilities.device_guard_triggers import rebuild_before_migrate

        pre_migrate.connect(
            rebuild_before_migrate,
            dispatch_uid="forward_netbox_rebuild_device_guards",
        )
        _check_runtime_dependencies()
        register_branch_gate()
        register_event_types()
        _register_job_dispatch()
        _register_web_jobs()
        _register_credentials()
        _register_forward_api()
        _register_device_files()
        _register_kubernetes_ownership()
        _register_filter_sets()
        _register_writer_ports()
        _register_change_control_ports()
        _register_change_workflow_port()
        # Last: it imports the views, which should find every other port registered.
        _register_web_filter_sets()
        _register_job_result_urls()


def _register_model_hooks():
    """Give the models the code they call when the framework asks them to delete, save or clean."""
    from . import model_hooks
    from .hook_wiring import MODEL_GROUPS
    from .hook_wiring import MODEL_HOOKS

    model_hooks.register(MODEL_HOOKS)
    for name, implementation in MODEL_GROUPS.items():
        model_hooks.register_group(name, implementation)


def _register_job_result_urls():
    """Link finished jobs to the page that shows their result."""
    from .views import register_job_result_urls

    register_job_result_urls()


def _register_job_timeouts():
    """Give the domain the job queue's timeout exception; it never imports the queue."""
    from rq.timeouts import JobTimeoutException

    from . import job_timeouts

    job_timeouts.register(JobTimeoutException)


def _register_job_dispatch():
    """Give the use cases their job-dispatch port; they never import the job module."""
    from .jobs import JOB_DISPATCH
    from .ports import job_dispatch

    job_dispatch.register(JOB_DISPATCH)


def _register_web_jobs():
    """Give the web pages the jobs they queue; they never import the job module."""
    from .web_jobs_wiring import WEB_JOBS
    from .ports import web_jobs

    web_jobs.register(WEB_JOBS)


def _register_credentials():
    """Give the Forward client its credential port; it never imports the crypto module."""
    from .ports import credentials as credentials_port
    from .utilities import crypto

    credentials_port.register(crypto)


def _register_forward_api():
    """Give the use cases their Forward client port; they never import the client."""
    from .ports import forward_api as forward_api_port
    from .utilities import forward_api

    forward_api_port.register(forward_api)


def _register_device_files():
    """Give the Kubernetes step its device-file port; it never imports the client."""
    from .ports import device_files
    from .utilities import forward_api

    device_files.register(forward_api)


def _register_kubernetes_ownership():
    """Give the NetBox writers the Kubernetes ownership read; they never import the use case."""
    from .ports import kubernetes_ownership as kubernetes_ownership_port
    from .utilities import kubernetes_ownership

    kubernetes_ownership_port.register(kubernetes_ownership)


def _register_web_filter_sets():
    """Give the web views their filter sets; views.py names none."""
    from .web_filter_set_wiring import bind_web_filter_sets

    bind_web_filter_sets()


def _register_filter_sets():
    """Give the REST view sets their filter sets; the API modules name none."""
    from .filter_set_wiring import bind_filter_sets

    bind_filter_sets()


def _register_writer_ports():
    """Give the use cases and the merge engine slice 5's ports."""
    from .writer_wiring import register_writer_ports

    register_writer_ports()


def _register_change_control_ports():
    """Give the change-control use cases and adapters their ports; neither imports the other."""
    from .change_control_wiring import CHANGE_CONTROL_SERVICES
    from .change_control_wiring import FORWARD_WORKSPACE
    from .ports import change_control
    from .ports import forward_workspace

    change_control.register(CHANGE_CONTROL_SERVICES)
    forward_workspace.register(FORWARD_WORKSPACE)


def _check_runtime_dependencies():
    """Fail startup when the exact Branching runtime contract is unavailable."""
    import logging

    from django.core.exceptions import ImproperlyConfigured

    from .utilities.version_series import series_matches

    log = logging.getLogger("forward_netbox")
    # A release series, not an exact version. This was `== "1.1.1"` and raised
    # ImproperlyConfigured, so a Branching patch upgrade stopped the plugin
    # loading at all — the same hard block `max_version` imposed for NetBox
    # patches. Behaviour we actually depend on is checked per engine against the
    # live runtime, not inferred from a version string.
    netbox_version = _netbox_version()
    netbox_series = ".".join(netbox_version.split(".")[:2])
    required_series = BRANCHING_SERIES_BY_NETBOX.get(netbox_series)
    if required_series is None:
        raise ImproperlyConfigured(
            f"forward_netbox does not support NetBox {netbox_version}."
        )
    label = "netbox_branching"

    try:
        import netbox_branching  # noqa: F401
    except ImportError as exc:
        raise ImproperlyConfigured(
            "forward_netbox requires netboxlabs-netbox-branching "
            f"{required_series}.x and the `netbox_branching` plugin must be "
            "enabled."
        ) from exc

    resolved = _resolved_branching_version()
    if not series_matches(resolved, required_series):
        raise ImproperlyConfigured(
            "forward_netbox requires netboxlabs-netbox-branching "
            f"{required_series}.x; found {resolved or 'no package metadata'}."
        )
    log.info("forward_netbox runtime dependency %s==%s", label, resolved)


def _netbox_version():
    """Return the running NetBox version, without any pre-release suffix."""
    from utilities.release import load_release_data

    return str(load_release_data().version)


def _resolved_branching_version():
    """Return the supported distribution version, or ``None`` when absent."""
    from importlib.metadata import PackageNotFoundError
    from importlib.metadata import version

    try:
        return version("netboxlabs-netbox-branching")
    except PackageNotFoundError:
        return None


def _register_change_workflow_port():
    """Give the change page, the change API and the branch page the code behind their port."""
    from .change_workflow_wiring import CHANGE_WORKFLOW
    from .ports import change_workflow

    change_workflow.register(CHANGE_WORKFLOW)


config = NetboxForwardConfig
