# The optional-plugin registry functions the use cases call. The implementation is
# registered at start-up by the composition root.
from typing import Any
from typing import Protocol

from ._slot import Slot


class PluginIntegrations(Protocol):
    def integration_capability(self, *args, **kwargs) -> Any:
        """`utilities.plugin_integrations.registry.integration_capability`."""
        raise NotImplementedError

    def integration_capability_summary(self, *args, **kwargs) -> Any:
        """`utilities.plugin_integrations.registry.integration_capability_summary`."""
        raise NotImplementedError

    def iter_integrations(self, *args, **kwargs) -> Any:
        """`utilities.plugin_integrations.registry.iter_integrations`."""
        raise NotImplementedError

    def optional_integration_for_model(self, *args, **kwargs) -> Any:
        """`utilities.plugin_integrations.registry.optional_integration_for_model`."""
        raise NotImplementedError


_slot = Slot("plugin-integrations")
register = _slot.register
clear = _slot.clear
get = _slot.get


def integration_capability(*args, **kwargs):
    """`utilities.plugin_integrations.registry.integration_capability`, through the registered implementation."""
    return get().integration_capability(*args, **kwargs)


def integration_capability_summary(*args, **kwargs):
    """`utilities.plugin_integrations.registry.integration_capability_summary`, through the registered implementation."""
    return get().integration_capability_summary(*args, **kwargs)


def iter_integrations(*args, **kwargs):
    """`utilities.plugin_integrations.registry.iter_integrations`, through the registered implementation."""
    return get().iter_integrations(*args, **kwargs)


def optional_integration_for_model(*args, **kwargs):
    """`utilities.plugin_integrations.registry.optional_integration_for_model`, through the registered implementation."""
    return get().optional_integration_for_model(*args, **kwargs)
