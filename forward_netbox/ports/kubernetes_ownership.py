# The Kubernetes step's ownership read the NetBox writers call: which node devices' role
# the step owns (one writer per field). The writers call this function and import no use
# case; the implementation is registered at start-up by the composition root, and an
# empty slot refuses.
from typing import Any
from typing import Protocol

from ._slot import Slot


class KubernetesOwnership(Protocol):
    def kubernetes_node_role_ids(self, names) -> Any:
        """`utilities.kubernetes_ownership.kubernetes_node_role_ids`."""
        raise NotImplementedError


_slot = Slot("kubernetes-ownership")
register = _slot.register
clear = _slot.clear
get = _slot.get


def kubernetes_node_role_ids(names):
    """`utilities.kubernetes_ownership.kubernetes_node_role_ids`, through the registered implementation."""
    return get().kubernetes_node_role_ids(names)
