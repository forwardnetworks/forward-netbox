# The domain's Kubernetes pod-row rule, re-exported so the NetBox writer adapter reaches
# it through a port (the pattern of ports/interface_naming.py).
from ..utilities.kubernetes_pod_rows import without_kubernetes_pod_rows

__all__ = [
    "without_kubernetes_pod_rows",
]
