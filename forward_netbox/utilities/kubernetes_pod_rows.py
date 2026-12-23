# The Kubernetes pod rule on the apply paths.
#
# Every shipped device-keyed query selects a boolean `kubernetes_pod` column,
# computed by the shared NQE tests `isKubernetesPod` and `isKubernetesPodLink`
# (queries/netbox_utilities.nqe). A flagged row is a Kubernetes pod device, a
# row on a pod's interfaces, a node's pod-link interface or what sits on one,
# or a cable with such an end. Flagged rows are never written: they are skipped
# here, in `ForwardApplyEngine` and in the first-sync fast baseline
# (`branch_lifecycle.run_item_direct_to_main`, whose direct loaders bypass the
# engine), and counted with the reason "Kubernetes pod". They are never dropped from a fetch,
# so row counts, the row-shrink guard and every removal producer see them as
# present: a flagged row is never absent and never the cause of a delete.
#
# A row without the column (a published copy older than the shipped query) is
# read as not flagged and applied as before. The rule holds whether or not the
# source's `sync_kubernetes` switch is on.
KUBERNETES_POD_COLUMN = "kubernetes_pod"
KUBERNETES_POD_SKIP_REASON = "kubernetes-pod"

# The shared pod test, for the plugin's inline queries that do not import
# `netbox_utilities` (Scope Reconciliation's census). Kept equal to the body of
# `isKubernetesPod` in queries/netbox_utilities.nqe.
KUBERNETES_POD_NQE = """isKubernetesPod(device: Device) =
  device.platform.vendor == Vendor.UNKNOWN
  && device.platform.deviceType == DeviceType.OTHER
  && length(device.interfaces) == 2
  && any(foreach pod_interface in device.interfaces select pod_interface.name == "node_port")
  && any(foreach pod_interface in device.interfaces select pod_interface.name == "containers_port");
"""


def is_kubernetes_pod_row(row) -> bool:
    """Whether a fetched row is flagged as a Kubernetes pod row."""
    if not isinstance(row, dict):
        return False
    value = row.get(KUBERNETES_POD_COLUMN)
    return value is True or (isinstance(value, str) and value.lower() == "true")


def _row_label(row):
    for field in ("name", "device", "address", "mac"):
        value = row.get(field)
        if value:
            return str(value)
    return "row"


def without_kubernetes_pod_rows(runner, model_string, rows):
    """The rows to apply: flagged rows skipped and counted, the column removed.

    Each flagged row is counted once on the runner with the reason
    `kubernetes-pod` ("Kubernetes pod"), as a skip, never a failure. The column
    is taken off the rows that are applied, so no adapter sees a field it does
    not know.
    """
    kept = []
    for row in rows or ():
        if not isinstance(row, dict):
            kept.append(row)
            continue
        if is_kubernetes_pod_row(row):
            record = getattr(runner, "_record_aggregated_skip_warning", None)
            if record is not None:
                record(
                    model_string=model_string,
                    reason=KUBERNETES_POD_SKIP_REASON,
                    warning_message=(
                        f"Skipping {model_string} `{_row_label(row)}`: a Kubernetes "
                        "pod, or a node interface linked to one (Kubernetes pod). "
                        "Pods are never written to NetBox."
                    ),
                    sample=_row_label(row),
                )
            continue
        if KUBERNETES_POD_COLUMN in row:
            row = {
                key: value for key, value in row.items() if key != KUBERNETES_POD_COLUMN
            }
        kept.append(row)
    return kept
