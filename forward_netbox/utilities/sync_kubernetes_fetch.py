# The Kubernetes step of a run: Forward read, NetBox compared.
#
# Runs on an ordinary whole-network fetch with the source's `sync_kubernetes`
# switch on (never on a shard re-fetch or a complete-result audit):
#
#   1. `forward_kubernetes_nodes.nqe` once, unsharded, in one result (§3);
#   2. the three node files of each recognised node, through the device files
#      API, pinned to the run's snapshot (§8). A read that fails is counted and
#      what depends on it is left unmeasured; it never fails the run;
#   3. the plan (`sync_kubernetes.plan_kubernetes`), compared with NetBox: an
#      object a person or another sync owns under the same key is held and
#      counted, never written (§10); this sync's own prefixes and addresses
#      Forward no longer reports are removed only from a measured cluster,
#      behind the shared brakes, and never when a person attached something
#      (§11).
#
# The rows ride the `virtualization.cluster` workload with a `kind` starting
# `kubernetes-` (`sync_kubernetes_apply`), applied after the device sync's
# devices in the same branch. They are not Forward map rows: they add no model
# result and take no part in the durable workload state, so a run without
# them never reads their absence as a removal. The run's summary is stored at
# `ingestion.snapshot_info["kubernetes"]`.
import time

from rq.timeouts import JobTimeoutException

from ..ports.device_files import get_device_file
from ..ports.forward_api import run_nqe_query
from .diagnostics import failure_reason
from .kubernetes_ownership import carries_any_kubernetes_tag
from .kubernetes_ownership import owned_by_sync
from .kubernetes_ownership import owned_queryset
from .query_registry import read_compiled_builtin_query_source
from .sync_kubernetes import ADDRESS_MODEL
from .sync_kubernetes import KUBERNETES_NODES_QUERY
from .sync_kubernetes import NODE_FILES
from .sync_kubernetes import plan_kubernetes
from .sync_kubernetes import plan_kubernetes_removals
from .sync_kubernetes import PREFIX_MODEL
from .sync_kubernetes import recognise_nodes
from .sync_kubernetes_apply import ADDRESS_KIND
from .sync_kubernetes_apply import CLUSTER_KIND
from .sync_kubernetes_apply import holds_kubernetes_person_objects
from .sync_kubernetes_apply import NODE_KIND
from .sync_kubernetes_apply import PREFIX_KIND
from .sync_kubernetes_apply import VRF_KIND

KUBERNETES_WORKLOAD_MODEL = "virtualization.cluster"
KUBERNETES_QUERY_NAME = "Forward Kubernetes Nodes"
_VRF_PREFIX = "k8s-"


def kubernetes_failed_summary(reason):
    return {"result": f"failed: {reason}"}


def read_node_files(client, network_id, snapshot_id, names):
    """``{node: {file: text or None}}`` and the number of reads that failed."""
    files = {}
    failures = 0
    for name in sorted(names):
        node_files = files.setdefault(name, {})
        for file_name in NODE_FILES:
            try:
                node_files[file_name] = get_device_file(
                    client, network_id, name, file_name, snapshot_id=snapshot_id
                )
            except JobTimeoutException:
                raise
            except Exception:  # noqa: BLE001 - counted, never fails the run
                node_files[file_name] = None
                failures += 1
    return files, failures


def _one(model, **filters):
    matches = list(model.objects.filter(**filters).order_by("pk")[:2])
    if len(matches) > 1:
        return "ambiguous"
    return matches[0] if matches else None


def _state(obj, sync_id):
    """ "new", "owned" or "held" for the object under a key (None: no object)."""
    if obj is None:
        return "new"
    if obj == "ambiguous" or not owned_by_sync(obj, sync_id):
        return "held"
    return "owned"


def _node_held(device, sync_id):
    if device is None:
        return False
    if device == "ambiguous":
        return True
    if owned_by_sync(device, sync_id):
        return False
    return device.cluster_id is not None or carries_any_kubernetes_tag(device)


def kubernetes_changes(plan, *, sync_id):
    """``(upserts, deletes, counts)`` for this sync, against NetBox now."""
    from dcim.models import Device
    from ipam.models import IPAddress
    from ipam.models import Prefix
    from ipam.models import VRF
    from virtualization.models import Cluster

    counts = {"held": 0, "nodes_not_seen": 0, "removals_held": 0, "removals": 0}
    upserts = []
    held_clusters = set()
    held_vrfs = set()
    for cp in plan["clusters"]:
        if _state(_one(Cluster, name=cp), sync_id) == "held":
            held_clusters.add(cp)
            counts["held"] += 1
            continue
        upserts.append({"kind": CLUSTER_KIND, "name": cp})
    for vrf in plan["vrfs"]:
        if _state(_one(VRF, name=vrf), sync_id) == "held":
            held_vrfs.add(vrf)
            counts["held"] += 1
            continue
        upserts.append({"kind": VRF_KIND, "name": vrf})
    for name in sorted(plan["nodes"]):
        node = plan["nodes"][name]
        if node["cluster"] in held_clusters or _node_held(
            _one(Device, name__iexact=name), sync_id
        ):
            counts["held"] += 1
            continue
        row = {"kind": NODE_KIND, "name": name, "cluster": node["cluster"]}
        if node.get("role"):
            row["role"] = node["role"]
        upserts.append(row)
    for item in plan["prefixes"]:
        vrf = VRF.objects.filter(name=item["vrf"]).first()
        existing = (
            _one(Prefix, prefix=item["prefix"], vrf=vrf) if vrf is not None else None
        )
        if item["vrf"] in held_vrfs or _state(existing, sync_id) == "held":
            counts["held"] += 1
            continue
        upserts.append(
            {"kind": PREFIX_KIND, "name": item["prefix"], "vrf": item["vrf"]}
        )
    for item in plan["addresses"]:
        vrf = VRF.objects.filter(name=item["vrf"]).first()
        existing = (
            _one(IPAddress, address=item["address"], vrf=vrf)
            if vrf is not None
            else None
        )
        if item["vrf"] in held_vrfs or _state(existing, sync_id) == "held":
            counts["held"] += 1
            continue
        upserts.append(
            {
                "kind": ADDRESS_KIND,
                "name": item["address"],
                "vrf": item["vrf"],
                "description": item.get("description") or "",
            }
        )

    # A node this sync placed that no recognised node names this run keeps its
    # cluster and role: absence is not evidence (§4).
    owned_nodes = owned_queryset(Device.objects.all(), sync_id).values_list(
        "name", flat=True
    )
    recognised = {name.lower() for name in plan["nodes"]}
    counts["nodes_not_seen"] = sum(
        1 for name in owned_nodes if str(name).lower() not in recognised
    )

    # Every owned prefix and address of every cluster goes to the planner in
    # one call, so its sync-wide brake sees the whole estate: many small
    # clusters, each under the per-group minimum, cannot together remove most
    # of what the sync owns (§11).
    owned = []
    for model, queryset, field, kind in (
        (PREFIX_MODEL, Prefix.objects.all(), "prefix", PREFIX_KIND),
        (ADDRESS_MODEL, IPAddress.objects.all(), "address", ADDRESS_KIND),
    ):
        for obj in (
            owned_queryset(queryset, sync_id)
            .filter(vrf__name__startswith=_VRF_PREFIX)
            .select_related("vrf")
            .distinct()
        ):
            owned.append(
                {
                    "model": model,
                    "cluster": obj.vrf.name[len(_VRF_PREFIX) :],
                    "key": str(getattr(obj, field)),
                    "kind": kind,
                    "obj": obj,
                }
            )
    result = plan_kubernetes_removals(owned, plan=plan)
    counts["removals_held"] += result["held"] + result["refused"]
    deletes = []
    for item in result["remove_items"]:
        obj = item["obj"]
        if holds_kubernetes_person_objects(obj):
            counts["removals_held"] += 1
            continue
        deletes.append({"kind": item["kind"], "name": item["key"], "vrf": obj.vrf.name})
    counts["removals"] = len(deletes)
    return upserts, deletes, counts


def kubernetes_summary(plan, upserts, deletes, counts, *, recognised):
    return {
        "result": "complete",
        "clusters": len(plan["clusters"]),
        "nodes_recognised": len(plan["nodes"]),
        "nodes_unmatched": len(recognised["unmatched"]),
        "nodes_uncollected": len(recognised["uncollected"]),
        "nodes_not_seen": counts["nodes_not_seen"],
        "held": counts["held"],
        "load_balancer_on_node_address": plan["counts"][
            "load_balancer_on_node_address"
        ],
        "file_failures": plan["counts"]["file_failures"],
        "unmeasured": list(plan["unmeasured"]),
        "rows": len(upserts),
        "removals": len(deletes),
        "removals_held": counts["removals_held"],
    }


def fetch_kubernetes(fetcher, context, *, published_older=False):
    """``(upserts, deletes, summary)``, or None when the step failed.

    The summary is stored on ``context.snapshot_info["kubernetes"]`` either way.
    """
    started = time.monotonic()
    try:
        node_rows = list(
            run_nqe_query(
                fetcher.client,
                query=read_compiled_builtin_query_source(KUBERNETES_NODES_QUERY),
                network_id=context.network_id,
                snapshot_id=context.snapshot_id,
                fetch_all=True,
            )
            or []
        )
    except JobTimeoutException:
        raise
    except Exception as exc:  # noqa: BLE001 - the step fails, the run does not
        context.snapshot_info["kubernetes"] = kubernetes_failed_summary(
            failure_reason(exc) or "unrecognized-fetch-failure"
        )
        fetcher.logger.log_warning(
            "The Kubernetes sync could not run its nodes query. Nothing "
            "Kubernetes is written or removed this run.",
            obj=fetcher.sync,
        )
        return None
    recognised = recognise_nodes(node_rows)
    files, _failures = read_node_files(
        fetcher.client,
        context.network_id,
        context.snapshot_id,
        recognised["nodes"],
    )
    plan = plan_kubernetes(enabled=True, node_rows=node_rows, files=files)
    upserts, deletes, counts = kubernetes_changes(plan, sync_id=fetcher.sync.pk)
    summary = kubernetes_summary(plan, upserts, deletes, counts, recognised=recognised)
    summary["published_queries_older"] = bool(published_older)
    summary["runtime_ms"] = round((time.monotonic() - started) * 1000, 2)
    context.snapshot_info["kubernetes"] = summary
    fetcher.logger.log_info(
        "Kubernetes sync plan: "
        + ", ".join(f"{key}={value}" for key, value in summary.items())
        + ".",
        obj=fetcher.sync,
    )
    return upserts, deletes, summary
