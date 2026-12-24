# Kubernetes nodes and clusters from Forward 26.12

## Goal

Operators who collect a Kubernetes cluster in Forward 26.12 get sane NetBox
results: pods never flood dcim as devices, and with the opt-in switch on, each
cluster becomes a NetBox cluster with its nodes assigned, plus node roles, a VRF
per cluster, pod-block prefixes and service IPs. Decision record:
the decision record.

## Constraints

- Forward has no Kubernetes NQE model in 26.12. All Kubernetes rows are vendor,
  OS and type UNKNOWN/OTHER; the cluster key is the control-plane source name in
  the device name prefix.
- The collected Kubernetes files are reachable only through the device files
  API, need VIEW_COLLECTED_FILES, and are Forward's generated tables, not a
  documented schema. Any failure there must leave the device sync untouched and
  the enrichment unmeasured.
- No service CIDR and no cluster name beyond the control-plane name: do not
  invent them.
- Destructive paths need an explicit allowlist; nothing is deleted on a partial
  or unmeasured result.
- Pod and service addresses overlap across clusters (k3s defaults 10.42/16 and
  10.43/16), so they live in a VRF per cluster, never the global table.

## Touched Surfaces

- Every device-keyed query (`forward_devices*.nqe`, interfaces, MACs, IP
  addresses, inferred cables): skip pod rows via a shared
  `isKubernetesPod` in `netbox_utilities`.
- `forward_netbox/queries/forward_kubernetes_nodes.nqe` (new): candidate rows
  with their interface names, model, kubelet version and collection result.
- `forward_netbox/utilities/forward_api.py`: device file list and download.
- `forward_netbox/utilities/sync_kubernetes*.py` (new): recognition, cluster
  and node apply, files enrichment.
- Source form, validator and apply path: `sync_kubernetes`.
- Support bundle: recognised clusters and nodes, skipped and unmeasured counts.
- Docs: user guide section and reference for the new query.

## Approach

Two slices, built against red tests bound to the accepted spec.

### Slices

1. **Slice 1, NQE only.** Pod rule in the device query; `sync_kubernetes`
   parameter; node recognition; cluster type, clusters and node cluster
   assignment.
2. **Slice 2, files API.** Node role, VRF per cluster, pod blocks as prefixes,
   service cluster and load-balancer IPs.

## Validation

- The the decision record spec verification (the gate), run through forge-ci.
- Fixtures from the lab snapshot's real rows and files (k3s, Calico VXLAN, two
  nodes, seventeen pods).
- Live: a sync against the lab network on the local stack, before and after
  turning the switch on.

## Rollback

- `sync_kubernetes` is off by default; turning it off stops all Kubernetes
  writes. Objects it made carry the `forward-kubernetes` tag and are removed by
  the step's own removal path, never by the ordinary cleanup.
- Reverting the release removes the pod column filter; pods would then reach
  the device path again, as in 3.0.x.

## Decision Log

- 2026-12-12: Craig: 26.12.0 ships Kubernetes from what Forward 26.12
  exposes, tested live on a Skyforge collection.
- 2026-12-12: pods are flagged in every device-keyed query and dropped at the
  apply, not filtered in NQE (ADR §1); catalogue queries filter them out.
- 2026-12-12: review of 6aab49b9..e0890ec0 fixed: the first-sync fast
  baseline skips and counts pod rows itself (its direct loaders bypass
  `ForwardApplyEngine`) and its row contract proves only applied rows; the
  inferred-cable flag reads both ends so the two emitted rows merge; the
  node-role lookup is chunked and case-insensitive and costs one EXISTS on an
  estate with no Kubernetes node; the docs list pods by `node_port`, not by the
  cluster prefix (which also matches nodes); the lab network id left a test.
- 2026-12-12: that fix broke S13 and S48 (CI at 17a49797). The release notes
  again give a device-list filter (`/dcim/devices/?device_type=<image device
  type>`, pod-only because a pod's device type is its container image) next to
  the `node_port` interface list; the card names the Kubernetes nodes query
  and says it always runs the shipped copy, as the code does.

- 2026-12-12: Craig chose to amend the ADR to the code: §11 brake per
  (cluster, model); §13 the nodes query always runs the shipped copy.
- 2026-12-12: an independent read of d30f6659: per-group brakes alone let 10 clusters
  each lose 18 of 19 (95% of the estate). The brakes now also run sync-wide
  over measured objects (test_kubernetes_removal_brake.py); S48's test also
  asserts the nodes query runs the shipped copy (seal amend, reader needed).
- 2026-12-12: the second PR read found the sync-wide removal brake never
  applied: the fetch step called the planner once per (model, cluster), so
  the sync-wide pass saw one group at a time (10 clusters each losing 18 of
  19 addresses would remove 180 of 190). The fetch step now passes every
  owned prefix and address in one call and maps each removal back to its
  object. The same read found scope prune spared only VMware hosts; it now
  also spares devices carrying `forward-kubernetes` (§11). Both are tested
  through the production path (test_kubernetes_removal_guards_run.py).

## Open

- Pod devices an earlier sync made stay until an operator prunes them
  (ADR decision 2); the release notes must say so.
- VMware live test: none. Craig denied a vCenter account and no Forward
  network we can use holds VMware data, so VMware ships fixture-tested.
- Address and MAC choice ignores the pod flag: when a pod and a node report
  the same address, the pod row can win and the node's address is not written
  (not a regression; the address went to the pod before). Fix needs a
  restructured NQE choice; check on the live lab (S62) first.
- S62 has no positive DLM check: every device in the lab has no Forward
  OS-support data, and the DLM software-versions query keeps only devices
  that have it, so the DLM equality holds over empty results. It is a known
  gap, not coverage, until a lab device carries OS-support data.
- From the second PR read, not fixed in this branch:
  - The fetch step reads three files per node, and the services file each
    run, including in validation and preview runs. A large cluster may
    approach the run time limit; measure it on a bigger lab.
  - Clusters are matched by control-plane name only, so two networks that
    both call their control plane "k3s" share one NetBox cluster. That cluster
    is held, never wrongly removed.
  - With `sync_kubernetes` turned off after a run, nodes that keep the
    Kubernetes owner tags keep their role and get no new one from the device
    sync until a person removes the tags.
  - Since scope prune and prune orphans both spare devices carrying
    `forward-kubernetes`, a decommissioned node is removed by no automatic
    path: a person deletes it or removes the tag. The Kubernetes step removes
    only prefixes and addresses, never devices, and the prune result does not
    yet say why it deleted fewer. The backstop comment ("only their own steps
    remove what they made") holds for VMware hosts, not for nodes.
