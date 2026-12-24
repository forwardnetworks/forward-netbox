# Apply Engine Model Matrix

This matrix is the architecture contract for which models use the supported
`bulk_orm` apply engine versus models whose relationship semantics require the
supported adapter path.

Source of truth:

- `forward_netbox/utilities/apply_engine_tables.py` (the tables; `apply_engine.py`
  and `apply_engine_decision.py` bind them from there)
- `BULK_ORM_ENABLED_MODELS`
- `ADAPTER_REQUIRED_MODELS`
- `ADAPTER_MODEL_BLOCKERS`

## COPY/SQL Allowlist

`copy_sql` is a third, default-off engine layered above this matrix. It is
branch-only and exact-version gated. WP-A allowlists only `dcim.macaddress`
under model specification version 1. Exceptional identity buckets route to the
existing engine; no other model is implicitly eligible.

The per-sync `copy_sql_kill_switches` list can disable an allowlisted model.
Unsupported versions, a missing active branch, a registered Branching field
migrator, applicable CustomFields, runtime validation/protection hooks, enabled
EventRules, or a kill switch all select the existing engine.

## Bulk ORM Safe Set

These models are parity-tested for the default `bulk_orm` path:

- `dcim.site`
- `dcim.manufacturer`
- `dcim.devicerole`
- `dcim.platform`
- `dcim.devicetype`
- `dcim.device`
- `dcim.macaddress`
- `dcim.virtualchassis`
- `dcim.interface`
- `ipam.vlan`
- `ipam.vrf`
- `ipam.ipaddress`
- `ipam.prefix`

## Adapter-Required Set

These models remain adapter-required with explicit blocker codes:

- `dcim.cable` | `relationship_identity_directionality`
- `dcim.inventoryitem` | `dependency_resolution`
- `dcim.module` | `dependency_resolution`
- `extras.taggeditem` | `generic_foreign_key_relations`
- `ipam.fhrpgroup` | `generic_foreign_key_relations`
- `netbox_cisco_aci.aciappprofile` | `plugin_model_dependencies`
- `netbox_cisco_aci.acibridgedomain` | `plugin_model_dependencies`
- `netbox_cisco_aci.acicontract` | `plugin_model_dependencies`
- `netbox_cisco_aci.aciendpointgroup` | `plugin_model_dependencies`
- `netbox_cisco_aci.acifabric` | `plugin_model_dependencies`
- `netbox_cisco_aci.acifilter` | `plugin_model_dependencies`
- `netbox_cisco_aci.acifilterentry` | `plugin_model_dependencies`
- `netbox_cisco_aci.acil3out` | `plugin_model_dependencies`
- `netbox_cisco_aci.acinode` | `plugin_model_dependencies`
- `netbox_cisco_aci.acipod` | `plugin_model_dependencies`
- `netbox_cisco_aci.acistaticportbinding` | `plugin_model_dependencies`
- `netbox_cisco_aci.acisubjectfilter` | `plugin_model_dependencies`
- `netbox_cisco_aci.acisubject` | `plugin_model_dependencies`
- `netbox_cisco_aci.acitenant` | `plugin_model_dependencies`
- `netbox_cisco_aci.acivrf` | `plugin_model_dependencies`
- `netbox_peering_manager.peeringsession` | `plugin_model_dependencies`
- `netbox_dlm.cve` | `plugin_model_dependencies`
- `netbox_dlm.devicesoftware` | `plugin_model_dependencies`
- `netbox_dlm.hardwarenotice` | `plugin_model_dependencies`
- `netbox_dlm.inventoryitemsoftware` | `plugin_model_dependencies`
- `netbox_dlm.softwareversion` | `plugin_model_dependencies`
- `netbox_dlm.vulnerability` | `plugin_model_dependencies`
- `netbox_routing.bgpaddressfamily` | `plugin_model_dependencies`
- `netbox_routing.bgppeer` | `plugin_model_dependencies`
- `netbox_routing.bgppeeraddressfamily` | `plugin_model_dependencies`
- `netbox_routing.communitylistentry` | `plugin_model_dependencies`
- `netbox_routing.ospfarea` | `plugin_model_dependencies`
- `netbox_routing.ospfinstance` | `plugin_model_dependencies`
- `netbox_routing.ospfinterface` | `plugin_model_dependencies`
- `netbox_routing.prefixlistentry` | `plugin_model_dependencies`
- `netbox_routing.routemapentry` | `plugin_model_dependencies`
- `netbox_routing.staticroute` | `plugin_model_dependencies`
- `virtualization.cluster` | `adapter_contract_required`
- `virtualization.virtualmachine` | `adapter_contract_required`
- `virtualization.vminterface` | `adapter_contract_required`

## Drift Guard

The regression test `scripts/tests/test_apply_engine_model_matrix.py` validates
this file against the live constants in `apply_engine_tables.py` so docs and behavior
cannot silently diverge.

`invoke architecture-audit-check` is the strict contract gate. It runs focused
tests for:

- no model falls back to `adapter_default_unclassified_model` in either default
  or bulk-enabled eligibility decisions
- all supported models have a valid shard fetch contract coverage record
- built-in and optional-plugin parameterized queries satisfy the shipped query
  contract
