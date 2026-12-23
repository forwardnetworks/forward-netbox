# The apply-engine model tables: which models the bulk-ORM and COPY/SQL engines may
# apply and why the rest need their adapter. Moved unchanged from
# apply_engine_decision.py, which binds them back through ports/apply_engine_tables.py;
# scripts/tests/test_apply_engine_model_matrix.py reads the two literal tables from this
# file.
from ..choices import FORWARD_SUPPORTED_MODELS

BULK_ORM_ENABLED_MODELS = {
    "dcim.site",
    "dcim.manufacturer",
    "dcim.devicerole",
    "dcim.platform",
    "dcim.devicetype",
    "dcim.macaddress",
    "dcim.virtualchassis",
    "ipam.vlan",
    "ipam.vrf",
    # Promoted to the default safe set: both carry adapter-parity tests and
    # compare-before-write (no churn). These are the two highest-volume models,
    # so default bulk gives the largest ingest speedup.
    "dcim.interface",
    "ipam.ipaddress",
    # Promoted: Prefix create/update/delete batches rebuild NetBox's cached
    # hierarchy once per affected VRF and emit branch review evidence in the
    # same transaction. Null-VRF identity and canonical-CIDR lookup are handled
    # in the bulk lookup builders.
    "ipam.prefix",
    # Promoted: highest-volume model. Its parents (site/manufacturer/role/
    # device-type/platform) are bulk-staged immediately before it, so the bulk
    # path resolves them by lookup; rows needing adapter sequencing (missing
    # parent, virtual-chassis membership, opt-in scope tagging) delegate to the
    # adapter for exact parity. Biggest single staging speedup.
    "dcim.device",
}

BULK_ORM_SPEC_MODELS = {
    "dcim.site",
    "dcim.manufacturer",
    "dcim.devicerole",
    "dcim.platform",
    "dcim.devicetype",
    "dcim.macaddress",
    "dcim.virtualchassis",
    "ipam.vlan",
    "ipam.vrf",
    "ipam.prefix",
    "ipam.ipaddress",
    "dcim.interface",
    "dcim.device",
}


# COPY/SQL is deliberately narrower than the bulk-ORM safe set. Each entry is a
# versioned executable contract, not a claim that arbitrary scalar models are
# safe for raw DML or SQL-generated branch evidence.
COPY_SQL_MODEL_SPEC_VERSIONS = {
    "dcim.macaddress": 1,
}

COPY_SQL_ALLOWED_MODELS = frozenset(COPY_SQL_MODEL_SPEC_VERSIONS)

ADAPTER_REQUIRED_MODELS = set(FORWARD_SUPPORTED_MODELS) - BULK_ORM_ENABLED_MODELS

ADAPTER_MODEL_BLOCKERS = {
    "netbox_dlm.softwareversion": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "DLM software-version writes require plugin model and platform "
            "dependency resolution handled by the adapter."
        ),
    },
    "netbox_dlm.hardwarenotice": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "DLM hardware-notice writes require plugin model and device-type "
            "dependency resolution handled by the adapter."
        ),
    },
    "netbox_dlm.devicesoftware": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "DLM device-software writes require device and software-version "
            "dependency resolution handled by the adapter."
        ),
    },
    "netbox_dlm.inventoryitemsoftware": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "DLM inventory-item-software writes require inventory item, "
            "role-platform mapping and software-version dependency resolution "
            "handled by the adapter; the plugin validates the software version "
            "against the platform mapped to the item's role, so the four writes "
            "have to agree."
        ),
    },
    "netbox_dlm.cve": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "DLM CVE writes require plugin model resolution and unique cve_id "
            "upsert handled by the adapter."
        ),
    },
    "netbox_dlm.vulnerability": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "DLM vulnerability writes require cve, software-version, and device "
            "foreign-key resolution handled by the adapter."
        ),
    },
    "dcim.cable": {
        "blocker_code": "relationship_identity_directionality",
        "blocker_reason": (
            "Cable upserts require direction-insensitive identity handling and "
            "existing-link conflict checks that currently live in adapter logic."
        ),
    },
    "dcim.inventoryitem": {
        "blocker_code": "dependency_resolution",
        "blocker_reason": (
            "Inventory item writes require device/interface anchoring and optional "
            "module/component reconciliation handled by adapters."
        ),
    },
    "dcim.module": {
        "blocker_code": "dependency_resolution",
        "blocker_reason": (
            "Module writes depend on module-bay/type readiness and guarded "
            "dependency skips managed by adapter workflow."
        ),
    },
    "extras.taggeditem": {
        "blocker_code": "generic_foreign_key_relations",
        "blocker_reason": (
            "Tagged item writes use generic relation semantics and adapter-level "
            "dedupe/skip behavior."
        ),
    },
    "ipam.fhrpgroup": {
        "blocker_code": "generic_foreign_key_relations",
        "blocker_reason": (
            "FHRP group writes create group assignments and VIP generic relations "
            "that require adapter sequencing and row-level dependency handling."
        ),
    },
    "netbox_peering_manager.peeringsession": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "Peering session writes require plugin-object dependency checks and "
            "tolerant row-level error handling."
        ),
    },
    "netbox_routing.bgpaddressfamily": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "Routing address-family writes require plugin object dependency "
            "resolution and adapter sequencing."
        ),
    },
    "netbox_routing.bgppeer": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "BGP peer writes require device/ASN/plugin dependency resolution and "
            "adapter-side guarded creation semantics."
        ),
    },
    "netbox_routing.bgppeeraddressfamily": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "BGP peer address-family writes require prior peer resolution and "
            "plugin dependency sequencing."
        ),
    },
    "netbox_routing.ospfarea": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "OSPF area writes require plugin-model dependency checks and adapter "
            "guard behavior."
        ),
    },
    "netbox_routing.ospfinstance": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "OSPF instance writes require routing plugin dependency handling and "
            "row-level guarded apply semantics."
        ),
    },
    "netbox_routing.ospfinterface": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "OSPF interface writes depend on instance/area relationships and "
            "adapter sequencing guarantees."
        ),
    },
    "netbox_routing.prefixlistentry": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "Prefix-list entry writes create their list and CustomPrefix "
            "parents and predict the plugin's bound validation in the adapter."
        ),
    },
    "netbox_routing.communitylistentry": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "Community-list entry writes create their list and Community "
            "parents and skip non-numeric communities in the adapter."
        ),
    },
    "netbox_routing.routemapentry": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "Route-map entry writes create their route-map parent and derive "
            "the match/set JSON from config clauses in the adapter."
        ),
    },
    "netbox_routing.staticroute": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "Static-route writes parse configured lines in the adapter, share one "
            "route across the devices that configure it, and delete only routes "
            "the sync created."
        ),
    },
    "netbox_cisco_aci.acifabric": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "ACI fabric writes target an optional plugin and must preserve "
            "plugin validation, ContentType detection, and adapter-managed "
            "row issue behavior."
        ),
    },
    "netbox_cisco_aci.acipod": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "ACI pod writes depend on prior ACI fabric resolution and optional "
            "plugin model validation."
        ),
    },
    "netbox_cisco_aci.acinode": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "ACI node writes depend on ACI pod resolution and optional native "
            "dcim.Device linkage through a generic foreign key."
        ),
    },
    "netbox_cisco_aci.acitenant": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": "ACI tenant writes depend on prior ACI fabric resolution.",
    },
    "netbox_cisco_aci.acivrf": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": "ACI VRF writes depend on ACI tenant resolution.",
    },
    "netbox_cisco_aci.acibridgedomain": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": "ACI bridge-domain writes depend on tenant and VRF resolution.",
    },
    "netbox_cisco_aci.acifilter": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": "ACI filter writes depend on ACI tenant resolution.",
    },
    "netbox_cisco_aci.acil3out": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": "ACI L3Out writes depend on tenant and VRF resolution.",
    },
    "netbox_cisco_aci.aciappprofile": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": "ACI application-profile writes depend on tenant resolution.",
    },
    "netbox_cisco_aci.aciendpointgroup": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "ACI endpoint-group writes depend on application-profile and "
            "bridge-domain resolution."
        ),
    },
    "netbox_cisco_aci.acicontract": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": "ACI contract writes depend on tenant resolution.",
    },
    "netbox_cisco_aci.acisubject": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": "ACI contract-subject writes depend on contract resolution.",
    },
    "netbox_cisco_aci.acifilterentry": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": "ACI filter-entry writes depend on filter resolution.",
    },
    "netbox_cisco_aci.acisubjectfilter": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "ACI subject-filter writes depend on subject and filter resolution."
        ),
    },
    "netbox_cisco_aci.acistaticportbinding": {
        "blocker_code": "plugin_model_dependencies",
        "blocker_reason": (
            "ACI static-port-binding writes depend on endpoint-group, node-device "
            "and interface resolution."
        ),
    },
    "virtualization.cluster": {
        "blocker_code": "adapter_contract_required",
        "blocker_reason": (
            "VMware cluster writes ensure the cluster type, write only clusters "
            "the sync tags as its own, and delete one only when it holds no "
            "virtual machine."
        ),
    },
    "virtualization.virtualmachine": {
        "blocker_code": "adapter_contract_required",
        "blocker_reason": (
            "VMware virtual machine writes resolve the planned cluster and never "
            "update or delete a virtual machine the sync did not create."
        ),
    },
    "virtualization.vminterface": {
        "blocker_code": "adapter_contract_required",
        "blocker_reason": (
            "VMware VM interface writes name the interface from its MAC, set "
            "the MAC object, and assign an address only when no other object "
            "holds it."
        ),
    },
}

APPLY_ENGINE_MODEL_CLASSIFICATIONS = {
    **{model_string: "bulk_orm" for model_string in BULK_ORM_ENABLED_MODELS},
    **{model_string: "adapter_required" for model_string in ADAPTER_REQUIRED_MODELS},
}
