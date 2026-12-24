from django.conf import settings
from django.utils.translation import gettext_lazy as _
from utilities.choices import ChoiceSet


FORWARD_BGP_MODELS = (
    "netbox_routing.bgppeer",
    "netbox_routing.bgpaddressfamily",
    "netbox_routing.bgppeeraddressfamily",
    "netbox_routing.ospfinstance",
    "netbox_routing.ospfarea",
    "netbox_routing.ospfinterface",
    "netbox_routing.prefixlistentry",
    "netbox_routing.communitylistentry",
    "netbox_routing.routemapentry",
    "netbox_routing.staticroute",
    "netbox_peering_manager.peeringsession",
)

FORWARD_DLM_MODELS = (
    "netbox_dlm.softwareversion",
    "netbox_dlm.hardwarenotice",
    "netbox_dlm.devicesoftware",
    "netbox_dlm.inventoryitemsoftware",
    # cve before vulnerability: runtime apply order follows this tuple, and a
    # Vulnerability row's cve FK must already exist.
    "netbox_dlm.cve",
    "netbox_dlm.vulnerability",
)

FORWARD_ACI_MODELS = (
    "netbox_cisco_aci.acifabric",
    "netbox_cisco_aci.acipod",
    "netbox_cisco_aci.acinode",
    "netbox_cisco_aci.acitenant",
    "netbox_cisco_aci.acivrf",
    "netbox_cisco_aci.acibridgedomain",
    "netbox_cisco_aci.acifilter",
    "netbox_cisco_aci.acil3out",
    "netbox_cisco_aci.aciappprofile",
    "netbox_cisco_aci.aciendpointgroup",
    "netbox_cisco_aci.acicontract",
    "netbox_cisco_aci.acisubject",
    "netbox_cisco_aci.acifilterentry",
    "netbox_cisco_aci.acisubjectfilter",
    "netbox_cisco_aci.acistaticportbinding",
)

# The tag on everything the VMware sync creates. Only objects carrying it are
# updated or removed by the sync, and the plugin's other device paths (scope
# reconciliation, unmanaged-device prune, identity audit, other-site move)
# leave a device carrying it alone: an ESXi host device is the VMware sync's,
# not the device sync's, and Forward's device rows never name it.
FORWARD_VMWARE_TAG_SLUG = "forward-vmware"


# The opt-in VMware sync. These models are fed by one step that reads the VMware maps
# together, only when the source's `sync_vmware` switch is on: a virtual machine's
# cluster depends on how many vCenters the whole result holds, so the rows cannot be
# applied map by map. Core NetBox models, so not optional per sync; the source switch is
# the opt-in.
FORWARD_VMWARE_MODELS = (
    "virtualization.cluster",
    "virtualization.virtualmachine",
    "virtualization.vminterface",
)

FORWARD_SUPPORTED_MODELS = (
    "dcim.site",
    "dcim.manufacturer",
    "dcim.devicerole",
    "dcim.platform",
    "dcim.devicetype",
    "dcim.device",
    "dcim.virtualchassis",
    "extras.taggeditem",
    "dcim.interface",
    "dcim.cable",
    "dcim.macaddress",
    "ipam.vlan",
    "ipam.vrf",
    "ipam.prefix",
    "ipam.ipaddress",
    "ipam.fhrpgroup",
    "dcim.inventoryitem",
    "dcim.module",
    *FORWARD_BGP_MODELS,
    *FORWARD_ACI_MODELS,
    *FORWARD_DLM_MODELS,
    *FORWARD_VMWARE_MODELS,
)

FORWARD_OPTIONAL_MODELS = {
    "ipam.fhrpgroup",
    "dcim.module",
    "dcim.virtualchassis",
    *FORWARD_BGP_MODELS,
    *FORWARD_ACI_MODELS,
    *FORWARD_DLM_MODELS,
}


def forward_plugin_settings():
    return (getattr(settings, "PLUGINS_CONFIG", {}) or {}).get("forward_netbox", {})


def forward_bgp_sync_enabled():
    return bool(forward_plugin_settings().get("enable_bgp_sync", True))


def forward_configured_models():
    if forward_bgp_sync_enabled():
        return FORWARD_SUPPORTED_MODELS
    return tuple(
        model_string
        for model_string in FORWARD_SUPPORTED_MODELS
        if model_string not in FORWARD_BGP_MODELS
    )


class ForwardSourceStatusChoices(ChoiceSet):
    NEW = "new"
    SYNCING = "syncing"
    READY = "ready"
    FAILED = "failed"

    CHOICES = (
        (NEW, _("New"), "gray"),
        (SYNCING, _("Syncing"), "cyan"),
        (READY, _("Ready"), "green"),
        (FAILED, _("Failed"), "red"),
    )


class ForwardSourceDeploymentChoices(ChoiceSet):
    SAAS = "saas"
    CUSTOM = "custom"

    CHOICES = (
        (SAAS, _("Forward SaaS"), "blue"),
        (CUSTOM, _("Custom Forward deployment"), "cyan"),
    )


class ForwardSyncStatusChoices(ChoiceSet):
    NEW = "new"
    QUEUED = "queued"
    SYNCING = "syncing"
    READY_TO_MERGE = "ready_to_merge"
    MERGING = "merging"
    COMPLETED = "completed"
    FAILED = "failed"
    TIMEOUT = "timeout"

    CHOICES = (
        (NEW, _("New"), "blue"),
        (QUEUED, _("Queued"), "orange"),
        (SYNCING, _("Syncing"), "cyan"),
        (READY_TO_MERGE, _("Ready to merge"), "purple"),
        (MERGING, _("Merging"), "cyan"),
        (COMPLETED, _("Completed"), "green"),
        (FAILED, _("Failed"), "red"),
        (TIMEOUT, _("Timeout"), "pink"),
    )


class ForwardDiffFallbackModeChoices(ChoiceSet):
    ALLOW_FALLBACK = "allow_fallback"
    REQUIRE_DIFF = "require_diff"

    CHOICES = (
        (ALLOW_FALLBACK, _("Allow full fallback"), "blue"),
        (REQUIRE_DIFF, _("Require diff"), "orange"),
    )


class ForwardApplyEngineChoices(ChoiceSet):
    ADAPTER = "adapter"
    BULK_ORM = "bulk_orm"
    COPY_SQL = "copy_sql"

    CHOICES = (
        (ADAPTER, _("Adapter"), "blue"),
        (BULK_ORM, _("Bulk ORM"), "cyan"),
        (COPY_SQL, _("COPY/SQL"), "purple"),
    )


class ForwardIngestionPhaseChoices(ChoiceSet):
    SYNC = "sync"
    MERGE = "merge"

    CHOICES = (
        (SYNC, _("Sync"), "blue"),
        (MERGE, _("Merge"), "purple"),
    )


class ForwardCatchupStatusChoices(ChoiceSet):
    NOT_APPLICABLE = "not_applicable"
    PENDING = "pending"
    CHECKING = "checking"
    QUEUED = "queued"
    CURRENT = "current"
    FAILED = "failed"

    CHOICES = (
        (NOT_APPLICABLE, _("Not applicable"), "gray"),
        (PENDING, _("Pending"), "orange"),
        (CHECKING, _("Checking"), "blue"),
        (QUEUED, _("Queued"), "cyan"),
        (CURRENT, _("Current"), "green"),
        (FAILED, _("Failed"), "red"),
    )


class ForwardValidationStatusChoices(ChoiceSet):
    QUEUED = "queued"
    RUNNING = "running"
    PASSED = "passed"
    BLOCKED = "blocked"
    FAILED = "failed"

    CHOICES = (
        (QUEUED, _("Queued"), "orange"),
        (RUNNING, _("Running"), "cyan"),
        (PASSED, _("Passed"), "green"),
        (BLOCKED, _("Blocked"), "red"),
        (FAILED, _("Failed"), "red"),
    )


class ForwardDriftPolicyBaselineChoices(ChoiceSet):
    LATEST_MERGED = "latest_merged"
    NONE = "none"

    CHOICES = (
        (LATEST_MERGED, _("Latest merged ingestion"), "blue"),
        (NONE, _("No baseline"), "gray"),
    )
