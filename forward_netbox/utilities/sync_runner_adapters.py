import logging

from ..choices import FORWARD_VMWARE_TAG_SLUG
from ..exceptions import ForwardQueryError
from ..ports.cable_writer import apply_dcim_cable
from ..ports.cable_writer import delete_dcim_cable
from ..ports.cable_writer import lookup_cable_between
from ..ports.core_model_writer import apply_dcim_devicerole
from ..ports.core_model_writer import apply_dcim_devicetype
from ..ports.core_model_writer import apply_dcim_manufacturer
from ..ports.core_model_writer import apply_dcim_platform
from ..ports.core_model_writer import apply_dcim_site
from ..ports.core_model_writer import delete_dcim_devicerole
from ..ports.core_model_writer import delete_dcim_devicetype
from ..ports.core_model_writer import delete_dcim_manufacturer
from ..ports.core_model_writer import delete_dcim_platform
from ..ports.core_model_writer import delete_dcim_site
from ..ports.device_writer import apply_dcim_device
from ..ports.device_writer import apply_dcim_virtualchassis
from ..ports.device_writer import delete_dcim_device
from ..ports.device_writer import delete_dcim_virtualchassis
from ..ports.dlm_writer import apply_netbox_dlm_cve
from ..ports.dlm_writer import apply_netbox_dlm_devicesoftware
from ..ports.dlm_writer import apply_netbox_dlm_hardwarenotice
from ..ports.dlm_writer import apply_netbox_dlm_inventoryitemsoftware
from ..ports.dlm_writer import apply_netbox_dlm_softwareversion
from ..ports.dlm_writer import apply_netbox_dlm_vulnerability
from ..ports.dlm_writer import delete_netbox_dlm_cve
from ..ports.dlm_writer import delete_netbox_dlm_devicesoftware
from ..ports.dlm_writer import delete_netbox_dlm_hardwarenotice
from ..ports.dlm_writer import delete_netbox_dlm_inventoryitemsoftware
from ..ports.dlm_writer import delete_netbox_dlm_softwareversion
from ..ports.dlm_writer import delete_netbox_dlm_vulnerability
from ..ports.interface_writer import apply_dcim_interface
from ..ports.interface_writer import apply_dcim_macaddress
from ..ports.interface_writer import apply_extras_taggeditem
from ..ports.interface_writer import delete_dcim_interface
from ..ports.interface_writer import delete_dcim_macaddress
from ..ports.interface_writer import delete_extras_taggeditem
from ..ports.inventory_module_writer import apply_dcim_inventoryitem
from ..ports.inventory_module_writer import apply_dcim_module
from ..ports.inventory_module_writer import delete_dcim_inventoryitem
from ..ports.inventory_module_writer import delete_dcim_module
from ..ports.ipam_writer import apply_ipam_fhrpgroup
from ..ports.ipam_writer import apply_ipam_ipaddress
from ..ports.ipam_writer import apply_ipam_prefix
from ..ports.ipam_writer import apply_ipam_vlan
from ..ports.ipam_writer import apply_ipam_vrf
from ..ports.ipam_writer import delete_ipam_fhrpgroup
from ..ports.ipam_writer import delete_ipam_ipaddress
from ..ports.ipam_writer import delete_ipam_prefix
from ..ports.ipam_writer import delete_ipam_vlan
from ..ports.ipam_writer import delete_ipam_vrf
from ..ports.row_store import coalesce_lookup as sync_coalesce_lookup
from ..ports.row_store import coalesce_sets_for as sync_coalesce_sets_for
from ..ports.row_store import (
    coalesce_update_or_create as sync_coalesce_update_or_create,
)
from ..ports.row_store import coalesce_upsert as sync_coalesce_upsert
from ..ports.row_store import content_type_for as sync_content_type_for
from ..ports.row_store import delete_by_coalesce as sync_delete_by_coalesce
from ..ports.row_store import get_device_by_name as sync_get_device_by_name
from ..ports.row_store import get_unique_or_raise as sync_get_unique_or_raise
from ..ports.row_store import lookup_device_by_name as sync_lookup_device_by_name
from ..ports.row_store import lookup_interface as sync_lookup_interface
from ..ports.row_store import lookup_module_bay as sync_lookup_module_bay
from ..ports.row_store import model_field_values as sync_model_field_values
from ..ports.row_store import optional_model as sync_optional_model
from ..ports.row_store import remember_lookup_object as sync_remember_lookup_object
from ..ports.row_store import (
    update_existing_or_create as sync_update_existing_or_create,
)
from ..ports.row_store import upsert_row as sync_upsert_row
from ..ports.row_store import upsert_row_from_defaults as sync_upsert_row_from_defaults
from ..ports.row_store import (
    upsert_values_from_defaults as sync_upsert_values_from_defaults,
)
from .sync_aci import apply_netbox_cisco_aci_aciappprofile
from .sync_aci import apply_netbox_cisco_aci_acibridgedomain
from .sync_aci import apply_netbox_cisco_aci_acicontract
from .sync_aci import apply_netbox_cisco_aci_aciendpointgroup
from .sync_aci import apply_netbox_cisco_aci_acifabric
from .sync_aci import apply_netbox_cisco_aci_acifilter
from .sync_aci import apply_netbox_cisco_aci_acifilterentry
from .sync_aci import apply_netbox_cisco_aci_acil3out
from .sync_aci import apply_netbox_cisco_aci_acinode
from .sync_aci import apply_netbox_cisco_aci_acipod
from .sync_aci import apply_netbox_cisco_aci_acistaticportbinding
from .sync_aci import apply_netbox_cisco_aci_acisubject
from .sync_aci import apply_netbox_cisco_aci_acisubjectfilter
from .sync_aci import apply_netbox_cisco_aci_acitenant
from .sync_aci import apply_netbox_cisco_aci_acivrf
from .sync_aci import delete_netbox_cisco_aci_aciappprofile
from .sync_aci import delete_netbox_cisco_aci_acibridgedomain
from .sync_aci import delete_netbox_cisco_aci_acicontract
from .sync_aci import delete_netbox_cisco_aci_aciendpointgroup
from .sync_aci import delete_netbox_cisco_aci_acifabric
from .sync_aci import delete_netbox_cisco_aci_acifilter
from .sync_aci import delete_netbox_cisco_aci_acifilterentry
from .sync_aci import delete_netbox_cisco_aci_acil3out
from .sync_aci import delete_netbox_cisco_aci_acinode
from .sync_aci import delete_netbox_cisco_aci_acipod
from .sync_aci import delete_netbox_cisco_aci_acistaticportbinding
from .sync_aci import delete_netbox_cisco_aci_acisubject
from .sync_aci import delete_netbox_cisco_aci_acisubjectfilter
from .sync_aci import delete_netbox_cisco_aci_acitenant
from .sync_aci import delete_netbox_cisco_aci_acivrf
from .sync_reporting import apply_model_rows as apply_sync_model_rows
from .sync_reporting import delete_model_rows as delete_sync_model_rows
from .sync_reporting import dependency_failed as sync_dependency_failed
from .sync_reporting import dependency_key as sync_dependency_key
from .sync_reporting import mark_dependency_failed as sync_mark_dependency_failed
from .sync_reporting import record_issue as sync_record_issue
from .sync_routing import apply_netbox_peering_manager_peeringsession
from .sync_routing import apply_netbox_routing_bgpaddressfamily
from .sync_routing import apply_netbox_routing_bgppeer
from .sync_routing import apply_netbox_routing_bgppeeraddressfamily
from .sync_routing import apply_netbox_routing_communitylistentry
from .sync_routing import apply_netbox_routing_ospfarea
from .sync_routing import apply_netbox_routing_ospfinstance
from .sync_routing import apply_netbox_routing_ospfinterface
from .sync_routing import apply_netbox_routing_prefixlistentry
from .sync_routing import apply_netbox_routing_routemapentry
from .sync_routing import apply_netbox_routing_staticroute
from .sync_routing import bgp_address_family_comments
from .sync_routing import bgp_peer_address_family_comments
from .sync_routing import bgp_peer_comments
from .sync_routing import bgp_peer_name
from .sync_routing import bgp_peer_values
from .sync_routing import bgp_vrf
from .sync_routing import delete_netbox_peering_manager_peeringsession
from .sync_routing import delete_netbox_routing_bgpaddressfamily
from .sync_routing import delete_netbox_routing_bgppeer
from .sync_routing import delete_netbox_routing_bgppeeraddressfamily
from .sync_routing import delete_netbox_routing_communitylistentry
from .sync_routing import delete_netbox_routing_ospfarea
from .sync_routing import delete_netbox_routing_ospfinstance
from .sync_routing import delete_netbox_routing_ospfinterface
from .sync_routing import delete_netbox_routing_prefixlistentry
from .sync_routing import delete_netbox_routing_routemapentry
from .sync_routing import delete_netbox_routing_staticroute
from .sync_routing import ensure_bgp_address_family
from .sync_routing import ensure_bgp_peer_address_family
from .sync_routing import ensure_bgp_peer_ip
from .sync_routing import ensure_bgp_router
from .sync_routing import ensure_bgp_scope
from .sync_routing import ensure_bgp_scope_for_row
from .sync_routing import ensure_netbox_routing_bgppeer
from .sync_routing import ensure_ospf_area
from .sync_routing import ensure_ospf_instance
from .sync_routing import ensure_ospf_interface
from .sync_routing import ensure_peering_relationship
from .sync_routing import host_address
from .sync_routing import lookup_device_for_routing
from .sync_routing import lookup_ipaddress_by_host
from .sync_routing import normalize_bgp_address_family
from .sync_routing import ospf_area_type
from .sync_routing import ospf_instance_comments
from .sync_routing import ospf_interface_comments
from .sync_routing import ospf_process_values
from .sync_routing import resolve_bgp_address_family_for_delete
from .sync_routing import resolve_bgp_peer_for_delete
from .sync_routing import resolve_bgp_scope_for_delete
from .sync_routing import rib_presence_label
from .sync_routing import routing_vrf
from .sync_vmware_apply import apply_virtualization_cluster
from .sync_vmware_apply import apply_virtualization_virtualmachine
from .sync_vmware_apply import apply_virtualization_vminterface
from .sync_vmware_apply import delete_virtualization_cluster
from .sync_vmware_apply import delete_virtualization_virtualmachine
from .sync_vmware_apply import delete_virtualization_vminterface

logger = logging.getLogger("forward_netbox.sync")


class ForwardSyncRunnerAdapterMixin:
    def _record_issue(
        self,
        model_string,
        message,
        row,
        *,
        exception=None,
        context=None,
        defaults=None,
        log_level="failure",
    ):
        return sync_record_issue(
            self,
            model_string,
            message,
            row,
            exception=exception,
            context=context,
            defaults=defaults,
            log_level=log_level,
        )

    def _dependency_key(self, model_string, row):
        return sync_dependency_key(model_string, row)

    def _mark_dependency_failed(self, model_string, row):
        return sync_mark_dependency_failed(self, model_string, row)

    def _dependency_failed(self, model_string, key):
        return sync_dependency_failed(self, model_string, key)

    def _update_existing_or_create(
        self,
        model,
        *,
        lookup,
        defaults,
        fallback_lookups=None,
        conflict_policy="strict",
    ):
        return sync_update_existing_or_create(
            self,
            model,
            lookup=lookup,
            defaults=defaults,
            fallback_lookups=fallback_lookups,
            conflict_policy=conflict_policy,
        )

    def _coalesce_update_or_create(
        self,
        model,
        *,
        coalesce_lookups,
        create_values,
        update_values=None,
        conflict_policy=None,
        return_change=False,
    ):
        # Resolve from MODEL_CONFLICT_POLICIES when the caller does not say.
        # This defaulted to "strict", so every direct caller silently bypassed
        # the policy table — including `ensure_dlm_cve`, the create-if-missing
        # safety net that creates a CVE from the vulnerability path. The map's
        # own apply went through `coalesce_upsert` and did honour the policy, so
        # the same model behaved differently depending on which path reached it.
        if conflict_policy is None:
            conflict_policy = self._conflict_policy(model._meta.label_lower)
        return sync_coalesce_update_or_create(
            self,
            model,
            coalesce_lookups=coalesce_lookups,
            create_values=create_values,
            update_values=update_values,
            conflict_policy=conflict_policy,
            return_change=return_change,
        )

    def _get_unique_or_raise(self, model, lookup):
        return sync_get_unique_or_raise(self, model, lookup)

    def _get_device_by_name(self, device_name):
        return sync_get_device_by_name(self, device_name)

    def _lookup_device_by_name(self, device_name):
        return sync_lookup_device_by_name(self, device_name)

    def _lookup_device_by_name_insensitive(self, device_name):
        """A unique case-insensitive match, ``"ambiguous"`` for several, else None.

        For sources whose object names differ from the collected device name
        only by case (APIC node names). The exact lookup runs first, always;
        this is the second stage, and it never guesses between two devices.
        """
        from dcim.models import Device

        if not device_name:
            return None
        # A VMware host device is the VMware sync's, never a device lookup's.
        candidates = list(
            Device.objects.filter(name__iexact=str(device_name)).exclude(
                tags__slug=FORWARD_VMWARE_TAG_SLUG
            )[:2]
        )
        if len(candidates) == 1:
            sync_remember_lookup_object(self, candidates[0])
            return candidates[0]
        if len(candidates) > 1:
            return "ambiguous"
        return None

    def _coalesce_lookup(self, row, *fields):
        return sync_coalesce_lookup(row, *fields)

    def _coalesce_upsert(
        self,
        model_string,
        model,
        *,
        coalesce_lookups,
        create_values,
        update_values=None,
        return_change=False,
    ):
        return sync_coalesce_upsert(
            self,
            model_string,
            model,
            coalesce_lookups=coalesce_lookups,
            create_values=create_values,
            update_values=update_values,
            return_change=return_change,
        )

    def _coalesce_sets_for(self, model_string, default_sets):
        return sync_coalesce_sets_for(self, model_string, default_sets)

    def _upsert_row(
        self,
        model_string,
        model,
        *,
        row,
        coalesce_sets,
        create_values,
        update_values=None,
    ):
        return sync_upsert_row(
            self,
            model_string,
            model,
            row=row,
            coalesce_sets=coalesce_sets,
            create_values=create_values,
            update_values=update_values,
        )

    def _upsert_row_from_defaults(
        self,
        model_string,
        model,
        *,
        row,
        coalesce_sets,
        defaults,
    ):
        return sync_upsert_row_from_defaults(
            self,
            model_string,
            model,
            row=row,
            coalesce_sets=coalesce_sets,
            defaults=defaults,
        )

    def _upsert_values_from_defaults(
        self,
        model_string,
        model,
        *,
        values,
        coalesce_sets,
        create_instance_attrs=None,
        m2m_values=None,
    ):
        return sync_upsert_values_from_defaults(
            self,
            model_string,
            model,
            values=values,
            coalesce_sets=coalesce_sets,
            create_instance_attrs=create_instance_attrs,
            m2m_values=m2m_values,
        )

    def _apply_model_rows(self, model_string, rows):
        return apply_sync_model_rows(self, model_string, rows)

    def _delete_model_rows(self, model_string, rows):
        return delete_sync_model_rows(self, model_string, rows)

    def _ensure_site(self, row):
        """The site for this row, created when no site has its slug or name.

        Create-only: an existing site is used as it is and never renamed. It may
        belong to another system (an inventory import, a person), and a rename
        would fight that system on every run. A device can therefore be placed at
        such a site by its slug (see the NetBox_Site_<name> tag).
        """
        from dcim.models import Site

        site, _ = self._upsert_row(
            "dcim.site",
            Site,
            row=row,
            coalesce_sets=self._coalesce_sets_for(
                "dcim.site",
                [("slug",), ("name",)],
            ),
            create_values={"name": row["name"], "slug": row["slug"]},
            update_values={},
        )
        return site

    def _ensure_manufacturer(self, row):
        from dcim.models import Manufacturer

        manufacturer, _ = self._upsert_row_from_defaults(
            "dcim.manufacturer",
            Manufacturer,
            row=row,
            coalesce_sets=self._coalesce_sets_for(
                "dcim.manufacturer",
                [("slug",), ("name",)],
            ),
            defaults={"name": row["name"], "slug": row["slug"]},
        )
        return manufacturer

    def _ensure_role(self, row):
        from dcim.models import DeviceRole

        role, _ = self._upsert_row_from_defaults(
            "dcim.devicerole",
            DeviceRole,
            row=row,
            coalesce_sets=self._coalesce_sets_for(
                "dcim.devicerole",
                [("slug",), ("name",)],
            ),
            defaults={
                "name": row["name"],
                "slug": row["slug"],
                "color": row["color"],
            },
        )
        return role

    def _ensure_platform(self, row, *, manufacturer_authoritative=False):
        from dcim.models import Platform

        lookups, create_values, update_values = self._platform_upsert_plan(
            row, manufacturer_authoritative=manufacturer_authoritative
        )
        # Through the runner method, not the module function: the preview
        # runner overrides the method to classify without writing, and the
        # module call was the one write on this path it could not intercept -
        # which is why dcim.platform reported "Not measured".
        platform, _ = self._coalesce_upsert(
            "dcim.platform",
            Platform,
            coalesce_lookups=lookups,
            create_values=create_values,
            update_values=update_values,
        )
        return platform

    def _platform_upsert_plan(self, row, *, manufacturer_authoritative=False):
        """What `_ensure_platform` would look up and write, without writing."""
        coalesce_sets = self._coalesce_sets_for(
            "dcim.platform",
            [("slug",), ("name",)],
        )
        manufacturer = None
        manufacturer_name = str(row.get("manufacturer") or "").strip()
        manufacturer_slug = str(row.get("manufacturer_slug") or "").strip()
        if manufacturer_name and manufacturer_slug:
            manufacturer = self._ensure_manufacturer(
                {"name": manufacturer_name, "slug": manufacturer_slug}
            )
        identity_values = {
            "name": row["name"],
            "slug": row["slug"],
        }
        lookups = [
            sync_coalesce_lookup(identity_values, *coalesce_set)
            for coalesce_set in coalesce_sets
        ]
        lookups = [lk for lk in lookups if lk]
        create_values = {
            **identity_values,
            "manufacturer": manufacturer if manufacturer_authoritative else None,
        }
        update_values = dict(identity_values)
        if manufacturer_authoritative:
            # The Platform query emits one grouped row and leaves manufacturer
            # blank when the normalized platform spans vendors. That decision is
            # authoritative, including clearing a stale manufacturer. Device
            # rows preserve it; they only supply manufacturer on fallback create
            # for endpoint-only platforms absent from the Platform map.
            update_values["manufacturer"] = manufacturer
        return lookups, create_values, update_values

    def _ensure_device_type(self, row):
        from dcim.models import DeviceType

        manufacturer = self._ensure_manufacturer(
            {"name": row["manufacturer"], "slug": row["manufacturer_slug"]}
        )
        model = row["model"]
        slug = row["slug"]
        configured_sets = self._coalesce_sets_for(
            "dcim.devicetype",
            [("manufacturer_slug", "slug"), ("manufacturer_slug", "model")],
        )
        coalesce_lookups = []
        for field_set in configured_sets:
            lookup = {}
            for field_name in field_set:
                if field_name in {"manufacturer", "manufacturer_slug"}:
                    lookup["manufacturer"] = manufacturer
                elif field_name in {"slug", "model"}:
                    lookup[field_name] = row[field_name]
            if lookup:
                coalesce_lookups.append(lookup)
        if slug:
            coalesce_lookups.insert(0, {"manufacturer": manufacturer, "slug": slug})
        if model:
            coalesce_lookups.insert(1, {"manufacturer": manufacturer, "model": model})
        deduped_lookups = []
        seen_signatures = set()
        for lookup in coalesce_lookups:
            signature = tuple(
                sorted(
                    (
                        field_name,
                        getattr(field_value, "pk", field_value),
                    )
                    for field_name, field_value in lookup.items()
                )
            )
            if signature in seen_signatures:
                continue
            seen_signatures.add(signature)
            deduped_lookups.append(lookup)
        coalesce_lookups = deduped_lookups
        if not coalesce_lookups:
            raise ForwardQueryError(
                "No usable coalesce lookups were configured for dcim.devicetype."
            )
        device_type_by_slug = self._get_unique_or_raise(
            DeviceType, {"manufacturer": manufacturer, "slug": slug}
        )
        device_type_by_model = None
        if device_type_by_slug is not None:
            if (
                device_type_by_slug.manufacturer_id == manufacturer.pk
                and device_type_by_slug.model == model
            ):
                device_type_by_model = device_type_by_slug
            else:
                device_type_by_model = self._get_unique_or_raise(
                    DeviceType, {"manufacturer": manufacturer, "model": model}
                )
        else:
            device_type_by_model = self._get_unique_or_raise(
                DeviceType, {"manufacturer": manufacturer, "model": model}
            )

        if (
            device_type_by_model is not None
            and device_type_by_slug is not None
            and device_type_by_model.pk != device_type_by_slug.pk
        ):
            raise ForwardQueryError(
                "Conflicting NetBox device types already exist for "
                f"manufacturer `{manufacturer.name}`: model `{model}` and slug `{slug}` "
                "resolve to different rows."
            )

        create_values = {
            "manufacturer": manufacturer,
            "model": model,
            "slug": slug,
        }
        update_values = {
            "model": model,
            "slug": slug,
        }
        if "part_number" in row:
            part_number = row.get("part_number", "")
            create_values["part_number"] = part_number
            update_values["part_number"] = part_number

        device_type, _ = self._coalesce_upsert(
            "dcim.devicetype",
            DeviceType,
            coalesce_lookups=coalesce_lookups,
            create_values=create_values,
            update_values=update_values,
        )
        return device_type

    def _ensure_vrf(self, row, *, update_existing=True):
        from ipam.models import VRF

        rd = row.get("rd") or None
        values = {
            "name": row["name"],
            "rd": rd,
            "description": row.get("description", ""),
            "enforce_unique": row.get("enforce_unique", False),
        }
        coalesce_sets = [("name",)]
        if rd:
            coalesce_sets.insert(0, ("rd",))

        coalesce_sets = self._coalesce_sets_for("ipam.vrf", coalesce_sets)
        if update_existing:
            vrf, _ = self._upsert_values_from_defaults(
                "ipam.vrf",
                VRF,
                values=values,
                coalesce_sets=coalesce_sets,
            )
        else:
            vrf, _ = self._coalesce_upsert(
                "ipam.vrf",
                VRF,
                coalesce_lookups=[
                    self._coalesce_lookup(values, *coalesce_set)
                    for coalesce_set in coalesce_sets
                ],
                create_values=values,
                update_values={"name": values["name"]},
            )
        return vrf

    def _optional_model(self, app_label, model_name, model_string):
        return sync_optional_model(app_label, model_name, model_string)

    def _model_field_values(self, model, values):
        return sync_model_field_values(model, values)

    def _ensure_forward_observed_rir(self):
        from ipam.models import RIR

        values = {"name": "Forward Observed", "slug": "forward-observed"}
        if any(field.name == "is_private" for field in RIR._meta.fields):
            values["is_private"] = True
        rir, _ = self._upsert_values_from_defaults(
            "netbox_routing.bgppeer",
            RIR,
            values=values,
            coalesce_sets=[("slug",), ("name",)],
        )
        return rir

    def _ensure_asn(self, asn_value):
        from ipam.models import ASN

        try:
            asn_number = int(asn_value)
        except (TypeError, ValueError) as exc:
            raise ForwardQueryError(f"Invalid BGP ASN value `{asn_value}`.") from exc
        if asn_number < 1:
            raise ForwardQueryError(
                f"Invalid BGP ASN value `{asn_value}`; ASNs must be greater than or equal to 1."
            )
        existing = self._get_unique_or_raise(ASN, {"asn": asn_number})
        if existing is not None:
            self._asn_by_number_cache[existing.asn] = existing
            return existing
        rir = self._ensure_forward_observed_rir()
        asn = ASN(asn=asn_number, rir=rir)
        asn.full_clean()
        asn.save()
        self._asn_by_number_cache[asn.asn] = asn
        return asn

    def _bgp_vrf(self, row):
        return bgp_vrf(self, row)

    def _routing_vrf(self, row):
        return routing_vrf(self, row)

    def _lookup_device_for_routing(self, row, model_string, object_label):
        return lookup_device_for_routing(self, row, model_string, object_label)

    def _host_address(self, address):
        return host_address(address)

    def _lookup_ipaddress_by_host(self, *, address, vrf):
        return lookup_ipaddress_by_host(self, address=address, vrf=vrf)

    def _ensure_bgp_peer_ip(self, row, vrf):
        return ensure_bgp_peer_ip(self, row, vrf)

    def _ensure_bgp_router(self, row, device, local_asn):
        return ensure_bgp_router(self, row, device, local_asn)

    def _ensure_bgp_scope(self, row, router, vrf):
        return ensure_bgp_scope(self, row, router, vrf)

    def _bgp_peer_name(self, row):
        return bgp_peer_name(row)

    def _bgp_peer_comments(self, row):
        return bgp_peer_comments(row)

    def _rib_presence_label(self, value):
        return rib_presence_label(value)

    def _bgp_address_family_comments(self, row):
        return bgp_address_family_comments(row)

    def _bgp_peer_address_family_comments(self, row):
        return bgp_peer_address_family_comments(row)

    def _bgp_peer_values(self, row):
        return bgp_peer_values(self, row)

    def _ensure_netbox_routing_bgppeer(self, row):
        return ensure_netbox_routing_bgppeer(self, row)

    def _normalize_bgp_address_family(self, afi_safi):
        return normalize_bgp_address_family(
            afi_safi, aliases=self.FORWARD_BGP_ADDRESS_FAMILY_ALIASES
        )

    def _ensure_bgp_scope_for_row(self, row, model_string):
        return ensure_bgp_scope_for_row(self, row, model_string)

    def _ensure_bgp_address_family(self, row):
        return ensure_bgp_address_family(self, row)

    def _resolve_bgp_address_family_for_delete(self, row):
        return resolve_bgp_address_family_for_delete(self, row)

    def _ensure_bgp_peer_address_family(self, row):
        return ensure_bgp_peer_address_family(self, row)

    def _ospf_area_type(self, value):
        return ospf_area_type(value)

    def _ospf_process_values(self, row):
        return ospf_process_values(row)

    def _ospf_instance_comments(self, row, process_label):
        return ospf_instance_comments(row, process_label)

    def _ospf_interface_comments(self, row):
        return ospf_interface_comments(row)

    def _ensure_ospf_instance(self, row):
        return ensure_ospf_instance(self, row)

    def _ensure_ospf_area(self, row):
        return ensure_ospf_area(self, row)

    def _ensure_ospf_interface(self, row):
        return ensure_ospf_interface(self, row)

    def _ensure_peering_relationship(self, row):
        return ensure_peering_relationship(self, row)

    def _ensure_vlan(self, *, vid, name, status, site=None):
        from ipam.models import VLAN

        values = {
            "site": site,
            "vid": vid,
            "name": name,
            "status": status,
        }
        vlan, _ = self._upsert_values_from_defaults(
            "ipam.vlan",
            VLAN,
            values=values,
            coalesce_sets=self._coalesce_sets_for(
                "ipam.vlan",
                [("site", "vid")],
            ),
        )
        return vlan

    def _ensure_inventory_item_role(self, row):
        from dcim.models import InventoryItemRole

        role_name = row.get("role")
        if not role_name:
            return None
        role, _ = self._upsert_row_from_defaults(
            "dcim.inventoryitemrole",
            InventoryItemRole,
            row={"name": str(role_name), "slug": row["role_slug"]},
            coalesce_sets=[("slug",), ("name",)],
            defaults={
                "name": str(role_name),
                "slug": row["role_slug"],
                "color": row["role_color"],
            },
        )
        return role

    def _ensure_module_type(self, row):
        from dcim.models.modules import ModuleType

        manufacturer = self._ensure_manufacturer(
            {"name": row["manufacturer"], "slug": row["manufacturer_slug"]}
        )
        values = {
            "manufacturer": manufacturer,
            "model": row["model"],
            "part_number": row.get("part_number") or "",
            "description": row.get("description") or "",
            "comments": row.get("comments") or "",
        }
        module_type, _ = self._upsert_values_from_defaults(
            "dcim.module",
            ModuleType,
            values=values,
            coalesce_sets=[("manufacturer", "model")],
        )
        return module_type

    def _lookup_module_bay(self, device, module_bay_name):
        return sync_lookup_module_bay(self, device, module_bay_name)

    def _ensure_module_bay(self, device, row):
        from dcim.models import ModuleBay

        from .module_readiness import module_bay_plan_row

        existing = self._lookup_module_bay(device, row["module_bay"])
        if existing is not None:
            return existing
        bay_row = module_bay_plan_row(row)
        module_bay, _ = self._upsert_values_from_defaults(
            "dcim.modulebay",
            ModuleBay,
            values={
                "device": device,
                "name": bay_row["name"],
                "label": bay_row["label"],
                "position": bay_row["position"],
                "description": bay_row["description"],
            },
            coalesce_sets=[("device", "name")],
        )
        return module_bay

    def _content_type_for(self, model):
        return sync_content_type_for(self, model)

    def _lookup_interface(self, device, interface_name):
        return sync_lookup_interface(self, device, interface_name)

    def _delete_by_coalesce(self, model, lookups):
        return sync_delete_by_coalesce(self, model, lookups)

    def _delete_dcim_site(self, row):
        return delete_dcim_site(self, row)

    def _delete_dcim_manufacturer(self, row):
        return delete_dcim_manufacturer(self, row)

    def _delete_dcim_devicerole(self, row):
        return delete_dcim_devicerole(self, row)

    def _delete_dcim_platform(self, row):
        return delete_dcim_platform(self, row)

    def _delete_dcim_devicetype(self, row):
        return delete_dcim_devicetype(self, row)

    def _delete_dcim_device(self, row):
        return delete_dcim_device(self, row)

    def _delete_dcim_virtualchassis(self, row):
        return delete_dcim_virtualchassis(self, row)

    def _delete_extras_taggeditem(self, row):
        return delete_extras_taggeditem(self, row)

    def _delete_dcim_interface(self, row):
        return delete_dcim_interface(self, row)

    def _delete_dcim_cable(self, row):
        return delete_dcim_cable(self, row)

    def _delete_dcim_macaddress(self, row):
        return delete_dcim_macaddress(self, row)

    def _delete_ipam_vlan(self, row):
        return delete_ipam_vlan(self, row)

    def _delete_ipam_vrf(self, row):
        return delete_ipam_vrf(self, row)

    def _delete_ipam_prefix(self, row):
        return delete_ipam_prefix(self, row)

    def _delete_ipam_ipaddress(self, row):
        return delete_ipam_ipaddress(self, row)

    def _delete_ipam_fhrpgroup(self, row):
        return delete_ipam_fhrpgroup(self, row)

    def _delete_dcim_inventoryitem(self, row):
        return delete_dcim_inventoryitem(self, row)

    def _delete_dcim_module(self, row):
        return delete_dcim_module(self, row)

    def _resolve_bgp_peer_for_delete(self, row):
        return resolve_bgp_peer_for_delete(self, row)

    def _resolve_bgp_scope_for_delete(self, row):
        return resolve_bgp_scope_for_delete(self, row)

    def _delete_netbox_peering_manager_peeringsession(self, row):
        return delete_netbox_peering_manager_peeringsession(self, row)

    def _delete_netbox_routing_bgppeer(self, row):
        return delete_netbox_routing_bgppeer(self, row)

    def _delete_netbox_routing_bgpaddressfamily(self, row):
        return delete_netbox_routing_bgpaddressfamily(self, row)

    def _delete_netbox_routing_bgppeeraddressfamily(self, row):
        return delete_netbox_routing_bgppeeraddressfamily(self, row)

    def _delete_netbox_routing_ospfinstance(self, row):
        return delete_netbox_routing_ospfinstance(self, row)

    def _delete_netbox_routing_ospfarea(self, row):
        return delete_netbox_routing_ospfarea(self, row)

    def _delete_netbox_routing_ospfinterface(self, row):
        return delete_netbox_routing_ospfinterface(self, row)

    def _delete_netbox_routing_prefixlistentry(self, row):
        return delete_netbox_routing_prefixlistentry(self, row)

    def _delete_netbox_routing_communitylistentry(self, row):
        return delete_netbox_routing_communitylistentry(self, row)

    def _delete_netbox_routing_routemapentry(self, row):
        return delete_netbox_routing_routemapentry(self, row)

    def _delete_netbox_routing_staticroute(self, row):
        return delete_netbox_routing_staticroute(self, row)

    def _delete_netbox_cisco_aci_acifabric(self, row):
        return delete_netbox_cisco_aci_acifabric(self, row)

    def _delete_netbox_cisco_aci_acipod(self, row):
        return delete_netbox_cisco_aci_acipod(self, row)

    def _delete_netbox_cisco_aci_acinode(self, row):
        return delete_netbox_cisco_aci_acinode(self, row)

    def _delete_netbox_cisco_aci_acitenant(self, row):
        return delete_netbox_cisco_aci_acitenant(self, row)

    def _delete_netbox_cisco_aci_acivrf(self, row):
        return delete_netbox_cisco_aci_acivrf(self, row)

    def _delete_netbox_cisco_aci_acibridgedomain(self, row):
        return delete_netbox_cisco_aci_acibridgedomain(self, row)

    def _delete_netbox_cisco_aci_acifilter(self, row):
        return delete_netbox_cisco_aci_acifilter(self, row)

    def _delete_netbox_cisco_aci_acil3out(self, row):
        return delete_netbox_cisco_aci_acil3out(self, row)

    def _delete_netbox_cisco_aci_aciappprofile(self, row):
        return delete_netbox_cisco_aci_aciappprofile(self, row)

    def _delete_netbox_cisco_aci_aciendpointgroup(self, row):
        return delete_netbox_cisco_aci_aciendpointgroup(self, row)

    def _delete_netbox_cisco_aci_acicontract(self, row):
        return delete_netbox_cisco_aci_acicontract(self, row)

    def _delete_netbox_cisco_aci_acisubject(self, row):
        return delete_netbox_cisco_aci_acisubject(self, row)

    def _delete_netbox_cisco_aci_acifilterentry(self, row):
        return delete_netbox_cisco_aci_acifilterentry(self, row)

    def _delete_netbox_cisco_aci_acisubjectfilter(self, row):
        return delete_netbox_cisco_aci_acisubjectfilter(self, row)

    def _delete_netbox_cisco_aci_acistaticportbinding(self, row):
        return delete_netbox_cisco_aci_acistaticportbinding(self, row)

    def _apply_dcim_site(self, row):
        return apply_dcim_site(self, row)

    def _apply_dcim_manufacturer(self, row):
        return apply_dcim_manufacturer(self, row)

    def _apply_dcim_platform(self, row):
        return apply_dcim_platform(self, row)

    def _apply_dcim_devicerole(self, row):
        return apply_dcim_devicerole(self, row)

    def _apply_dcim_devicetype(self, row):
        return apply_dcim_devicetype(self, row)

    def _apply_dcim_virtualchassis(self, row):
        return apply_dcim_virtualchassis(self, row)

    def _apply_dcim_device(self, row):
        return apply_dcim_device(self, row)

    def _apply_dcim_interface(self, row):
        return apply_dcim_interface(self, row)

    def _apply_extras_taggeditem(self, row):
        return apply_extras_taggeditem(self, row)

    def _lookup_cable_between(self, interface, remote_interface):
        return lookup_cable_between(self, interface, remote_interface)

    def _apply_dcim_cable(self, row):
        return apply_dcim_cable(self, row)

    def _apply_dcim_macaddress(self, row):
        return apply_dcim_macaddress(self, row)

    def _apply_ipam_vlan(self, row):
        return apply_ipam_vlan(self, row)

    def _apply_ipam_vrf(self, row):
        return apply_ipam_vrf(self, row)

    def _apply_ipam_prefix(self, row):
        return apply_ipam_prefix(self, row)

    def _apply_ipam_ipaddress(self, row):
        return apply_ipam_ipaddress(self, row)

    def _apply_ipam_fhrpgroup(self, row):
        return apply_ipam_fhrpgroup(self, row)

    def _apply_dcim_inventoryitem(self, row):
        return apply_dcim_inventoryitem(self, row)

    def _apply_dcim_module(self, row):
        return apply_dcim_module(self, row)

    def _apply_netbox_routing_bgppeer(self, row):
        return apply_netbox_routing_bgppeer(self, row)

    def _apply_netbox_routing_bgpaddressfamily(self, row):
        return apply_netbox_routing_bgpaddressfamily(self, row)

    def _apply_netbox_routing_bgppeeraddressfamily(self, row):
        return apply_netbox_routing_bgppeeraddressfamily(self, row)

    def _apply_netbox_routing_ospfinstance(self, row):
        return apply_netbox_routing_ospfinstance(self, row)

    def _apply_netbox_routing_ospfarea(self, row):
        return apply_netbox_routing_ospfarea(self, row)

    def _apply_netbox_routing_ospfinterface(self, row):
        return apply_netbox_routing_ospfinterface(self, row)

    def _apply_netbox_routing_prefixlistentry(self, row):
        return apply_netbox_routing_prefixlistentry(self, row)

    def _apply_netbox_routing_communitylistentry(self, row):
        return apply_netbox_routing_communitylistentry(self, row)

    def _apply_netbox_routing_routemapentry(self, row):
        return apply_netbox_routing_routemapentry(self, row)

    def _apply_netbox_routing_staticroute(self, row):
        return apply_netbox_routing_staticroute(self, row)

    def _apply_netbox_peering_manager_peeringsession(self, row):
        return apply_netbox_peering_manager_peeringsession(self, row)

    def _apply_netbox_dlm_softwareversion(self, row):
        return apply_netbox_dlm_softwareversion(self, row)

    def _apply_netbox_dlm_hardwarenotice(self, row):
        return apply_netbox_dlm_hardwarenotice(self, row)

    def _apply_netbox_dlm_devicesoftware(self, row):
        return apply_netbox_dlm_devicesoftware(self, row)

    def _apply_netbox_dlm_inventoryitemsoftware(self, row):
        return apply_netbox_dlm_inventoryitemsoftware(self, row)

    def _apply_netbox_dlm_cve(self, row):
        return apply_netbox_dlm_cve(self, row)

    def _apply_netbox_dlm_vulnerability(self, row):
        return apply_netbox_dlm_vulnerability(self, row)

    def _delete_netbox_dlm_softwareversion(self, row):
        return delete_netbox_dlm_softwareversion(self, row)

    def _delete_netbox_dlm_hardwarenotice(self, row):
        return delete_netbox_dlm_hardwarenotice(self, row)

    def _delete_netbox_dlm_devicesoftware(self, row):
        return delete_netbox_dlm_devicesoftware(self, row)

    def _delete_netbox_dlm_inventoryitemsoftware(self, row):
        return delete_netbox_dlm_inventoryitemsoftware(self, row)

    def _delete_netbox_dlm_cve(self, row):
        return delete_netbox_dlm_cve(self, row)

    def _delete_netbox_dlm_vulnerability(self, row):
        return delete_netbox_dlm_vulnerability(self, row)

    def _apply_netbox_cisco_aci_acifabric(self, row):
        return apply_netbox_cisco_aci_acifabric(self, row)

    def _apply_netbox_cisco_aci_acipod(self, row):
        return apply_netbox_cisco_aci_acipod(self, row)

    def _apply_netbox_cisco_aci_acinode(self, row):
        return apply_netbox_cisco_aci_acinode(self, row)

    def _apply_netbox_cisco_aci_acitenant(self, row):
        return apply_netbox_cisco_aci_acitenant(self, row)

    def _apply_netbox_cisco_aci_acivrf(self, row):
        return apply_netbox_cisco_aci_acivrf(self, row)

    def _apply_netbox_cisco_aci_acibridgedomain(self, row):
        return apply_netbox_cisco_aci_acibridgedomain(self, row)

    def _apply_netbox_cisco_aci_acifilter(self, row):
        return apply_netbox_cisco_aci_acifilter(self, row)

    def _apply_netbox_cisco_aci_acil3out(self, row):
        return apply_netbox_cisco_aci_acil3out(self, row)

    def _apply_netbox_cisco_aci_aciappprofile(self, row):
        return apply_netbox_cisco_aci_aciappprofile(self, row)

    def _apply_netbox_cisco_aci_aciendpointgroup(self, row):
        return apply_netbox_cisco_aci_aciendpointgroup(self, row)

    def _apply_netbox_cisco_aci_acicontract(self, row):
        return apply_netbox_cisco_aci_acicontract(self, row)

    def _apply_netbox_cisco_aci_acisubject(self, row):
        return apply_netbox_cisco_aci_acisubject(self, row)

    def _apply_netbox_cisco_aci_acifilterentry(self, row):
        return apply_netbox_cisco_aci_acifilterentry(self, row)

    def _apply_netbox_cisco_aci_acisubjectfilter(self, row):
        return apply_netbox_cisco_aci_acisubjectfilter(self, row)

    def _apply_netbox_cisco_aci_acistaticportbinding(self, row):
        return apply_netbox_cisco_aci_acistaticportbinding(self, row)

    # The opt-in VMware sync (sync_vmware_apply.py). Rows come only from the
    # VMware step of the fetch, which runs with the source's `sync_vmware` on.
    def _apply_virtualization_cluster(self, row):
        return apply_virtualization_cluster(self, row)

    def _apply_virtualization_virtualmachine(self, row):
        return apply_virtualization_virtualmachine(self, row)

    def _apply_virtualization_vminterface(self, row):
        return apply_virtualization_vminterface(self, row)

    def _delete_virtualization_cluster(self, row):
        return delete_virtualization_cluster(self, row)

    def _delete_virtualization_virtualmachine(self, row):
        return delete_virtualization_virtualmachine(self, row)

    def _delete_virtualization_vminterface(self, row):
        return delete_virtualization_vminterface(self, row)
