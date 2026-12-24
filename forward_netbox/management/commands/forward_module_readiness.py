from __future__ import annotations

import json
import os
from pathlib import Path

from dcim.models import Device
from dcim.models.device_components import ModuleBay
from django.core.management.base import BaseCommand
from django.core.management.base import CommandError
from django.utils import timezone
from django.utils.text import slugify

from forward_netbox.ports.exceptions import ForwardClientError
from forward_netbox.ports.forward_api import get_latest_processed_snapshot_id
from forward_netbox.ports.forward_api import LATEST_PROCESSED_SNAPSHOT
from forward_netbox.ports.forward_api import run_nqe_query
from forward_netbox.ports.models import ForwardSource
from forward_netbox.ports.models import ForwardSync
from forward_netbox.utilities.module_readiness import summarize_module_readiness
from forward_netbox.utilities.query_registry import get_query_specs
from forward_netbox.utilities.query_registry import get_seeded_builtin_query_spec
from forward_netbox.utilities.query_registry import resolve_query_specs_for_client
from forward_netbox.utilities.tenancy import find_by_name


class Command(BaseCommand):
    help = "Report the branch-native module bay creation plan."

    def add_arguments(self, parser):
        parser.add_argument(
            "--tenant",
            default="",
            help="Tenant name, when two tenants use the same source or sync name.",
        )
        parser.add_argument(
            "--sync-name",
            default=os.getenv("FORWARD_MODULE_READINESS_SYNC_NAME", ""),
            help="Existing Forward Sync to use for source, snapshot, and query map settings.",
        )
        parser.add_argument(
            "--source-name",
            default=os.getenv(
                "FORWARD_MODULE_READINESS_SOURCE_NAME",
                os.getenv("FORWARD_SMOKE_SOURCE_NAME", "smoke-source"),
            ),
            help="Existing Forward Source to use when --sync-name is not provided.",
        )
        parser.add_argument(
            "--network-id",
            default=os.getenv("FORWARD_MODULE_READINESS_NETWORK_ID", ""),
            help="Forward network override. Defaults to the selected source network.",
        )
        parser.add_argument(
            "--snapshot-id",
            default=os.getenv(
                "FORWARD_MODULE_READINESS_SNAPSHOT_ID",
                os.getenv("FORWARD_SMOKE_SNAPSHOT_ID", LATEST_PROCESSED_SNAPSHOT),
            ),
            help="Forward snapshot selector. Defaults to latestProcessed.",
        )
        parser.add_argument(
            "--output-dir",
            default=os.getenv(
                "FORWARD_MODULE_READINESS_OUTPUT_DIR",
                "/tmp/forward-netbox-module-readiness",
            ),
            help="Directory where the read-only summary file will be written.",
        )

    def handle(self, *args, **options):
        sync, source = self._resolve_sync_and_source(options)
        client = source.get_client()
        network_id = options["network_id"] or (
            sync.get_network_id() if sync else source.network_id
        )
        snapshot_selector = sync.get_snapshot_id() if sync else options["snapshot_id"]
        if not network_id:
            raise CommandError("Set --network-id or configure a network on the source.")
        snapshot_id = self._resolve_snapshot_id(
            client,
            network_id=network_id,
            snapshot_selector=snapshot_selector,
        )
        rows = self._fetch_module_rows(
            sync,
            client,
            network_id=network_id,
            snapshot_id=snapshot_id,
        )
        report = summarize_module_readiness(
            rows,
            existing_devices=set(Device.objects.values_list("name", flat=True)),
            existing_module_bays=set(
                ModuleBay.objects.values_list("device__name", "name")
            ),
        )
        output_dir = self._output_dir(options["output_dir"], sync=sync, source=source)
        output_dir.mkdir(parents=True, exist_ok=True)
        summary_path = output_dir / "summary.json"
        summary_path.write_text(
            json.dumps(report.as_dict(), indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )

        self.stdout.write(
            "Module readiness: "
            f"candidates={report.candidate_rows}, "
            f"existing_bay_rows={report.existing_bay_rows}, "
            f"missing_bay_rows={report.missing_bay_rows}, "
            f"missing_device_rows={report.missing_device_rows}, "
            f"unique_missing_bays={report.unique_missing_bays}"
        )
        self.stdout.write(f"Summary: {summary_path}")
        self.stdout.write(
            self.style.SUCCESS(
                "The sync creates each missing module bay in its native branch before "
                "applying the corresponding module row."
            )
        )

    def _resolve_sync_and_source(self, options):
        sync_name = str(options["sync_name"] or "").strip()
        if sync_name:
            sync = find_by_name(ForwardSync, sync_name, options.get("tenant"))
            if sync is None:
                raise CommandError(f"Forward Sync `{sync_name}` was not found.")
            return sync, sync.source

        source_name = str(options["source_name"] or "").strip()
        if not source_name:
            raise CommandError("Set --sync-name or --source-name.")
        source = find_by_name(ForwardSource, source_name, options.get("tenant"))
        if source is None:
            raise CommandError(f"Forward Source `{source_name}` was not found.")
        return None, source

    def _resolve_snapshot_id(self, client, *, network_id, snapshot_selector):
        if snapshot_selector != LATEST_PROCESSED_SNAPSHOT:
            return snapshot_selector
        return get_latest_processed_snapshot_id(client, network_id)

    def _fetch_module_rows(self, sync, client, *, network_id, snapshot_id):
        specs = get_query_specs("dcim.module", maps=sync.get_maps() if sync else None)
        if not specs:
            specs = [
                get_seeded_builtin_query_spec("dcim.module", "Forward Modules"),
            ]
        specs = resolve_query_specs_for_client(specs, client)

        rows = []
        for spec in specs:
            try:
                rows.extend(
                    run_nqe_query(
                        client,
                        query=spec.query,
                        query_id=spec.run_query_id,
                        commit_id=spec.commit_id,
                        network_id=network_id,
                        snapshot_id=snapshot_id,
                        parameters=spec.merged_parameters(
                            sync.get_query_parameters() if sync else {}
                        ),
                        fetch_all=True,
                    )
                )
            except ForwardClientError as exc:
                raise CommandError(
                    f"Forward module readiness query `{spec.query_name}` failed: {exc}"
                ) from exc
        return rows

    def _output_dir(self, base_path, *, sync, source):
        label = sync.name if sync else source.name
        timestamp = timezone.now().strftime("%Y%m%dT%H%M%SZ")
        safe_label = slugify(label) or "forward-module-readiness"
        return Path(base_path) / f"{safe_label}-{timestamp}"
