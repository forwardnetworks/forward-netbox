import json

from django.core.management.base import BaseCommand
from django.core.management.base import CommandError

from forward_netbox.ports.models import ForwardSync
from forward_netbox.utilities.logging import SyncLogging
from forward_netbox.utilities.scope_ipam_audit import audit_global_ipam_scope
from forward_netbox.utilities.scope_ipam_audit import DELETE_CAUTION
from forward_netbox.utilities.scope_ipam_audit import GLOBAL_IPAM_AUDIT_MODELS
from forward_netbox.utilities.scope_ipam_audit import OUT_OF_SCOPE_CAUTION
from forward_netbox.utilities.tenancy import find_by_name


class Command(BaseCommand):
    help = (
        "Read-only audit of network-global IPAM (prefixes, VLANs, VRFs) that a "
        "sync's complete Forward result does not report. The result covers the "
        "devices in the sync's scope, so an object found only on devices the "
        "device-tag filters leave out is listed too. Device-tag scope prune "
        "is device-derived and never removes these global objects, so this "
        "reports them as review candidates. A model whose complete result cannot "
        "be had is reported as not measured. It never deletes anything."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--tenant",
            default="",
            help="Tenant name, when two tenants use the same source or sync name.",
        )
        parser.add_argument("--sync-id", type=int, default=0)
        parser.add_argument("--sync-name", default="")
        parser.add_argument(
            "--models",
            default="",
            help=(
                "Comma-separated subset of "
                + ",".join(GLOBAL_IPAM_AUDIT_MODELS)
                + " (default: all enabled)."
            ),
        )
        parser.add_argument("--limit", type=int, default=20, help="Sample size.")
        parser.add_argument(
            "--fail-on-stale",
            action="store_true",
            help=(
                "Exit non-zero when any NetBox global IPAM is absent from Forward, "
                "or a model is not measured."
            ),
        )

    def handle(self, *args, **options):
        if options["sync_id"] and options["sync_name"]:
            raise CommandError("Use either --sync-id or --sync-name, not both.")
        sync = self._resolve_sync(options)
        if sync is None:
            raise CommandError("No sync found for the requested selector.")
        if not sync.get_network_id():
            raise CommandError("Sync source has no network configured.")

        requested = [
            model.strip() for model in options["models"].split(",") if model.strip()
        ]
        unsupported = [
            model for model in requested if model not in GLOBAL_IPAM_AUDIT_MODELS
        ]
        if unsupported:
            raise CommandError(
                "Unsupported --models: "
                + ", ".join(unsupported)
                + ". Supported: "
                + ", ".join(GLOBAL_IPAM_AUDIT_MODELS)
                + "."
            )

        client = sync.source.get_client()
        logger = SyncLogging()
        payload = audit_global_ipam_scope(
            sync,
            client,
            logger,
            models=requested or None,
            sample_limit=int(options["limit"] or 20),
        )
        remediation = []
        if payload["total_stale"]:
            remediation.append(
                f"{payload['total_stale']} NetBox global IPAM object(s) are absent "
                "from the complete Forward result. Device-tag scope prune does not "
                "remove global IPAM (prefixes/VLANs/VRFs are not device-owned). "
                "Review the `stale_sample` per model and delete confirmed-stale "
                "objects manually in NetBox; nothing is deleted automatically. "
                f"{OUT_OF_SCOPE_CAUTION} {DELETE_CAUTION}"
            )
        if payload["not_measured"]:
            remediation.append(
                f"{', '.join(payload['not_measured'])} not measured, so nothing "
                "there is judged stale or current. See `reason` per model, fix "
                "the cause and run the audit again."
            )
        payload["remediation"] = " ".join(remediation)
        self.stdout.write(json.dumps(payload, indent=2, default=str))

        # An unmeasured model has not passed the check.
        if options["fail_on_stale"] and (
            payload["total_stale"] or payload["not_measured"]
        ):
            raise SystemExit(1)

    def _resolve_sync(self, options):
        sync_id = int(options.get("sync_id") or 0)
        sync_name = (options.get("sync_name") or "").strip()
        if sync_id:
            return ForwardSync.objects.filter(pk=sync_id).first()
        if sync_name:
            return find_by_name(ForwardSync, sync_name, options.get("tenant"))
        return ForwardSync.objects.order_by("-id").first()
