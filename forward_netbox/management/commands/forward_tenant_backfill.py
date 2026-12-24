import json

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.core.management.base import BaseCommand
from django.core.management.base import CommandError

from forward_netbox.ports.models import ForwardSource
from forward_netbox.ports.tenancy import tenancy

ROWS_SHOWN = 50


class Command(BaseCommand):
    help = (
        "Stamp each Forward source's tenant on the rows its change log proves it "
        "created, report the rest, rename its scope tags and record the backfill "
        "complete."
    )

    def add_arguments(self, parser):
        parser.add_argument("--source", help="Source pk (default: every source).")
        parser.add_argument(
            "--assign-leftovers",
            action="store_true",
            help="Give the unproven rows to the source's tenant.",
        )
        parser.add_argument(
            "--accept-leftovers",
            metavar="ADMIN_USERNAME",
            help="Accept the leftover report as this administrator.",
        )

    def handle(self, *args, **options):
        sources = ForwardSource.objects.order_by("pk")
        if options["source"]:
            sources = sources.filter(pk=options["source"])
            if not sources:
                raise CommandError("No Forward source has that pk.")
        accepted_by = None
        if options["accept_leftovers"]:
            accepted_by = (
                get_user_model()
                .objects.filter(
                    username=options["accept_leftovers"],
                    is_superuser=True,
                    is_active=True,
                )
                .first()
            )
            if accepted_by is None:
                raise CommandError("--accept-leftovers needs an active administrator.")
        incomplete = 0
        service = tenancy.get()
        for source in sources:
            if options["assign_leftovers"]:
                service.backfill_source(source)
                service.assign_leftovers(source)
            leftovers = service.backfill_source(source)
            report = {
                "source": source.pk,
                "leftover_count": sum(len(pks) for pks in leftovers.values()),
                "leftover_rows": {
                    label: pks[:ROWS_SHOWN] for label, pks in leftovers.items()
                },
            }
            try:
                service.complete_backfill(source, accepted_by=accepted_by)
                report["complete"] = True
            except ValidationError as error:
                report["complete"] = False
                report["reason"] = " ".join(error.messages)
                incomplete += 1
            self.stdout.write(json.dumps(report))
        if incomplete:
            raise CommandError(f"Backfill is not complete for {incomplete} source(s).")
