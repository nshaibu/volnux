import argparse
from typing import Optional

from volnux.cli.command.base import CommandCategory, SubCommand
from volnux.exceptions import CommandError

from ..client import EventHubClient, parse_coordinate
from ..credentials import CredentialStore


class TransferSubCommand(SubCommand):
    name = "transfer"
    help = "Transfer package ownership to an org or personal namespace"
    category = CommandCategory.DEVELOPMENT

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "package",
            help="Current package coordinate (e.g. my-pkg or @org/my-pkg).",
        )
        parser.add_argument(
            "--to",
            dest="destination",
            required=True,
            help=(
                "Destination organization slug (e.g. @new-org) "
                "or 'personal'."
            ),
        )
        parser.add_argument(
            "--yes",
            "-y",
            action="store_true",
            default=False,
            help="Skip interactive confirmation prompt.",
        )
        parser.add_argument(
            "--url",
            dest="registry_url",
            default=None,
            help="EventHub API base URL.",
        )

    def handle(self, *args, **options) -> Optional[str]:
        store = CredentialStore()
        registry_url = store.resolve_registry_url(options.get("registry_url"))
        cred = store.get_credential(registry_url)
        if not cred:
            raise CommandError(
                f"Not logged in to {registry_url}. "
                "Run 'volnux eventhub login' first."
            )

        coord = parse_coordinate(options["package"])
        destination = options["destination"].strip()

        if not options.get("yes"):
            prompt = (
                f"Transfer {coord.display} to '{destination}' "
                f"on {registry_url}? [y/N]: "
            )
            answer = input(prompt).strip().lower()
            if answer not in ("y", "yes"):
                self.warning("Transfer cancelled.\n")
                return None

        with EventHubClient(registry_url, token=cred.token) as client:
            client.transfer(coord, destination=destination)

        target_label = (
            coord.name
            if destination.lower() == "personal"
            else f"@{destination.lstrip('@')}/{coord.name}"
        )
        self.success(f"✓ Transferred {coord.display} -> {target_label}\n")
        return None
