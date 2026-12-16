import argparse
from typing import Optional

from volnux.cli.command.base import CommandCategory, SubCommand
from volnux.exceptions import CommandError

from ..client import EventHubClient, parse_coordinate
from ..credentials import CredentialStore


class VisibilitySubCommand(SubCommand):
    name = "visibility"
    help = "Change a package's visibility between public and private"
    category = CommandCategory.DEVELOPMENT

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "package",
            help="Package coordinate (e.g. my-pkg or @org/my-pkg).",
        )
        group = parser.add_mutually_exclusive_group(required=True)
        group.add_argument(
            "--private",
            action="store_true",
            help="Make the package private (authorized members only).",
        )
        group.add_argument(
            "--public",
            action="store_true",
            help="Make the package publicly discoverable.",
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
        is_private = bool(options.get("private"))

        with EventHubClient(registry_url, token=cred.token) as client:
            client.set_visibility(coord, is_private=is_private)

        label = "private" if is_private else "public"
        self.success(f"✓ Visibility for {coord.display} updated to {label}.\n")
        return None
