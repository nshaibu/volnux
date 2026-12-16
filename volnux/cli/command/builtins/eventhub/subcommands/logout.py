import argparse
from typing import Optional

from volnux.cli.command.base import CommandCategory, SubCommand

from ..credentials import CredentialStore


class LogoutSubCommand(SubCommand):
    name = "logout"
    help = "Remove stored EventHub credentials for a registry"
    category = CommandCategory.DEVELOPMENT

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "--url",
            dest="registry_url",
            default=None,
            help="EventHub API base URL to log out from.",
        )

    def handle(self, *args, **options) -> Optional[str]:
        store = CredentialStore()
        registry_url = store.resolve_registry_url(options.get("registry_url"))
        removed = store.delete_credential(registry_url)
        if removed:
            self.success(f"✓ Removed stored credentials for {registry_url}\n")
        else:
            self.warning(f"No stored credentials found for {registry_url}\n")
        return None
