import argparse
from typing import Optional

from volnux.cli.command.base import CommandCategory, SubCommand

from ..credentials import CredentialStore


class ConfigSubCommand(SubCommand):
    name = "config"
    help = "View or update EventHub CLI configuration (default registry URL)"
    category = CommandCategory.DEVELOPMENT

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "--set-url",
            dest="set_url",
            default=None,
            help=(
                "Set the default EventHub API URL "
                "(e.g. https://eventshub.duckdns.org)."
            ),
        )

    def handle(self, *args, **options) -> Optional[str]:
        store = CredentialStore()
        if options.get("set_url"):
            normalized = store.set_default_registry(options["set_url"])
            self.success(f"✓ Default EventHub registry set to {normalized}\n")
            return None

        default_url = store.get_default_registry()
        resolved = store.resolve_registry_url()
        registries = store.list_registries()

        self.stdout.write(f"Config file:      {store.path}\n")
        self.stdout.write(f"Default registry: {default_url}\n")
        if resolved != default_url:
            self.stdout.write(f"Active (via env): {resolved}\n")
        if registries:
            self.stdout.write("\nAuthenticated registries:\n")
            for url, cred in registries.items():
                marker = "*" if url == resolved else " "
                self.stdout.write(f"  {marker} {url} (@{cred.username})\n")
        else:
            self.stdout.write(
                "\nNo authenticated registries. Run 'volnux eventhub login'.\n"
            )
        return None
