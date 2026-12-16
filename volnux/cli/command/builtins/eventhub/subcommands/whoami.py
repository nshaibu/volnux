import argparse
import json
from typing import Optional

from volnux.cli.command.base import CommandCategory, SubCommand
from volnux.exceptions import CommandError

from ..client import EventHubClient
from ..credentials import CredentialStore


class WhoamiSubCommand(SubCommand):
    name = "whoami"
    help = "Display the currently authenticated EventHub user and token scopes"
    category = CommandCategory.DEVELOPMENT

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "--url",
            dest="registry_url",
            default=None,
            help="EventHub API base URL.",
        )
        parser.add_argument(
            "--json",
            dest="json_output",
            action="store_true",
            default=False,
            help="Print output as JSON.",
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

        with EventHubClient(registry_url, token=cred.token) as client:
            info = client.whoami()

        if options.get("json_output"):
            self.stdout.write(
                json.dumps({"registry": registry_url, **info}, indent=2) + "\n"
            )
            return None

        user = info.get("user") or {}
        scopes = info.get("scopes") or []
        self.stdout.write(f"Registry: {registry_url}\n")
        self.stdout.write(f"User:     @{user.get('username', '')}\n")
        if user.get("display_name"):
            self.stdout.write(f"Name:     {user.get('display_name')}\n")
        self.stdout.write(f"Email:    {user.get('email', '')}\n")
        scopes_str = ", ".join(scopes) if scopes else "(browser session)"
        self.stdout.write(f"Scopes:   {scopes_str}\n")
        return None
