import argparse
from typing import Optional

from volnux.cli.command.base import CommandCategory, SubCommand
from volnux.exceptions import CommandError

from ..client import EventHubClient, parse_coordinate
from ..credentials import CredentialStore


class YankSubCommand(SubCommand):
    name = "yank"
    help = (
        "Withdraw (yank) a published package release from default resolution"
    )
    category = CommandCategory.DEVELOPMENT

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "package",
            help=(
                "Package release to yank "
                "(e.g. my-pkg@1.0.0 or @org/my-pkg@1.0.0)."
            ),
        )
        parser.add_argument(
            "--reason",
            required=True,
            help="Explanation for yanking this release.",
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
        if not coord.version:
            raise CommandError(
                "Specify an exact version to yank (e.g. my-pkg@1.0.0)."
            )
        reason = options["reason"].strip()
        if not reason:
            raise CommandError("--reason cannot be empty.")

        if not options.get("yes"):
            prompt = (
                f"Yank {coord.display} on {registry_url}? "
                "Existing pins will remain downloadable. [y/N]: "
            )
            answer = input(prompt).strip().lower()
            if answer not in ("y", "yes"):
                self.warning("Yank cancelled.\n")
                return None

        with EventHubClient(registry_url, token=cred.token) as client:
            result = client.yank(coord, reason=reason)

        message = (result or {}).get("message") or f"Yanked {coord.display}."
        self.success(f"✓ {message}\n")
        return None
