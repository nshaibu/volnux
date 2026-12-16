import argparse
import json
from typing import Optional

from volnux.cli.command.base import CommandCategory, SubCommand

from ..client import EventHubClient
from ..credentials import CredentialStore


class SearchSubCommand(SubCommand):
    name = "search"
    help = "Search packages published on EventHub"
    category = CommandCategory.DEVELOPMENT

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "query",
            nargs="?",
            default=None,
            help=(
                "Search keywords (optional; "
                "lists recent packages if omitted)."
            ),
        )
        parser.add_argument(
            "--category",
            default=None,
            help="Filter by event category (e.g. EXTRACT, TRANSFORM, LOAD).",
        )
        parser.add_argument(
            "--limit",
            type=int,
            default=20,
            help="Maximum number of results to display (default: 20).",
        )
        parser.add_argument(
            "--json",
            dest="json_output",
            action="store_true",
            default=False,
            help="Emit raw JSON response.",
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

        with EventHubClient(
            registry_url, token=cred.token if cred else None
        ) as client:
            items, meta = client.search_packages(
                query=options.get("query"),
                category=options.get("category"),
                page_size=options.get("limit") or 20,
            )

        if options.get("json_output"):
            self.stdout.write(
                json.dumps({"data": items, "meta": meta}, indent=2) + "\n"
            )
            return None

        if not items:
            self.warning("No matching packages found.\n")
            return None

        total = meta.get("total", len(items))
        self.stdout.write(f"\nFound {total} package(s) on {registry_url}:\n\n")
        for pkg in items:
            scope = pkg.get("scope")
            name = pkg.get("name", "")
            coord = f"@{scope}/{name}" if scope else name
            version = pkg.get("latest_version") or "—"
            desc = (pkg.get("description") or "").strip()
            self.stdout.write(
                f"  {self.style.BOLD(coord):<35} v{version:<10} {desc}\n"
            )
        self.stdout.write("\n")
        return None
