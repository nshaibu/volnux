import argparse
import json
from typing import Optional

from volnux.cli.command.base import CommandCategory, SubCommand

from ..client import EventHubClient, parse_coordinate
from ..credentials import CredentialStore


class InfoSubCommand(SubCommand):
    name = "info"
    help = "Inspect a package's metadata, events, and releases on EventHub"
    category = CommandCategory.DEVELOPMENT

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "package",
            help=(
                "Package coordinate "
                "(e.g. my-pkg, @org/my-pkg, or hub::my-pkg@1.0.0)."
            ),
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
        coord = parse_coordinate(options["package"])

        with EventHubClient(
            registry_url, token=cred.token if cred else None
        ) as client:
            detail = client.get_package(coord)

        if options.get("json_output"):
            self.stdout.write(json.dumps(detail, indent=2) + "\n")
            return None

        scope = detail.get("scope")
        name = detail.get("name", coord.name)
        title = f"@{scope}/{name}" if scope else name
        latest = detail.get("latest_version") or "—"
        visibility = "private" if detail.get("is_private") else "public"

        self.stdout.write(f"\n{self.style.BOLD(title)} ({visibility})\n")
        if detail.get("description"):
            self.stdout.write(f"  {detail['description']}\n")
        self.stdout.write(f"  Latest:  v{latest}\n")
        if detail.get("license"):
            self.stdout.write(f"  License: {detail['license']}\n")

        manifest = detail.get("manifest") or {}
        events = manifest.get("events") or []
        if events:
            self.stdout.write(f"\n  Exported events ({len(events)}):\n")
            for ev in events:
                ev_name = ev.get("name") or ev.get("class")
                ev_ver = ev.get("version") or "?"
                cats = ", ".join(ev.get("categories") or [])
                self.stdout.write(f"    - {ev_name}@{ev_ver} [{cats}]\n")

        versions = detail.get("versions") or []
        if versions:
            self.stdout.write(f"\n  Releases ({len(versions)}):\n")
            for ver in versions[:10]:
                tag = " (yanked)" if ver.get("is_yanked") else ""
                self.stdout.write(f"    - v{ver.get('version')}{tag}\n")
        self.stdout.write("\n")
        return None
