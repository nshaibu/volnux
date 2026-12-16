import argparse
import tempfile
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from volnux.cli.command.base import CommandCategory, SubCommand
from volnux.exceptions import CommandError

from ..client import EventHubClient
from ..credentials import CredentialStore
from ..packager import pack_directory, sha256_file


class PushSubCommand(SubCommand):
    name = "push"
    help = "Validate, pack, and publish an event package to EventHub"
    category = CommandCategory.DEVELOPMENT

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "target",
            nargs="?",
            default=".",
            help=(
                "Path to a package directory or a pre-built "
                ".tar.gz archive (defaults to '.')."
            ),
        )
        parser.add_argument(
            "--scope",
            default=None,
            help=(
                "Organization namespace slug to publish under "
                "(defaults to personal namespace)."
            ),
        )
        parser.add_argument(
            "--dry-run",
            action="store_true",
            default=False,
            help="Run server-side preview and validation without publishing.",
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

        target = Path(options.get("target") or ".").expanduser().resolve()
        scope: Optional[str] = options.get("scope")
        dry_run: bool = bool(options.get("dry_run"))

        if not target.exists():
            raise CommandError(f"Path not found: {target}")

        archive_path, checksum, temp_dir_ctx = self._prepare_archive(target)
        try:
            with EventHubClient(registry_url, token=cred.token) as client:
                if dry_run:
                    preview = client.preview_publish(
                        archive_path, checksum, scope=scope
                    )
                    self._print_preview(preview, checksum)
                    return None
                result = client.publish(archive_path, checksum, scope=scope)
            self._print_published(result, archive_path.name)
            return None
        finally:
            if temp_dir_ctx is not None:
                temp_dir_ctx.cleanup()

    def _prepare_archive(
        self, target: Path
    ) -> Tuple[Path, str, Optional[tempfile.TemporaryDirectory]]:
        if target.is_dir():
            temp_ctx = tempfile.TemporaryDirectory(prefix="volnux-pack-")
            packed = pack_directory(target, output_dir=Path(temp_ctx.name))
            self.stdout.write(
                f"Packed {packed.name}@{packed.version} "
                f"({packed.file_count} files, {packed.size_bytes:,} bytes)\n"
            )
            return packed.path, packed.sha256, temp_ctx
        if target.is_file() and target.name.endswith(".tar.gz"):
            return target, sha256_file(target), None
        raise CommandError(
            "Target must be a package directory or a .tar.gz archive."
        )

    def _print_preview(
        self, preview: Dict[str, Any], checksum: str
    ) -> None:
        self.success("✓ Dry-run preview succeeded (not published)\n")
        manifest = preview.get("manifest") or {}
        pkg = manifest.get("package") or {}
        events = manifest.get("events") or []
        name = pkg.get("name", "?")
        version = pkg.get("version", "?")
        self.stdout.write(f"  Package: {name}@{version}\n")
        self.stdout.write(f"  Events:  {len(events)}\n")
        self.stdout.write(f"  SHA-256: sha256:{checksum}\n")

    def _print_published(
        self, result: Dict[str, Any], fallback_name: str
    ) -> None:
        coord = result.get("coordinate") or result.get("package")
        if not coord:
            coord = fallback_name
        self.success(f"✓ Published {coord}\n")
        if result.get("sha256"):
            self.stdout.write(f"  SHA-256: sha256:{result['sha256']}\n")
        if result.get("download_url"):
            self.stdout.write(f"  Download: {result['download_url']}\n")
