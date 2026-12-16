import argparse
from pathlib import Path
from typing import Optional

from volnux.cli.command.base import CommandCategory, SubCommand

from ..packager import pack_directory


class PackSubCommand(SubCommand):
    name = "pack"
    help = "Validate and build a .tar.gz EventHub package archive"
    category = CommandCategory.DEVELOPMENT

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "path",
            nargs="?",
            default=".",
            help=(
                "Path to the event package directory "
                "(defaults to current directory)."
            ),
        )
        parser.add_argument(
            "--out",
            dest="output_dir",
            default=None,
            help="Output directory for the archive (defaults to <path>/dist).",
        )

    def handle(self, *args, **options) -> Optional[str]:
        project_dir = Path(options.get("path") or ".")
        output_dir = (
            Path(options["output_dir"]) if options.get("output_dir") else None
        )

        packed = pack_directory(project_dir, output_dir=output_dir)
        self.success(f"✓ Packed {packed.name}@{packed.version}\n")
        self.stdout.write(f"  Archive: {packed.path}\n")
        self.stdout.write(f"  Files:   {packed.file_count}\n")
        self.stdout.write(f"  Size:    {packed.size_bytes:,} bytes\n")
        self.stdout.write(f"  SHA-256: sha256:{packed.sha256}\n")
        return None
