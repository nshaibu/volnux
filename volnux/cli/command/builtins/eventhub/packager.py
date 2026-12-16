import gzip
import hashlib
import io
import json
import tarfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import jsonschema

from volnux.exceptions import CommandError

MANIFEST_FILENAME = "volnux.manifest.json"
MAX_COMPRESSED_BYTES = 10 * 1024 * 1024  # 10 MiB
MAX_UNPACKED_BYTES = 50 * 1024 * 1024  # 50 MiB
MAX_ENTRIES = 1000

EXCLUDED_DIRS = frozenset(
    {
        ".git",
        ".hg",
        ".svn",
        "__pycache__",
        ".pytest_cache",
        ".mypy_cache",
        ".ruff_cache",
        ".venv",
        "venv",
        "node_modules",
        "dist",
        "build",
        ".idea",
        ".vscode",
    }
)

EXCLUDED_FILES = frozenset({".DS_Store", "Thumbs.db"})
EXCLUDED_SUFFIXES = (".pyc", ".pyo", ".egg-info")


@dataclass
class PackedArchive:
    path: Path
    name: str
    version: str
    sha256: str
    size_bytes: int
    file_count: int
    manifest: Dict[str, Any]


def _schema_path() -> Path:
    root = Path(__file__).resolve().parents[4]
    return root.joinpath("manifest", "schema", "event", "v1.json")


def load_manifest_schema() -> Dict[str, Any]:
    path = _schema_path()
    if not path.exists():
        raise CommandError(
            f"Bundled EventHub manifest schema not found at {path}."
        )
    return json.loads(path.read_text(encoding="utf-8"))


def _validate_manifest_schema(manifest: Dict[str, Any]) -> None:
    schema = load_manifest_schema()
    validator = jsonschema.Draft202012Validator(schema)
    schema_errors = sorted(
        validator.iter_errors(manifest), key=lambda e: list(e.absolute_path)
    )
    if not schema_errors:
        return
    lines = [
        f"Manifest validation failed ({len(schema_errors)} error(s)):"
    ]
    for err in schema_errors:
        loc = ".".join(str(p) for p in err.absolute_path) or "(root)"
        lines.append(f"  - [{loc}] {err.message}")
    raise CommandError("\n".join(lines))


def _load_manifest_file(project_dir: Path) -> Dict[str, Any]:
    manifest_path = project_dir / MANIFEST_FILENAME
    if not manifest_path.is_file():
        raise CommandError(
            f"Missing {MANIFEST_FILENAME} in {project_dir}. "
            "Run 'volnux manifest generate' or create "
            "volnux.manifest.json first."
        )
    try:
        return json.loads(manifest_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise CommandError(f"Invalid JSON in {manifest_path}: {exc}") from exc


def validate_package_dir(
    project_dir: Path,
) -> Tuple[Dict[str, Any], List[str]]:
    """
    Validate a package directory before packing.
    Returns (manifest_dict, warnings). Raises CommandError on blocking issues.
    """
    if not project_dir.exists() or not project_dir.is_dir():
        raise CommandError(f"Package directory does not exist: {project_dir}")

    manifest = _load_manifest_file(project_dir)
    _validate_manifest_schema(manifest)

    warnings: List[str] = []
    for required_file in ("README.md", "LICENSE"):
        if not (project_dir / required_file).is_file():
            raise CommandError(
                f"Required file '{required_file}' is missing "
                f"from {project_dir}."
            )
    if not (project_dir / "src").is_dir():
        warnings.append(
            "Directory 'src/' was not found; EventHub recommends "
            "placing Python modules under src/."
        )

    return manifest, warnings


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _should_exclude(rel_path: Path) -> bool:
    for part in rel_path.parts:
        if part in EXCLUDED_DIRS:
            return True
        if part.startswith(".env"):
            return True
        if any(part.endswith(suffix) for suffix in EXCLUDED_SUFFIXES):
            return True
    if rel_path.name in EXCLUDED_FILES:
        return True
    return False


def _collect_pack_files(
    project_dir: Path, archive_path: Path
) -> Tuple[List[Tuple[str, Path]], int]:
    files_to_pack: List[Tuple[str, Path]] = []
    total_unpacked = 0
    resolved_archive = archive_path.resolve()
    for item in sorted(project_dir.rglob("*")):
        if not item.is_file() or item.is_symlink():
            continue
        rel = item.relative_to(project_dir)
        if _should_exclude(rel) or item.resolve() == resolved_archive:
            continue
        total_unpacked += item.stat().st_size
        files_to_pack.append((rel.as_posix(), item))
    return files_to_pack, total_unpacked


def _build_tar_gz(files_to_pack: List[Tuple[str, Path]]) -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=buf, mtime=0) as gz:
        with tarfile.open(
            fileobj=gz, mode="w", format=tarfile.USTAR_FORMAT
        ) as tar:
            for arcname, file_path in files_to_pack:
                data = file_path.read_bytes()
                info = tarfile.TarInfo(name=arcname)
                info.size = len(data)
                info.mode = 0o644
                info.mtime = 0
                info.uid = 0
                info.gid = 0
                info.uname = ""
                info.gname = ""
                tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def pack_directory(
    project_dir: Path,
    output_dir: Optional[Path] = None,
) -> PackedArchive:
    """
    Build a deterministic USTAR .tar.gz archive compliant with EventHub's
    publication contract (size limits, entry count, portable headers).
    """
    project_dir = project_dir.expanduser().resolve()
    manifest, _ = validate_package_dir(project_dir)

    pkg = manifest.get("package", {})
    name = str(pkg.get("name", "")).strip()
    version = str(pkg.get("version", "")).strip()
    if not name or not version:
        raise CommandError(
            "Manifest must declare package.name and package.version."
        )

    dest_dir = (output_dir or (project_dir / "dist")).expanduser().resolve()
    dest_dir.mkdir(parents=True, exist_ok=True)
    archive_path = dest_dir / f"{name}-{version}.tar.gz"

    files_to_pack, total_unpacked = _collect_pack_files(
        project_dir, archive_path
    )
    if len(files_to_pack) > MAX_ENTRIES:
        raise CommandError(
            f"Archive would contain {len(files_to_pack)} files, "
            f"exceeding the limit of {MAX_ENTRIES}."
        )
    if total_unpacked > MAX_UNPACKED_BYTES:
        raise CommandError(
            f"Unpacked archive size ({total_unpacked} bytes) "
            "exceeds the 50 MiB limit."
        )

    compressed = _build_tar_gz(files_to_pack)
    if len(compressed) > MAX_COMPRESSED_BYTES:
        raise CommandError(
            f"Compressed archive size ({len(compressed)} bytes) "
            "exceeds the 10 MiB limit."
        )

    archive_path.write_bytes(compressed)
    digest = hashlib.sha256(compressed).hexdigest()
    return PackedArchive(
        path=archive_path,
        name=name,
        version=version,
        sha256=digest,
        size_bytes=len(compressed),
        file_count=len(files_to_pack),
        manifest=manifest,
    )
