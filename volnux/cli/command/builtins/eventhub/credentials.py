import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

DEFAULT_REGISTRY_URL = "https://eventshub.duckdns.org"


def normalize_registry_url(url: str) -> str:
    cleaned = url.strip().rstrip("/")
    if not cleaned:
        return DEFAULT_REGISTRY_URL
    if not cleaned.startswith(("http://", "https://")):
        cleaned = f"https://{cleaned}"
    return cleaned


def default_config_dir() -> Path:
    override = os.environ.get("VOLNUX_CONFIG_DIR")
    if override:
        return Path(override).expanduser()
    xdg = os.environ.get("XDG_CONFIG_HOME")
    if xdg:
        return Path(xdg).expanduser() / "volnux"
    return Path.home() / ".config" / "volnux"


@dataclass
class StoredCredential:
    token: str
    username: str = ""
    email: str = ""
    scopes: List[str] = field(default_factory=list)
    expires_at: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "token": self.token,
            "username": self.username,
            "email": self.email,
            "scopes": list(self.scopes),
            "expires_at": self.expires_at,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "StoredCredential":
        return cls(
            token=str(data.get("token", "")),
            username=str(data.get("username", "")),
            email=str(data.get("email", "")),
            scopes=list(data.get("scopes", [])),
            expires_at=data.get("expires_at"),
        )


class CredentialStore:
    """Manages per-registry credentials in ~/.config/volnux/."""

    def __init__(self, path: Optional[Path] = None):
        self.path = path or (default_config_dir() / "credentials.json")

    def _read_raw(self) -> Dict[str, Any]:
        if not self.path.exists():
            return {"default_registry": DEFAULT_REGISTRY_URL, "registries": {}}
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                return {
                    "default_registry": DEFAULT_REGISTRY_URL,
                    "registries": {},
                }
            data.setdefault("default_registry", DEFAULT_REGISTRY_URL)
            data.setdefault("registries", {})
            return data
        except (OSError, json.JSONDecodeError):
            return {"default_registry": DEFAULT_REGISTRY_URL, "registries": {}}

    def _write_raw(self, data: Dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(self.path.parent, 0o700)
        except OSError:
            pass
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
        try:
            os.chmod(tmp, 0o600)
        except OSError:
            pass
        tmp.replace(self.path)

    def resolve_registry_url(self, explicit_url: Optional[str] = None) -> str:
        if explicit_url and explicit_url.strip():
            return normalize_registry_url(explicit_url)
        env_url = os.environ.get("EVENTHUB_API_URL", "").strip()
        if env_url:
            return normalize_registry_url(env_url)
        data = self._read_raw()
        stored_default = str(data.get("default_registry", "")).strip()
        if stored_default:
            return normalize_registry_url(stored_default)
        return DEFAULT_REGISTRY_URL

    def set_default_registry(self, url: str) -> str:
        normalized = normalize_registry_url(url)
        data = self._read_raw()
        data["default_registry"] = normalized
        self._write_raw(data)
        return normalized

    def get_default_registry(self) -> str:
        return normalize_registry_url(
            str(self._read_raw().get("default_registry", DEFAULT_REGISTRY_URL))
        )

    def get_credential(self, registry_url: str) -> Optional[StoredCredential]:
        env_token = os.environ.get("EVENTHUB_TOKEN", "").strip()
        if env_token:
            return StoredCredential(token=env_token)
        normalized = normalize_registry_url(registry_url)
        data = self._read_raw()
        entry = data.get("registries", {}).get(normalized)
        if not isinstance(entry, dict) or not entry.get("token"):
            return None
        return StoredCredential.from_dict(entry)

    def save_credential(
        self,
        registry_url: str,
        credential: StoredCredential,
        set_as_default: bool = False,
    ) -> None:
        normalized = normalize_registry_url(registry_url)
        data = self._read_raw()
        data.setdefault("registries", {})[normalized] = credential.to_dict()
        if set_as_default:
            data["default_registry"] = normalized
        self._write_raw(data)

    def delete_credential(self, registry_url: str) -> bool:
        normalized = normalize_registry_url(registry_url)
        data = self._read_raw()
        registries = data.get("registries", {})
        if normalized not in registries:
            return False
        del registries[normalized]
        self._write_raw(data)
        return True

    def list_registries(self) -> Dict[str, StoredCredential]:
        data = self._read_raw()
        result: Dict[str, StoredCredential] = {}
        for url, entry in data.get("registries", {}).items():
            if isinstance(entry, dict) and entry.get("token"):
                result[url] = StoredCredential.from_dict(entry)
        return result
