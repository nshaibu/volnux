from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote

import httpx

from volnux.exceptions import CommandError


@dataclass
class PackageCoordinate:
    scope: Optional[str]
    name: str
    version: Optional[str] = None

    @property
    def api_segment(self) -> str:
        if self.scope:
            return (
                f"/@{quote(self.scope, safe='')}/{quote(self.name, safe='')}"
            )
        return f"/{quote(self.name, safe='')}"

    @property
    def display(self) -> str:
        base = f"@{self.scope}/{self.name}" if self.scope else self.name
        if self.version:
            return f"{base}@{self.version}"
        return base


def parse_coordinate(raw: str) -> PackageCoordinate:
    """
    Parse a package reference in any of these forms:
      - my-pkg
      - my-pkg@1.0.0
      - @org/my-pkg
      - @org/my-pkg@1.0.0
      - hub::my-pkg@1.0.0
      - hub::@org/my-pkg@1.0.0
    """
    value = raw.strip()
    if value.startswith("hub::"):
        value = value[5:]
    if not value:
        raise CommandError("Package coordinate cannot be empty.")

    scope: Optional[str] = None
    if value.startswith("@"):
        if "/" not in value:
            raise CommandError(
                f"Invalid scoped coordinate '{raw}'. "
                "Expected '@scope/name' or '@scope/name@version'."
            )
        scope_part, rest = value[1:].split("/", 1)
        scope = scope_part.strip()
        value = rest
    elif "/" in value:
        scope_part, rest = value.split("/", 1)
        scope = scope_part.strip()
        value = rest

    version: Optional[str] = None
    if "@" in value:
        name_part, version_part = value.rsplit("@", 1)
        name = name_part.strip()
        version = version_part.strip() or None
    else:
        name = value.strip()

    if not name:
        raise CommandError(
            f"Invalid package coordinate '{raw}': missing package name."
        )
    return PackageCoordinate(scope=scope or None, name=name, version=version)


class EventHubAPIError(CommandError):
    """Structured error returned by the EventHub HTTP API."""

    def __init__(
        self,
        message: str,
        status_code: int = 0,
        code: str = "API_ERROR",
        details: Optional[List[Dict[str, Any]]] = None,
    ):
        self.status_code = status_code
        self.code = code
        self.details = details or []
        formatted = f"[{code}] {message}"
        if self.details:
            lines = [formatted]
            for item in self.details:
                field = item.get("field") or "archive"
                issue = item.get("issue") or item.get("message") or str(item)
                lines.append(f"  - {field}: {issue}")
            formatted = "\n".join(lines)
        super().__init__(formatted)


class EventHubClient:
    """Thin HTTP client for the EventHub Registry API."""

    def __init__(
        self,
        base_url: str,
        token: Optional[str] = None,
        timeout: float = 30.0,
        transport: Optional[httpx.BaseTransport] = None,
    ):
        self.base_url = base_url.rstrip("/")
        self.token = token
        self._client = httpx.Client(
            base_url=self.base_url,
            timeout=timeout,
            transport=transport,
            headers={"User-Agent": "volnux-cli/2.0"},
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "EventHubClient":
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    def _headers(
        self, extra: Optional[Dict[str, str]] = None
    ) -> Dict[str, str]:
        headers: Dict[str, str] = {"Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if extra:
            headers.update(extra)
        return headers

    def _handle_response(self, response: httpx.Response) -> Any:
        if response.status_code == 204:
            return None
        payload = self._decode_json(response)
        if response.is_success:
            if isinstance(payload, dict) and "data" in payload:
                return payload if "meta" in payload else payload["data"]
            return payload
        raise self._build_api_error(response.status_code, payload)

    @staticmethod
    def _decode_json(response: httpx.Response) -> Any:
        try:
            return response.json()
        except ValueError:
            return None

    @staticmethod
    def _build_api_error(
        status_code: int, payload: Any
    ) -> EventHubAPIError:
        code = "HTTP_ERROR"
        message = f"Request failed with HTTP {status_code}"
        details: List[Dict[str, Any]] = []
        if isinstance(payload, dict):
            err_obj = payload.get("error")
            if not isinstance(err_obj, dict):
                err_obj = payload
            code = str(err_obj.get("code") or code)
            message = str(err_obj.get("message") or message)
            raw_details = err_obj.get("details")
            if isinstance(raw_details, list):
                details = raw_details
        return EventHubAPIError(
            message=message,
            status_code=status_code,
            code=code,
            details=details,
        )

    def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: Optional[Dict[str, Any]] = None,
        params: Optional[Dict[str, Any]] = None,
        files: Optional[Any] = None,
        data: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[float] = None,
    ) -> Any:
        try:
            response = self._client.request(
                method,
                path,
                json=json_body,
                params=params,
                files=files,
                data=data,
                headers=self._headers(headers),
                timeout=timeout,
            )
        except httpx.ConnectError as exc:
            raise CommandError(
                f"Could not connect to EventHub at {self.base_url}: {exc}"
            ) from exc
        except httpx.TimeoutException as exc:
            raise CommandError(
                f"Request to EventHub at {self.base_url} timed out."
            ) from exc
        except httpx.HTTPError as exc:
            raise CommandError(
                f"HTTP error communicating with EventHub: {exc}"
            ) from exc
        return self._handle_response(response)

    # --- CLI Browser Auth ---

    def cli_auth_start(
        self, device_name: str, scopes: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        body: Dict[str, Any] = {"device_name": device_name}
        if scopes:
            body["scopes"] = scopes
        return self._request("POST", "/api/v1/auth/cli/start", json_body=body)

    def cli_auth_poll(self, device_code: str) -> Dict[str, Any]:
        return self._request(
            "POST",
            "/api/v1/auth/cli/poll",
            json_body={"device_code": device_code},
        )

    def whoami(self) -> Dict[str, Any]:
        return self._request("GET", "/api/v1/auth/whoami")

    # --- Publishing ---

    def preview_publish(
        self, archive_path: Path, sha256_hex: str, scope: Optional[str] = None
    ) -> Dict[str, Any]:
        return self._upload_archive(
            "/api/v1/packages/preview", archive_path, sha256_hex, scope
        )

    def publish(
        self, archive_path: Path, sha256_hex: str, scope: Optional[str] = None
    ) -> Dict[str, Any]:
        return self._upload_archive(
            "/api/v1/packages/publish", archive_path, sha256_hex, scope
        )

    def _upload_archive(
        self,
        endpoint: str,
        archive_path: Path,
        sha256_hex: str,
        scope: Optional[str],
    ) -> Dict[str, Any]:
        checksum = (
            sha256_hex
            if sha256_hex.startswith("sha256:")
            else f"sha256:{sha256_hex}"
        )
        form_data: Dict[str, str] = {}
        if scope:
            form_data["scope"] = scope.lstrip("@")
        with archive_path.open("rb") as fh:
            files = {"file": (archive_path.name, fh, "application/gzip")}
            return self._request(
                "POST",
                endpoint,
                files=files,
                data=form_data or None,
                headers={"X-EventHub-Checksum": checksum},
                timeout=120.0,
            )

    # --- Catalog & Package Management ---

    def search_packages(
        self,
        query: Optional[str] = None,
        category: Optional[str] = None,
        page: int = 1,
        page_size: int = 20,
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        params: Dict[str, Any] = {"page": page, "page_size": page_size}
        if query:
            params["q"] = query
        if category:
            params["category"] = category
        payload = self._request("GET", "/api/v1/packages", params=params)
        if isinstance(payload, dict) and "data" in payload:
            return payload["data"] or [], payload.get("meta") or {}
        return (payload or []), {}

    def get_package(self, coord: PackageCoordinate) -> Dict[str, Any]:
        params = {"version": coord.version} if coord.version else None
        return self._request(
            "GET", f"/api/v1/packages{coord.api_segment}", params=params
        )

    def list_versions(self, coord: PackageCoordinate) -> List[Dict[str, Any]]:
        result = self._request("GET", f"/packages{coord.api_segment}/versions")
        return result or []

    def yank(self, coord: PackageCoordinate, reason: str) -> Dict[str, Any]:
        if not coord.version:
            raise CommandError(
                "A specific version is required to yank (e.g. my-pkg@1.0.0)."
            )
        ver = quote(coord.version, safe="")
        return self._request(
            "POST",
            f"/api/v1/packages{coord.api_segment}/{ver}/yank",
            json_body={"reason": reason},
        )

    def set_visibility(
        self, coord: PackageCoordinate, is_private: bool
    ) -> None:
        self._request(
            "PATCH",
            f"/api/v1/packages{coord.api_segment}",
            json_body={"is_private": is_private},
        )

    def transfer(self, coord: PackageCoordinate, destination: str) -> None:
        dest = (
            ""
            if destination.lower() == "personal"
            else destination.lstrip("@")
        )
        self._request(
            "POST",
            f"/api/v1/packages{coord.api_segment}/transfer",
            json_body={"destination": dest},
        )
