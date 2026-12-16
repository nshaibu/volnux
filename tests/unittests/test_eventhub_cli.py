import json
import tarfile
from pathlib import Path
from unittest import mock

import httpx

from volnux.cli.command.builtins.eventhub.client import (
    EventHubClient,
    parse_coordinate,
)
from volnux.cli.command.builtins.eventhub.credentials import (
    DEFAULT_REGISTRY_URL,
    CredentialStore,
    StoredCredential,
)
from volnux.cli.command.builtins.eventhub.packager import pack_directory
from volnux.cli.main import VolnuxCLI


def _write_sample_package(
    root: Path, name: str = "demo-event", version: str = "1.0.0"
) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    manifest = {
        "$schema": "https://eventhub.volnux.dev/manifest/v1.json",
        "manifest_version": "1",
        "package": {
            "name": name,
            "version": version,
            "package_type": "event",
            "description": "Demo event package for CLI tests.",
            "author": "lateo",
            "license": "MIT",
            "volnux_requires": ">=0.8.0",
            "python_requires": ">=3.11",
            "source": {
                "type": "hub",
                "package": name,
                "version": version,
            },
        },
        "events": [
            {
                "class": "DemoEvent",
                "module": "src.demo.events",
                "name": "DemoEvent",
                "version": "1.0.0",
                "categories": ["TRANSFORM"],
                "deprecated": False,
                "deprecation_info": None,
                "changelog": "Initial release.",
                "init_params": {},
                "call_params": {
                    "text": {
                        "type": "string",
                        "required": True,
                        "description": "Input text.",
                    }
                },
            }
        ],
        "changelog": {
            version: {
                "date": "2026-12-06",
                "type": "feature",
                "entries": ["Initial release."],
            }
        },
        "dependencies": {},
        "compatibility": {
            "python": ["3.11", "3.12"],
            "volnux": ["2.0.0"],
        },
    }
    (root / "volnux.manifest.json").write_text(
        json.dumps(manifest, indent=2), encoding="utf-8"
    )
    (root / "README.md").write_text("# Demo Event\n", encoding="utf-8")
    (root / "LICENSE").write_text("MIT\n", encoding="utf-8")
    src_dir = root / "src" / "demo"
    src_dir.mkdir(parents=True, exist_ok=True)
    (root / "src" / "__init__.py").write_text("", encoding="utf-8")
    (src_dir / "__init__.py").write_text("", encoding="utf-8")
    (src_dir / "events.py").write_text(
        "class DemoEvent:\n    pass\n", encoding="utf-8"
    )
    return root


def test_parse_coordinate_variants():
    c1 = parse_coordinate("my-pkg")
    assert (c1.scope, c1.name, c1.version) == (None, "my-pkg", None)
    assert c1.api_segment == "/my-pkg"

    c2 = parse_coordinate("hub::@acme/rest-extract@1.2.3")
    assert (c2.scope, c2.name, c2.version) == ("acme", "rest-extract", "1.2.3")
    assert c2.api_segment == "/@acme/rest-extract"

    c3 = parse_coordinate("demo@0.1.0")
    assert (c3.scope, c3.name, c3.version) == (None, "demo", "0.1.0")


def test_credential_store_resolution_and_persistence(tmp_path, monkeypatch):
    monkeypatch.delenv("EVENTHUB_API_URL", raising=False)
    monkeypatch.delenv("EVENTHUB_TOKEN", raising=False)
    store = CredentialStore(path=tmp_path / "credentials.json")

    assert store.resolve_registry_url() == DEFAULT_REGISTRY_URL
    assert store.get_credential(DEFAULT_REGISTRY_URL) is None

    cred = StoredCredential(
        token="hub_pat_testtoken123",
        username="lateo",
        email="lateo@example.com",
        scopes=["packages:read", "packages:publish"],
    )
    store.save_credential(
        "https://custom.registry.test/", cred, set_as_default=True
    )
    assert store.resolve_registry_url() == "https://custom.registry.test"

    loaded = store.get_credential("https://custom.registry.test")
    assert loaded is not None
    assert loaded.token == "hub_pat_testtoken123"
    assert loaded.username == "lateo"

    # Environment variable overrides
    monkeypatch.setenv("EVENTHUB_API_URL", "http://localhost:8080")
    monkeypatch.setenv("EVENTHUB_TOKEN", "hub_pat_env_override")
    assert store.resolve_registry_url() == "http://localhost:8080"
    env_cred = store.get_credential("http://localhost:8080")
    assert env_cred.token == "hub_pat_env_override"


def test_pack_directory_creates_valid_ustar_archive(tmp_path):
    pkg_dir = _write_sample_package(tmp_path / "pkg")
    # Add an excluded file to verify filtering
    (pkg_dir / ".env").write_text(
        "SECRET=should_not_be_packed\n", encoding="utf-8"
    )

    packed = pack_directory(pkg_dir, output_dir=tmp_path / "out")
    assert packed.name == "demo-event"
    assert packed.version == "1.0.0"
    assert packed.path.exists()
    assert len(packed.sha256) == 64

    with tarfile.open(packed.path, "r:gz") as tf:
        names = tf.getnames()
    assert "volnux.manifest.json" in names
    assert "README.md" in names
    assert "LICENSE" in names
    assert "src/demo/events.py" in names
    assert ".env" not in names


def test_browser_login_and_push_end_to_end_mocked(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.setenv("VOLNUX_CONFIG_DIR", str(tmp_path / "cfg"))
    monkeypatch.delenv("EVENTHUB_TOKEN", raising=False)
    monkeypatch.delenv("EVENTHUB_API_URL", raising=False)

    poll_calls = {"count": 0}
    captured_publish = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v1/auth/cli/start":
            device_code = (
                "dev_secret_code_123456789012345678901234567890"
            )
            verify_url = (
                "https://eventhub.test/cli/authorize?code=ABCD-2345"
            )
            return httpx.Response(
                201,
                json={
                    "status": "success",
                    "data": {
                        "device_code": device_code,
                        "user_code": "ABCD-2345",
                        "verification_url": verify_url,
                        "interval": 1,
                        "expires_in": 60,
                    },
                },
            )
        if request.url.path == "/api/v1/auth/cli/poll":
            poll_calls["count"] += 1
            if poll_calls["count"] == 1:
                return httpx.Response(
                    200,
                    json={"status": "success", "data": {"status": "pending"}},
                )
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {
                        "status": "approved",
                        "token": "hub_pat_mocked_cli_token_000000000000",
                        "user": {
                            "id": "u1",
                            "username": "lateo",
                            "email": "lateo@example.com",
                        },
                        "scopes": [
                            "packages:read",
                            "packages:publish",
                            "packages:yank",
                            "org:admin",
                        ],
                    },
                },
            )
        if request.url.path == "/api/v1/packages/publish":
            captured_publish["auth"] = request.headers.get("Authorization")
            captured_publish["checksum"] = request.headers.get(
                "X-EventHub-Checksum"
            )
            return httpx.Response(
                201,
                json={
                    "status": "success",
                    "data": {
                        "coordinate": "hub::demo-event@1.0.0",
                        "sha256": (
                            request.headers.get("X-EventHub-Checksum") or ""
                        ).removeprefix("sha256:"),
                    },
                },
            )
        return httpx.Response(
            404, json={"error": {"code": "NOT_FOUND", "message": "not found"}}
        )

    transport = httpx.MockTransport(handler)
    real_client_init = EventHubClient.__init__

    def patched_init(
        self, base_url, token=None, timeout=30.0, transport=transport
    ):
        real_client_init(
            self, base_url, token=token, timeout=timeout, transport=transport
        )

    pkg_dir = _write_sample_package(tmp_path / "my_pkg")

    with (
        mock.patch.object(EventHubClient, "__init__", patched_init),
        mock.patch("webbrowser.open", return_value=True) as mock_browser,
        mock.patch("time.sleep", return_value=None),
    ):
        cli = VolnuxCLI()
        cli.main(
            [
                "eventhub",
                "login",
                "--url",
                "https://api.eventhub.test",
                "--set-default",
            ]
        )
        mock_browser.assert_called_once_with(
            "https://eventhub.test/cli/authorize?code=ABCD-2345"
        )

        cli.main(["eventhub", "push", str(pkg_dir)])

    out = capsys.readouterr().out
    assert "Logged in to https://api.eventhub.test as @lateo" in out
    assert "Published hub::demo-event@1.0.0" in out
    expected_auth = "Bearer hub_pat_mocked_cli_token_000000000000"
    assert captured_publish["auth"] == expected_auth
    assert captured_publish["checksum"].startswith("sha256:")
