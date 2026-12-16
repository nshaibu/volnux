import argparse
import socket
import time
import webbrowser
from typing import Any, Dict, List, Optional

from volnux.cli.command.base import CommandCategory, SubCommand
from volnux.exceptions import CommandError

from ..client import EventHubClient
from ..credentials import CredentialStore, StoredCredential

DEFAULT_CLI_SCOPES = [
    "packages:read",
    "packages:publish",
    "packages:yank",
    "org:admin",
]


class LoginSubCommand(SubCommand):
    name = "login"
    help = "Authenticate with EventHub via browser or personal access token"
    category = CommandCategory.DEVELOPMENT

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "--url",
            dest="registry_url",
            default=None,
            help=(
                "EventHub API base URL "
                "(overrides EVENTHUB_API_URL and default config)."
            ),
        )
        parser.add_argument(
            "--token",
            default=None,
            help=(
                "Authenticate non-interactively with an existing "
                "Personal Access Token (hub_pat_...)."
            ),
        )
        parser.add_argument(
            "--no-browser",
            action="store_true",
            default=False,
            help=(
                "Print the authorization URL instead of opening "
                "a web browser automatically."
            ),
        )
        parser.add_argument(
            "--device-name",
            default=None,
            help=(
                "Label for this CLI session in EventHub Access Tokens "
                "(defaults to hostname)."
            ),
        )
        parser.add_argument(
            "--scope",
            dest="scopes",
            action="append",
            choices=DEFAULT_CLI_SCOPES,
            default=None,
            help=(
                "Request specific token scopes (repeatable). "
                "Defaults to all CLI scopes."
            ),
        )
        parser.add_argument(
            "--set-default",
            action="store_true",
            default=False,
            help="Also save --url as the default EventHub registry URL.",
        )

    def handle(self, *args, **options) -> Optional[str]:
        store = CredentialStore()
        registry_url = store.resolve_registry_url(options.get("registry_url"))
        token: Optional[str] = options.get("token")
        set_default: bool = bool(options.get("set_default"))

        if token:
            return self._login_with_token(
                store, registry_url, token.strip(), set_default
            )

        device_name = options.get("device_name")
        if not device_name:
            device_name = f"Volnux CLI ({socket.gethostname()})"
        scopes: List[str] = options.get("scopes") or list(DEFAULT_CLI_SCOPES)
        no_browser: bool = bool(options.get("no_browser"))

        return self._login_via_browser(
            store, registry_url, device_name, scopes, no_browser, set_default
        )

    def _login_via_browser(
        self,
        store: CredentialStore,
        registry_url: str,
        device_name: str,
        scopes: List[str],
        no_browser: bool,
        set_default: bool,
    ) -> Optional[str]:
        with EventHubClient(registry_url) as client:
            started = client.cli_auth_start(
                device_name=device_name, scopes=scopes
            )
            self._announce_browser_login(
                registry_url,
                started["user_code"],
                started["verification_url"],
                no_browser,
            )
            polled = self._poll_until_done(
                client,
                started["device_code"],
                max(1, int(started.get("interval", 2))),
                int(started.get("expires_in", 600)),
            )

        user = polled.get("user") or {}
        cred = StoredCredential(
            token=polled["token"],
            username=str(user.get("username", "")),
            email=str(user.get("email", "")),
            scopes=list(polled.get("scopes") or scopes),
            expires_at=polled.get("expires_at"),
        )
        store.save_credential(registry_url, cred, set_as_default=set_default)
        self.success(
            f"✓ Logged in to {registry_url} as @{cred.username} "
            f"({cred.email})\n"
        )
        self.stdout.write(f"  Scopes: {', '.join(cred.scopes)}\n")
        self.stdout.write(f"  Credentials saved to {store.path}\n")
        return None

    def _announce_browser_login(
        self,
        registry_url: str,
        user_code: str,
        verification_url: str,
        no_browser: bool,
    ) -> None:
        title = self.style.BOLD("EventHub CLI Login")
        self.stdout.write(f"\n{title} ({registry_url})\n")
        self.stdout.write(
            f"  Verification code: {self.style.BOLD(user_code)}\n"
        )
        self.stdout.write(f"  Open this URL:     {verification_url}\n\n")

        if no_browser:
            self.stdout.write(
                "Open the URL above in any browser and confirm "
                "the verification code.\n"
            )
        elif webbrowser.open(verification_url):
            self.stdout.write(
                "Opened your browser to complete authentication...\n"
            )
        else:
            self.warning(
                "Could not open a browser automatically. "
                "Please open the URL above manually.\n"
            )

        self.stdout.write("Waiting for browser authorization...")
        self.stdout.flush()

    def _poll_until_done(
        self,
        client: EventHubClient,
        device_code: str,
        interval: int,
        expires_in: int,
    ) -> Dict[str, Any]:
        deadline = time.monotonic() + expires_in
        while time.monotonic() < deadline:
            time.sleep(interval)
            polled = client.cli_auth_poll(device_code)
            status = polled.get("status")
            if status == "pending":
                self.stdout.write(".")
                self.stdout.flush()
                continue
            self.stdout.write("\n")
            if status == "approved":
                return polled
            if status == "denied":
                raise CommandError("Authorization was denied in the browser.")
            if status == "expired":
                raise CommandError(
                    "Authorization session expired. "
                    "Run 'volnux eventhub login' again."
                )
            raise CommandError(f"Unexpected authorization status: {status}")

        self.stdout.write("\n")
        raise CommandError(
            "Timed out waiting for browser authorization. "
            "Run 'volnux eventhub login' again."
        )

    def _login_with_token(
        self,
        store: CredentialStore,
        registry_url: str,
        token: str,
        set_default: bool,
    ) -> Optional[str]:
        with EventHubClient(registry_url, token=token) as client:
            info = client.whoami()
        user = info.get("user") or {}
        cred = StoredCredential(
            token=token,
            username=str(user.get("username", "")),
            email=str(user.get("email", "")),
            scopes=list(info.get("scopes") or []),
        )
        store.save_credential(registry_url, cred, set_as_default=set_default)
        self.success(
            f"✓ Authenticated to {registry_url} as @{cred.username} "
            f"({cred.email})\n"
        )
        if cred.scopes:
            self.stdout.write(f"  Scopes: {', '.join(cred.scopes)}\n")
        return None
