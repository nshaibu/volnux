"""HMAC-SHA256 signing and verification for governance wire messages.

Shared wire contract between the Volnux Engine and the Volnux Platform backend:

* Secret env var: ``VOLNUX_WIRE_SECRET`` (optional; when unset or empty,
  signing and verification are skipped for backwards-compatible unsigned mode).
* Canonical payload bytes::

      json.dumps(
          {k: v for k, v in data.items() if k != "signature"},
          sort_keys=True,
          separators=(",", ":"),
          default=str,
      ).encode("utf-8")

* Signature: ``hmac.new(secret.encode("utf-8"), canonical_bytes, hashlib.sha256).hexdigest()``
  stored under the ``"signature"`` key.
* Verification: constant-time comparison via ``hmac.compare_digest``.
"""

import hashlib
import hmac
import json
import os
from typing import Any, Dict, Mapping, Optional

WIRE_SECRET_ENV: str = "VOLNUX_WIRE_SECRET"
SIGNATURE_FIELD: str = "signature"
_ENVELOPE_EXCLUDED_FIELDS = frozenset(
    {SIGNATURE_FIELD, "id", "_backend_class", "schema_version"}
)


class WireSignatureError(ValueError):
    """Raised when a governance wire payload fails HMAC-SHA256 verification."""


def get_wire_secret() -> Optional[str]:
    """Return the configured wire signing secret, or ``None`` if unset/empty."""
    secret = os.environ.get(WIRE_SECRET_ENV)
    return secret if secret else None


def canonical_payload_bytes(data: Mapping[str, Any]) -> bytes:
    """Serialize ``data`` (excluding transport envelope keys) into deterministic UTF-8 bytes."""
    return json.dumps(
        {k: v for k, v in data.items() if k not in _ENVELOPE_EXCLUDED_FIELDS},
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")


def compute_signature(data: Mapping[str, Any], secret: str) -> str:
    """Compute the hex-encoded HMAC-SHA256 signature for ``data``."""
    return hmac.new(
        secret.encode("utf-8"),
        canonical_payload_bytes(data),
        hashlib.sha256,
    ).hexdigest()


def sign_payload(
    data: Mapping[str, Any], *, secret: Optional[str] = None
) -> Dict[str, Any]:
    """Return a copy of ``data`` signed with HMAC-SHA256 when a secret is active.

    When no secret is provided and ``VOLNUX_WIRE_SECRET`` is unset/empty,
    returns a shallow copy of ``data`` unchanged (no ``signature`` key added).
    """
    resolved_secret = secret if secret is not None else get_wire_secret()
    payload = dict(data)
    if not resolved_secret:
        return payload
    payload[SIGNATURE_FIELD] = compute_signature(payload, resolved_secret)
    return payload


def verify_payload(
    data: Mapping[str, Any], *, secret: Optional[str] = None
) -> bool:
    """Verify the HMAC-SHA256 ``signature`` field on ``data``.

    Returns ``True`` when no secret is configured (unsigned mode) or when the
    provided signature matches the expected HMAC in constant time. Returns
    ``False`` if a secret is active and the signature is missing, non-string,
    or invalid.
    """
    resolved_secret = secret if secret is not None else get_wire_secret()
    if not resolved_secret:
        return True
    provided = data.get(SIGNATURE_FIELD)
    if not isinstance(provided, str) or not provided:
        return False
    expected = compute_signature(data, resolved_secret)
    return hmac.compare_digest(provided, expected)
