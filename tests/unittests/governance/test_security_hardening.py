"""Security regression unit tests for Volnux Engine governance hardening.

Covers ENG-V1 through ENG-V5:
- ENG-V1: Code injection / RCE prevention in ``_persist_workflow_package``.
- ENG-V2: HMAC-SHA256 signing & verification on governance wire messages.
- ENG-V3: Allowlisted dotted-path imports in ``_resolve_config_dependency``.
- ENG-V4: Bounded concurrent execution dispatches in ``execution_control``.
- ENG-V5: Collision-resistant deterministic ``_slug()`` directory names.
"""

import ast
import asyncio
import hashlib
import hmac
import importlib.util
import json
import logging
from pathlib import Path
from typing import Any, Dict, List

import pytest

from volnux.backends.stores.inmemory import InMemoryKeyValueStoreBackend
from volnux.conf import override_settings
from volnux.governance import execution_control
from volnux.governance.commands import (
    CommandType,
    GovernanceCommand,
    new_governance_command,
    publish_governance_command,
)
from volnux.governance.control import (
    GovernanceCommandConsumer,
    dispatch_command,
    register_command_handler,
    unregister_command_handler,
)
from volnux.governance.events import EventType, GovernanceEvent
from volnux.governance.registrations import (
    _TriggerMappingError,
    _persist_workflow_package,
    _resolve_config_dependency,
    _slug,
)
from volnux.governance.signing import (
    SIGNATURE_FIELD,
    WIRE_SECRET_ENV,
    WireSignatureError,
    canonical_payload_bytes,
    compute_signature,
    sign_payload,
    verify_payload,
)


# ---------------------------------------------------------------------------
# ENG-V1: Code injection prevention in _persist_workflow_package
# ---------------------------------------------------------------------------


def test_eng_v1_persist_workflow_package_blocks_docstring_breakout_rce(
    tmp_path: Path,
) -> None:
    """Malicious workflow names containing triple quotes must not execute code."""
    pwn_marker = tmp_path / "pwned.txt"
    malicious_name = (
        f'evil"""\n'
        f'__import__("pathlib").Path({str(pwn_marker)!r}).write_text("pwned")\n'
        f'"""'
    )
    workflow_dir = tmp_path / _slug(malicious_name)

    persisted = _persist_workflow_package(
        workflow_dir,
        name=malicious_name,
        source="A -> B",
        version='1.0"""\nraise RuntimeError("injected")\n"""',
        mode="CFG",
    )
    assert persisted is True

    # Every generated Python file must parse cleanly as valid Python.
    for filename in ("__init__.py", "workflow.py", "pipeline.py", "events.py"):
        content = (workflow_dir / filename).read_text()
        ast.parse(content, filename=filename)

    # Importing __init__.py must NOT execute the injected payload.
    spec = importlib.util.spec_from_file_location(
        "test_generated_workflow_init", workflow_dir / "__init__.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert not pwn_marker.exists()
    assert module.WORKFLOW_NAME == malicious_name


# ---------------------------------------------------------------------------
# ENG-V2: HMAC-SHA256 governance wire signing & verification
# ---------------------------------------------------------------------------


def test_eng_v2_signing_contract_matches_exact_canonical_hmac() -> None:
    """Canonical payload bytes and HMAC-SHA256 match the platform wire contract."""
    secret = "super-secret-wire-key"
    data = {"b": 2, "a": "hello", "signature": "stale-ignored"}

    expected_canonical = json.dumps(
        {"a": "hello", "b": 2},
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")
    assert canonical_payload_bytes(data) == expected_canonical

    expected_sig = hmac.new(
        secret.encode("utf-8"), expected_canonical, hashlib.sha256
    ).hexdigest()
    assert compute_signature(data, secret) == expected_sig

    signed = sign_payload({"b": 2, "a": "hello"}, secret=secret)
    assert signed[SIGNATURE_FIELD] == expected_sig
    assert verify_payload(signed, secret=secret) is True

    tampered = dict(signed)
    tampered["b"] = 999
    assert verify_payload(tampered, secret=secret) is False


def test_eng_v2_signed_commands_and_events_roundtrip_and_reject_tampering(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When VOLNUX_WIRE_SECRET is set, signed commands pass and tampered/unsigned fail."""
    monkeypatch.setenv(WIRE_SECRET_ENV, "wire-secret-123")
    backend = InMemoryKeyValueStoreBackend()
    received: List[str] = []

    async def _handler(cmd: GovernanceCommand) -> None:
        received.append(cmd.command_id)

    register_command_handler(CommandType.EXECUTION_STOP, _handler)
    try:
        async def _run() -> None:
            with override_settings(PROJECT_ID="acme"):
                async with GovernanceCommand.change_backend(backend):
                    # 1. Valid signed command via enqueue/dequeue/dispatch succeeds.
                    cmd = new_governance_command(
                        CommandType.EXECUTION_STOP, execution_id="exec-1"
                    )
                    state = cmd.get_state()
                    assert SIGNATURE_FIELD in state

                    await publish_governance_command(cmd)
                    dequeued = await GovernanceCommand.dequeue()
                    assert dequeued is not None
                    await dispatch_command(dequeued)
                    assert received == [cmd.command_id]

                    # 2. Tampered state dict is rejected by set_state.
                    tampered_state = dict(state)
                    tampered_state["execution_id"] = "exec-evil"
                    restored = GovernanceCommand.__new__(GovernanceCommand)
                    with pytest.raises(WireSignatureError):
                        restored.set_state(tampered_state)

                    # 3. Unsigned state dict is rejected by set_state.
                    unsigned_state = {
                        k: v for k, v in state.items() if k != SIGNATURE_FIELD
                    }
                    restored_unsigned = GovernanceCommand.__new__(GovernanceCommand)
                    with pytest.raises(WireSignatureError):
                        restored_unsigned.set_state(unsigned_state)

                    # 4. Unsigned command passed directly to dispatch_command is rejected.
                    unsigned_cmd = new_governance_command(
                        CommandType.EXECUTION_STOP, execution_id="exec-2"
                    )
                    with caplog.at_level(logging.WARNING):
                        await dispatch_command(unsigned_cmd)
                    assert received == [cmd.command_id]
                    assert "missing or invalid HMAC signature" in caplog.text

                    # 5. In-memory tampered command after set_state is rejected by dispatch_command.
                    dequeued.execution_id = "exec-tampered"
                    await dispatch_command(dequeued)
                    assert received == [cmd.command_id]

                    # 6. GovernanceEvent signs & verifies identically.
                    event = GovernanceEvent(
                        event_type=EventType.EXECUTION_STARTED,
                        event_id="evt-1",
                        occurred_at=1_700_000_000.0,
                        execution_id="exec-1",
                        task_id=None,
                        workflow_id=None,
                        workflow_name="demo",
                        sequence=1,
                        payload={"ok": True},
                    )
                    evt_state = event.get_state()
                    assert SIGNATURE_FIELD in evt_state
                    evt_restored = GovernanceEvent.__new__(GovernanceEvent)
                    evt_restored.set_state(evt_state)
                    assert evt_restored.event_id == "evt-1"

                    evt_tampered = dict(evt_state)
                    evt_tampered["payload"] = {"ok": False}
                    with pytest.raises(WireSignatureError):
                        GovernanceEvent.__new__(GovernanceEvent).set_state(evt_tampered)

        asyncio.run(_run())
    finally:
        unregister_command_handler(CommandType.EXECUTION_STOP, _handler)


def test_eng_v2_unsigned_mode_works_when_secret_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When VOLNUX_WIRE_SECRET is unset, unsigned commands still dispatch normally."""
    monkeypatch.delenv(WIRE_SECRET_ENV, raising=False)
    received: List[str] = []

    async def _handler(cmd: GovernanceCommand) -> None:
        received.append(cmd.command_id)

    register_command_handler(CommandType.EXECUTION_STOP, _handler)
    try:
        with override_settings(PROJECT_ID="acme"):
            cmd = new_governance_command(
                CommandType.EXECUTION_STOP, execution_id="exec-unsigned"
            )
            state = cmd.get_state()
            assert SIGNATURE_FIELD not in state

            restored = GovernanceCommand.__new__(GovernanceCommand)
            restored.set_state(state)
            asyncio.run(dispatch_command(restored))
            assert received == [cmd.command_id]
    finally:
        unregister_command_handler(CommandType.EXECUTION_STOP, _handler)


def test_eng_v2_consumer_drops_tampered_record_without_crashing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GovernanceCommandConsumer.run_once logs and drops invalid wire records."""
    backend = InMemoryKeyValueStoreBackend()
    received: List[str] = []

    async def _handler(cmd: GovernanceCommand) -> None:
        received.append(cmd.command_id)

    register_command_handler(CommandType.EXECUTION_STOP, _handler)
    try:
        async def _run() -> None:
            with override_settings(PROJECT_ID="acme"):
                async with GovernanceCommand.change_backend(backend):
                    # Enqueue an unsigned command while secret is unset.
                    monkeypatch.delenv(WIRE_SECRET_ENV, raising=False)
                    unsigned = new_governance_command(
                        CommandType.EXECUTION_STOP, execution_id="exec-forged"
                    )
                    await publish_governance_command(unsigned)

                    # Enable signing and enqueue a legitimately signed command.
                    monkeypatch.setenv(WIRE_SECRET_ENV, "consumer-secret")
                    valid = new_governance_command(
                        CommandType.EXECUTION_STOP, execution_id="exec-legit"
                    )
                    await publish_governance_command(valid)

                    consumer = GovernanceCommandConsumer(
                        batch_size=10, poll_timeout=0.01
                    )
                    count = await consumer.run_once()
                    assert count == 1
                    assert received == [valid.command_id]

        asyncio.run(_run())
    finally:
        unregister_command_handler(CommandType.EXECUTION_STOP, _handler)


# ---------------------------------------------------------------------------
# ENG-V3: Allowlisted imports in _resolve_config_dependency
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_path",
    [
        "os.system",
        "subprocess.Popen",
        "builtins.eval",
        "volnux_evil.malicious",
        "volnux..double_dot",
        "volnux.invalid-segment",
        "singleword",
    ],
)
def test_eng_v3_resolve_config_dependency_rejects_disallowed_paths(
    bad_path: str,
) -> None:
    """Disallowed or malformed dotted paths raise _TriggerMappingError."""
    with override_settings(SCHEDULE_TRIGGER_CELERY_APP=bad_path):
        with pytest.raises(_TriggerMappingError):
            _resolve_config_dependency("SCHEDULE_TRIGGER_CELERY_APP")


def test_eng_v3_resolve_config_dependency_allows_trusted_prefixes() -> None:
    """Paths under allowed prefixes resolve normally."""
    with override_settings(
        SCHEDULE_TRIGGER_CELERY_APP="volnux.governance.signing.WIRE_SECRET_ENV"
    ):
        assert _resolve_config_dependency("SCHEDULE_TRIGGER_CELERY_APP") == WIRE_SECRET_ENV

    with override_settings(
        GOVERNANCE_ALLOWED_DEPENDENCY_PREFIXES=("json.",),
        SCHEDULE_TRIGGER_CELERY_APP="json.JSONDecoder",
    ):
        resolved = _resolve_config_dependency("SCHEDULE_TRIGGER_CELERY_APP")
        assert isinstance(resolved, json.JSONDecoder)


# ---------------------------------------------------------------------------
# ENG-V4: Bounded concurrent execution dispatches
# ---------------------------------------------------------------------------


def test_eng_v4_concurrent_dispatch_cap_is_enforced(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Dispatches exceeding VOLNUX_MAX_CONCURRENT_DISPATCHES are rejected and reported."""
    monkeypatch.setenv("VOLNUX_MAX_CONCURRENT_DISPATCHES", "2")
    emitted: List[Dict[str, Any]] = []

    async def _fake_emit(
        event_type: str,
        execution_id: str,
        *,
        workflow_id: Any = None,
        workflow_name: Any = None,
        payload: Any = None,
    ) -> None:
        emitted.append(
            {
                "event_type": event_type,
                "execution_id": execution_id,
                "workflow_name": workflow_name,
                "payload": payload,
            }
        )

    async def _run() -> None:
        gate = asyncio.Event()
        started = 0

        class _SlowWorkflow:
            name = "slow-wf"

            async def run_workflow(
                self, params: Dict[str, Any], run_type: str = "single"
            ) -> None:
                nonlocal started
                started += 1
                await gate.wait()

        workflow = _SlowWorkflow()
        monkeypatch.setattr(
            execution_control, "_resolve_workflow", lambda _cmd: workflow
        )
        monkeypatch.setattr(
            execution_control, "_emit_execution_lifecycle_event", _fake_emit
        )
        execution_control._dispatched_tasks.clear()

        with override_settings(PROJECT_ID="acme"):
            cmd1 = new_governance_command(
                CommandType.EXECUTION_DISPATCH,
                execution_id="exec-1",
                workflow_name="slow-wf",
            )
            cmd2 = new_governance_command(
                CommandType.EXECUTION_DISPATCH,
                execution_id="exec-2",
                workflow_name="slow-wf",
            )
            cmd3 = new_governance_command(
                CommandType.EXECUTION_DISPATCH,
                execution_id="exec-3",
                workflow_name="slow-wf",
            )

            await execution_control.handle_execution_dispatch(cmd1)
            await execution_control.handle_execution_dispatch(cmd2)
            assert len(execution_control._dispatched_tasks) == 2

            with caplog.at_level(logging.WARNING):
                await execution_control.handle_execution_dispatch(cmd3)

            # Third dispatch was dropped; still only 2 active tasks.
            assert len(execution_control._dispatched_tasks) == 2
            assert emitted == [
                {
                    "event_type": EventType.EXECUTION_FAILED,
                    "execution_id": "exec-3",
                    "workflow_name": "slow-wf",
                    "payload": {"error": "Max concurrent dispatches exceeded"},
                }
            ]
            assert "max concurrent dispatches (2) exceeded" in caplog.text

            # Release the active runs and verify cleanup.
            gate.set()
            await asyncio.gather(*list(execution_control._dispatched_tasks))
            assert len(execution_control._dispatched_tasks) == 0
            assert started == 2

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# ENG-V5: Collision-resistant _slug()
# ---------------------------------------------------------------------------


def test_eng_v5_slug_prevents_collisions_and_is_deterministic() -> None:
    """pay.v1 and pay_v1 must produce distinct, deterministic directory slugs."""
    slug_dot = _slug("pay.v1")
    slug_under = _slug("pay_v1")

    assert slug_dot != slug_under
    assert slug_dot == _slug("pay.v1")
    assert slug_under == _slug("pay_v1")

    expected_dot_suffix = hashlib.sha256(b"pay.v1").hexdigest()[:8]
    expected_under_suffix = hashlib.sha256(b"pay_v1").hexdigest()[:8]
    assert slug_dot == f"pay_v1_{expected_dot_suffix}"
    assert slug_under == f"pay_v1_{expected_under_suffix}"
