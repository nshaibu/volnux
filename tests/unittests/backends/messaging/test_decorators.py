"""Unit tests for messaging capability decorators and GovernanceEvent dequeue (BUG-05)."""

import asyncio
from typing import Any, Optional

import pytest

from volnux.backends.messaging.decorators import (
    ensure_pubsub,
    ensure_pushpop,
    ensure_streaming,
)
from volnux.backends.stores.inmemory import InMemoryKeyValueStoreBackend
from volnux.conf import override_settings
from volnux.governance.events import EventType, GovernanceEvent


class _DummyNonMessagingBackend:
    """Backend implementing none of the messaging capability mixins."""


def test_decorators_await_async_get_backend() -> None:
    """Decorators must await async get_backend() and never pass a coroutine."""
    backend = InMemoryKeyValueStoreBackend()

    class _AsyncModel:
        @classmethod
        async def get_backend(cls) -> InMemoryKeyValueStoreBackend:
            return backend

        @classmethod
        @ensure_pushpop
        async def do_pushpop(cls, resolved: Any) -> Any:
            return resolved

        @classmethod
        @ensure_pubsub
        async def do_pubsub(cls, resolved: Any) -> Any:
            return resolved

        @classmethod
        @ensure_streaming
        async def do_streaming(cls, resolved: Any) -> Any:
            return resolved

    async def _run() -> None:
        assert await _AsyncModel.do_pushpop() is backend
        assert await _AsyncModel.do_pubsub() is backend
        assert await _AsyncModel.do_streaming() is backend

    asyncio.run(_run())


def test_decorators_support_sync_get_backend() -> None:
    """Decorators also work if a model or test double provides a sync get_backend()."""
    backend = InMemoryKeyValueStoreBackend()

    class _SyncModel:
        @classmethod
        def get_backend(cls) -> InMemoryKeyValueStoreBackend:
            return backend

        @classmethod
        @ensure_pushpop
        async def do_pushpop(cls, resolved: Any) -> Any:
            return resolved

    assert asyncio.run(_SyncModel.do_pushpop()) is backend


def test_decorators_report_actual_backend_type_not_coroutine() -> None:
    """Capability errors must name the resolved backend class, not 'coroutine'."""

    class _BadModel:
        @classmethod
        async def get_backend(cls) -> _DummyNonMessagingBackend:
            return _DummyNonMessagingBackend()

        @classmethod
        @ensure_pushpop
        async def do_pushpop(cls, resolved: Any) -> Any:
            return resolved

    async def _run() -> None:
        with pytest.raises(TypeError, match="_DummyNonMessagingBackend"):
            await _BadModel.do_pushpop()

    asyncio.run(_run())


def test_governance_event_enqueue_and_dequeue_roundtrip() -> None:
    """GovernanceEvent.enqueue and GovernanceEvent.dequeue work cleanly when awaited."""
    backend = InMemoryKeyValueStoreBackend()

    async def _run() -> None:
        with override_settings(PROJECT_ID="volnux-platform"):
            async with GovernanceEvent.change_backend(backend):
                event = GovernanceEvent(
                    event_type=EventType.EXECUTION_STARTED,
                    event_id="evt-1",
                    occurred_at=1234.5,
                    execution_id="exec-1",
                    task_id=None,
                    workflow_id="wf-1",
                    workflow_name="demo",
                    sequence=1,
                    payload={"status": "running"},
                    project_id="volnux-platform",
                )
                await GovernanceEvent.enqueue(event)
                dequeued: Optional[GovernanceEvent] = await GovernanceEvent.dequeue(
                    timeout=0.05
                )
                assert dequeued is not None
                assert dequeued.event_id == "evt-1"
                assert dequeued.event_type == EventType.EXECUTION_STARTED
                assert dequeued.execution_id == "exec-1"
                assert dequeued.payload == {"status": "running"}

                empty = await GovernanceEvent.dequeue(timeout=0.01)
                assert empty is None

    asyncio.run(_run())
