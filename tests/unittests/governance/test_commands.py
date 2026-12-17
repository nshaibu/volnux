"""Unit tests for ``volnux.governance.commands`` (BUG-03)."""

import asyncio

import pytest

from volnux.backends.stores.inmemory import InMemoryKeyValueStoreBackend
from volnux.conf import override_settings
from volnux.exceptions import ImproperlyConfigured
from volnux.governance import (
    CommandType,
    GovernanceCommand,
    new_governance_command,
    publish_governance_command,
)


def test_command_type_constants_exist() -> None:
    """Verify canonical command type identifiers are defined."""
    assert CommandType.EXECUTION_DISPATCH == "execution.dispatch"
    assert CommandType.EXECUTION_PAUSE == "execution.pause"
    assert CommandType.EXECUTION_RESUME == "execution.resume"
    assert CommandType.EXECUTION_STOP == "execution.stop"
    assert CommandType.WORKFLOW_REGISTER == "workflow.register"
    assert CommandType.TRIGGER_REGISTER == "trigger.register"
    assert CommandType.TRIGGER_UNREGISTER == "trigger.unregister"
    assert CommandType.NODE_DECOMMISSION == "node.decommission"


def test_new_governance_command_stamps_unique_id_and_project() -> None:
    """Each command gets a unique UUID, timestamp, and current PROJECT_ID."""
    with override_settings(PROJECT_ID="volnux-platform"):
        cmd1 = new_governance_command(
            CommandType.EXECUTION_DISPATCH,
            execution_id="exec-1",
            workflow_id="wf-1",
            workflow_name="demo",
            params={"__execution_id__": "exec-1", "k": "v"},
            requested_by="user-1",
        )
        cmd2 = new_governance_command(
            CommandType.EXECUTION_PAUSE,
            execution_id="exec-1",
        )

    assert cmd1.command_id != cmd2.command_id
    assert cmd1.command_type == CommandType.EXECUTION_DISPATCH
    assert cmd1.project_id == "volnux-platform"
    assert cmd1.execution_id == "exec-1"
    assert cmd1.workflow_id == "wf-1"
    assert cmd1.workflow_name == "demo"
    assert cmd1.params == {"__execution_id__": "exec-1", "k": "v"}
    assert cmd1.payload == {}
    assert cmd1.requested_by == "user-1"
    assert cmd1.issued_at > 0


def test_new_governance_command_requires_project_id() -> None:
    """Missing PROJECT_ID fails loudly rather than stamping None."""
    with override_settings(PROJECT_ID=None):
        with pytest.raises(ImproperlyConfigured, match="PROJECT_ID"):
            new_governance_command(CommandType.EXECUTION_STOP, execution_id="exec-1")


def test_storage_route_is_scoped_and_distinct_from_events() -> None:
    """Command queue route is scoped by project/node and ends with governance/commands."""
    route = GovernanceCommand.get_storage_route()
    assert route.components == [
        "volnux",
        "{project_id}",
        "{node_id}",
        "governance",
        "commands",
    ]
    with override_settings(PROJECT_ID="acme"):
        keys = route.routing_keys()
        assert keys["project_id"] == "acme"
        assert keys["node_id"]


def test_state_roundtrip_ignores_unknown_keys() -> None:
    """get_state/set_state preserves fields and ignores unknown forward-compat keys."""
    with override_settings(PROJECT_ID="acme"):
        original = new_governance_command(
            CommandType.EXECUTION_RESUME,
            execution_id="exec-42",
            payload={"reason": "operator"},
        )

    state = original.get_state()
    state["future_field"] = "ignored"

    restored = GovernanceCommand.__new__(GovernanceCommand)
    restored.set_state(state)

    assert restored.command_id == original.command_id
    assert restored.command_type == CommandType.EXECUTION_RESUME
    assert restored.execution_id == "exec-42"
    assert restored.payload == {"reason": "operator"}
    assert restored.project_id == "acme"


def test_publish_and_dequeue_governance_command() -> None:
    """Publishing enqueues onto the messaging backend and dequeue retrieves it."""
    backend = InMemoryKeyValueStoreBackend()

    async def _run() -> None:
        with override_settings(PROJECT_ID="acme"):
            async with GovernanceCommand.change_backend(backend):
                cmd = new_governance_command(
                    CommandType.EXECUTION_DISPATCH,
                    execution_id="exec-99",
                    workflow_name="order-pipeline",
                    params={"__execution_id__": "exec-99"},
                )
                await publish_governance_command(cmd)
                dequeued = await GovernanceCommand.dequeue()
                assert dequeued is not None
                assert dequeued.command_id == cmd.command_id
                assert dequeued.command_type == CommandType.EXECUTION_DISPATCH
                assert dequeued.execution_id == "exec-99"
                assert dequeued.params == {"__execution_id__": "exec-99"}

    asyncio.run(_run())
