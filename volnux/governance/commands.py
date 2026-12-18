"""The control-plane command contract: platform to engine.

This is the *inbound* half of the governance bridge; ``volnux.governance.events``
is the outbound half. The two halves move in opposite directions over the same
provisioned messaging backend, as mirror-image queues, each keyed by its model's
resolved storage route rather than a shared flat name (for commands, see
``GovernanceCommand.get_storage_route``):

* **Events** (engine -> platform) are fire-and-forget facts about a run. The
  engine never waits for a consumer and reporting is observational.
* **Commands** (platform -> engine) are requests to *do* something -- start a
  run, pause it, resume it, stop it, register a workflow. They ride the same
  transport because it is the only wire the two sides already share.

The contract is deliberately pure data: plain fields, no behaviour beyond the
state serialisation the messaging backend needs, so the platform can build
commands from an API request without importing engine execution internals.
"""

import time
import uuid
from typing import Any, Dict, Optional

from formax import Attrib, BaseModel, MiniAnnotated

from volnux.backends.storage_route import StorageRoute
from volnux.config import VolnuxConfig
from volnux.governance.events import required_project_id
from volnux.governance.signing import (
    SIGNATURE_FIELD,
    WireSignatureError,
    sign_payload,
    verify_payload,
)
from volnux.mixins.messaging import MessagingBackendIntegrationMixin

volnux_config = VolnuxConfig.get_instance()


class CommandType:
    """Canonical command-type identifiers, namespaced like ``EventType``.

    The engine only needs handlers for the commands it can actually act on;
    the full vocabulary lives here so the platform has one authoritative list
    to build from and an unknown type is a routing miss, not a parse error.
    """

    # --- Execution control --------------------------------------------------
    EXECUTION_DISPATCH: str = "execution.dispatch"
    EXECUTION_PAUSE: str = "execution.pause"
    EXECUTION_RESUME: str = "execution.resume"
    EXECUTION_STOP: str = "execution.stop"

    # --- Registry sync (platform is the authoring surface for these) --------
    WORKFLOW_REGISTER: str = "workflow.register"
    TRIGGER_REGISTER: str = "trigger.register"
    TRIGGER_UNREGISTER: str = "trigger.unregister"

    # --- Mesh ---------------------------------------------------------------
    NODE_DECOMMISSION: str = "node.decommission"


class GovernanceCommand(MessagingBackendIntegrationMixin, BaseModel):
    """A single control command, delivered over the provisioned messaging backend.

    Field shapes mirror ``GovernanceEvent`` on purpose: ``command_id`` and
    ``issued_at`` are always present (identity and time), correlation fields are
    ``Optional`` because they do not apply to every command, and ``params`` /
    ``payload`` split the body by role:

    * ``params`` -- workflow invocation parameters for ``execution.dispatch``;
    * ``payload`` -- type-specific body (workflow source, trigger config,
      decommission reason).

    ``project_id`` identifies which platform deployment issued the command --
    the same provenance stamp the events carry in the other direction.
    """

    command_id: str
    command_type: str
    issued_at: float
    execution_id: Optional[str]
    workflow_id: Optional[str]
    workflow_name: Optional[str]
    params: Dict[str, Any]
    payload: Dict[str, Any]
    requested_by: Optional[str]
    target_node_id: Optional[str]
    project_id: MiniAnnotated[
        str, Attrib(default_factory=lambda: required_project_id())
    ]

    @classmethod
    def get_storage_route(cls) -> StorageRoute:
        """Return the project- and node-scoped route for the command queue.

        Keys live under ``volnux:<project>:<node>:governance:commands``
        (separator per backend), keeping the command queue isolated from the
        outbound governance event feed while sharing the same scoping keys.

        Returns:
            StorageRoute configured for governance control commands.
        """
        config = cls.get_volnux_config()
        return StorageRoute(
            components=[
                "volnux",
                "{project_id}",
                "{node_id}",
                "governance",
                "commands",
            ],
            routing_keys=lambda: {
                "project_id": required_project_id(),
                "node_id": config.get_node_id(),
            },
        )

    def get_state(self) -> Dict[str, Any]:
        """Return serialisable state for the messaging transport.

        When ``VOLNUX_WIRE_SECRET`` is configured, attaches an HMAC-SHA256
        ``signature`` computed over the canonical JSON payload.

        Returns:
            Dictionary of declared command fields suitable for JSON encoding.
        """
        return sign_payload(self.dump("dict"))

    def set_state(self, state: Dict[str, Any]) -> None:
        """Restore command fields from deserialised transport state.

        When ``VOLNUX_WIRE_SECRET`` is configured, verifies the HMAC-SHA256
        ``signature`` before restoring fields and raises ``WireSignatureError``
        if verification fails. Unknown keys are ignored so an older engine can
        still read commands produced by a newer platform.

        Args:
            state: Mapping decoded from the messaging backend.

        Raises:
            WireSignatureError: If ``VOLNUX_WIRE_SECRET`` is set and the
                payload signature is missing or invalid.
        """
        if not verify_payload(state):
            raise WireSignatureError(
                "Invalid or missing HMAC signature on GovernanceCommand"
            )

        extra_fields: Dict[str, Any] = {}
        for key, value in state.items():
            if key in ("id", "_backend_class", SIGNATURE_FIELD):
                continue
            if hasattr(type(self), key):
                setattr(self, key, value)
            else:
                extra_fields[key] = value

        sig = state.get(SIGNATURE_FIELD)
        if isinstance(sig, str):
            object.__setattr__(self, "_wire_signature", sig)
        if extra_fields:
            object.__setattr__(self, "_wire_extra_fields", extra_fields)

        object_id = state.get("id")
        if object_id:
            object.__setattr__(self, "_id", object_id)


def new_governance_command(
    command_type: str,
    *,
    execution_id: Optional[str] = None,
    workflow_id: Optional[str] = None,
    workflow_name: Optional[str] = None,
    params: Optional[Dict[str, Any]] = None,
    payload: Optional[Dict[str, Any]] = None,
    requested_by: Optional[str] = None,
    target_node_id: Optional[str] = None,
) -> GovernanceCommand:
    """Build a governance command with fresh identity, timestamp, and project id.

    Identity, timestamp, and ``project_id`` are resolved per call so every
    command receives a unique UUID and reflects the active ``PROJECT_ID``
    configuration.

    Args:
        command_type: Canonical ``CommandType`` identifier.
        execution_id: Platform execution ID targeted by the command, if any.
        workflow_id: Platform workflow ID associated with the command, if any.
        workflow_name: Engine workflow name associated with the command, if any.
        params: Workflow invocation parameters (primarily for dispatch).
        payload: Type-specific command body mapping.
        requested_by: Identifier of the user/actor initiating the command.
        target_node_id: Optional mesh node ID to restrict delivery to.

    Returns:
        A newly constructed ``GovernanceCommand`` instance.

    Raises:
        ImproperlyConfigured: If ``PROJECT_ID`` is not configured.
    """
    return GovernanceCommand(
        command_id=str(uuid.uuid4()),
        command_type=command_type,
        issued_at=time.time(),
        execution_id=execution_id,
        workflow_id=workflow_id,
        workflow_name=workflow_name,
        params=dict(params) if params else {},
        payload=dict(payload) if payload else {},
        requested_by=requested_by,
        target_node_id=target_node_id,
        project_id=required_project_id(),
    )


async def publish_governance_command(command: GovernanceCommand) -> None:
    """Enqueue a command onto the provisioned messaging backend.

    Args:
        command: The ``GovernanceCommand`` to enqueue for the engine.
    """
    await GovernanceCommand.enqueue(command)
