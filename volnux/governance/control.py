"""Execution-control commands: the engine's inbound queue.

The platform enqueues ``GovernanceCommand`` records (see
``volnux.governance.commands``); this module drains them inside the engine
process and routes each to a handler. It is the mirror image of the platform's
``governance.consumer``: same dequeue loop shape, same failure isolation, one
direction each.

Structure
---------
Three pieces, split so the queue mechanics and the actual behaviour can evolve
independently:

* ``register_command_handler`` — a tiny type → handler registry. Handlers are
  installed at bootstrap (``PIPELINE_SERVICES`` entries) *before* the consumer
  starts, so dispatch is a dict lookup by the time traffic flows.
* ``dispatch_command`` — routes one command. An unknown type is a warning, not
  an error (an older engine receiving a newer platform's command degrades to
  "ignored", matching how events tolerate unknown keys); a handler that raises
  is logged and dropped, because one bad command must not kill the queue loop.
* ``GovernanceCommandConsumer`` — the dequeue loop. Destructive dequeue, batched
  with a poll timeout, self-healing across backend blips: identical delivery
  semantics to the event queue on the other side of the bridge.

Threading and bootstrap
-----------------------
``install_governance_command_consumer`` is a sync bootstrap installer (it is
listed in ``PIPELINE_SERVICES`` and therefore runs from
``volnux.setup.initialise_workflows``), so the loop gets its own daemon thread
and its own event loop — the pattern ``GovernanceEventPublisher`` already uses
for the outbound direction. Stopping joins the thread; commands still sitting
in the queue are *not* lost on stop, because nothing is removed from the queue
until it has actually been read (destructive dequeue removes on read, not on
connect).
"""

import asyncio
import logging
import threading
from typing import Awaitable, Callable, Dict, Iterable, Optional

from volnux.exceptions import SerializationError

from .commands import GovernanceCommand
from .signing import (
    SIGNATURE_FIELD,
    WireSignatureError,
    get_wire_secret,
    verify_payload,
)

logger = logging.getLogger(__name__)

#: A command handler: receives one command, completes when it is handled.
#: Handlers own their own error policy for *logical* failures (unknown workflow
#: id etc.) — anything raised reaches ``dispatch_command`` and is logged there.
CommandHandler = Callable[[GovernanceCommand], Awaitable[None]]

# Type -> handler. Populated at bootstrap by PIPELINE_SERVICES installers; read
# (never mutated) from the consumer thread, so no locking is needed once
# bootstrap has finished — the GIL covers the handover of the dict itself.
_handlers: Dict[str, CommandHandler] = {}


def register_command_handler(command_type: str, handler: CommandHandler) -> None:
    """Bind a command type to its handler. Idempotent for the same pair.

    Re-binding a *different* handler is logged: bootstrap runs once per
    process, so a rebind means an installer ran twice and the operator should
    see it. Last registration wins so a focused installer can override a
    default without a priority scheme.
    """
    existing = _handlers.get(command_type)
    if existing is not None and existing is not handler:
        logger.warning(
            "Replacing handler for governance command %r (%s -> %s)",
            command_type,
            getattr(existing, "__qualname__", existing),
            getattr(handler, "__qualname__", handler),
        )
    _handlers[command_type] = handler


def unregister_command_handler(
    command_type: str, handler: Optional[CommandHandler] = None
) -> None:
    """Unbind a command type. Idempotent.

    With ``handler`` given, the binding is only removed if it *is* that
    handler — an uninstaller (tests, orderly shutdown) can then release its
    own three bindings without yanking a handler another installer owns.
    Without it, whatever is bound goes.
    """
    existing = _handlers.get(command_type)
    if existing is None:
        return
    if handler is not None and existing is not handler:
        return
    del _handlers[command_type]


def registered_command_types() -> Iterable[str]:
    """Command types with a handler — what this engine is able to act on."""
    return sorted(_handlers)


async def dispatch_command(command: GovernanceCommand) -> None:
    """Route one command to its handler; never raise back into the loop.

    When ``VOLNUX_WIRE_SECRET`` is configured, verifies the command's HMAC-SHA256
    signature before invoking any handler; unsigned or tampered commands are
    logged and dropped.

    The consumer has already removed the command from the queue by the time
    this runs, so dropping a failed command loses nothing that could be
    retried in place — logging is the correct (and only) response, matching
    the projection-failure policy on the platform's consumer.
    """
    secret = get_wire_secret()
    if secret:
        wire_state = dict(getattr(command, "_wire_extra_fields", None) or {})
        wire_state.update(command.dump("dict"))
        wire_sig = getattr(command, "_wire_signature", None)
        if wire_sig is not None:
            wire_state[SIGNATURE_FIELD] = wire_sig
        if not verify_payload(wire_state, secret=secret):
            logger.warning(
                "Rejecting governance command %s (%s): missing or invalid HMAC signature",
                command.command_id,
                command.command_type,
            )
            return

    handler = _handlers.get(command.command_type)
    if handler is None:
        logger.warning(
            "No handler for governance command type %r (command %s); ignored",
            command.command_type,
            command.command_id,
        )
        return
    try:
        await handler(command)
    except asyncio.CancelledError:
        raise
    except Exception:  # noqa: BLE001 - one bad command must not kill the loop
        logger.exception(
            "Governance command handler failed for %s (%s, command %s)",
            command.command_type,
            command.execution_id or "-",
            command.command_id,
        )


class GovernanceCommandConsumer:
    """Dequeue governance commands and dispatch them to handlers.

    Args:
        batch_size: Maximum commands drained in one ``run_once`` pass, so a
            busy queue still yields to ``stop`` promptly.
        poll_timeout: Seconds a single dequeue waits before reporting an empty
            queue — keeps the loop responsive without busy-spinning.
        dispatcher: Injected for tests; production always routes through
            ``dispatch_command``.
    """

    def __init__(
        self,
        *,
        batch_size: int = 50,
        poll_timeout: float = 2.0,
        dispatcher: Callable[[GovernanceCommand], Awaitable[None]] = dispatch_command,
    ) -> None:
        self._batch_size = batch_size
        self._poll_timeout = poll_timeout
        self._dispatcher = dispatcher

    async def run_once(self) -> int:
        """Drain up to ``batch_size`` commands; return how many were read.

        Returns as soon as the queue is empty rather than waiting for a full
        batch. A dispatch failure is handled inside ``dispatch_command`` —
        logged and dropped — so it never short-circuits the batch.
        """
        read = 0
        while read < self._batch_size:
            try:
                command = await GovernanceCommand.dequeue(timeout=self._poll_timeout)
            except (WireSignatureError, SerializationError) as exc:
                logger.warning(
                    "Rejected invalid or unverified governance command from queue: %s",
                    exc,
                )
                continue
            if command is None:
                break
            read += 1
            await self._dispatcher(command)
        return read

    async def run_forever(self, stop_event: Optional[threading.Event] = None) -> None:
        """Consume until ``stop_event`` is set (or forever).

        Loop-level failures (a dropped backend connection, a misconfigured
        transport) are logged and retried after a short backoff so the consumer
        self-heals rather than exiting on a transient error — the same policy
        as the platform's consumer. On stop the loop exits *without* draining:
        unread commands stay queued for whoever starts next.
        """
        while stop_event is None or not stop_event.is_set():
            try:
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - keep the consumer alive across blips
                logger.exception(
                    "Governance command consumer loop error; retrying shortly"
                )
                await asyncio.sleep(1)


# Process-wide consumer state for the installer (see install/uninstall below).
_consumer: Optional[GovernanceCommandConsumer] = None
_stop: Optional[threading.Event] = None
_thread: Optional[threading.Thread] = None
_installed = False


def install_governance_command_consumer() -> None:
    """Start the command consumer for the process lifetime. Idempotent.

    Wired as a ``PIPELINE_SERVICES`` entry, so it runs from
    ``initialise_workflows`` after ``init.py`` has loaded — the same bootstrap
    point as the reporters, with one ordering rule: every handler installer in
    ``PIPELINE_SERVICES`` must be listed *before* this one (handlers are looked
    up when a command arrives, and a command arriving to an empty registry is
    dropped with a warning).

    The consumer runs on its own daemon thread with its own event loop,
    mirroring ``GovernanceEventPublisher``: the bootstrap call site is
    synchronous, and a blocking queue poll must not share the loop of whatever
    request or lifespan hook happened to trigger installation.
    """
    global _consumer, _stop, _thread, _installed
    if _installed:
        return

    _consumer = GovernanceCommandConsumer()
    _stop = threading.Event()
    consumer, stop = _consumer, _stop

    def _run() -> None:
        try:
            asyncio.run(consumer.run_forever(stop_event=stop))
        except Exception:  # noqa: BLE001 - last-resort; run_forever guards its own
            logger.exception("Governance command consumer thread exited")

    _thread = threading.Thread(
        target=_run, name="governance-command-consumer", daemon=True
    )
    _thread.start()
    _installed = True
    logger.info(
        "Governance command consumer installed (%d handler(s): %s)",
        len(_handlers),
        ", ".join(registered_command_types()) or "none",
    )


def uninstall_governance_command_consumer(*, timeout: float = 5.0) -> None:
    """Signal the consumer to stop and join its thread. Idempotent.

    Present mainly for tests and orderly shutdown; the thread is a daemon, so
    a hard process exit never depends on this being called.
    """
    global _consumer, _stop, _thread, _installed
    if not _installed:
        return
    if _stop is not None:
        _stop.set()
    if _thread is not None:
        _thread.join(timeout=timeout)
    _consumer = None
    _stop = None
    _thread = None
    _installed = False


def command_consumer_installed() -> bool:
    """Whether the consumer thread is running (assertable in tests)."""
    return _installed
