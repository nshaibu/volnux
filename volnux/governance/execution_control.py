"""Execution control: the engine side of the platform's remote control of runs.

``volnux.governance.control`` drains ``GovernanceCommand`` records and routes
them by type; this module provides the handlers for the types that act on
*executions* — dispatch / pause / resume / stop — plus a best-effort
``node.decommission``, and owns the live-run registry those handlers need.
Bootstrap order is fixed in ``settings.PIPELINE_SERVICES``: this installer runs
*before* the consumer, so handlers are registered by the time traffic arrives.

Dispatch
--------
``execution.dispatch`` starts a workflow by name through
``WorkflowConfig.run_workflow``, stamping the platform's execution id through
the reserved ``EXECUTION_ID_PARAM`` params key (popped by ``run_workflow`` and
applied via ``change_object_id`` before the first lifecycle signal fires), so
every event the run reports correlates back to the platform's ``Execution``
row. The run is started as an ``asyncio.Task`` on the consumer's own event
loop rather than awaited: a run takes minutes, a command drain takes
milliseconds, and awaiting would stall every subsequent command behind the
run. The task is tracked in a module-level set so it cannot be garbage-collected
mid-run (the asyncio docs' standing warning about "fire and forget").

Dispatch deliberately does *not* route through the trigger engine
(``TriggerEngine.fire_trigger`` / a ``ManualTrigger``): a platform dispatch is
not a trigger firing, the trigger path requires a pre-registered trigger of a
matching type, and it adds queueing and trigger-state bookkeeping that does not
apply to an API-initiated run. ``run_workflow`` is the same seam the trigger
engine's own ``WorkflowConfigExecutor`` ultimately calls.

``requested_by`` is *not* forwarded into the run: ``run_workflow`` accepts only
``params``/``run_type``, and the pipeline constructor binds its own signature,
so an extra key would be rejected as an unknown keyword. There is no
invocation-metadata channel on this path — the ``ManualTrigger`` route has the
same gap (its ``user``/``source`` keys become activation params and would hit
the same constructor) — so the requester is recorded in the dispatch log line
instead.

Live-run registry
-----------------
Control commands address runs by the platform's execution id, so the handlers
need a process-local index from that id to the live ``Pipeline`` object. The
only observation point that sees *every* run — including runs the trigger
engine or a standalone script started, not just ones this module dispatched —
is the lifecycle signal stream, so the registry is maintained by subscribing:
``pipeline_execution_start`` adds, ``pipeline_execution_end`` /
``pipeline_stop`` / ``pipeline_shutdown`` remove. Keys are ``pipeline.id``: a
governance-dispatched run has had the platform id stamped onto the pipeline
before ``start()`` fires the first signal, so the key *is* the platform's
execution id; a run started standalone is keyed by the engine's own pipeline id
and is simply not addressable from the platform — commands for it are logged
no-ops, which is the correct behaviour, not a bug.

Signal listeners mirror the reporter's constraints: they must be sync (the
signal system invokes them on the emitting thread — ``emit_async`` bounces
``emit`` to a worker thread, hence the registry's lock), exceptions are logged
and swallowed (a listener must never raise into a run), and installed routers
are held in a module-level strong-reference registry because ``SoftSignal``
holds its listeners weakly.

What pause / resume / stop can actually do
------------------------------------------
* **stop** is real: ``Pipeline.stop()`` marks the latest execution context
  CANCELLED and emits ``pipeline_stop`` (which also drops the run from the
  registry). The engine treats CANCELLED as a termination status between tasks
  (``DefaultEngine._should_terminate``), so the run ends at the next task
  boundary. It is cooperative, not preemptive: an in-flight step runs to
  completion, and ``Pipeline.stop()`` cancels only the *latest* context, so
  sibling tasks of a parallel grouping keep running while the rest of the run
  is already cancelled. The dispatched ``asyncio.Task`` is deliberately not
  cancelled directly — hard-cancelling would tear the run down mid-step with
  no status change and no ``pipeline_stop`` signal, losing the very fact the
  platform asked for.
* **pause / resume have no execution-level mechanism today** and are honest
  logged no-ops carrying a TODO (see ``handle_execution_pause``): the engine's
  only pause gates are task-scoped, and the one status-level seam
  (``ExecutionContext.paused_async``) is overwritten by the coordinator when
  the in-flight task finishes, so "applying" it would report a pause the run
  never took.
* **node.decommission** is best-effort: the engine has a node id but no
  process-wide mesh client to deregister from (``MeshClient`` instances live
  inside remote-executor plumbing), so the handler acknowledges the command by
  emitting a ``node.decommissioned`` governance event for the platform to
  project, and leaves mesh membership to the mesh itself.
"""

import asyncio
import logging
import os
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from volnux.config import VolnuxConfig
from volnux.constants import EXECUTION_ID_PARAM
from volnux.engine.workflows.registry import get_workflow_registry
from volnux.governance.commands import CommandType, GovernanceCommand
from volnux.governance.control import register_command_handler
from volnux.governance.events import EventType, GovernanceEvent

volnux_config = VolnuxConfig.get_instance()

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Live-run registry
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class LiveRun:
    """One live run: the pipeline object, plus its context when a signal had one.

    ``pipeline_execution_start`` delivers only the pipeline (the run has no
    execution context yet), so ``context`` starts ``None``; the pipeline owns
    its current ``execution_context`` and handlers that need it read it there.
    """

    pipeline: Any
    context: Optional[Any] = None


class LiveRunRegistry:
    """Process-local ``execution_id -> LiveRun`` index, safe across threads.

    Lifecycle signals fire on the emitting thread (``emit_async`` bounces
    ``emit`` to a worker thread), while command handlers run on the consumer's
    event-loop thread — hence the lock around every mutation.
    """

    def __init__(self) -> None:
        self._runs: Dict[str, LiveRun] = {}
        self._lock = threading.Lock()

    def add(self, execution_id: str, run: LiveRun) -> None:
        with self._lock:
            self._runs[execution_id] = run

    def pop(self, execution_id: str) -> Optional[LiveRun]:
        with self._lock:
            return self._runs.pop(execution_id, None)

    def get(self, execution_id: str) -> Optional[LiveRun]:
        with self._lock:
            return self._runs.get(execution_id)

    def clear(self) -> None:
        with self._lock:
            self._runs.clear()

    def __len__(self) -> int:
        with self._lock:
            return len(self._runs)


_live_runs = LiveRunRegistry()


def _resolve(**kwargs: Any) -> Tuple[Any, Any]:
    """The ``(pipeline, context)`` a signal delivered — same rule as the reporter.

    ``pipeline_execution_start`` sends the run as ``pipeline``; everything else
    sends an ``ExecutionContext`` (and stop/shutdown send both). The name of
    the keyword is the type — no inspecting the object to guess.
    """
    context = kwargs.get("execution_context")
    if context is not None:
        return getattr(context, "pipeline", None), context
    return kwargs.get("pipeline"), None


class LiveRunTracker:
    """Subscribe to lifecycle signals and maintain the live-run registry.

    Mirrors ``SignalGovernanceReporter``: connect via ``GenericSender`` (so
    uninstall's disconnect matches), keep listener closures in
    ``self._registrations``, and hold the installed tracker in a module-level
    strong-reference registry — ``SoftSignal`` holds listeners weakly, so
    without it an installed tracker (and its bound-method listeners) can be
    garbage-collected and silently stop tracking.
    """

    def __init__(self, registry: Optional[LiveRunRegistry] = None) -> None:
        self._registry = registry if registry is not None else _live_runs
        self._registrations: List[Tuple[Any, Any]] = []
        self._installed = False

    @property
    def installed(self) -> bool:
        return self._installed

    def install(self) -> None:
        """Connect to the four lifecycle signals. Idempotent."""
        if self._installed:
            return

        from volnux.signal.signals import GenericSender

        for signal, handler in self._build_registrations():
            signal.connect(GenericSender, handler)
            self._registrations.append((signal, handler))

        if self not in _installed_trackers:
            _installed_trackers.append(self)
        self._installed = True

    def uninstall(self) -> None:
        """Disconnect from every signal. Idempotent. Does not clear the registry —
        runs that are still live stay addressable until their ending signal
        fires or the process exits."""
        from volnux.signal.signals import GenericSender

        for signal, handler in self._registrations:
            signal.disconnect(GenericSender, handler)
        self._registrations.clear()
        if self in _installed_trackers:
            _installed_trackers.remove(self)
        self._installed = False

    def _build_registrations(self) -> List[Tuple[Any, Any]]:
        from volnux.signal import signals as sig

        return [
            (sig.pipeline_execution_start, self._on_run_start),
            (sig.pipeline_execution_end, self._on_run_ended),
            (sig.pipeline_stop, self._on_run_ended),
            (sig.pipeline_shutdown, self._on_run_ended),
        ]

    # -- Signal handlers: sync, exception-isolated, never raise into a run ---

    def _on_run_start(self, pipeline: Any = None, **_: Any) -> None:
        try:
            if pipeline is None:
                return
            execution_id = str(pipeline.id)
            # context is None at start: the start signal delivers only the
            # pipeline, and the pipeline carries its own execution_context.
            self._registry.add(execution_id, LiveRun(pipeline=pipeline))
            logger.debug("Tracking live run %s", execution_id)
        except Exception:  # noqa: BLE001 - a listener must never raise into a run
            logger.exception("Failed to track live run from pipeline_execution_start")

    def _on_run_ended(self, **kwargs: Any) -> None:
        try:
            pipeline, context = _resolve(**kwargs)
            if pipeline is None:
                # A rehydrated context can lose its transient pipeline link;
                # there is then nothing to key the removal by, and nothing was
                # tracked under this context's own id anyway.
                logger.debug(
                    "Run-ending signal delivered no pipeline; live-run removal skipped"
                )
                return
            execution_id = str(pipeline.id)
            removed = self._registry.pop(execution_id)
            if removed is not None:
                logger.debug("Stopped tracking live run %s", execution_id)
        except Exception:  # noqa: BLE001 - a listener must never raise into a run
            logger.exception("Failed to untrack live run from run-ending signal")


# Strong references to every installed tracker (see LiveRunTracker docstring).
_installed_trackers: "List[LiveRunTracker]" = []


# ---------------------------------------------------------------------------
# Dispatched-task tracking
#
# asyncio requires a strong reference to a task from the moment of creation
# until it finishes; otherwise the loop may garbage-collect a task between
# scheduling steps. The done-callback also drains the exception (so a failed
# run never surfaces as "exception was never retrieved") — the failure itself
# is logged by ``_run_dispatched``.
# ---------------------------------------------------------------------------

_DEFAULT_MAX_CONCURRENT_DISPATCHES = 64

_dispatched_tasks: "set[asyncio.Task]" = set()
_dispatch_semaphore: Optional[asyncio.Semaphore] = None
_dispatch_semaphore_loop: Optional[asyncio.AbstractEventLoop] = None
_dispatch_semaphore_limit: Optional[int] = None


def _get_max_concurrent_dispatches() -> int:
    """Return the configured concurrency cap for governance-dispatched runs."""
    raw = os.environ.get("VOLNUX_MAX_CONCURRENT_DISPATCHES")
    if raw is None:
        raw = volnux_config.get("MAX_CONCURRENT_DISPATCHES", None)
    if raw is not None:
        try:
            limit = int(raw)
            if limit > 0:
                return limit
        except (TypeError, ValueError):
            logger.warning(
                "Invalid VOLNUX_MAX_CONCURRENT_DISPATCHES=%r; using default %d",
                raw,
                _DEFAULT_MAX_CONCURRENT_DISPATCHES,
            )
    return _DEFAULT_MAX_CONCURRENT_DISPATCHES


def _get_dispatch_semaphore(limit: int) -> asyncio.Semaphore:
    """Return an ``asyncio.Semaphore`` bound to the active loop and ``limit``."""
    global _dispatch_semaphore, _dispatch_semaphore_loop, _dispatch_semaphore_limit
    loop = asyncio.get_running_loop()
    if (
        _dispatch_semaphore is None
        or _dispatch_semaphore_loop is not loop
        or _dispatch_semaphore_limit != limit
    ):
        _dispatch_semaphore = asyncio.Semaphore(limit)
        _dispatch_semaphore_loop = loop
        _dispatch_semaphore_limit = limit
    return _dispatch_semaphore


def _track_dispatched(task: "asyncio.Task") -> None:
    _dispatched_tasks.add(task)
    task.add_done_callback(_dispatched_tasks.discard)


# ---------------------------------------------------------------------------
# Command handlers
# ---------------------------------------------------------------------------


def _resolve_workflow(command: GovernanceCommand) -> Any:
    """The ``WorkflowConfig`` a dispatch names, or None.

    The registry is keyed by workflow *name* and has no id index, so
    ``workflow_name`` is primary and ``workflow_id`` is tried as a name — the
    only secondary resolution the engine can honestly offer. A deployment
    whose platform ids differ from registry names needs a workflow.register
    command (or an id→name map) before id-only dispatch can work.
    """
    registry = get_workflow_registry()
    if command.workflow_name:
        config = registry.get_workflow_config(command.workflow_name)
        if config is not None:
            return config
    if command.workflow_id:
        config = registry.get_workflow_config(command.workflow_id)
        if config is not None:
            return config
    return None


async def _run_dispatched(
    workflow: Any,
    params: Dict[str, Any],
    *,
    run_type: str,
    execution_id: Optional[str],
    workflow_id: Optional[str] = None,
    workflow_name: Optional[str] = None,
    semaphore: Optional[asyncio.Semaphore] = None,
) -> None:
    """Await one dispatched run; failures are logged and reported to the platform."""
    try:
        if semaphore is not None:
            async with semaphore:
                await workflow.run_workflow(params, run_type=run_type)
        else:
            await workflow.run_workflow(params, run_type=run_type)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 - a failed run is a fact, not a loop-fatal error
        logger.exception(
            "Dispatched run of workflow '%s' (execution %s) failed",
            getattr(workflow, "name", "?"),
            execution_id or "-",
        )
        if execution_id:
            await _emit_execution_lifecycle_event(
                EventType.EXECUTION_FAILED,
                execution_id,
                workflow_id=workflow_id,
                workflow_name=workflow_name or getattr(workflow, "name", None),
                payload={"error": str(exc)},
            )


async def handle_execution_dispatch(command: GovernanceCommand) -> None:
    """Start the named workflow as a background task carrying the platform's
    execution id (see module docstring for the design). An unknown workflow is
    a logged drop — the command is already dequeued, so there is nothing to
    retry in place."""
    workflow = _resolve_workflow(command)
    if workflow is None:
        logger.warning(
            "Ignoring execution.dispatch %s: no workflow named %r (id %r) in the registry",
            command.command_id,
            command.workflow_name,
            command.workflow_id,
        )
        return

    max_dispatches = _get_max_concurrent_dispatches()
    if len(_dispatched_tasks) >= max_dispatches:
        logger.warning(
            "Rejecting execution.dispatch %s (execution %s): max concurrent "
            "dispatches (%d) exceeded",
            command.command_id,
            command.execution_id or "-",
            max_dispatches,
        )
        if command.execution_id:
            await _emit_execution_lifecycle_event(
                EventType.EXECUTION_FAILED,
                command.execution_id,
                workflow_id=command.workflow_id,
                workflow_name=command.workflow_name or getattr(workflow, "name", None),
                payload={"error": "Max concurrent dispatches exceeded"},
            )
        return

    params = dict(command.params)
    if command.execution_id:
        params[EXECUTION_ID_PARAM] = command.execution_id

    run_type = command.payload.get("run_type", "single")
    if run_type not in ("single", "batch"):
        logger.warning(
            "execution.dispatch %s has unknown run_type %r; using 'single'",
            command.command_id,
            run_type,
        )
        run_type = "single"

    logger.info(
        "Dispatching workflow '%s' (execution %s, run_type %s, requested_by %s)",
        getattr(workflow, "name", command.workflow_name),
        command.execution_id or "-",
        run_type,
        command.requested_by or "-",
    )

    semaphore = _get_dispatch_semaphore(max_dispatches)
    task = asyncio.create_task(
        _run_dispatched(
            workflow,
            params,
            run_type=run_type,
            execution_id=command.execution_id,
            workflow_id=command.workflow_id,
            workflow_name=command.workflow_name,
            semaphore=semaphore,
        ),
        name=f"governance-dispatch-{command.execution_id or command.command_id}",
    )
    _track_dispatched(task)


def _live_run_for(command: GovernanceCommand, action: str) -> Optional[LiveRun]:
    """The live run a control command addresses, or None (logged) if there is none.

    Commands for executions this node does not have are expected under
    destructive-dequeue delivery (another node may have consumed the dispatch,
    or the run has already finished), so a miss is an info-level no-op.
    """
    if not command.execution_id:
        logger.warning(
            "%s command %s carries no execution_id; ignored", action, command.command_id
        )
        return None
    run = _live_runs.get(command.execution_id)
    if run is None:
        logger.info(
            "%s for execution %s: no live run with that id on this node; ignored",
            action,
            command.execution_id,
        )
    return run


async def _emit_execution_lifecycle_event(
    event_type: str,
    execution_id: str,
    *,
    workflow_id: Optional[str] = None,
    workflow_name: Optional[str] = None,
    payload: Optional[Dict[str, Any]] = None,
) -> None:
    """Enqueue an execution lifecycle ``GovernanceEvent`` for the platform."""
    try:
        from volnux.governance.events import required_project_id

        event = GovernanceEvent(
            event_type=event_type,
            event_id=str(uuid.uuid4()),
            occurred_at=time.time(),
            execution_id=execution_id,
            task_id=None,
            workflow_id=workflow_id,
            workflow_name=workflow_name,
            sequence=None,
            payload=dict(payload) if payload else {},
            node_id=volnux_config.get_node_id(),
            project_id=required_project_id(),
        )
        await GovernanceEvent.enqueue(event)
    except Exception:  # noqa: BLE001 - governance reporting must never disturb runs
        logger.exception(
            "Failed to emit %s governance event for execution %s",
            event_type,
            execution_id,
        )


async def handle_execution_pause(command: GovernanceCommand) -> None:
    """Pause a live run via ``Pipeline.pause()`` and report ``execution.paused``."""
    run = _live_run_for(command, "execution.pause")
    if run is None:
        return
    logger.info(
        "Pausing execution %s (command %s)",
        command.execution_id,
        command.command_id,
    )
    await run.pipeline.pause()
    if command.execution_id:
        await _emit_execution_lifecycle_event(
            EventType.EXECUTION_PAUSED,
            command.execution_id,
            workflow_id=command.workflow_id,
            workflow_name=command.workflow_name,
        )


async def handle_execution_resume(command: GovernanceCommand) -> None:
    """Resume a paused run via ``Pipeline.resume()`` and report ``execution.resumed``."""
    run = _live_run_for(command, "execution.resume")
    if run is None:
        return
    logger.info(
        "Resuming execution %s (command %s)",
        command.execution_id,
        command.command_id,
    )
    await run.pipeline.resume()
    if command.execution_id:
        await _emit_execution_lifecycle_event(
            EventType.EXECUTION_RESUMED,
            command.execution_id,
            workflow_id=command.workflow_id,
            workflow_name=command.workflow_name,
        )


async def handle_execution_stop(command: GovernanceCommand) -> None:
    """Cancel a live run via ``Pipeline.stop()`` — the engine's genuine
    execution-level stop (cooperative; see module docstring for semantics)."""
    run = _live_run_for(command, "execution.stop")
    if run is None:
        return
    logger.info(
        "Stopping execution %s (command %s)",
        command.execution_id,
        command.command_id,
    )
    # ``Pipeline.stop()`` marks the latest context CANCELLED and emits
    # ``pipeline_stop`` (which the reporter translates to ``execution.stopped``);
    # also emit explicitly if the pipeline had no context yet.
    had_context = bool(getattr(run.pipeline, "execution_context", None))
    await run.pipeline.stop()
    if not had_context and command.execution_id:
        await _emit_execution_lifecycle_event(
            EventType.EXECUTION_STOPPED,
            command.execution_id,
            workflow_id=command.workflow_id,
            workflow_name=command.workflow_name,
        )


async def handle_node_decommission(command: GovernanceCommand) -> None:
    """Best-effort node decommission: acknowledge to the platform, leave mesh
    membership to the mesh.

    The engine knows its node id (``VolnuxConfig.get_node_id()``) but has no
    process-wide mesh client — ``MeshClient`` instances live inside
    remote-executor plumbing and a plain engine may have no mesh at all — so
    there is nothing meaningful to deregister locally. Emitting
    ``node.decommissioned`` is the honest half: the platform can project the
    node as decommissioned and stop scheduling work to it; whatever mesh this
    node participates in converges on its own failure detectors. A command
    aimed at a *different* node is dropped here — the platform must route it
    to that node's command queue.
    """
    node_id = volnux_config.get_node_id()
    if command.target_node_id and command.target_node_id != node_id:
        logger.debug(
            "node.decommission %s targets %s (this node is %s); ignored here",
            command.command_id,
            command.target_node_id,
            node_id,
        )
        return

    event = GovernanceEvent(
        event_type=EventType.NODE_DECOMMISSIONED,
        event_id=str(uuid.uuid4()),
        occurred_at=time.time(),
        execution_id=None,
        task_id=None,
        workflow_id=None,
        workflow_name=None,
        sequence=None,
        payload={
            "command_id": command.command_id,
            "requested_by": command.requested_by,
            "reason": command.payload.get("reason"),
        },
        node_id=node_id,
        project_id=volnux_config.get("PROJECT_ID"),
    )
    # Direct enqueue, not the publisher: this is a control-plane ack on the
    # consumer's own loop, not a hot-path event — one await is fine here.
    await GovernanceEvent.enqueue(event)
    logger.info(
        "Node %s acknowledged decommission (command %s)", node_id, command.command_id
    )


# ---------------------------------------------------------------------------
# Bootstrap
# ---------------------------------------------------------------------------

_COMMAND_HANDLERS = (
    (CommandType.EXECUTION_DISPATCH, handle_execution_dispatch),
    (CommandType.EXECUTION_PAUSE, handle_execution_pause),
    (CommandType.EXECUTION_RESUME, handle_execution_resume),
    (CommandType.EXECUTION_STOP, handle_execution_stop),
    (CommandType.NODE_DECOMMISSION, handle_node_decommission),
)

_installed_tracker: Optional[LiveRunTracker] = None


def install_governance_execution_control() -> LiveRunTracker:
    """Wire signal listeners and command handlers. Idempotent.

    Listed in ``settings.PIPELINE_SERVICES`` *before* the command consumer:
    handlers are looked up per command, so they must exist before the consumer
    can dispatch to them. Handler registration uses module-level functions, so
    re-running the installer (or an install/uninstall/install cycle in tests)
    binds the same function objects and never triggers the consumer registry's
    "replacing handler" warning; only the tracker's signal wiring is undone by
    ``uninstall_governance_execution_control``.
    """
    global _installed_tracker

    for command_type, handler in _COMMAND_HANDLERS:
        register_command_handler(command_type, handler)

    if _installed_tracker is not None and _installed_tracker.installed:
        return _installed_tracker

    tracker = LiveRunTracker()
    tracker.install()
    _installed_tracker = tracker
    logger.info(
        "Governance execution control installed (live-run tracking + %d command handler(s))",
        len(_COMMAND_HANDLERS),
    )
    return tracker


def uninstall_governance_execution_control() -> None:
    """Disconnect signal listeners. Idempotent.

    Command handlers stay bound in the consumer registry (it has no unregister
    and handlers are stateless module functions); live runs already tracked
    remain addressable, matching ``LiveRunTracker.uninstall``.
    """
    global _installed_tracker
    if _installed_tracker is not None:
        _installed_tracker.uninstall()
        _installed_tracker = None


def execution_control_installed() -> bool:
    """Whether the tracker is wired (assertable in tests)."""
    return _installed_tracker is not None and _installed_tracker.installed
