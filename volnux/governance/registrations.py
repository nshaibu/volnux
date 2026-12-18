"""Registration commands: platform-authored definitions into the engine.

This is the *registration* half of the governance control bridge (see
``volnux.governance.control`` for the queue mechanics and
``volnux.governance.execution_control`` for the run-lifecycle half). The
platform is the authoring surface for workflows and triggers: it stores the
Pointy-Lang source of a workflow and the configuration of a trigger in its own
database, and hands the engine a copy it can load with three commands —
``workflow.register``, ``trigger.register`` and ``trigger.unregister``.

Design decisions worth knowing
------------------------------

**An inline Pointy-Lang source still lands on disk.** The engine's
``WorkflowConfig`` is fundamentally a *directory* — it discovers ``pipeline.py``
/ ``events.py`` submodules relative to its ``path`` and refuses to exist
without one. The Pointy-Lang compilation itself supports inline text
(``Pipeline``'s metaclass reads ``Meta.pointy`` before it ever looks for a
``.pty`` file), but there is no registry API for "here is a source string, no
package". So ``handle_workflow_register`` generates the smallest workflow
package that wraps the source — ``workflow.py`` (a ``WorkflowConfig`` subclass
carrying name/version/mode), ``pipeline.py`` (a ``Pipeline`` subclass whose
``Meta.pointy`` *is* the platform's source), an empty ``events.py`` (so
``WorkflowConfig.check()``'s pre-flight passes — business tasks live in
Pointy-Lang, not in an events module) — persists it under a configurable
root, then loads and registers it directly. Constraints:

* *Persistence location* — ``_registration_root`` resolves, first hit wins:
  the ``GOVERNANCE_WORKFLOWS_DIR`` config key, the
  ``VOLNUX_GOVERNANCE_WORKFLOWS_DIR`` env var, ``<VOLNUX_PROJECT_DIR>/workflows``
  (the directory ``populate_local_workflow_configs`` scans at bootstrap, so a
  restart re-discovers everything the platform registered), and finally
  ``~/.volnux/governance/workflows``. Registration itself is immediate and
  in-process either way; the disk copy is what makes it survive a restart.
* *Clobber guard* — a generated package carries a marker file. A directory of
  the same name that we did not generate is never overwritten (the workflow
  is rejected with a warning instead); operator-authored and platform-authored
  packages must not silently destroy each other. The directory is a *slug* of
  the name (no path separators, no dots), while the registry keys the real
  name from ``payload.name`` — names that slug to the same directory would
  share one package, which is noted rather than defended against.
* *Validation before persistence* — the source is compiled once up-front; a
  source this engine's parser cannot compile is rejected with a warning
  before anything is written, so a bad platform source never leaves a broken
  half-package behind.
* *Re-registration replaces* — ``registry.register(..., replace=True)`` — but
  the previous config's ``TriggerRegistry`` is carried over onto the new
  instance: trigger objects are owned by the trigger engine and stay wired to
  the workflow *name*, so replacing the config must not orphan them.

**Triggers are mapped, not invented.** A platform ``trigger_type`` plus a
free-form JSON ``config`` is mapped onto a concrete ``TriggerBase`` subclass
and handed to the live ``TriggerEngine``. Types the engine can honestly
materialise: ``manual`` and ``webhook`` directly; ``schedule``,
``event`` and ``parent-completion`` through deployment-provided dependencies
(a Celery app / an event bus — the engine has no process-wide singletons for
either, so they are resolved from config keys ``SCHEDULE_TRIGGER_CELERY_APP``
and ``EVENT_TRIGGER_EVENT_BUS``, dotted paths to an instance or factory;
without them those types log-and-skip). ``condition`` and ``window`` need
Python callables and ``kafka`` has no engine class — all log-and-skip with a
reason, as does any type this list does not know: an unknown platform type
must never raise into the consumer loop.

**Idempotency and error policy.** Both handlers are keyed (workflow by name,
trigger by ``trigger_id``): a repeat replaces the previous registration
(stopping and detaching the old trigger first, restoring it if the new one
cannot be registered). Failures the platform can be expected to cause —
missing fields, uncompilable source, unmappable config, a workflow that is
not in this engine — are precise warnings that return; anything else
propagates to ``dispatch_command``, which logs it and keeps the queue alive.
"""

import functools
import hashlib
import importlib
import inspect
import logging
import os
import re
import shutil
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from volnux.config import VolnuxConfig
from volnux.import_utils import import_string

from .commands import CommandType, GovernanceCommand
from .control import (
    register_command_handler,
    unregister_command_handler,
)

logger = logging.getLogger(__name__)

#: Written into every generated workflow package; its presence is what gives
#: the registrar permission to overwrite a directory on re-registration.
_PACKAGE_MARKER = ".volnux_governance"

_MODES = ("DAG", "CFG")
_DEFAULT_VERSION = "1.0.0"
_DEFAULT_MODE = "CFG"
_DEFAULT_ALLOWED_DEPENDENCY_PREFIXES: Tuple[str, ...] = ("volnux.", "celery.")


class _TriggerMappingError(Exception):
    """A platform trigger config the engine cannot materialise.

    Raised by the builders below with an operator-facing reason; caught by
    ``handle_trigger_register`` and turned into a warning — a config that
    does not map is a platform/engine vocabulary mismatch, not a crash.
    """


# ---------------------------------------------------------------------------
# Seams
#
# Deliberately tiny indirections so tests monkeypatch these names instead of
# building fixtures around the process-wide registry/engine singletons. The
# imports live in the bodies to keep this module import-light at bootstrap.
# ---------------------------------------------------------------------------


def _get_workflow_registry():
    from volnux.engine.workflows.registry import get_workflow_registry

    return get_workflow_registry()


def _get_trigger_engine():
    from volnux.engine.workflows.trigger import get_trigger_engine

    return get_trigger_engine()


def _get_celery_app() -> Optional[Any]:
    return _resolve_config_dependency("SCHEDULE_TRIGGER_CELERY_APP")


def _get_event_bus() -> Optional[Any]:
    return _resolve_config_dependency("EVENT_TRIGGER_EVENT_BUS")


def _allowed_dependency_prefixes() -> Tuple[str, ...]:
    """Return normalized module prefixes allowed for config dependency imports."""
    configured = VolnuxConfig.get_instance().get(
        "GOVERNANCE_ALLOWED_DEPENDENCY_PREFIXES", None
    )
    if configured is None:
        raw_prefixes: Tuple[str, ...] = _DEFAULT_ALLOWED_DEPENDENCY_PREFIXES
    elif isinstance(configured, str):
        raw_prefixes = tuple(p.strip() for p in configured.split(",") if p.strip())
    else:
        raw_prefixes = tuple(str(p).strip() for p in configured if str(p).strip())
    return tuple(p if p.endswith(".") else f"{p}." for p in raw_prefixes)


def _resolve_config_dependency(key: str) -> Optional[Any]:
    """Resolve a config key naming a deployed object (dotted path or object).

    The value may be a dotted path (``volnux.myproject.celery_app``), in which
    case it is validated against ``GOVERNANCE_ALLOWED_DEPENDENCY_PREFIXES``
    (defaulting to ``("volnux.", "celery.")``) before being imported — classes
    are instantiated, plain functions/factories are called — or an already-built
    object, used as-is. Callability alone never decides: a Celery app is itself
    callable (``app()`` is the task decorator), so only real classes and plain
    functions may be invoked. Unresolvable or disallowed values raise
    ``_TriggerMappingError`` rather than escaping the handler.
    """
    value = VolnuxConfig.get_instance().get(key, None)
    if not value:
        return None
    if not isinstance(value, str):
        return value

    segments = value.split(".")
    if len(segments) < 2 or not all(seg.isidentifier() for seg in segments):
        raise _TriggerMappingError(
            f"config key {key}={value!r} is not a valid dotted import path"
        )

    allowed_prefixes = _allowed_dependency_prefixes()
    if not any(value.startswith(prefix) for prefix in allowed_prefixes):
        raise _TriggerMappingError(
            f"config key {key}={value!r} is not under an allowed dependency "
            f"prefix ({', '.join(allowed_prefixes) or 'none'})"
        )

    try:
        obj = import_string(value)
        if inspect.isclass(obj):
            return obj()
        if inspect.isfunction(obj) or isinstance(obj, functools.partial):
            return obj()
        return obj
    except Exception as exc:  # noqa: BLE001 - reported as a mapping error
        raise _TriggerMappingError(
            f"could not resolve config key {key}={value!r}: {exc}"
        ) from exc


def _registration_root() -> Path:
    """Directory generated workflow packages are persisted under.

    Resolution order (first hit wins): the ``GOVERNANCE_WORKFLOWS_DIR`` config
    key, the ``VOLNUX_GOVERNANCE_WORKFLOWS_DIR`` env var,
    ``<VOLNUX_PROJECT_DIR>/workflows`` — the tree the normal local discovery
    scans at bootstrap, so registrations there come back after a restart —
    and finally ``~/.volnux/governance/workflows``, which discovery will not
    see but which still keeps the source on disk between restarts.
    """
    config = VolnuxConfig.get_instance()
    for candidate in (
        config.get("GOVERNANCE_WORKFLOWS_DIR", None),
        os.environ.get("VOLNUX_GOVERNANCE_WORKFLOWS_DIR"),
        _project_workflows_dir(),
    ):
        if candidate:
            return Path(candidate)
    return Path.home() / ".volnux" / "governance_workflows"


def _project_workflows_dir() -> Optional[Path]:
    project_dir = os.environ.get("VOLNUX_PROJECT_DIR")
    if project_dir:
        return Path(project_dir) / "workflows"
    return None


# ---------------------------------------------------------------------------
# workflow.register
# ---------------------------------------------------------------------------


def _slug(name: str) -> str:
    """Directory-safe, collision-resistant form of a workflow name.

    Appends a deterministic 8-character SHA-256 hash of the exact ``name`` so
    distinct names that normalize to the same base (such as ``pay.v1`` and
    ``pay_v1``) always map to distinct directories.
    """
    base = re.sub(r"[^A-Za-z0-9_-]", "_", name).strip("_") or "workflow"
    digest = hashlib.sha256(name.encode("utf-8")).hexdigest()[:8]
    return f"{base}_{digest}"


def _class_name(name: str) -> str:
    """A valid Python class-name stem for the generated modules."""
    words = re.findall(r"[A-Za-z0-9]+", name)
    stem = "".join(word.capitalize() for word in words) or "Workflow"
    if stem[0].isdigit():
        stem = "Wf" + stem
    return stem


def _persist_workflow_package(
    workflow_dir: Path, *, name: str, source: str, version: str, mode: str
) -> bool:
    """Write the generated workflow package; False if it must not be written.

    The marker is written first: a crash mid-generation then leaves a
    recognisably-generated directory that the next registration may repair,
    rather than a foreign-looking one it would refuse to touch forever.
    """
    if workflow_dir.exists():
        if not workflow_dir.is_dir():
            logger.warning(
                "Not persisting workflow %r: %s exists and is not a directory",
                name,
                workflow_dir,
            )
            return False
        if not (workflow_dir / _PACKAGE_MARKER).exists():
            logger.warning(
                "Not persisting workflow %r: %s exists but carries no %s "
                "marker, so it was not created by the governance registrar — "
                "refusing to overwrite it",
                name,
                workflow_dir,
                _PACKAGE_MARKER,
            )
            return False

    if not all(isinstance(v, str) for v in (name, source, version, mode)):
        raise TypeError("name, source, version, and mode must all be strings")

    workflow_dir.mkdir(parents=True, exist_ok=True)
    (workflow_dir / _PACKAGE_MARKER).write_text(
        "Generated by volnux.governance.registrations from platform "
        "'workflow.register' commands. Safe to overwrite; do not edit.\n"
    )
    class_stem = _class_name(name)
    (workflow_dir / "__init__.py").write_text(
        "# Generated by volnux.governance.registrations — do not edit.\n"
        f"WORKFLOW_NAME = {name!r}\n"
    )
    (workflow_dir / "workflow.py").write_text(
        "# Generated by volnux.governance.registrations — do not edit.\n"
        "from volnux.engine.workflows.workflow import WorkflowConfig\n"
        "\n"
        "\n"
        f"class {class_stem}Config(WorkflowConfig):\n"
        f"    name = {name!r}\n"
        f"    version = {version!r}\n"
        f"    mode = {mode!r}\n"
        "\n"
        "    def ready(self) -> None:\n"
        "        # Triggers arrive via trigger.register commands, so there is\n"
        "        # nothing to wire at bootstrap.\n"
        "        return None\n"
    )
    (workflow_dir / "pipeline.py").write_text(
        "# Generated by volnux.governance.registrations — do not edit.\n"
        "from volnux.execution.pipeline import Pipeline\n"
        "\n"
        "\n"
        f"class {class_stem}Pipeline(Pipeline):\n"
        "    class Meta:\n"
        f"        pointy = {source!r}\n"
    )
    (workflow_dir / "events.py").write_text(
        "# Generated by volnux.governance.registrations.\n"
        "# Platform-authored workflows execute tasks declared in Pointy-Lang;\n"
        "# the module exists so WorkflowConfig's pre-flight checks pass.\n"
    )
    # A previous instantiation of this package left bytecode behind; a
    # same-second rewrite of the same-sized file would validate against it
    # (importlib caches on mtime + size), serving the *old* workflow to the
    # very re-registration meant to update it.
    shutil.rmtree(workflow_dir / "__pycache__", ignore_errors=True)
    importlib.invalidate_caches()
    return True


def _instantiate_workflow(workflow_dir: Path, name: str):
    """Build the ``WorkflowConfig`` for a persisted package.

    The same module-scan ``LoadFromLocal`` performs, but called directly: we
    already hold the validated package and need replace semantics and
    trigger carry-over, for which the loader/source/retry machinery is pure
    indirection.
    """
    from volnux.exceptions import PointyNotExecutable
    from volnux.import_utils import load_module_from_path
    from volnux.engine.workflows.workflow import WorkflowConfig

    module = load_module_from_path(name, workflow_dir / "workflow.py")
    for attr in vars(module).values():
        if (
            isinstance(attr, type)
            and issubclass(attr, WorkflowConfig)
            and attr is not WorkflowConfig
        ):
            config = attr(workflow_path=workflow_dir)
            try:
                config._ensure_modules_loaded()
                config.is_executable = True
            except PointyNotExecutable:
                config.is_executable = False
            return config
    raise RuntimeError(
        f"Generated package for workflow {name!r} at {workflow_dir} "
        "defines no WorkflowConfig subclass"
    )


def _upsert_workflow_source(
    registry, name: str, workflow_dir: Path, version: str, metadata: Dict[str, Any]
) -> None:
    """Keep the registry's source bookkeeping in step with the registration.

    A source entry is what makes ``get_workflow_source`` and a future
    ``load_workflow_configs`` pass see the workflow like any locally
    discovered one; an existing entry is updated in place (re-registration).
    """
    from volnux.engine.workflows.source import RegistrySource, WorkflowSource

    source = registry.get_workflow_source(name)
    if source is None:
        registry.add_workflow_source(
            WorkflowSource(
                name=name,
                location=workflow_dir,
                source_type=RegistrySource.LOCAL,
                version=version,
                metadata=dict(metadata),
            )
        )
        return
    source.location = workflow_dir
    source.version = version
    source.metadata = dict(metadata)


async def handle_workflow_register(command: GovernanceCommand) -> None:
    """Register (or replace) a workflow from a ``workflow.register`` command.

    Payload contract (plain dict — the platform may add keys freely; unknown
    ones are ignored)::

        {
            "name": "customer_etl",   # required; command.workflow_name is the fallback
            "source": "A -> B",       # required; Pointy-Lang, compiled as-is
            "version": "1.4.0",       # optional; defaults to "1.0.0"
            "mode": "CFG",            # optional; "CFG" (default) or "DAG"
            "workflow_id": "wf-123",  # optional; platform id, kept in source metadata
            "metadata": {...}         # optional; kept on the registry's WorkflowSource
        }

    Expected platform-side problems (no name, no source, a source the parser
    rejects, a directory we may not overwrite) are precise warnings; anything
    else propagates to ``dispatch_command``, which logs it without killing
    the consumer loop.
    """
    payload = command.payload or {}

    name = payload.get("name") or command.workflow_name
    if not isinstance(name, str) or not name.strip():
        logger.warning(
            "Ignoring workflow.register (command %s): payload has no 'name' "
            "and the command carries no workflow_name",
            command.command_id,
        )
        return

    source_text = payload.get("source")
    if not isinstance(source_text, str) or not source_text.strip():
        logger.warning(
            "Ignoring workflow.register for %r (command %s): payload has no "
            "Pointy-Lang 'source'",
            name,
            command.command_id,
        )
        return

    version = payload.get("version") or _DEFAULT_VERSION
    if not isinstance(version, str):
        logger.warning(
            "Ignoring workflow.register for %r (command %s): payload 'version' "
            "must be a string, got %s",
            name,
            command.command_id,
            type(version).__name__,
        )
        return

    mode = payload.get("mode") or _DEFAULT_MODE
    if mode not in _MODES:
        logger.warning(
            "Workflow %r (command %s): payload 'mode' %r is not one of %s; "
            "using %r",
            name,
            command.command_id,
            mode,
            ", ".join(_MODES),
            _DEFAULT_MODE,
        )
        mode = _DEFAULT_MODE

    metadata = payload.get("metadata")
    if not isinstance(metadata, dict):
        metadata = {}
    workflow_id = payload.get("workflow_id") or command.workflow_id
    if workflow_id:
        metadata.setdefault("workflow_id", workflow_id)

    # Compile before writing anything: a source this engine cannot parse must
    # not leave a broken package on disk for the next bootstrap to trip over.
    from volnux.task import build_pipeline_flow_from_pointy_code

    try:
        build_pipeline_flow_from_pointy_code(source_text)
    except Exception as exc:  # noqa: BLE001 - parse errors vary widely
        logger.warning(
            "Ignoring workflow.register for %r (command %s): the engine "
            "cannot compile its Pointy-Lang source: %s",
            name,
            command.command_id,
            exc,
        )
        return

    workflow_dir = _registration_root() / _slug(name)
    if not _persist_workflow_package(
        workflow_dir, name=name, source=source_text, version=version, mode=mode
    ):
        return

    registry = _get_workflow_registry()
    previous = registry.get_workflow_config(name)
    config = _instantiate_workflow(workflow_dir, name)
    if previous is not None:
        # Trigger instances are owned by the trigger engine and bound to this
        # workflow's *name*; replacing the config must not orphan them.
        config.triggers = previous.triggers

    registry.register(config, replace=True)
    _upsert_workflow_source(registry, name, workflow_dir, version, metadata)
    logger.info(
        "Registered workflow %r (version %s, mode %s) from %s%s",
        name,
        version,
        mode,
        workflow_dir,
        " — replaced previous registration" if previous is not None else "",
    )


# ---------------------------------------------------------------------------
# trigger.register / trigger.unregister
# ---------------------------------------------------------------------------

# Cron fields SchedulerTrigger accepts as plain strings. A crontab *instance*
# cannot cross a JSON boundary, and a crontab expression string is not parsed
# here — at least one field must be present, so an empty config can never
# degenerate into an every-minute schedule.
_CRON_FIELDS = ("minute", "hour", "day_of_week", "day_of_month", "month_of_year")


def _common_trigger_kwargs(
    workflow_params: Optional[Dict[str, Any]],
    enabled: bool,
    metadata: Dict[str, Any],
) -> Dict[str, Any]:
    """The kwargs every TriggerBase subclass accepts unchanged."""
    return {
        "workflow_params": workflow_params,
        "enabled": enabled,
        "metadata": metadata,
    }


def _build_manual(
    *,
    workflow_name: str,
    config: Dict[str, Any],
    workflow_params: Optional[Dict[str, Any]],
    enabled: bool,
    metadata: Dict[str, Any],
):
    from volnux.engine.workflows.trigger.triggers import ManualTrigger

    return ManualTrigger(
        workflow_name=workflow_name,
        require_confirmation=bool(config.get("require_confirmation", False)),
        **_common_trigger_kwargs(workflow_params, enabled, metadata),
    )


def _build_webhook(
    *,
    workflow_name: str,
    config: Dict[str, Any],
    workflow_params: Optional[Dict[str, Any]],
    enabled: bool,
    metadata: Dict[str, Any],
):
    from volnux.engine.workflows.trigger.triggers import WebhookTrigger

    endpoint_path = config.get("endpoint_path")
    if not isinstance(endpoint_path, str) or not endpoint_path:
        raise _TriggerMappingError(
            "webhook config requires a non-empty 'endpoint_path'"
        )
    secret_token = config.get("secret_token")
    if secret_token is not None and not isinstance(secret_token, str):
        raise _TriggerMappingError("'secret_token' must be a string")
    token_header = config.get("token_header", "x-webhook-token")
    if not isinstance(token_header, str):
        raise _TriggerMappingError("'token_header' must be a string")

    return WebhookTrigger(
        workflow_name=workflow_name,
        endpoint_path=endpoint_path,
        secret_token=secret_token,
        token_header=token_header,
        **_common_trigger_kwargs(workflow_params, enabled, metadata),
    )


def _build_schedule(
    *,
    workflow_name: str,
    config: Dict[str, Any],
    workflow_params: Optional[Dict[str, Any]],
    enabled: bool,
    metadata: Dict[str, Any],
):
    from volnux.engine.workflows.trigger.triggers import SchedulerTrigger

    celery_app = _get_celery_app()
    if celery_app is None:
        raise _TriggerMappingError(
            "no Celery app is configured for schedule triggers — set the "
            "SCHEDULE_TRIGGER_CELERY_APP config key to a dotted path to the "
            "engine's Celery app (instance or factory)"
        )

    cron: Dict[str, str] = {}
    for field in _CRON_FIELDS:
        if field not in config:
            continue
        value = config[field]
        if not isinstance(value, str):
            raise _TriggerMappingError(
                f"schedule field {field!r} must be a string, "
                f"got {type(value).__name__}"
            )
        cron[field] = value
    if not cron:
        raise _TriggerMappingError(
            "schedule config must include at least one cron field "
            f"({', '.join(_CRON_FIELDS)}); crontab expression strings are "
            "not parsed"
        )

    return SchedulerTrigger(
        workflow_name=workflow_name,
        celery_app=celery_app,
        **cron,
        **_common_trigger_kwargs(workflow_params, enabled, metadata),
    )


def _require_event_bus(trigger_type: str) -> Any:
    bus = _get_event_bus()
    if bus is None:
        raise _TriggerMappingError(
            f"no event bus is configured for {trigger_type} triggers — set "
            "the EVENT_TRIGGER_EVENT_BUS config key to a dotted path to the "
            "engine's event bus (instance or factory)"
        )
    return bus


def _build_event(
    *,
    workflow_name: str,
    config: Dict[str, Any],
    workflow_params: Optional[Dict[str, Any]],
    enabled: bool,
    metadata: Dict[str, Any],
):
    from volnux.engine.workflows.trigger.triggers import EventTrigger

    event_types = config.get("event_types")
    if (
        not isinstance(event_types, list)
        or not event_types
        or not all(isinstance(item, str) for item in event_types)
    ):
        raise _TriggerMappingError(
            "event config requires 'event_types': a non-empty list of strings"
        )
    event_pattern = config.get("event_pattern")
    if event_pattern is not None and not isinstance(event_pattern, dict):
        raise _TriggerMappingError("'event_pattern' must be a mapping")

    return EventTrigger(
        workflow_name=workflow_name,
        event_bus=_require_event_bus("event"),
        event_types=event_types,
        event_pattern=event_pattern,
        **_common_trigger_kwargs(workflow_params, enabled, metadata),
    )


def _build_parent_completion(
    *,
    workflow_name: str,
    config: Dict[str, Any],
    workflow_params: Optional[Dict[str, Any]],
    enabled: bool,
    metadata: Dict[str, Any],
):
    from volnux.engine.workflows.trigger.triggers import (
        WorkflowChainTrigger,
        WorkflowStatus,
    )

    parent_workflow = config.get("parent_workflow")
    if not isinstance(parent_workflow, str) or not parent_workflow:
        raise _TriggerMappingError(
            "parent-completion config requires 'parent_workflow': the name of "
            "the workflow to watch"
        )

    on_status = config.get("on_status")
    if on_status is not None:
        allowed = {status.value for status in WorkflowStatus}
        if not isinstance(on_status, list) or not all(
            isinstance(item, str) and item in allowed for item in on_status
        ):
            raise _TriggerMappingError(
                "'on_status' must be a list drawn from "
                f"{sorted(allowed)} — anything else would never fire"
            )

    return WorkflowChainTrigger(
        workflow_name=workflow_name,
        parent_workflow=parent_workflow,
        event_bus=_require_event_bus("parent-completion"),
        on_status=on_status,
        **_common_trigger_kwargs(workflow_params, enabled, metadata),
    )


_TRIGGER_BUILDERS = {
    "manual": _build_manual,
    "webhook": _build_webhook,
    "schedule": _build_schedule,
    "event": _build_event,
    "parent-completion": _build_parent_completion,
}

# Platform trigger types the engine recognises but deliberately will not
# build, each with the reason an operator needs rather than a shrug.
_UNMAPPABLE_TRIGGER_TYPES = {
    "condition": (
        "the engine's ConditionalTrigger runs a Python condition_fn, which a "
        "JSON config cannot carry — define the condition in engine code and "
        "register the trigger there"
    ),
    "window": (
        "WindowedTrigger needs in-process event aggregators and a callable "
        "sink condition, which a JSON config cannot carry"
    ),
    "kafka": "the engine has no Kafka trigger class",
}


async def _detach_trigger(engine, registry, trigger) -> None:
    """Remove a trigger from the engine and its workflow, stopping it first.

    ``engine.register`` keeps two references — the id → trigger map and the
    workflow's own ``TriggerRegistry`` — and a stale entry in either would
    keep firing or block a re-registration of the same trigger type, so both
    go. Stopping happens only on a running engine (``end()`` persists state
    and tears down the activation mechanism); failures are logged because a
    teardown problem must not lose the registration that follows.
    """
    if engine.is_running():
        try:
            await trigger.end()
        except Exception as exc:  # noqa: BLE001 - teardown is best-effort
            logger.warning(
                "Failed to stop trigger %s while replacing it: %s",
                trigger.trigger_id,
                exc,
            )

    engine.triggers.pop(trigger.trigger_id, None)

    if registry is None:
        return
    try:
        workflow = registry.get_workflow_config(trigger.workflow_name)
        if workflow is not None and (
            workflow.triggers.get_trigger(trigger.trigger_id) is not None
        ):
            workflow.triggers.unregister(trigger.trigger_id)
    except Exception as exc:  # noqa: BLE001 - the engine-side entry is gone
        logger.warning(
            "Trigger %s removed from the engine but not from workflow %r: %s",
            trigger.trigger_id,
            trigger.workflow_name,
            exc,
        )


def _restore_trigger(engine, trigger) -> None:
    """Best-effort re-registration of the trigger ``engine.register`` rejected.

    The replacement attempt detaches the old trigger first (a same-id
    re-register is a replace); if the new one then fails — most likely a
    second trigger of the same type on that workflow — the previous one goes
    back so the platform's change is the only thing that was refused.
    """
    try:
        engine.triggers.pop(trigger.trigger_id, None)
        engine.register(trigger)
    except Exception as exc:  # noqa: BLE001 - restoring must not mask the error
        logger.warning(
            "Could not restore previous trigger %s after a failed "
            "re-registration: %s",
            trigger.trigger_id,
            exc,
        )


async def handle_trigger_register(command: GovernanceCommand) -> None:
    """Materialise a platform trigger and register it with the engine.

    Payload contract (plain dict)::

        {
            "trigger_id": "trg-1",        # required — the idempotency key
            "trigger_type": "schedule",   # required — platform vocabulary
            "workflow_name": "customer_etl",  # required; command.workflow_name is the fallback
            "config": {...},              # type-specific, free-form (see module docstring)
            "enabled": true,              # default true; "is_active" accepted as alias
            "workflow_params": {...},     # optional defaults merged into activations
            "metadata": {...},            # optional; workflow_id is merged in
        }

    A type with no builder, a config that does not map, or a workflow this
    engine does not have are precise warnings — they must not raise into the
    consumer loop. A repeat of the same ``trigger_id`` replaces the previous
    instance, which is stopped first and restored if the replacement is
    refused.
    """
    payload = command.payload or {}

    trigger_id = payload.get("trigger_id")
    if not isinstance(trigger_id, str) or not trigger_id.strip():
        logger.warning(
            "Ignoring trigger.register (command %s): payload has no "
            "'trigger_id'",
            command.command_id,
        )
        return

    trigger_type = payload.get("trigger_type")
    if not isinstance(trigger_type, str) or not trigger_type.strip():
        logger.warning(
            "Ignoring trigger %s (command %s): payload has no 'trigger_type'",
            trigger_id,
            command.command_id,
        )
        return

    workflow_name = payload.get("workflow_name") or command.workflow_name
    if not isinstance(workflow_name, str) or not workflow_name.strip():
        logger.warning(
            "Ignoring trigger %s (command %s): payload has no 'workflow_name' "
            "and the command carries none",
            trigger_id,
            command.command_id,
        )
        return

    config = payload.get("config")
    if config is None:
        config = {}
    if not isinstance(config, dict):
        logger.warning(
            "Ignoring trigger %s (command %s): 'config' must be a mapping, "
            "got %s",
            trigger_id,
            command.command_id,
            type(config).__name__,
        )
        return

    enabled = payload.get("enabled", payload.get("is_active", True))
    enabled = True if enabled is None else bool(enabled)

    workflow_params = payload.get("workflow_params")
    if workflow_params is None:
        workflow_params = config.get("workflow_params")
    if workflow_params is not None and not isinstance(workflow_params, dict):
        logger.warning(
            "Ignoring trigger %s (command %s): 'workflow_params' must be a "
            "mapping, got %s",
            trigger_id,
            command.command_id,
            type(workflow_params).__name__,
        )
        return

    metadata = payload.get("metadata")
    metadata = dict(metadata) if isinstance(metadata, dict) else {}
    workflow_id = payload.get("workflow_id") or command.workflow_id
    if workflow_id:
        metadata.setdefault("workflow_id", workflow_id)

    builder = _TRIGGER_BUILDERS.get(trigger_type)
    if builder is None:
        reason = _UNMAPPABLE_TRIGGER_TYPES.get(trigger_type)
        if reason is None:
            logger.warning(
                "Ignoring trigger %s: no engine mapping for platform "
                "trigger_type %r (supported: %s)",
                trigger_id,
                trigger_type,
                ", ".join(sorted(_TRIGGER_BUILDERS)),
            )
        else:
            logger.warning(
                "Ignoring trigger %s of type %r: %s",
                trigger_id,
                trigger_type,
                reason,
            )
        return

    try:
        trigger = builder(
            workflow_name=workflow_name,
            config=config,
            workflow_params=workflow_params,
            enabled=enabled,
            metadata=metadata,
        )
    except _TriggerMappingError as exc:
        logger.warning(
            "Ignoring trigger %s of type %r: %s",
            trigger_id,
            trigger_type,
            exc,
        )
        return

    trigger.state.change_object_id(trigger_id)

    engine = _get_trigger_engine()
    try:
        registry = engine.get_workflow_registry()
    except Exception as exc:  # noqa: BLE001 - no executor yet = not bootstrapped
        logger.warning(
            "Ignoring trigger %s: the engine has no workflow executor yet "
            "(bootstrap incomplete?): %s",
            trigger_id,
            exc,
        )
        return

    if registry.get_workflow_config(workflow_name) is None:
        logger.warning(
            "Ignoring trigger %s: workflow %r is not registered in this "
            "engine — send workflow.register first",
            trigger_id,
            workflow_name,
        )
        return

    existing = engine.triggers.get(trigger_id)
    if existing is not None:
        await _detach_trigger(engine, registry, existing)

    try:
        engine.register(trigger)
    except Exception as exc:  # noqa: BLE001 - reported, old state restored
        if existing is not None:
            _restore_trigger(engine, existing)
        logger.warning(
            "Ignoring trigger %s for workflow %r: %s",
            trigger_id,
            workflow_name,
            exc,
        )
        return

    # A trigger registered while the engine runs would otherwise sit unstarted
    # until the next bootstrap; disabled triggers are registered but not
    # started, mirroring what the platform asked for.
    if engine.is_running() and trigger.enabled:
        try:
            await trigger.run()
        except Exception as exc:  # noqa: BLE001 - registered but not started
            logger.warning(
                "Trigger %s registered but failed to start: %s",
                trigger_id,
                exc,
            )

    logger.info(
        "Registered trigger %s (%s) for workflow %r%s",
        trigger_id,
        trigger_type,
        workflow_name,
        " — replaced previous registration" if existing is not None else "",
    )


async def handle_trigger_unregister(command: GovernanceCommand) -> None:
    """Remove a trigger from the engine by id.

    Idempotent by nature: an id the engine does not have is a warning and a
    no-op (the platform may retry an unregister across restarts). The trigger
    is stopped first when the engine is running, then removed from both
    engine-level and workflow-level registries.
    """
    payload = command.payload or {}
    trigger_id = payload.get("trigger_id")
    if not isinstance(trigger_id, str) or not trigger_id.strip():
        logger.warning(
            "Ignoring trigger.unregister (command %s): payload has no "
            "'trigger_id'",
            command.command_id,
        )
        return

    engine = _get_trigger_engine()
    trigger = engine.triggers.get(trigger_id)
    if trigger is None:
        logger.warning(
            "trigger.unregister for %s: not registered in this engine; "
            "nothing to do",
            trigger_id,
        )
        return

    try:
        registry = engine.get_workflow_registry()
    except Exception:  # noqa: BLE001 - without an executor there is no workflow entry
        registry = None

    await _detach_trigger(engine, registry, trigger)
    logger.info("Unregistered trigger %s", trigger_id)


# ---------------------------------------------------------------------------
# Bootstrap
# ---------------------------------------------------------------------------

_HANDLED_TYPES = (
    CommandType.WORKFLOW_REGISTER,
    CommandType.TRIGGER_REGISTER,
    CommandType.TRIGGER_UNREGISTER,
)

_installed = False


def install_governance_registration_handlers() -> None:
    """Bind the three registration handlers. Idempotent.

    Wired as a ``PIPELINE_SERVICES`` entry and therefore listed *before* the
    command consumer: handlers are looked up when a command arrives, so a
    command reaching an empty registry is dropped with a warning.
    """
    global _installed
    if _installed:
        return
    register_command_handler(CommandType.WORKFLOW_REGISTER, handle_workflow_register)
    register_command_handler(CommandType.TRIGGER_REGISTER, handle_trigger_register)
    register_command_handler(
        CommandType.TRIGGER_UNREGISTER, handle_trigger_unregister
    )
    _installed = True
    logger.info(
        "Governance registration handlers installed (%s)",
        ", ".join(_HANDLED_TYPES),
    )


def uninstall_governance_registration_handlers() -> None:
    """Release the three bindings. Idempotent.

    Present for tests and orderly shutdown; only removes a binding while it
    still points at our handler, so it cannot yank a replacement installed
    by someone else in the meantime.
    """
    global _installed
    if not _installed:
        return
    unregister_command_handler(CommandType.WORKFLOW_REGISTER, handle_workflow_register)
    unregister_command_handler(CommandType.TRIGGER_REGISTER, handle_trigger_register)
    unregister_command_handler(
        CommandType.TRIGGER_UNREGISTER, handle_trigger_unregister
    )
    _installed = False


def registration_handlers_installed() -> bool:
    """Whether the installer has run (assertable in tests)."""
    return _installed


__all__ = [
    "handle_workflow_register",
    "handle_trigger_register",
    "handle_trigger_unregister",
    "install_governance_registration_handlers",
    "uninstall_governance_registration_handlers",
    "registration_handlers_installed",
]
