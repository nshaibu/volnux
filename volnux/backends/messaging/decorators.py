"""Capability-enforcement decorators for messaging-integrated models.

These decorators resolve the model's configured backend (awaiting
``cls.get_backend()`` when it returns an awaitable), verify that the backend
implements the required messaging capability mixin, and inject the resolved
backend as the second argument of the decorated classmethod.
"""

import functools
import inspect
from typing import Any, Awaitable, Callable, TypeVar

from .util import require_pubsub, require_pushpop, require_streaming

T = TypeVar("T")

_Method = Callable[..., Awaitable[T]]


def _ensure_capability(
    require: Callable[[Any, str], None],
) -> Callable[[_Method], _Method]:
    """Build a decorator that resolves and validates a model's messaging backend.

    Args:
        require: Capability assertion function called with ``(backend, cls_name)``.

    Returns:
        Decorator that awaits ``cls.get_backend()`` if awaitable, verifies the
        capability, and forwards the resolved backend to the wrapped classmethod.
    """

    def decorator(func: _Method) -> _Method:
        @functools.wraps(func)
        async def wrapper(cls: Any, *args: Any, **kwargs: Any) -> T:
            backend = cls.get_backend()
            if inspect.isawaitable(backend):
                backend = await backend
            require(backend, cls.__name__)
            return await func(cls, backend, *args, **kwargs)

        return wrapper

    return decorator


ensure_pubsub = _ensure_capability(require_pubsub)
ensure_pubsub.__doc__ = """Tag a method under the Pub/Sub messaging paradigm.

Verifies that the model's backend implements PubSubCapabilityMixin
before executing the method.
"""

ensure_pushpop = _ensure_capability(require_pushpop)
ensure_pushpop.__doc__ = """Tag a method under the Queue (Push/Pop) paradigm.

Verifies that the model's backend implements PushPopCapabilityMixin
before executing the method.
"""

ensure_streaming = _ensure_capability(require_streaming)
ensure_streaming.__doc__ = """Tag a method under the Durable Stream Log paradigm.

Verifies that the model's backend implements StreamCapabilityMixin
before executing the method.
"""
