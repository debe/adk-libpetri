"""Small helpers shared by the stock subnets."""

from __future__ import annotations

import asyncio
import inspect
import threading
import uuid
import weakref
from collections.abc import Callable, Coroutine
from typing import Any, TypeVar

from .._aio import on_loop
from .._spec import Ctx, NetKey

T = TypeVar("T")

IdSupplier = Callable[[], str]


def random_id() -> str:
    return str(uuid.uuid4())


def exception_type(err: BaseException) -> str:
    """Qualified exception class name (Java's ``getClass().getName()``)."""
    t = type(err)
    return t.__qualname__ if t.__module__ == "builtins" else f"{t.__module__}.{t.__qualname__}"


async def call_user(fn: Callable[..., Any], *args: Any, flight: Flight | None = None) -> Any:
    """Call a user callback from inside an action; a coroutine result runs on the
    loop (through ``flight``, if given, so an abort can cancel it)."""
    result = fn(*args)
    if inspect.iscoroutine(result):
        return await on_loop(flight.run(result) if flight is not None else result)
    return result


CANCELLED: Any = object()
"""What :meth:`Flight.run` returns for work an abort cancelled."""


class InFlight:
    """The work a stock agent's turns have running on the orchestrator loop,
    kept per running net (:meth:`of`), so one binding map can serve many
    sessions.

    ``AbortTurn`` keeps the turn's permit until its step chain lands, so a
    model call or tool that never returned would hold the session for good.
    The step actions run their awaited work through their net's
    :class:`Flight`, and the abort cancels it, as ADK cancels an aborted
    invocation's work. The action then puts its token where it would have
    gone (a cancelled model call on the error branch, a tool round as error
    results), and the agent's ``DropLate`` transitions take it. Work that
    starts while the aborted turn is unwinding is cancelled at once; the next
    ``StartTurn`` clears that. Work that ignores cancellation still holds the
    permit until it returns.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._flights: weakref.WeakKeyDictionary[NetKey, dict[str, Flight]] = (
            weakref.WeakKeyDictionary()
        )

    def of(self, ctx: Ctx) -> Flight:
        """The work in flight of the agent ``ctx`` fires in: its net, and within
        it its instance (an ``inst/`` prefix), since one bound subnet may be
        instantiated more than once."""
        instance = ctx.transition_name.rpartition("/")[0]
        with self._lock:
            flights = self._flights.get(ctx.net)
            if flights is None:
                flights = self._flights[ctx.net] = {}
            flight = flights.get(instance)
            if flight is None:
                flight = flights[instance] = Flight()
            return flight


def flight_of(inflight: InFlight | None, ctx: Ctx) -> Flight | None:
    return inflight.of(ctx) if inflight is not None else None


class Flight:
    """One running net's share of an :class:`InFlight`."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._tasks: set[asyncio.Task[Any]] = set()
        self._aborted = False

    async def run(self, coro: Coroutine[Any, Any, T]) -> T:
        """Await ``coro`` on the running loop; :data:`CANCELLED` if an abort cancelled it."""
        task = asyncio.current_task()
        assert task is not None
        with self._lock:
            if self._aborted:
                coro.close()
                return CANCELLED
            self._tasks.add(task)
        try:
            return await coro
        except asyncio.CancelledError:
            with self._lock:
                if not self._aborted:
                    raise
            task.uncancel()
            return CANCELLED
        finally:
            with self._lock:
                self._tasks.discard(task)

    def cancel(self) -> None:
        """Cancel the turn's work in flight, and any that starts before :meth:`reset`."""
        with self._lock:
            self._aborted = True
            tasks = list(self._tasks)
        for task in tasks:
            task.get_loop().call_soon_threadsafe(task.cancel)

    def reset(self) -> None:
        """A new turn starts: its work runs."""
        with self._lock:
            self._aborted = False
