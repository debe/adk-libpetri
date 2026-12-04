"""One turn at a time per session, in arrival order (``PetriWorkflow``, ``PetriAgent``).

ADK lets two invocations run on one session at once. A session's net serves
one turn at a time, and the adapter binds that turn's invocation for the
net's actions: a second invocation must wait until the first one's turn has
ended, not rebind the session under it.
"""

from __future__ import annotations

import asyncio
import threading
from collections import deque
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager


class TurnGate:
    """Admits one holder at a time, first come first served, across event loops.

    A waiter cancelled before its turn leaves the queue; one cancelled after
    being handed the gate passes it on.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._held = False
        self._waiters: deque[tuple[asyncio.AbstractEventLoop, asyncio.Future[None]]] = deque()

    @property
    def held(self) -> bool:
        return self._held

    async def acquire(self) -> None:
        loop = asyncio.get_running_loop()
        with self._lock:
            if not self._held:
                self._held = True
                return
            fut: asyncio.Future[None] = loop.create_future()
            self._waiters.append((loop, fut))
        try:
            await fut
        except BaseException:
            with self._lock:
                handed = fut.done() and not fut.cancelled()
                if not handed:
                    self._remove(fut)
            if handed:
                self.release()  # we were handed the gate after all: pass it on
            raise

    def release(self) -> None:
        with self._lock:
            while self._waiters:
                loop, fut = self._waiters.popleft()
                if fut.done():
                    continue  # cancelled while queued
                loop.call_soon_threadsafe(self._hand, fut)
                return  # still held: by the next waiter now
            self._held = False

    def _hand(self, fut: asyncio.Future[None]) -> None:
        if fut.done():
            self.release()  # cancelled on its way: the next one
        else:
            fut.set_result(None)

    def _remove(self, fut: asyncio.Future[None]) -> None:
        self._waiters = deque(w for w in self._waiters if w[1] is not fut)

    @asynccontextmanager
    async def turn(self) -> AsyncGenerator[None]:
        """Hold the gate for the body: ``async with gate.turn(): ...``."""
        await self.acquire()
        try:
            yield
        finally:
            self.release()
