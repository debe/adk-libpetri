"""A turn closed at an SSE partial aborts before the next invocation is admitted.

ADK closes an agent's generator (``Aclosing``) when its consumer goes away.
Under SSE the turn sits at a partial then, and the close used to leave the
turn gate before ``run_turn``'s ``finally`` signalled the abort: the next
invocation could inject while the old turn's output could still answer it.
"""

from __future__ import annotations

import asyncio
import contextlib
import types as T
from collections.abc import AsyncGenerator
from typing import Any

from google.adk.agents.run_config import RunConfig, StreamingMode
from google.adk.events.event import Event
from google.genai import types

from adk_libpetri import colours as C
from adk_libpetri._aio import HotStream
from adk_libpetri.runner.petri_agent import PetriAgent
from adk_libpetri.runner.session_registry import SessionExecutorRegistry

log: list[tuple[str, ...]] = []


class FakeRunner:
    """The runner surface a turn uses, recording what reaches the net."""

    def __init__(self) -> None:
        self.attachments: dict[str, Any] = {"adk_libpetri.turn.aborts_wired": True}
        self.events: HotStream[Any] = HotStream()
        self.failures: HotStream[Any] = HotStream()
        self.net = T.SimpleNamespace(places=[C.TURN_ABORT])
        self.spec = None
        self.loop = T.SimpleNamespace(run=lambda coro: coro)  # the turn's own loop

    def adk_events(self) -> HotStream[Any]:
        return self.events

    def failure_signal(self) -> HotStream[Any]:
        return self.failures

    def declares_environment_place(self, place: Any) -> bool:
        return True

    def inject(self, place: Any, token: types.Content) -> bool:
        log.append(("inject", token.parts[0].text))  # type: ignore[index]
        return True

    def signal(self, place: Any) -> bool:
        log.append(("signal", getattr(place, "name", place)))
        return True

    async def snapshot(self) -> Any:
        log.append(("snapshot",))
        return T.SimpleNamespace(marking=T.SimpleNamespace(count=lambda _p: 0))


RUNNER = FakeRunner()


class Agent(PetriAgent):
    @contextlib.asynccontextmanager
    async def _runner_for(self, ctx: Any, key: Any) -> AsyncGenerator[Any]:
        yield RUNNER

    def _key(self, ctx: Any) -> Any:
        return "k"


def _ctx(text: str, sse: bool) -> Any:
    mode = StreamingMode.SSE if sse else StreamingMode.NONE
    return T.SimpleNamespace(
        user_content=types.Content(role="user", parts=[types.Part(text=text)]),
        run_config=RunConfig(streaming_mode=mode),
        invocation_id="inv-" + text,
        _abort_signal=None,
        session=T.SimpleNamespace(app_name="a", user_id="u", id="s"),
    )


async def test_closing_at_a_partial_aborts_before_the_next_turn_injects() -> None:
    agent = Agent.builder("a", SessionExecutorRegistry.strong_owned(), lambda k: RUNNER).build()
    a = agent._run_async_impl(_ctx("A", True))  # pyright: ignore[reportPrivateUsage]
    first = asyncio.ensure_future(a.__anext__())
    await asyncio.sleep(0.01)
    partial = Event(author="x", partial=True, content=types.Content(parts=[types.Part(text="p")]))
    RUNNER.events.publish(partial)
    assert (await first).partial

    async def b() -> Any:
        g = agent._run_async_impl(_ctx("B", False))  # pyright: ignore[reportPrivateUsage]
        return await g.__anext__()

    queued = asyncio.ensure_future(b())
    await asyncio.sleep(0.01)
    await a.aclose()  # the consumer of turn A is gone
    for _ in range(20):
        await asyncio.sleep(0)
    queued.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await queued

    assert log.index(("signal", C.TURN_ABORT.name)) < log.index(("inject", "B"))
    assert log.index(("snapshot",)) < log.index(("inject", "B"))
