"""A compiled workflow's turns under what a live server does to them.

ADK lets two invocations run on one session at once, and its server aborts an
invocation (``abort_signal``) and cancels its task when the client goes or
presses stop. Each case runs natively and compiled and checks that the
compiled one answers every turn with its own answer and keeps serving the
session afterwards, as ``Workflow`` does.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from google.adk import Event
from google.adk.runners import InMemoryRunner
from google.adk.workflow import DEFAULT_ROUTE, FunctionNode, Workflow
from google.genai import types

from adk_libpetri._aio import OrchestratorLoop
from adk_libpetri.runner import SessionExecutorRegistry
from adk_libpetri.workflow import PetriWorkflow


def _text(x: Any) -> str:
    if isinstance(x, types.Content):
        return "".join(p.text or "" for p in x.parts or [])
    return str(x)


def _msg(text: str) -> types.Content:
    return types.Content(role="user", parts=[types.Part(text=text)])


async def _slow(node_input: Any) -> str:
    t = _text(node_input)
    await asyncio.sleep(0.5 if t.startswith("slow") else 0.01)
    return t


def _answer(node_input: Any) -> str:
    return f"answer({_text(node_input)})"


def _linear() -> Workflow:
    return Workflow(
        name="w",
        edges=[
            ("START", FunctionNode(func=_slow, name="work"), FunctionNode(func=_answer, name="end"))
        ],
    )


def _classify(node_input: Any) -> Event:
    t = _text(node_input)
    return Event(output=t, route="slow" if t.startswith("slow") else "fast")


def _router() -> Workflow:
    c = FunctionNode(func=_classify, name="classify")
    return Workflow(
        name="r",
        edges=[
            ("START", c),
            (
                c,
                {
                    "slow": FunctionNode(func=_slow, name="slow_path"),
                    DEFAULT_ROUTE: FunctionNode(func=_answer, name="fast_path"),
                },
            ),
        ],
    )


def _node(make: Any, native: bool, orchestrator: OrchestratorLoop) -> Any:
    return make() if native else PetriWorkflow.from_workflow(make(), orchestrator=orchestrator)


async def _turn(
    runner: InMemoryRunner, sid: str, text: str, abort: asyncio.Event | None = None
) -> Any:
    outs = [
        e.output
        async for e in runner.run_async(
            user_id="u", session_id=sid, new_message=_msg(text), abort_signal=abort
        )
        if e.output is not None
    ]
    return outs[-1] if outs else None


async def _session(runner: InMemoryRunner) -> str:
    s = await runner.session_service.create_session(app_name=runner.app_name, user_id="u")
    return s.id


@pytest.mark.parametrize("native", [True, False], ids=["native", "compiled"])
async def test_two_invocations_on_one_session_each_get_their_own_answer(
    native: bool, orchestrator: OrchestratorLoop
) -> None:
    node = _node(_linear, native, orchestrator)
    runner = InMemoryRunner(node=node, app_name="a")
    sid = await _session(runner)

    async def later() -> Any:
        await asyncio.sleep(0.1)  # while the first one's slow node runs
        return await _turn(runner, sid, "fast-2")

    first, second = await asyncio.gather(_turn(runner, sid, "slow-1"), later())

    assert (first, second) == ("answer(slow-1)", "answer(fast-2)")
    s = await runner.session_service.get_session(app_name="a", user_id="u", session_id=sid)
    assert s is not None
    by_invocation: dict[str, list[Any]] = {}
    for e in s.events:
        if e.output is not None:
            by_invocation.setdefault(e.invocation_id, []).append(e.output)
    assert sorted(map(tuple, by_invocation.values())) == [
        ("fast-2", "answer(fast-2)"),
        ("slow-1", "answer(slow-1)"),
    ]


@pytest.mark.parametrize("native", [True, False], ids=["native", "compiled"])
async def test_the_session_answers_after_an_aborted_turn(
    native: bool, orchestrator: OrchestratorLoop
) -> None:
    node = _node(_router, native, orchestrator)
    runner = InMemoryRunner(node=node, app_name="a")
    sid = await _session(runner)
    abort = asyncio.Event()
    first = asyncio.create_task(_turn(runner, sid, "slow-1", abort))
    await asyncio.sleep(0.1)  # the slow path is running
    abort.set()
    await first

    assert await asyncio.wait_for(_turn(runner, sid, "fast-2"), 10) == "answer(fast-2)"
    await asyncio.sleep(0.6)  # the aborted run's sleep would have ended by now
    assert await asyncio.wait_for(_turn(runner, sid, "fast-3"), 10) == "answer(fast-3)"


@pytest.mark.parametrize("native", [True, False], ids=["native", "compiled"])
async def test_the_session_answers_after_a_cancelled_turn(
    native: bool, orchestrator: OrchestratorLoop
) -> None:
    node = _node(_linear, native, orchestrator)
    runner = InMemoryRunner(node=node, app_name="a")
    sid = await _session(runner)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(_turn(runner, sid, "slow-1"), 0.2)  # a client gone

    assert await asyncio.wait_for(_turn(runner, sid, "fast-2"), 10) == "answer(fast-2)"
    assert await asyncio.wait_for(_turn(runner, sid, "fast-3"), 10) == "answer(fast-3)"


@pytest.mark.parametrize("native", [True, False], ids=["native", "compiled"])
async def test_a_child_cancelled_without_a_client_abort_releases_the_session(
    native: bool, orchestrator: OrchestratorLoop
) -> None:
    async def child(node_input: Any) -> str:
        if _text(node_input) == "cancel":
            pending = asyncio.get_running_loop().create_future()
            pending.cancel()
            await pending
        return _text(node_input)

    def make() -> Workflow:
        return Workflow(name="w", edges=[("START", child, _answer)])

    runner = InMemoryRunner(node=_node(make, native, orchestrator), app_name="a")
    sid = await _session(runner)
    assert await asyncio.wait_for(_turn(runner, sid, "cancel"), 5) is None
    assert await asyncio.wait_for(_turn(runner, sid, "next"), 5) == "answer(next)"


@pytest.mark.parametrize("native", [True, False], ids=["native", "compiled"])
async def test_a_self_cancelled_child_cancels_its_blocked_sibling(
    native: bool, orchestrator: OrchestratorLoop
) -> None:
    waiting, stopped = asyncio.Event(), asyncio.Event()
    cleaning, release = asyncio.Event(), asyncio.Event()

    async def child(node_input: Any) -> str:
        if _text(node_input) == "cancel":
            await waiting.wait()
            raise asyncio.CancelledError
        return _text(node_input)

    async def sibling(node_input: Any) -> None:
        if _text(node_input) == "cancel":
            waiting.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaning.set()
                await release.wait()
                stopped.set()

    def make() -> Workflow:
        return Workflow(name="w", edges=[("START", (child, sibling)), (child, _answer)])

    runner = InMemoryRunner(node=_node(make, native, orchestrator), app_name="a")
    sid = await _session(runner)
    turn = asyncio.create_task(_turn(runner, sid, "cancel"))
    try:
        await asyncio.wait_for(cleaning.wait(), 5)
        # The sibling is still in its finally block. Its node is not idle.
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(turn), 0.1)
    finally:
        release.set()
    assert await asyncio.wait_for(turn, 5) is None
    assert stopped.is_set()
    assert await asyncio.wait_for(_turn(runner, sid, "next"), 5) == "answer(next)"


async def test_closing_the_sessions_returns_after_an_aborted_turn(
    orchestrator: OrchestratorLoop,
) -> None:
    registry = SessionExecutorRegistry.strong_owned()
    node = PetriWorkflow.from_workflow(_linear(), orchestrator=orchestrator, registry=registry)
    runner = InMemoryRunner(node=node, app_name="a")
    sid = await _session(runner)
    abort = asyncio.Event()
    first = asyncio.create_task(_turn(runner, sid, "slow-1", abort))
    await asyncio.sleep(0.1)
    abort.set()
    await first
    await asyncio.wait_for(asyncio.to_thread(registry.close_all), 10)
    assert registry.size() == 0
