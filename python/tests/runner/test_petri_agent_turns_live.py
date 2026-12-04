"""``PetriAgent``'s turns under what a live server does to them.

ADK lets two invocations run on one session at once, and its server aborts an
invocation (``abort_signal``) and cancels its task when the client goes or
presses stop. Each case runs ADK's own ``LlmAgent`` and a ``PetriAgent`` over
the stock ``LlmAgent`` subnet with the same model, and checks that the net
answers every turn with that turn's own reply and keeps serving the session,
as ``LlmAgent`` does: an aborted turn's late model reply never reaches the
next turn.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from google.adk.agents import LlmAgent
from google.adk.models.llm_request import LlmRequest
from google.adk.models.llm_response import LlmResponse
from google.adk.runners import InMemoryRunner
from google.genai import types

from adk_libpetri import colours as C
from adk_libpetri._aio import OrchestratorLoop
from adk_libpetri.runner import PetriAgent, PetriRunner, SessionExecutorRegistry, SessionKey
from adk_libpetri.subnet import llm_agent as LA
from support.fake_llm import ScriptedLlm

SLOW_S = 0.5


@pytest.fixture(scope="module")
def orch() -> Iterator[OrchestratorLoop]:
    loop = OrchestratorLoop("agent-turns-orchestrator")
    yield loop
    loop.close()


@pytest.fixture
async def registry() -> AsyncIterator[SessionExecutorRegistry]:
    r = SessionExecutorRegistry.strong_owned()
    yield r
    await r.aclose_all()


def _last_user_text(request: LlmRequest) -> str:
    for content in reversed(request.contents):
        if content.role == "user":
            return "".join(p.text or "" for p in content.parts or [])
    return ""


async def _reply(request: LlmRequest) -> LlmResponse:
    said = _last_user_text(request)
    await asyncio.sleep(SLOW_S if said.startswith("slow") else 0.01)
    return LlmResponse(
        content=types.Content(role="model", parts=[types.Part(text=f"reply-to:{said}")])
    )


def _model() -> ScriptedLlm:
    return ScriptedLlm.of(*[_reply] * 8)


def _agent(native: bool, orch: OrchestratorLoop, registry: SessionExecutorRegistry) -> Any:
    llm = _model()
    if native:
        return LlmAgent(name="agent", model=llm)
    config = LA.Config(name="agent", model="fake-model")

    def factory(_key: SessionKey) -> Any:
        return (
            PetriRunner.builder(LA.DEF, LA.action_bindings(llm, config))
            .environment_place(C.USER_IN)
            .orchestrator(orch)
            .astart()
        )

    return PetriAgent.builder("agent", registry, factory).build()


async def _session(runner: InMemoryRunner) -> str:
    s = await runner.session_service.create_session(app_name=runner.app_name, user_id="u")
    return s.id


async def _turn(
    runner: InMemoryRunner, sid: str, said: str, abort: asyncio.Event | None = None
) -> str | None:
    msg = types.Content(role="user", parts=[types.Part(text=said)])
    replies = [
        "".join(p.text or "" for p in e.content.parts or [])
        async for e in runner.run_async(
            user_id="u", session_id=sid, new_message=msg, abort_signal=abort
        )
        if e.author == "agent" and e.content is not None and not e.partial
    ]
    return replies[-1] if replies else None


@pytest.mark.parametrize("native", [True, False], ids=["native", "petri"])
async def test_two_invocations_on_one_session_each_get_their_own_reply(
    native: bool, orch: OrchestratorLoop, registry: SessionExecutorRegistry
) -> None:
    runner = InMemoryRunner(agent=_agent(native, orch, registry), app_name="a")
    sid = await _session(runner)

    async def later() -> str | None:
        await asyncio.sleep(0.1)  # while the first one's model call runs
        return await _turn(runner, sid, "fast-2")

    first, second = await asyncio.gather(_turn(runner, sid, "slow-1"), later())

    assert (first, second) == ("reply-to:slow-1", "reply-to:fast-2")


@pytest.mark.parametrize("native", [True, False], ids=["native", "petri"])
async def test_the_session_answers_after_a_turn_aborted_mid_model_call(
    native: bool, orch: OrchestratorLoop, registry: SessionExecutorRegistry
) -> None:
    runner = InMemoryRunner(agent=_agent(native, orch, registry), app_name="a")
    sid = await _session(runner)
    abort = asyncio.Event()
    first = asyncio.create_task(_turn(runner, sid, "slow-1", abort))
    await asyncio.sleep(0.1)  # the slow model call is in flight
    abort.set()
    await first

    assert await asyncio.wait_for(_turn(runner, sid, "fast-2"), 10) == "reply-to:fast-2"
    await asyncio.sleep(SLOW_S + 0.1)  # the aborted call's reply would have landed by now
    assert await asyncio.wait_for(_turn(runner, sid, "fast-3"), 10) == "reply-to:fast-3"


@pytest.mark.parametrize("native", [True, False], ids=["native", "petri"])
async def test_the_session_answers_after_a_cancelled_turn(
    native: bool, orch: OrchestratorLoop, registry: SessionExecutorRegistry
) -> None:
    runner = InMemoryRunner(agent=_agent(native, orch, registry), app_name="a")
    sid = await _session(runner)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(_turn(runner, sid, "slow-1"), 0.2)  # a client gone

    assert await asyncio.wait_for(_turn(runner, sid, "fast-2"), 10) == "reply-to:fast-2"
    await asyncio.sleep(SLOW_S)
    assert await asyncio.wait_for(_turn(runner, sid, "fast-3"), 10) == "reply-to:fast-3"


async def test_closing_the_sessions_returns_after_an_aborted_turn(
    orch: OrchestratorLoop, registry: SessionExecutorRegistry
) -> None:
    runner = InMemoryRunner(agent=_agent(False, orch, registry), app_name="a")
    sid = await _session(runner)
    abort = asyncio.Event()
    first = asyncio.create_task(_turn(runner, sid, "slow-1", abort))
    await asyncio.sleep(0.1)
    abort.set()
    await first
    await asyncio.wait_for(registry.aclose_all(), 10)
    assert registry.size() == 0


async def test_a_long_session_keeps_no_sent_events(
    orch: OrchestratorLoop, registry: SessionExecutorRegistry
) -> None:
    """The runner takes each ``eventOut`` token once its event is sent, so a
    session's marking does not grow by one event per turn."""
    runner = InMemoryRunner(agent=_agent(False, orch, registry), app_name="a")
    sid = await _session(runner)

    replies = [await _turn(runner, sid, f"fast-{i}") for i in range(6)]

    assert replies == [f"reply-to:fast-{i}" for i in range(6)]
    net = registry.get(SessionKey("a", "u", sid))
    assert net is not None
    snap = await net.snapshot()
    assert snap.marking.count(C.EVENT_OUT.name) == 0


async def _never_returns() -> str:
    """A tool waiting for something that never comes (a stalled backend)."""
    await asyncio.sleep(3600)
    return "approved"


async def _hangs(request: LlmRequest) -> LlmResponse:
    await asyncio.sleep(3600)
    raise AssertionError("unreachable")


@pytest.mark.parametrize("hung", ["tool", "model call"])
@pytest.mark.parametrize("native", [True, False], ids=["native", "petri"])
async def test_the_session_answers_after_a_turn_aborted_in_work_that_never_returns(
    native: bool, hung: str, orch: OrchestratorLoop, registry: SessionExecutorRegistry
) -> None:
    """The abort cancels the turn's model call or tool round, as ADK does, so the
    turn's permit comes back although the work would never have returned."""
    from google.adk.tools import FunctionTool

    from support.fake_llm import call, text

    first = call("_never_returns") if hung == "tool" else _hangs
    llm = ScriptedLlm.of(first, text("hello again"))
    tool = FunctionTool(_never_returns)
    if native:
        agent: Any = LlmAgent(name="agent", model=llm, tools=[tool])
    else:
        config = LA.Config(name="agent", model="fake-model", tools={"_never_returns": tool})

        def factory(_key: SessionKey) -> Any:
            return (
                PetriRunner.builder(LA.DEF, LA.action_bindings(llm, config))
                .environment_place(C.USER_IN)
                .orchestrator(orch)
                .astart()
            )

        agent = PetriAgent.builder("agent", registry, factory).build()
    runner = InMemoryRunner(agent=agent, app_name="a")
    sid = await _session(runner)
    abort = asyncio.Event()
    stopped = asyncio.create_task(_turn(runner, sid, "please approve", abort))
    await asyncio.sleep(0.2)  # the work runs
    abort.set()
    await asyncio.wait_for(stopped, 10)

    assert await asyncio.wait_for(_turn(runner, sid, "hi"), 5) == "hello again"
