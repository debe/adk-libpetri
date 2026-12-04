"""A parked workflow run is not checkpointed: ADK's run ids of the run live in
the turn scope, not the marking, so a run resumed from a checkpoint would replay
diverging ids (``Replay divergence``) when the human answers."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from google.adk.events.request_input import RequestInput
from google.adk.runners import InMemoryRunner
from google.adk.workflow import FunctionNode, Workflow
from google.genai import types

from adk_libpetri._aio import OrchestratorLoop
from adk_libpetri.runner import InMemoryCheckpointStore, SessionExecutorRegistry
from adk_libpetri.workflow import PetriWorkflow


class _Clock:
    now = 0.0

    def __call__(self) -> float:
        return self.now


async def test_a_parked_run_is_kept_through_an_idle_sweep_and_resumes(
    orchestrator: OrchestratorLoop,
) -> None:
    calls: list[Any] = []

    def count(node_input: Any) -> str:
        calls.append(node_input)
        return f"count{len(calls)}"

    async def ask(node_input: Any) -> Any:
        yield RequestInput(message="approve?")

    c = FunctionNode(func=count, name="count")
    a = FunctionNode(func=ask, name="ask")
    workflow = Workflow(name="w", edges=[("START", (c, a)), (a, c)])
    clock = _Clock()
    store = InMemoryCheckpointStore()
    registry = SessionExecutorRegistry(
        "strong", store, idle_timeout=timedelta(minutes=15), clock=clock
    )
    agent = PetriWorkflow.from_workflow(
        workflow, orchestrator=orchestrator, interruptible=["ask"], registry=registry
    )
    runner = InMemoryRunner(node=agent, app_name="c")
    s = await runner.session_service.create_session(app_name="c", user_id="u")
    go = types.Content(role="user", parts=[types.Part(text="go")])
    first = [e async for e in runner.run_async(user_id="u", session_id=s.id, new_message=go)]
    [call] = [
        p.function_call
        for e in first
        for p in (e.content.parts if e.content and e.content.parts else [])
        if p.function_call and p.function_call.name == "adk_request_input"
    ]

    clock.now += 16 * 60
    assert await registry.aevict_idle() == 0
    assert store.load(agent.session_key(s)) is None

    answer = types.Content(
        role="user",
        parts=[
            types.Part(
                function_response=types.FunctionResponse(
                    id=call.id, name=call.name, response={"ok": True}
                )
            )
        ],
    )
    resumed = [e async for e in runner.run_async(user_id="u", session_id=s.id, new_message=answer)]
    outs = [
        (e.node_info.path if e.node_info else None, e.output)
        for e in first + resumed
        if e.output is not None
    ]
    assert outs == [("w@1/count@1", "count1"), ("w@1/count@2", "count2")]

    await registry.aclose_all()


async def test_an_interrupt_that_lands_after_its_turn_was_aborted_is_dropped(
    orchestrator: OrchestratorLoop, monkeypatch: Any
) -> None:
    """The abort lands between a node run's check that its turn is live and
    its interrupt's deposit: the interrupt is dropped, not left parked (which
    a later answer would resume, and which keeps the session from eviction)."""
    import asyncio
    import sys
    import time

    from adk_libpetri.workflow.compiler import PARKED, PARKING, TurnScope

    state: dict[str, Any] = {"armed": True}

    def get(self: Any) -> int:
        v = self.__dict__.get("_live", 0)
        f = sys._getframe(1)  # pyright: ignore[reportPrivateUsage]
        if state["armed"] and f.f_code.co_name == "run" and "outcome" in f.f_locals:
            state["armed"] = False  # the run's check after its node returned
            state["loop"].call_soon_threadsafe(state["abort"].set)
            time.sleep(1.0)  # the abort is taken meanwhile; the check reads the old turn
        return v

    def set_(self: Any, v: int) -> None:
        self.__dict__["_live"] = v

    monkeypatch.setattr(TurnScope, "live", property(get, set_))

    async def ask(node_input: Any) -> Any:
        yield RequestInput(message="approve?")

    def finish(node_input: Any) -> str:
        return "done"

    registry = SessionExecutorRegistry.strong_owned()
    workflow = Workflow(
        name="w",
        edges=[
            ("START", FunctionNode(func=ask, name="ask"), FunctionNode(func=finish, name="fin"))
        ],
    )
    agent = PetriWorkflow.from_workflow(
        workflow, orchestrator=orchestrator, interruptible=["ask"], registry=registry
    )
    runner = InMemoryRunner(node=agent, app_name="c")
    s = await runner.session_service.create_session(app_name="c", user_id="u")
    abort = asyncio.Event()
    state.update(abort=abort, loop=asyncio.get_running_loop())
    go = types.Content(role="user", parts=[types.Part(text="go")])
    async for _ in runner.run_async(
        user_id="u", session_id=s.id, new_message=go, abort_signal=abort
    ):
        pass
    assert not state["armed"]
    net = registry.get(agent.session_key(s))
    assert net is not None
    marking = (await net.snapshot()).marking
    for _ in range(100):  # the late run lands, and its interrupt is dropped
        marking = (await net.snapshot()).marking
        if marking.count("wf/ask/idle"):
            break
        await asyncio.sleep(0.05)
    assert marking.count("wf/ask/idle") == 1
    assert marking.count(PARKED.name) == 0 and marking.count(PARKING.name) == 0
    registry._kill_all()  # pyright: ignore[reportPrivateUsage]
