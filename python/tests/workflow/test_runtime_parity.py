"""WF-*: a compiled workflow behaves like ADK's own ``Workflow`` under ``Runner``.

Each sample runs twice: natively (``InMemoryRunner(node=workflow)``) and as
``PetriWorkflow.from_workflow(workflow)``. Same final output, same authors of
the session's events.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest
from google.adk.agents import Context
from google.adk.events.request_input import RequestInput
from google.adk.runners import InMemoryRunner
from google.adk.workflow import START, JoinNode, RetryConfig, Workflow, node
from google.genai import types

from adk_libpetri import OrchestratorLoop
from adk_libpetri.workflow import LoopBudgetExhausted, PetriWorkflow

from . import samples
from .adk_samples._harness import Run, function_response, run


def _msg(text: str) -> types.Content:
    return types.Content(role="user", parts=[types.Part(text=text)])


async def _run(
    runner: InMemoryRunner, text: str, session_id: str | None = None
) -> tuple[list[Any], str]:
    if session_id is None:
        s = await runner.session_service.create_session(app_name=runner.app_name, user_id="u")
        session_id = s.id
    events = [
        e
        async for e in runner.run_async(user_id="u", session_id=session_id, new_message=_msg(text))
    ]
    return events, session_id


def _final_output(events: list[Any]) -> Any:
    outs = [e.output for e in events if e.output is not None]
    return outs[-1] if outs else None


def _authors(events: list[Any]) -> list[str]:
    return sorted({e.author for e in events if e.author and e.author != "user"})


CASES: dict[str, tuple[Callable[[], Workflow], str, dict[str, Any]]] = {
    "linear": (samples.linear, "hello", {}),
    "router-bug": (samples.router, "a bug report", {}),
    "router-other": (samples.router, "a question", {}),
    "fan_join": (samples.fan_join, "MiXeD", {}),
    "concurrent": (samples.concurrent, "MiXeD", {}),
}


@pytest.mark.parametrize("case", sorted(CASES))
async def test_compiled_workflow_matches_native_run(case: str, orchestrator) -> None:  # type: ignore[no-untyped-def]
    make, text, opts = CASES[case]
    native_events, _ = await _run(InMemoryRunner(node=make(), app_name="native"), text)
    agent = PetriWorkflow.from_workflow(make(), orchestrator=orchestrator, **opts)
    compiled_events, _ = await _run(InMemoryRunner(node=agent, app_name="compiled"), text)
    assert _final_output(compiled_events) == _final_output(native_events)
    assert _authors(compiled_events) == _authors(native_events)


async def test_compiled_workflow_serves_many_turns_on_one_net(orchestrator) -> None:  # type: ignore[no-untyped-def]
    agent = PetriWorkflow.from_workflow(samples.router(), orchestrator=orchestrator)
    runner = InMemoryRunner(node=agent, app_name="turns")
    events, sid = await _run(runner, "first bug")
    assert _final_output(events) == "bug:first bug"
    events, _ = await _run(runner, "then a question", sid)
    assert _final_output(events) == "other:then a question"
    assert agent.registry.size() == 1


async def test_retry_recovers_like_adk(orchestrator) -> None:  # type: ignore[no-untyped-def]
    samples._calls["n"] = 0
    native, _ = await _run(InMemoryRunner(node=samples.retrying(), app_name="n"), "x")
    samples._calls["n"] = 0
    agent = PetriWorkflow.from_workflow(samples.retrying(), orchestrator=orchestrator)
    compiled, _ = await _run(InMemoryRunner(node=agent, app_name="c"), "x")
    assert _final_output(native) == _final_output(compiled) == "recovered"


async def test_budgeted_loop_runs_to_its_exit(orchestrator) -> None:  # type: ignore[no-untyped-def]
    native, _ = await _run(InMemoryRunner(node=samples.looping(), app_name="n"), "go")
    agent = PetriWorkflow.from_workflow(
        samples.looping(), orchestrator=orchestrator, back_edge_budget={("counter", "counter"): 5}
    )
    compiled, _ = await _run(InMemoryRunner(node=agent, app_name="c"), "go")
    assert _final_output(compiled) == _final_output(native) == "done(3)"


async def test_exhausted_back_edge_budget_fails_the_turn_with_a_typed_error(orchestrator) -> None:  # type: ignore[no-untyped-def]
    # As a failing Workflow does: ADK records an error event, then run_async raises.
    agent = PetriWorkflow.from_workflow(
        samples.looping(), orchestrator=orchestrator, back_edge_budget={("counter", "counter"): 1}
    )
    runner = InMemoryRunner(node=agent, app_name="c")
    s = await runner.session_service.create_session(app_name="c", user_id="u")
    events: list[Any] = []
    with pytest.raises(LoopBudgetExhausted, match="counter->counter"):
        async for e in runner.run_async(user_id="u", session_id=s.id, new_message=_msg("go")):
            events.append(e)
    assert events[-1].error_code == "LoopBudgetExhausted"


def _interrupt_call(events: list[Any]) -> Any:
    for e in events:
        for p in e.content.parts if e.content and e.content.parts else []:
            if p.function_call and p.function_call.name == "adk_request_input":
                return p.function_call
    return None


async def _hitl_round_trip(runner: InMemoryRunner) -> tuple[Any, Any]:
    events, sid = await _run(runner, "please ship it")
    call = _interrupt_call(events)
    assert call is not None, [e.model_dump(exclude_none=True) for e in events]
    answer = types.Content(
        role="user",
        parts=[
            types.Part(
                function_response=types.FunctionResponse(
                    id=call.id, name=call.name, response={"approved": True}
                )
            )
        ],
    )
    resumed = [e async for e in runner.run_async(user_id="u", session_id=sid, new_message=answer)]
    return events, resumed


async def test_request_input_interrupts_and_resumes_like_adk(orchestrator) -> None:  # type: ignore[no-untyped-def]
    _, native = await _hitl_round_trip(InMemoryRunner(node=samples.hitl(), app_name="n"))
    agent = PetriWorkflow.from_workflow(
        samples.hitl(), orchestrator=orchestrator, interruptible=["ask"]
    )
    _, compiled = await _hitl_round_trip(InMemoryRunner(node=agent, app_name="c"))
    assert _final_output(compiled) == _final_output(native)
    assert _final_output(compiled) is not None


_RESUME_RETRY = RetryConfig(max_attempts=2, initial_delay=0.01, jitter=0.0)


def _answer(answers: dict[str, str]) -> Callable[[list[Any]], types.Content]:
    """Answer every pending ``RequestInput`` of the last turn, by interrupt id."""

    def turn(events: list[Any]) -> types.Content:
        calls = [
            call
            for e in events
            for call in e.get_function_calls()
            if call.name == "adk_request_input"
        ]
        assert sorted(c.id for c in calls) == sorted(answers), calls
        return types.Content(
            role="user",
            parts=[
                part
                for c in calls
                for part in function_response(c.id, c.name, {"result": answers[c.id]}).parts  # type: ignore[union-attr]
            ],
        )

    return turn


def _reviewer(name: str, attempts: list[tuple[str, int, str]], *, recover: bool) -> Any:
    """A node that asks for input, then fails its first resumed attempt (or every one)."""

    def review(ctx: Context) -> Any:
        if name not in ctx.resume_inputs:
            yield RequestInput(interrupt_id=name, message="approve?")
            return
        response = ctx.resume_inputs[name]
        attempts.append((ctx.node_path, ctx.attempt_count, response))
        if ctx.attempt_count == 1 or not recover:
            raise ValueError(f"{name}: resume failure")
        yield f"{name}: {response}"

    review.__name__ = name
    return node(review, rerun_on_resume=True, retry_config=_RESUME_RETRY)


async def _native_and_compiled(
    orchestrator: OrchestratorLoop,
    make: Callable[[list[tuple[str, int, str]]], Workflow],
    interruptible: list[str],
    answers: dict[str, str],
) -> tuple[tuple[Run, list[Any]], tuple[Run, list[Any]]]:
    out = []
    for compiled in (False, True):
        attempts: list[tuple[str, int, str]] = []
        wf = make(attempts)
        root: Any = (
            PetriWorkflow.from_workflow(wf, orchestrator=orchestrator, interruptible=interruptible)
            if compiled
            else wf
        )
        out.append((await run(root, ["go", _answer(answers)]), attempts))
    return out[0], out[1]


async def test_a_resumed_run_retries_with_its_answer_like_adk(
    orchestrator: OrchestratorLoop,
) -> None:
    def make(attempts: list[tuple[str, int, str]]) -> Workflow:
        return Workflow(name="root", edges=[(START, _reviewer("review", attempts, recover=True))])

    (native, n_attempts), (petri, p_attempts) = await _native_and_compiled(
        orchestrator, make, ["review"], {"review": "approve"}
    )
    assert native.final_output == petri.final_output == "review: approve"
    expected = [("root@1/review@1", attempt, "approve") for attempt in (1, 2)]
    assert n_attempts == p_attempts == expected


async def test_a_resumed_run_stops_retrying_at_its_policy_like_adk(
    orchestrator: OrchestratorLoop,
) -> None:
    for compiled in (False, True):
        attempts: list[tuple[str, int, str]] = []
        wf = Workflow(name="root", edges=[(START, _reviewer("review", attempts, recover=False))])
        root: Any = (
            PetriWorkflow.from_workflow(wf, orchestrator=orchestrator, interruptible=["review"])
            if compiled
            else wf
        )
        with pytest.raises(ValueError, match=r"^review: resume failure$"):
            await run(root, ["go", _answer({"review": "approve"})])
        assert attempts == [("root@1/review@1", attempt, "approve") for attempt in (1, 2)]


async def test_two_resumed_runs_each_retry_with_their_own_answer_like_adk(
    orchestrator: OrchestratorLoop,
) -> None:
    def make(attempts: list[tuple[str, int, str]]) -> Workflow:
        join = JoinNode(name="join")
        return Workflow(
            name="root",
            edges=[
                (START, _reviewer("left", attempts, recover=True), join),
                (START, _reviewer("right", attempts, recover=True), join),
            ],
        )

    (native, n_attempts), (petri, p_attempts) = await _native_and_compiled(
        orchestrator, make, ["left", "right"], {"left": "a", "right": "b"}
    )
    assert native.final_output == petri.final_output == {"left": "left: a", "right": "right: b"}
    expected = sorted(
        (f"root@1/{name}@1", attempt, answer)
        for name, answer in (("left", "a"), ("right", "b"))
        for attempt in (1, 2)
    )
    assert sorted(n_attempts) == sorted(p_attempts) == expected


async def _charge_then_notify(
    orchestrator: OrchestratorLoop, *, compiled: bool, resumed: bool, failure: str
) -> tuple[Any, list[str], list[str]]:
    """A retrying node that runs two dynamic children and fails once.

    ``failure``: ``child`` (the second child raises, uncaught), ``own`` (the
    node raises after the first child) or ``caught`` (the node catches the
    second child's error and raises its own).
    """
    charges: list[str] = []
    notices: list[str] = []
    failed: list[bool] = []

    def charge(ctx: Context, node_input: Any) -> str:
        charges.append(ctx.node_path)
        return "charged"

    def notify(ctx: Context, node_input: Any) -> str:
        notices.append(ctx.node_path)
        if failure != "own" and len(notices) == 1:
            raise ValueError("notify failure")
        return "notified"

    @node(rerun_on_resume=True, retry_config=_RESUME_RETRY)
    async def parent(ctx: Context) -> Any:
        if resumed and "approval" not in ctx.resume_inputs:
            yield RequestInput(interrupt_id="approval", message="approve?")
            return
        charged = await ctx.run_node(charge, node_input="x")
        if failure == "own" and not failed:
            failed.append(True)
            raise ValueError("parent failure")
        try:
            notified = await ctx.run_node(notify, node_input="y")
        except Exception:  # ADK raises the child's error wrapped (DynamicNodeFailError)
            if failure != "caught":
                raise
            raise ValueError("parent failure") from None
        yield f"{charged} {notified}"

    wf = Workflow(name="root", edges=[(START, parent)])
    root: Any = (
        PetriWorkflow.from_workflow(wf, orchestrator=orchestrator, interruptible=["parent"])
        if compiled
        else wf
    )
    turns: list[Any] = ["go", _answer({"approval": "yes"})] if resumed else ["go"]
    result = await run(root, turns)
    return result.final_output, charges, notices


_P = "root@1/parent@1"


@pytest.mark.parametrize("resumed", [False, True], ids=["fresh", "resumed"])
@pytest.mark.parametrize(
    ("failure", "charges", "notices"),
    [
        # A dynamic child's failure: ADK rewinds the children's run counters,
        # so the finished child is replayed and the failed one runs again
        # under the same path.
        ("child", [f"{_P}/charge@1"], [f"{_P}/notify@1"] * 2),
        # The node's own error: no rewind, the children run anew.
        ("own", [f"{_P}/charge@1", f"{_P}/charge@2"], [f"{_P}/notify@1"]),
        ("caught", [f"{_P}/charge@1", f"{_P}/charge@2"], [f"{_P}/notify@1", f"{_P}/notify@2"]),
    ],
)
async def test_a_retry_rewinds_dynamic_children_only_after_a_childs_failure(
    orchestrator: OrchestratorLoop,
    resumed: bool,
    failure: str,
    charges: list[str],
    notices: list[str],
) -> None:
    expected = ("charged notified", charges, notices)
    for compiled in (False, True):
        got = await _charge_then_notify(
            orchestrator, compiled=compiled, resumed=resumed, failure=failure
        )
        assert got == expected, compiled


async def _charge_then_notify_as_a_tool(
    orchestrator: OrchestratorLoop, *, compiled: bool, failure: str
) -> tuple[list[str], list[str]]:
    """``_charge_then_notify`` run as an agent's tool: no parent workflow, so no
    scheduler but the one the workflow installs."""
    from google.adk import Agent
    from pydantic import BaseModel

    from support.fake_llm import ScriptedLlm, call, text

    from .adk_samples._harness import msg

    class Args(BaseModel):
        x: str

    charges: list[str] = []
    notices: list[str] = []
    failed: list[bool] = []

    def tail(path: str) -> str:  # the tool call's id is in the path; keep the end
        return "/".join(path.split("/")[-2:])

    def charge(ctx: Context, node_input: Any) -> str:
        charges.append(tail(ctx.node_path))
        return "charged"

    def notify(ctx: Context, node_input: Any) -> str:
        notices.append(tail(ctx.node_path))
        if failure != "own" and len(notices) == 1:
            raise ValueError("notify failure")
        return "notified"

    async def parent(ctx: Context, node_input: Any) -> Any:
        charged = await ctx.run_node(charge, node_input="x")
        if failure == "own" and not failed:
            failed.append(True)
            raise ValueError("parent failure")
        try:
            notified = await ctx.run_node(notify, node_input="y")
        except Exception:  # ADK raises the child's error wrapped (DynamicNodeFailError)
            if failure != "caught":
                raise
            raise ValueError("parent failure") from None
        yield f"{charged} {notified}"

    wf = Workflow(
        name="wf",
        description="Charges, then notifies.",
        input_schema=Args,
        edges=[(START, node(parent, rerun_on_resume=True, retry_config=_RESUME_RETRY))],
    )
    tool: Any = PetriWorkflow.from_workflow(wf, orchestrator=orchestrator) if compiled else wf
    agent = Agent(
        name="assistant",
        model=ScriptedLlm.of(call("wf", {"x": "1"}), text("done")),
        instruction="Use the tool.",
        tools=[tool],
    )
    runner = InMemoryRunner(agent=agent, app_name="app")
    session = await runner.session_service.create_session(app_name="app", user_id="u")
    async for _ in runner.run_async(user_id="u", session_id=session.id, new_message=msg("go")):
        pass
    return charges, notices


@pytest.mark.parametrize(
    ("failure", "charges", "notices"),
    [
        ("child", ["parent@1/charge@1"], ["parent@1/notify@1"] * 2),
        ("own", ["parent@1/charge@1", "parent@1/charge@2"], ["parent@1/notify@1"]),
        (
            "caught",
            ["parent@1/charge@1", "parent@1/charge@2"],
            ["parent@1/notify@1", "parent@1/notify@2"],
        ),
    ],
)
async def test_a_workflow_run_as_a_tool_rewinds_like_one_nested_in_a_workflow(
    orchestrator: OrchestratorLoop, failure: str, charges: list[str], notices: list[str]
) -> None:
    for compiled in (False, True):
        got = await _charge_then_notify_as_a_tool(orchestrator, compiled=compiled, failure=failure)
        assert got == (charges, notices), compiled
