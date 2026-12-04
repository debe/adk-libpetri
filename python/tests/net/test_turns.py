"""The turn protocol across turns: what a session's net does between, during and after them."""

from __future__ import annotations

import asyncio
import contextlib
import gc
import weakref
from typing import Any

import pytest
from google.adk.agents.llm_agent import LlmAgent
from google.adk.events.event import Event
from google.adk.runners import InMemoryRunner
from google.adk.workflow import FunctionNode, Workflow
from google.genai import types

from adk_libpetri._aio import OrchestratorLoop
from adk_libpetri.net import NetRunError, PetriNet
from adk_libpetri.runner import InMemoryCheckpointStore, SessionExecutorRegistry
from adk_libpetri.runner import turn as TURN
from support.fake_llm import ScriptedLlm, text

from ._harness import runner_of, session, text_of
from .conftest import BLUEPRINTS, Serve

TURNS = BLUEPRINTS / "bp_turns"
IN_WF = BLUEPRINTS / "bp_inwf"


def load(serve: Serve, name: str) -> PetriNet:
    node = serve(PetriNet.from_config(str(TURNS / name)))
    for item in node.nodes:  # a child net runs on the package's loop too
        for el in item if isinstance(item, list | tuple) else (item,):
            if isinstance(el, PetriNet):
                serve(el)
    return node


def outputs(events: list[Event], author: str) -> list[Any]:
    """The distinct outputs ``author`` gave, in order (ADK repeats a node's final one)."""
    return list(dict.fromkeys(e.output for e in events if e.author == author and e.output))


async def marking(node: PetriNet, s: Any) -> dict[str, int]:
    snap = await runner_of(node, s).snapshot()
    return {p.name: n for p in node.spec.places if (n := snap.marking.count(p.name))}


def message(t: str) -> types.Content:
    return types.Content(role="user", parts=[types.Part(text=t)])


async def run_once(runner: InMemoryRunner, session_id: str, t: str) -> list[Event]:
    return [
        e
        async for e in runner.run_async(user_id="u", session_id=session_id, new_message=message(t))
    ]


# ----------------------------------------------------------------------------
#  Node runs outside a turn
# ----------------------------------------------------------------------------


async def test_a_timed_node_after_the_answer_runs_in_the_next_turn(serve: Serve) -> None:
    # After_Later fires 200 ms after the answer, when no turn is open. Its node
    # waits for the next turn instead of failing, so the permit comes back.
    node = load(serve, "after_turn.yaml")
    s = await session(node)
    first = await s.say("one")
    assert first.error is None and first.texts == ["one"]
    await asyncio.sleep(0.4)  # After_Later has fired, and waits for a turn
    second = await asyncio.wait_for(s.say("two"), 5)
    assert second.error is None, second.error
    assert second.texts == ["two"]
    await asyncio.sleep(0.4)
    # The second turn's After_Later is in flight, waiting for a third turn;
    # both answers were sent, and the runner took their tokens.
    assert await marking(node, s) == {}


async def test_a_seeded_node_transition_runs_inside_the_first_turn(serve: Serve) -> None:
    # Seeded_Warm is enabled when the session's net starts, before any turn.
    node = load(serve, "seeded.yaml")
    s = await session(node)
    t = await asyncio.wait_for(s.say("hi"), 5)
    assert t.error is None, t.error
    assert t.texts == ["hi"]


async def test_a_node_waiting_for_a_turn_fails_when_the_session_closes(
    orchestrator: OrchestratorLoop,
) -> None:
    registry = SessionExecutorRegistry.strong_owned()
    node = PetriNet.from_config(str(TURNS / "after_turn.yaml")).serve_on(
        orchestrator, registry=registry
    )
    s = await session(node)
    await s.say("one")
    await asyncio.sleep(0.4)  # After_Later waits for a turn that never comes
    runner = runner_of(node, s)
    await asyncio.wait_for(asyncio.to_thread(registry.close_all), 5)  # does not hang
    assert runner.closed


# ----------------------------------------------------------------------------
#  One turn at a time
# ----------------------------------------------------------------------------


async def test_two_invocations_of_one_session_are_served_one_after_the_other(
    serve: Serve,
) -> None:
    node = load(serve, "inner.yaml")
    runner = InMemoryRunner(node=node, app_name="app")
    s = await runner.session_service.create_session(app_name="app", user_id="u")
    slow, fast = await asyncio.wait_for(
        asyncio.gather(run_once(runner, s.id, "slow one"), run_once(runner, s.id, "fast one")),
        5,
    )
    # Each turn gets its own answer, not the other's.
    assert outputs(slow, "inner_net") == ["tag[slow one]"]
    assert outputs(fast, "inner_net") == ["tag[fast one]"]


async def run_aborted(
    runner: InMemoryRunner,
    session_id: str,
    t: str,
    *,
    cancel: bool = False,
    stop: asyncio.Event | None = None,
) -> None:
    """One turn stopped while its node runs: ADK's stop (abort), or the task cancelled too."""
    abort = asyncio.Event() if stop is None else stop

    async def turn() -> None:
        async for _ in runner.run_async(
            user_id="u", session_id=session_id, new_message=message(t), abort_signal=abort
        ):
            pass

    task = asyncio.create_task(turn())
    await asyncio.sleep(0.1)  # the slow node runs
    abort.set()
    if cancel:
        task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


@pytest.mark.parametrize("cancel", [False, True], ids=["abort", "abort+cancel"])
async def test_the_session_answers_after_a_turn_stopped_mid_node(
    serve: Serve, cancel: bool
) -> None:
    node = load(serve, "inner.yaml")
    runner = InMemoryRunner(node=node, app_name="app")
    s = await runner.session_service.create_session(app_name="app", user_id="u")
    await run_aborted(runner, s.id, "slow one", cancel=cancel)
    for t in ("two", "three"):
        events = await asyncio.wait_for(run_once(runner, s.id, t), 5)
        assert outputs(events, "inner_net") == [f"tag[{t}]"]


async def test_a_turn_stopped_mid_node_is_aborted_once(serve: Serve) -> None:
    """The node run the stop cancels fails its transition (it has no error
    branch). That failure ends no turn: the stopped turn's own abort is the
    only one, so a net with no drop for a stray abort keeps none."""
    node = load(serve, "no_drop.yaml")
    runner = InMemoryRunner(node=node, app_name="app")
    s = await runner.session_service.create_session(app_name="app", user_id="u")
    await asyncio.wait_for(run_aborted(runner, s.id, "slow one"), 3)
    net = node.registry.get(node.session_key(s))
    assert net is not None
    left = (await net.snapshot()).marking
    assert {p.name: n for p in node.spec.places if (n := left.count(p.name))} == {}
    events = await asyncio.wait_for(run_once(runner, s.id, "two"), 3)
    assert outputs(events, "no_drop") == ["tag[two]"]


def _tag_event(node_input: Any) -> Any:
    return Event(output="tag[" + "".join(p.text or "" for p in node_input.parts) + "]")


async def test_a_failure_heard_as_the_next_turn_opens_does_not_abort_it(
    serve: Serve, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A transition fails between turns, and the runner hears it only once the
    next turn has opened. That turn settles the failure before its input goes
    in, so it runs: it is not marked aborted, which would cancel its node runs."""
    import time

    import adk_libpetri._spec as spec_module

    monkeypatch.setattr(spec_module, "_CHECK_TOKENS", True)  # a wrong-typed token fails Poke
    node = serve(
        PetriNet(
            name="between",
            nodes=[[FunctionNode(name="tag", func=_tag_event)]],  # pyright: ignore[reportArgumentType]
            places={"x": {"type": "int"}, "y": {"type": "int"}, "answer": {"type": "str"}},
            env=["x"],
            transitions={
                "Tag": {"in": ["userIn"], "out": "answer", "node": "tag"},
                "Answer": {"in": ["answer"], "out": "eventOut", "action": "emit"},
                "Poke": {"in": ["x"], "out": "y"},
                "Sink": {"in": ["y"]},
                "DropAbort": {"in": ["turnAbort"]},
            },
        )
    )
    runner = InMemoryRunner(node=node, app_name="app")
    s = await runner.session_service.create_session(app_name="app", user_id="u")
    await asyncio.wait_for(run_once(runner, s.id, "one"), 5)
    net = node.registry.get(node.session_key(s))
    assert net is not None

    async def busy() -> None:
        time.sleep(0.3)  # the runner hears the failure only after the next turn opened

    net.loop.submit(busy())
    assert node.inject(s, "x", "not an int")
    await asyncio.sleep(0.05)
    events = await asyncio.wait_for(run_once(runner, s.id, "two"), 5)
    assert outputs(events, "between") == ["tag[two]"]


async def test_closing_returns_after_a_turn_stopped_mid_node(serve: Serve) -> None:
    registry = SessionExecutorRegistry.strong_owned()
    node = load(serve, "inner.yaml")
    node.serve_on(node.orchestrator, registry)
    runner = InMemoryRunner(node=node, app_name="app")
    s = await runner.session_service.create_session(app_name="app", user_id="u")
    await run_aborted(runner, s.id, "slow one")
    await asyncio.wait_for(asyncio.to_thread(registry.close_all), 5)
    assert registry.size() == 0


async def test_one_petri_net_node_run_by_two_transitions_at_once(serve: Serve) -> None:
    node = load(serve, "twice.yaml")
    s = await session(node)
    t = await asyncio.wait_for(s.say("q"), 5)
    assert t.error is None, t.error
    assert outputs(t.events, "twice_net")[-1] == "join[tag[q] | tag[b:q]]"


# ----------------------------------------------------------------------------
#  turnAbort of a mounted child
# ----------------------------------------------------------------------------


def _assistant(name: str, agent: LlmAgent | None = None) -> PetriNet:
    if agent is None:
        agent = LlmAgent(
            name="helper",
            model=ScriptedLlm.of(RuntimeError("llm down"), text("ok")),
            instruction="Be brief.",
        )
    return PetriNet(
        name=name,
        nodes=[[agent]],  # pyright: ignore[reportArgumentType]
        subnets={
            "assistant": {
                "stock": "llm_agent",
                "from": "helper",
                "bind": {"userIn": "userIn", "eventOut": "eventOut"},
            }
        },
    )


def test_a_stock_llm_agent_hears_the_abort_on_its_own_turn_abort() -> None:
    # No turnAbort bind needed: the runner signals each instance's own.
    node = _assistant("flat")
    names = {p.name for p in node.spec.places}
    assert "assistant/turnAbort" in names and "turnAbort" not in names


def test_binding_turn_abort_to_the_nets_own_keeps_it_the_instances() -> None:
    # 1.0 blueprints bind turnAbort: turnAbort; it stays the instance's own.
    agent = LlmAgent(name="helper", model=ScriptedLlm.of(), instruction="Be brief.")
    node = PetriNet(
        name="bound",
        nodes=[[agent]],  # pyright: ignore[reportArgumentType]
        subnets={
            "assistant": {
                "stock": "llm_agent",
                "from": "helper",
                "bind": {"userIn": "userIn", "eventOut": "eventOut", "turnAbort": "turnAbort"},
            }
        },
    )
    names = {p.name for p in node.spec.places}
    assert "assistant/turnAbort" in names and "turnAbort" not in names


def test_binding_turn_failed_is_refused() -> None:
    agent = LlmAgent(name="helper", model=ScriptedLlm.of(), instruction="Be brief.")
    with pytest.raises(Exception, match="signalled by the runner"):
        PetriNet(
            name="failbind",
            nodes=[[agent]],  # pyright: ignore[reportArgumentType]
            places={"agentFailed": {}},
            subnets={
                "assistant": {
                    "stock": "llm_agent",
                    "from": "helper",
                    "bind": {
                        "userIn": "userIn",
                        "eventOut": "eventOut",
                        "turnFailed": "agentFailed",
                    },
                }
            },
        )


@pytest.mark.parametrize("order", ["busy first", "idle first"])
async def test_an_abort_reaches_the_busy_agent_beside_an_idle_one(serve: Serve, order: str) -> None:
    """Two stock agents in one net, one busy, one idle. Each hears the abort on
    its own turnAbort: with one shared place the idle one's DropAbort could
    take it, the busy one would never be aborted, and its late answer would
    answer the next turn."""
    a = LlmAgent(
        name="ha",
        model=ScriptedLlm.of(text("A-ONE"), text("A-TWO"), delay=1.0),
        instruction="x",
    )
    b = LlmAgent(name="hb", model=ScriptedLlm.of(text("B")), instruction="x")
    subnets = {
        "a": {
            "stock": "llm_agent",
            "from": "ha",
            "bind": {"userIn": "userIn", "eventOut": "eventOut"},
        },
        "b": {
            "stock": "llm_agent",
            "from": "hb",
            "bind": {"userIn": "never", "eventOut": "eventOut"},
        },
    }
    if order == "idle first":
        subnets = {"b": subnets["b"], "a": subnets["a"]}
    node = serve(
        PetriNet(
            name="two",
            nodes=[[a, b]],  # pyright: ignore[reportArgumentType]
            places={"never": {"type": "Content"}},
            subnets=subnets,
        )
    )
    runner = InMemoryRunner(node=node, app_name="app")
    s = await runner.session_service.create_session(app_name="app", user_id="u")
    await run_aborted(runner, s.id, "one")
    events = await asyncio.wait_for(run_once(runner, s.id, "two"), 10)
    texts = [p.text for e in events if e.content for p in e.content.parts or [] if p.text]
    assert "A-ONE" not in texts and "A-TWO" in texts, texts


_STOPPED: asyncio.Event | None = None


async def _ask(node_input: Any) -> Any:
    """Waits for the stop on turn one: its run ends as the turn's aborts go out."""
    said = "".join(p.text or "" for p in node_input.parts)
    if said == "one":
        assert _STOPPED is not None
        await _STOPPED.wait()
    return Event(output=message(f"Q:{said}"))


async def test_a_node_run_ending_at_the_stop_does_not_feed_a_mounted_agent(
    serve: Serve,
) -> None:
    """A node run that ends just as its turn is stopped puts nothing down: its
    output would start a mounted agent's turn after that agent's abort was
    dropped, and the agent's answer would answer the next turn."""
    global _STOPPED
    stop = _STOPPED = asyncio.Event()
    llm = ScriptedLlm.of(text("first answer"), text("second answer"), delay=0.3)
    helper = LlmAgent(name="helper", model=llm, instruction="x")
    node = serve(
        PetriNet(
            name="late",
            nodes=[[helper, FunctionNode(name="ask", func=_ask)]],  # pyright: ignore[reportArgumentType]
            places={"q": {"type": "Content"}},
            transitions={"Ask": {"in": ["userIn"], "out": "q", "node": "ask"}},
            subnets={
                "a": {
                    "stock": "llm_agent",
                    "from": "helper",
                    "bind": {"userIn": "q", "eventOut": "eventOut"},
                }
            },
        )
    )
    runner = InMemoryRunner(node=node, app_name="app")
    s = await runner.session_service.create_session(app_name="app", user_id="u")
    await run_aborted(runner, s.id, "one", stop=stop)
    await asyncio.wait_for(run_once(runner, s.id, "two"), 10)
    asked = [p.text for r in llm.requests for c in r.contents for p in c.parts or [] if p.text]
    assert "Q:one" not in asked and "Q:two" in asked, asked


_FAILING: dict[str, Any] = {}


def _boom(node_input: Any) -> Any:
    said = "".join(p.text or "" for p in node_input.parts)
    return "not an int" if said == "one" else 1  # a wrong type fails Boom


async def _ask_after_the_failure(node_input: Any) -> Any:
    """On turn one, ends once the failure's aborts are out."""
    said = "".join(p.text or "" for p in node_input.parts)
    if said == "one":
        handled = _FAILING["runner"]().attachments[TURN._HANDLED].subscribe()  # pyright: ignore[reportPrivateUsage]
        try:
            await handled.__anext__()
        finally:
            await handled.aclose()
    return Event(output=message(f"Q:{said}"))


async def test_a_node_run_of_a_failed_turn_does_not_feed_a_mounted_agent(
    serve: Serve,
) -> None:
    """A sibling node run that ends after a failure's aborts went out puts
    nothing down: the turn is marked aborted before they go out."""
    llm = ScriptedLlm.of(text("first answer"), text("second answer"), delay=0.3)
    helper = LlmAgent(name="helper", model=llm, instruction="x")
    node = serve(
        PetriNet(
            name="failing",
            nodes=[
                [
                    helper,
                    FunctionNode(name="ask", func=_ask_after_the_failure),
                    FunctionNode(name="boom", func=_boom),
                ]
            ],  # pyright: ignore[reportArgumentType]
            places={
                "a": {"type": "Content"},
                "b": {"type": "Content"},
                "q": {"type": "Content"},
                "sink": {"type": "int"},
            },
            transitions={
                "Split": {"in": ["userIn"], "out": {"and": ["a", "b"]}},
                "Boom": {"in": ["a"], "out": "sink", "node": "boom"},
                "Sink": {"in": ["sink"]},
                "Ask": {"in": ["b"], "out": "q", "node": "ask"},
            },
            subnets={
                "agent": {
                    "stock": "llm_agent",
                    "from": "helper",
                    "bind": {"userIn": "q", "eventOut": "eventOut"},
                }
            },
        )
    )
    runner = InMemoryRunner(node=node, app_name="app")
    s = await runner.session_service.create_session(app_name="app", user_id="u")
    _FAILING["runner"] = lambda: node.registry.get(node.session_key(s))
    with pytest.raises(Exception):  # noqa: B017 (Boom fails the turn)
        await asyncio.wait_for(run_once(runner, s.id, "one"), 5)
    await asyncio.wait_for(run_once(runner, s.id, "two"), 10)
    asked = [p.text for r in llm.requests for c in r.contents for p in c.parts or [] if p.text]
    assert "Q:one" not in asked and "Q:two" in asked, asked


async def test_a_close_during_a_failing_turn_saves_no_checkpoint(serve: Serve) -> None:
    """The model call fails while the close drains: the net never hears that
    turn's end (the close refuses input), so its marking is not saved, and the
    next turn starts afresh rather than from a turn that never ended."""

    async def slow_fail(_: Any) -> Any:
        await asyncio.sleep(0.6)
        raise ValueError("llm down")

    store = InMemoryCheckpointStore()
    registry = SessionExecutorRegistry.strong_owned(checkpoints=store)
    llm = ScriptedLlm.of(slow_fail, text("second"))
    helper = LlmAgent(name="helper", model=llm, instruction="x")
    node = _assistant("closing", helper)
    node.serve_on(serve(node).orchestrator, registry)
    runner = InMemoryRunner(node=node, app_name="app")
    s = await runner.session_service.create_session(app_name="app", user_id="u")
    first = asyncio.ensure_future(run_once(runner, s.id, "one"))
    await asyncio.sleep(0.2)  # the model call is in flight
    key = node.session_key(s)
    assert await registry.aclose(key)
    with contextlib.suppress(Exception):
        await asyncio.wait_for(first, 5)
    assert store.load(key) is None
    events = await asyncio.wait_for(run_once(runner, s.id, "two"), 5)
    assert "second" in [p.text for e in events if e.content for p in e.content.parts or []]
    registry.close_all()


async def test_a_nested_stock_llm_agent_is_aborted_and_answers_the_next_turn(
    serve: Serve,
) -> None:
    inner = _assistant("child")
    outer = serve(
        PetriNet(
            name="outer",
            nodes=[[inner]],  # pyright: ignore[reportArgumentType]
            subnets={
                "inner": {"net": "child", "bind": {"userIn": "userIn", "eventOut": "eventOut"}}
            },
        )
    )
    assert "inner/assistant/turnAbort" in {p.name for p in outer.spec.places}
    s = await session(outer)
    failed = await asyncio.wait_for(s.say("q0"), 5)
    assert failed.error is not None
    ok = await asyncio.wait_for(s.say("q1"), 5)  # the abort cleared the failed turn
    assert ok.error is None, ok.error
    assert ok.texts == ["ok"]


# ----------------------------------------------------------------------------
#  Node outputs on coloured places
# ----------------------------------------------------------------------------


async def test_a_node_output_that_is_no_value_fails_its_transition_by_name(
    serve: Serve,
) -> None:
    node = load(serve, "content.yaml")
    s = await session(node)
    t = await s.say("hi")
    assert isinstance(t.error, NetRunError), t.error
    assert "node 'to_content'" in str(t.error)
    assert "place 'c'" in str(t.error) and "Event(output=content)" in str(t.error)
    # The error event is the failing node's, not the net's (whose name every event carries).
    [err] = [e for e in await s.stored_events() if e.error_code]
    assert err.author == "to_content"


async def test_a_node_writing_eventout_streams_the_answer_before_slow_runs_finish(
    serve: Serve,
) -> None:
    node = load(serve, "direct.yaml")
    s = await session(node)
    t = await s.say("q")
    assert t.error is None, t.error
    assert t.texts == ["fast q"]
    assert t.first_event_after is not None and t.first_event_after < 0.4
    assert t.elapsed >= 0.5  # the invocation still waits for the slow run


# ----------------------------------------------------------------------------
#  Inside a Workflow, and the turn's input
# ----------------------------------------------------------------------------


async def test_a_petri_net_inside_a_workflow_hands_its_answer_on(serve: Serve) -> None:
    from google.adk.agents.config_agent_utils import from_config

    root = from_config(str(IN_WF / "root_agent.yaml"))
    assert isinstance(root, Workflow)
    assert root.graph is not None
    for n in root.graph.nodes:
        if isinstance(n, PetriNet):
            serve(n)
    runner = InMemoryRunner(node=root, app_name="app")
    s = await runner.session_service.create_session(app_name="app", user_id="u")
    events = await asyncio.wait_for(run_once(runner, s.id, "hi"), 5)
    got = list(dict.fromkeys(e.output for e in events if e.output is not None))
    # net_text's emitted text is its output too; net_value takes the str
    # after[...] as a user Content on its Content-typed userIn.
    assert got == ["HI", "after['HI']", "AFTER['HI']", "after2[\"AFTER['HI']\"]"]


async def test_an_input_of_the_wrong_type_for_userin_is_named(serve: Serve) -> None:
    node = serve(PetriNet.from_config(str(IN_WF / "net_int.yaml")))
    s = await session(node)
    t = await s.say("hi")
    assert isinstance(t.error, NetRunError), t.error
    assert "userIn takes int" in str(t.error) and "Content" in str(t.error)


# ----------------------------------------------------------------------------
#  env: places, from outside
# ----------------------------------------------------------------------------


async def test_inject_fills_an_env_place_during_a_turn(serve: Serve) -> None:
    node = load(serve, "approval.yaml")
    runner = InMemoryRunner(node=node, app_name="app")
    s = await runner.session_service.create_session(app_name="app", user_id="u")
    with pytest.raises(RuntimeError, match="starts with the session's next turn"):
        node.inject(s, "approval", True)
    with pytest.raises(ValueError, match="not an env: place"):
        node.inject(s, "waiting")

    async def approve() -> None:
        while node.registry.get(node.session_key(s)) is None:
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.1)
        assert node.inject(s, "approval", True)

    events, _ = await asyncio.wait_for(
        asyncio.gather(run_once(runner, s.id, "plan"), approve()), 2.5
    )
    assert [t for e in events if e.author == "approval" and (t := text_of(e))] == ["draft of plan"]


# ----------------------------------------------------------------------------
#  Runners: one per node, torn down with the node
# ----------------------------------------------------------------------------


async def test_two_nets_of_one_name_on_one_registry_keep_their_own_runners(
    orchestrator: OrchestratorLoop,
) -> None:
    registry = SessionExecutorRegistry.strong_owned()
    a = PetriNet.from_config(str(TURNS / "same_a.yaml")).serve_on(orchestrator, registry=registry)
    b = PetriNet.from_config(str(TURNS / "same_b.yaml")).serve_on(orchestrator, registry=registry)
    try:
        inner = Workflow(name="inner", edges=[("START", b)])
        root = Workflow(name="root", edges=[("START", a, inner)])
        runner = InMemoryRunner(node=root, app_name="app")
        s = await runner.session_service.create_session(app_name="app", user_id="u")
        events = await asyncio.wait_for(run_once(runner, s.id, "Hello"), 5)
        assert outputs(events, "worker") == ["HELLO", "lower:hello"]
        assert a.session_scope() != b.session_scope()
    finally:
        registry.close_all()


async def test_a_collected_nets_session_runners_are_torn_down(
    orchestrator: OrchestratorLoop,
) -> None:
    # A node with its own registry (as ADK's loader builds it) has no caller
    # to close its runners: they close when the node is collected.
    node = PetriNet.from_config(str(TURNS / "inner.yaml")).serve_on(orchestrator)
    s = await session(node)
    assert (await s.say("x")).error is None
    runner = runner_of(node, s)
    alive = weakref.ref(node)
    del node, s
    for _ in range(5):
        gc.collect()
        if alive() is None:
            break
        await asyncio.sleep(0.05)
    assert alive() is None
    await asyncio.wait_for(runner.wait_closed(), 5)
    assert runner.closed


@pytest.mark.parametrize("name", ["chain_tail.yaml", "chain_tail_release.yaml"])
async def test_a_node_chained_after_another_runs_in_the_same_turn(serve: Serve, name: str) -> None:
    # Chain_First's deposit enables Chain_Second: the turn must not close
    # between them and leave Chain_Second waiting for the next turn.
    node = load(serve, name)
    s = await session(node)
    for _ in range(20):
        t = await asyncio.wait_for(s.say("one"), 5)
        assert t.error is None, t.error
        assert "after['later']" in [e.output for e in t.events], [e.output for e in t.events]
