"""Idle sessions: ``SessionExecutorRegistry(idle_timeout=...)`` and bounded close.

ADK has no session-end hook, so a server keeps a net (and its executor) per
session it ever served unless something closes it. The registry closes a
runner nobody has used for ``idle_timeout`` once it rests at the marking it
started from; a session's next turn then starts a fresh one. The clock is a
test clock, so "idle" is a decision, not a sleep.
"""

from __future__ import annotations

import asyncio
import logging
import os
import threading
import time
from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest

from adk_libpetri._aio import OrchestratorLoop
from adk_libpetri._spec import Ctx, NetSpec, Place, TransitionSpec, delayed, one, out
from adk_libpetri.runner import (
    Checkpoint,
    InMemoryCheckpointStore,
    PetriRunner,
    SessionExecutorRegistry,
    SessionKey,
)
from adk_libpetri.runner.session_registry import Factory

IN: Place[str] = Place("in", str)
SEEN: Place[str] = Place("seen", str)
IDLE = timedelta(minutes=15)


def _os_threads() -> int:
    """The process's OS threads: libpetri's executors run on Rust threads,
    which ``threading`` does not see."""
    return len(os.listdir("/proc/self/task"))


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture(scope="module")
def orchestrator() -> Iterator[OrchestratorLoop]:
    loop = OrchestratorLoop()
    yield loop
    loop.close()


def _take(ctx: Ctx) -> None:
    ctx.input(IN)


def _keep(ctx: Ctx) -> None:
    ctx.output(SEEN, ctx.input(IN))


STATELESS = NetSpec("stateless", (TransitionSpec("Take", (one(IN),)),))
STATEFUL = NetSpec("stateful", (TransitionSpec("Keep", (one(IN),), out(SEEN)),))


def _factory(orchestrator: OrchestratorLoop, spec: NetSpec) -> Factory:
    actions = {"Take": _take} if spec is STATELESS else {"Keep": _keep}

    async def start(_key: SessionKey) -> PetriRunner:
        return await (
            PetriRunner.builder(spec, actions)
            .environment_place(IN)
            .orchestrator(orchestrator)
            .astart()
        )

    return start


def _key(i: int) -> SessionKey:
    return SessionKey("app", "user", f"s{i}")


async def _one_turn(registry: SessionExecutorRegistry, key: SessionKey, factory: Factory) -> None:
    async with registry.using(key, factory) as runner:
        assert runner.inject(IN, "hello")
        for _ in range(200):
            snap = await runner.snapshot()
            if snap.is_restore_point and not snap.marking.count(IN.name):
                return
            await asyncio.sleep(0.005)
        raise AssertionError("the turn did not come to rest")


async def test_idle_sessions_are_closed_and_their_threads_end(
    orchestrator: OrchestratorLoop,
) -> None:
    clock = Clock()
    registry = SessionExecutorRegistry("strong", idle_timeout=IDLE, clock=clock)
    factory = _factory(orchestrator, STATELESS)
    for i in range(200):
        await _one_turn(registry, _key(i), factory)
    assert registry.size() == 200
    serving = _os_threads()

    clock.now += IDLE.total_seconds() - 1
    assert await registry.aevict_idle() == 0  # not idle long enough yet

    clock.now += 1
    assert await registry.aevict_idle() == 200
    assert registry.size() == 0
    # Each runner's executor threads end with it; a pool libpetri shares stays.
    for _ in range(100):
        if _os_threads() < serving // 2:
            break
        await asyncio.sleep(0.05)
    assert _os_threads() < serving // 2, (serving, _os_threads())

    # The session's next turn starts a fresh runner.
    await _one_turn(registry, _key(0), factory)
    assert registry.size() == 1
    await registry.aclose_all()


async def test_a_runner_in_use_is_never_idle(orchestrator: OrchestratorLoop) -> None:
    clock = Clock()
    registry = SessionExecutorRegistry("strong", idle_timeout=IDLE, clock=clock)
    async with registry.using(_key(1), _factory(orchestrator, STATELESS)):
        clock.now += 10 * IDLE.total_seconds()
        assert await registry.aevict_idle() == 0
        assert registry.size() == 1
    clock.now += IDLE.total_seconds()
    assert await registry.aevict_idle() == 1


async def test_a_session_whose_net_holds_state_is_kept_without_a_checkpoint_store(
    orchestrator: OrchestratorLoop, caplog: pytest.LogCaptureFixture
) -> None:
    clock = Clock()
    registry = SessionExecutorRegistry("strong", idle_timeout=IDLE, clock=clock)
    key = _key(2)
    await _one_turn(registry, key, _factory(orchestrator, STATEFUL))
    clock.now += IDLE.total_seconds()
    with caplog.at_level(logging.WARNING, logger="adk_libpetri.registry"):
        assert await registry.aevict_idle() == 0
        assert await registry.aevict_idle() == 0
    assert registry.size() == 1
    assert sum("holds state" in r.getMessage() for r in caplog.records) == 1  # warned once
    await registry.aclose_all()


async def test_a_session_whose_net_holds_state_is_checkpointed_then_closed(
    orchestrator: OrchestratorLoop,
) -> None:
    clock = Clock()
    store = InMemoryCheckpointStore()
    registry = SessionExecutorRegistry("strong", store, idle_timeout=IDLE, clock=clock)
    key = _key(3)
    await _one_turn(registry, key, _factory(orchestrator, STATEFUL))
    clock.now += IDLE.total_seconds()
    assert await registry.aevict_idle() == 1
    assert registry.size() == 0
    saved = store.load(key)
    assert saved is not None
    assert [t["value"] for t in saved[SEEN.name]] == ["hello"]


async def test_a_kept_session_is_forgotten_once_closed(orchestrator: OrchestratorLoop) -> None:
    clock = Clock()
    registry = SessionExecutorRegistry("strong", idle_timeout=IDLE, clock=clock)
    key = _key(4)
    await _one_turn(registry, key, _factory(orchestrator, STATEFUL))
    clock.now += IDLE.total_seconds()
    assert await registry.aevict_idle() == 0
    assert key in registry._kept  # pyright: ignore[reportPrivateUsage]
    assert await registry.aclose(key)
    assert key not in registry._kept  # pyright: ignore[reportPrivateUsage]


async def test_a_signal_during_an_idle_sweep_keeps_the_session_open(
    orchestrator: OrchestratorLoop,
) -> None:
    """A signal into a session outside its turns looks its runner up with
    ``get``, a use: a sweep that already found it idle leaves it open."""
    clock = Clock()
    registry = SessionExecutorRegistry("strong", idle_timeout=IDLE, clock=clock)
    key = _key(5)
    await _one_turn(registry, key, _factory(orchestrator, STATELESS))
    runner = registry.get(key)
    assert runner is not None
    resting = runner.rests_as_started

    def touched_meanwhile(timeout: float = 5.0) -> bool:
        clock.now += 1
        assert registry.get(key) is runner  # the signal lands here
        return resting(timeout)

    runner.rests_as_started = touched_meanwhile  # type: ignore[method-assign]
    clock.now += IDLE.total_seconds()
    assert await registry.aevict_idle() == 0
    assert registry.size() == 1
    await registry.aclose_all()


async def test_a_sweeper_goes_on_after_a_cancelled_eviction(
    orchestrator: OrchestratorLoop,
) -> None:
    registry = SessionExecutorRegistry("strong", idle_timeout=timedelta(seconds=1))
    calls = 0

    def cancelled() -> int:
        nonlocal calls
        calls += 1
        raise asyncio.CancelledError  # a runner whose orchestrator closed under it

    registry.evict_idle = cancelled  # type: ignore[method-assign]
    await _one_turn(registry, _key(6), _factory(orchestrator, STATELESS))
    for _ in range(400):
        if calls >= 2:
            break
        await asyncio.sleep(0.01)
    assert calls >= 2  # the sweeper outlived the first one
    del registry.evict_idle
    await registry.aclose_all()


def _remind(ctx: Ctx) -> None:
    ctx.output(SEEN, ctx.input(SEEN))


# Holds what it saw, with a reminder about it due in an hour.
TIMED = NetSpec(
    "timed",
    (
        TransitionSpec("Keep", (one(IN),), out(SEEN)),
        TransitionSpec("Remind", (one(SEEN),), out(SEEN), timing=delayed(3_600_000)),
    ),
)


async def test_a_session_with_a_pending_timer_is_checkpointed_as_it_rests(
    orchestrator: OrchestratorLoop,
) -> None:
    """A pending timer never lets the run drain, so the sweep saves the marking
    it rests at and ends the run, instead of waiting for a drain."""
    clock = Clock()
    store = InMemoryCheckpointStore()
    registry = SessionExecutorRegistry("strong", store, idle_timeout=IDLE, clock=clock)
    key = _key(8)

    async def start(k: SessionKey) -> PetriRunner:
        return await (
            PetriRunner.builder(TIMED, {"Keep": _keep, "Remind": _remind})
            .environment_place(IN)
            .orchestrator(orchestrator)
            .resume_from(store, k)
            .astart()
        )

    await _one_turn(registry, key, start)
    for _ in range(2):  # the second time resumed, back at the marking it resumed from
        clock.now += IDLE.total_seconds()
        began = time.monotonic()
        assert await registry.aevict_idle() == 1
        assert time.monotonic() - began < 5
        saved = store.load(key)
        assert saved is not None
        assert [t["value"] for t in saved[SEEN.name]] == ["hello"]
        async with registry.using(key, start) as runner:
            assert (await runner.snapshot()).marking.count(SEEN.name) == 1
    clock.now += IDLE.total_seconds()
    assert await registry.aevict_idle() == 1


async def test_a_session_with_an_action_in_flight_is_not_idle(
    orchestrator: OrchestratorLoop,
) -> None:
    from adk_libpetri._aio import on_loop

    release = threading.Event()

    async def wait() -> None:
        while not release.is_set():
            await asyncio.sleep(0.01)

    async def slow(ctx: Ctx) -> None:
        ctx.input(IN)
        await on_loop(wait())
        ctx.output(SEEN, "done")

    spec = NetSpec("slow", (TransitionSpec("Slow", (one(IN),), out(SEEN)),))
    clock = Clock()
    store = InMemoryCheckpointStore()
    registry = SessionExecutorRegistry("strong", store, idle_timeout=IDLE, clock=clock)
    key = _key(9)

    async def start(_key: SessionKey) -> PetriRunner:
        return await (
            PetriRunner.builder(spec, {"Slow": slow})
            .environment_place(IN)
            .orchestrator(orchestrator)
            .astart()
        )

    async with registry.using(key, start) as runner:
        assert runner.inject(IN, "x")
    await asyncio.sleep(0.1)  # Slow is in flight
    try:
        clock.now += IDLE.total_seconds()
        assert await registry.aevict_idle() == 0
        assert registry.size() == 1
    finally:
        release.set()
    await registry.aclose_all()


async def test_close_kills_a_run_that_does_not_drain(orchestrator: OrchestratorLoop) -> None:
    release = threading.Event()

    def stuck(ctx: Ctx) -> None:
        ctx.input(IN)
        release.wait(10)

    spec = NetSpec("stuck", (TransitionSpec("Stuck", (one(IN),)),))
    runner = await (
        PetriRunner.builder(spec, {"Stuck": stuck})
        .environment_place(IN)
        .orchestrator(orchestrator)
        .astart()
    )
    try:
        assert runner.inject(IN, "x")
        await asyncio.sleep(0.1)  # the action is in flight
        started = time.monotonic()
        # A blocked sync action cannot be interrupted: close gives up, bounded.
        assert not await asyncio.to_thread(runner.close, 0.3)
        assert time.monotonic() - started < 3
    finally:
        release.set()
    assert await asyncio.to_thread(runner.await_termination, 10)


def _echo(node_input: object) -> str:
    return "ok"


@pytest.mark.parametrize("kind", ["compiled workflow", "blueprint with a stock agent"])
async def test_a_node_session_at_rest_after_a_turn_is_closed_when_idle(
    orchestrator: OrchestratorLoop, kind: str
) -> None:
    """A compiled workflow and a stock agent come back to the marking they
    started from after each turn, so an idle session's net can go."""
    from google.adk.agents.llm_agent import LlmAgent
    from google.adk.runners import InMemoryRunner
    from google.adk.workflow import FunctionNode, Workflow
    from google.genai import types

    from adk_libpetri.net import PetriNet
    from adk_libpetri.workflow import PetriWorkflow
    from support.fake_llm import ScriptedLlm, text

    clock = Clock()
    registry = SessionExecutorRegistry("strong", idle_timeout=IDLE, clock=clock)
    if kind == "compiled workflow":
        node: object = PetriWorkflow.from_workflow(
            Workflow(name="w", edges=[("START", FunctionNode(func=_echo, name="e"))]),
            orchestrator=orchestrator,
        )
    else:
        agent = LlmAgent(name="h", model=ScriptedLlm.of(text("ok")), instruction="x")
        node = PetriNet(
            name="n",
            nodes=[[agent]],  # pyright: ignore[reportArgumentType]
            subnets={
                "a": {
                    "stock": "llm_agent",
                    "from": "h",
                    "bind": {"userIn": "userIn", "eventOut": "eventOut"},
                }
            },
        )
    served = node.serve_on(orchestrator, registry=registry)  # type: ignore[attr-defined]
    runner = InMemoryRunner(node=served, app_name="a")
    s = await runner.session_service.create_session(app_name="a", user_id="u")
    message = types.Content(role="user", parts=[types.Part(text="hi")])
    async for _ in runner.run_async(user_id="u", session_id=s.id, new_message=message):
        pass
    assert registry.size() == 1
    clock.now += IDLE.total_seconds()
    assert await registry.aevict_idle() == 1
    assert registry.size() == 0


async def test_a_node_session_that_holds_state_resumes_after_an_idle_close(
    orchestrator: OrchestratorLoop,
) -> None:
    """With a checkpoint store, an idle sweep checkpoints a node's net that
    holds state and closes it; the session's next turn resumes from it."""
    from google.adk.runners import InMemoryRunner
    from google.genai import types

    from adk_libpetri.bridge import MarkingTraces
    from adk_libpetri.net import PetriNet

    clock = Clock()
    store = InMemoryCheckpointStore()
    registry = SessionExecutorRegistry("strong", store, idle_timeout=IDLE, clock=clock)
    node = PetriNet(
        name="counts",
        places={"seen": {"type": "Event"}},
        transitions={
            "Note_Answer": {
                "in": ["userIn"],
                "out": {"and": ["eventOut", "seen"]},
                "action": "emit",
            }
        },
    )
    traces = MarkingTraces()
    served = node.serve_on(orchestrator, registry=registry, event_store=traces)
    runner = InMemoryRunner(node=served, app_name="a")
    s = await runner.session_service.create_session(app_name="a", user_id="u")

    async def turn(text: str) -> None:
        message = types.Content(role="user", parts=[types.Part(text=text)])
        async for _ in runner.run_async(user_id="u", session_id=s.id, new_message=message):
            pass

    await turn("one")
    clock.now += IDLE.total_seconds()
    assert await registry.aevict_idle() == 1
    await turn("two")
    net = registry.get(served.session_key(s))
    assert net is not None
    assert (await net.snapshot()).marking.count("seen") == 2
    # The resumed session's trace starts from the marking it resumed from.
    [trace] = (traces.trace("a", "u", s.id) or {}).values()
    assert trace["marking"].get("seen") == 2
    await registry.aclose_all()


def test_a_nodes_own_registry_closes_idle_sessions_after_a_registry_of_the_callers(
    orchestrator: OrchestratorLoop,
) -> None:
    from google.adk.workflow import FunctionNode, Workflow

    from adk_libpetri.runner.session_registry import NODE_IDLE_TIMEOUT
    from adk_libpetri.workflow import PetriWorkflow

    node = PetriWorkflow.from_workflow(
        Workflow(name="w", edges=[("START", FunctionNode(func=_echo, name="e"))]),
        orchestrator=orchestrator,
    )
    theirs = SessionExecutorRegistry.strong_owned()
    node.serve_on(orchestrator, registry=theirs)
    node.serve_on(orchestrator)  # back to a registry of its own
    own = node._registry  # pyright: ignore[reportPrivateUsage]
    assert own is not theirs
    assert own._idle == NODE_IDLE_TIMEOUT.total_seconds()  # pyright: ignore[reportPrivateUsage]


async def test_a_collected_nodes_runners_end_at_once(orchestrator: OrchestratorLoop) -> None:
    """A node collected with sessions open (no checkpoint store) kills their
    runs rather than draining them one by one: a pending timer never drains,
    and the closer thread holds interpreter exit while it runs."""
    from adk_libpetri._net_node import _close_all_quietly  # pyright: ignore[reportPrivateUsage]

    registry = SessionExecutorRegistry.strong_owned()

    async def start(_key: SessionKey) -> PetriRunner:
        return await (
            PetriRunner.builder(TIMED, {"Keep": _keep, "Remind": _remind})
            .environment_place(IN)
            .orchestrator(orchestrator)
            .astart()
        )

    for n in (10, 11):
        await _one_turn(registry, _key(n), start)

    blocked = threading.Event()

    def stuck(ctx: Ctx) -> None:
        ctx.input(IN)
        blocked.wait(30)  # a blocking call with no timeout of its own

    async def start_stuck(_key: SessionKey) -> PetriRunner:
        spec = NetSpec("stuck", (TransitionSpec("Stuck", (one(IN),)),))
        return await (
            PetriRunner.builder(spec, {"Stuck": stuck})
            .environment_place(IN)
            .orchestrator(orchestrator)
            .astart()
        )

    async with registry.using(_key(13), start_stuck) as runner:
        assert runner.inject(IN, "x")
    await asyncio.sleep(0.1)
    before = set(threading.enumerate())
    began = time.monotonic()
    _close_all_quietly(registry)
    [closer] = [t for t in threading.enumerate() if t not in before]
    await asyncio.to_thread(closer.join, 20)
    assert not closer.is_alive()
    assert time.monotonic() - began < 10
    assert registry.size() == 0
    blocked.set()


async def test_close_saves_a_run_with_a_pending_timer_as_it_rested(
    orchestrator: OrchestratorLoop,
) -> None:
    """A pending timer never lets the run drain: close saves the marking it
    rested at before the drain, and ends the run before the session is free."""
    store = InMemoryCheckpointStore()
    registry = SessionExecutorRegistry("strong", store, checkpoint_timeout=timedelta(seconds=0.5))
    key = _key(12)

    async def start(k: SessionKey) -> PetriRunner:
        return await (
            PetriRunner.builder(TIMED, {"Keep": _keep, "Remind": _remind})
            .environment_place(IN)
            .orchestrator(orchestrator)
            .resume_from(store, k)
            .astart()
        )

    await _one_turn(registry, key, start)
    began = time.monotonic()
    assert await registry.aclose(key)
    assert time.monotonic() - began < 5
    saved = store.load(key)
    assert saved is not None
    assert [t["value"] for t in saved[SEEN.name]] == ["hello"]


async def test_a_seed_token_mutated_in_place_is_not_resting_as_started(
    orchestrator: OrchestratorLoop,
) -> None:
    """An action that appends to its seed's list in place and puts it back has
    changed the session's state, though the token is the same object."""
    notes: Place[list[str]] = Place("notes", list)

    def note(ctx: Ctx) -> None:
        kept = ctx.input(notes)
        kept.append(ctx.input(IN))
        ctx.output(notes, kept)

    spec = NetSpec("notes", (TransitionSpec("Note", (one(IN), one(notes)), out(notes)),))
    runner = await (
        PetriRunner.builder(spec, {"Note": note})
        .environment_place(IN)
        .initial_marking({notes: [[]]})
        .orchestrator(orchestrator)
        .astart()
    )
    try:
        assert await asyncio.to_thread(runner.rests_as_started)
        assert runner.inject(IN, "remember me")
        for _ in range(200):
            if (await runner.snapshot()).marking.count(IN.name) == 0:
                break
            await asyncio.sleep(0.005)
        assert not await asyncio.to_thread(runner.rests_as_started)
    finally:
        await runner.aclose()


class _Memory:
    """A seed token with no ``__eq__``: a change to it cannot be seen."""

    def __init__(self) -> None:
        self.notes: list[str] = []


async def test_a_seed_token_with_no_equality_never_rests_as_started(
    orchestrator: OrchestratorLoop,
) -> None:
    """Its copy is never equal to it, so a change in place could not be seen:
    the run is never taken to rest as started (an idle sweep saves it)."""
    memory: Place[_Memory] = Place("memory", _Memory)

    def note(ctx: Ctx) -> None:
        kept = ctx.input(memory)
        kept.notes.append(ctx.input(IN))
        ctx.output(memory, kept)

    spec = NetSpec("memory", (TransitionSpec("Note", (one(IN), one(memory)), out(memory)),))
    runner = await (
        PetriRunner.builder(spec, {"Note": note})
        .environment_place(IN)
        .initial_marking({memory: [_Memory()]})
        .orchestrator(orchestrator)
        .astart()
    )
    try:
        assert not await asyncio.to_thread(runner.rests_as_started)
    finally:
        await runner.aclose()


async def test_an_idle_session_whose_save_fails_keeps_serving(
    orchestrator: OrchestratorLoop,
) -> None:
    """Eviction is the registry's own reclaim: a save that fails keeps the run
    (and the session's state) serving, and the next sweep tries again."""

    class Flaky(InMemoryCheckpointStore):
        down = True

        def save(self, key: SessionKey, marking: Checkpoint) -> None:
            if self.down:
                raise OSError("store unreachable")
            super().save(key, marking)

    clock = Clock()
    store = Flaky()
    registry = SessionExecutorRegistry("strong", store, idle_timeout=IDLE, clock=clock)
    key = _key(14)

    async def start(k: SessionKey) -> PetriRunner:
        return await (
            PetriRunner.builder(TIMED, {"Keep": _keep, "Remind": _remind})
            .environment_place(IN)
            .orchestrator(orchestrator)
            .resume_from(store, k)
            .astart()
        )

    await _one_turn(registry, key, start)
    clock.now += IDLE.total_seconds()
    assert await registry.aevict_idle() == 0
    store.down = False
    assert await registry.aevict_idle() == 0  # not tried again on every sweep
    runner = registry.get(key)
    assert runner is not None and not runner.closed
    assert (await runner.snapshot()).marking.count(SEEN.name) == 1
    clock.now += IDLE.total_seconds()
    assert await registry.aevict_idle() == 1
    saved = store.load(key)
    assert saved is not None and [t["value"] for t in saved[SEEN.name]] == ["hello"]


async def test_a_runner_that_loses_the_creation_race_ends(orchestrator: OrchestratorLoop) -> None:
    """Two first turns of one session both start a runner; the loser never
    served and is ended, even with a timer pending (a drain never would)."""
    registry = SessionExecutorRegistry.strong_owned()
    started: list[PetriRunner] = []
    both = asyncio.Event()

    async def start(_key: SessionKey) -> PetriRunner:
        runner = await (
            PetriRunner.builder(TIMED, {"Keep": _keep, "Remind": _remind})
            .environment_place(IN)
            .initial_marking({SEEN: ["seeded"]})  # the reminder is pending from the start
            .orchestrator(orchestrator)
            .astart()
        )
        started.append(runner)
        if len(started) == 2:
            both.set()
        await both.wait()  # both calls have started before either installs
        return runner

    key = _key(15)
    first, second = await asyncio.gather(
        registry.aget_or_create(key, start), registry.aget_or_create(key, start)
    )
    assert first is second
    [loser] = [r for r in started if r is not first]
    assert await asyncio.to_thread(loser.await_termination, 5)
    registry._kill_all()  # pyright: ignore[reportPrivateUsage]  # a timer: close would wait 30 s


async def test_close_racing_an_idle_sweep_whose_save_fails_still_closes(
    orchestrator: OrchestratorLoop,
) -> None:
    """A close that waits on an idle sweep, whose failed save put the runner
    back serving, closes that runner as asked."""
    entered = threading.Event()
    release = threading.Event()

    class Slow(InMemoryCheckpointStore):
        calls = 0

        def save(self, key: SessionKey, marking: Checkpoint) -> None:
            self.calls += 1
            if self.calls == 1:  # the sweep's save: waits, then fails
                entered.set()
                release.wait(5)
                raise OSError("store unreachable")
            super().save(key, marking)

    clock = Clock()
    store = Slow()
    registry = SessionExecutorRegistry(
        "strong", store, idle_timeout=IDLE, clock=clock, checkpoint_timeout=timedelta(seconds=1)
    )
    key = _key(16)

    async def start(k: SessionKey) -> PetriRunner:
        return await (
            PetriRunner.builder(TIMED, {"Keep": _keep, "Remind": _remind})
            .environment_place(IN)
            .orchestrator(orchestrator)
            .resume_from(store, k)
            .astart()
        )

    await _one_turn(registry, key, start)
    clock.now += IDLE.total_seconds()
    sweep = asyncio.create_task(registry.aevict_idle())
    assert await asyncio.to_thread(entered.wait, 5)
    closing = asyncio.create_task(registry.aclose(key))
    await asyncio.sleep(0.1)  # the close waits on the sweep
    release.set()
    assert await sweep == 0
    assert await closing
    assert registry.size() == 0


class _Interrupted(BaseException):
    pass


@pytest.mark.parametrize("fails", ["exception", "base-exception"])
async def test_an_idle_save_that_fails_leaves_no_run_without_a_slot(
    orchestrator: OrchestratorLoop, fails: str
) -> None:
    """A failed save puts the run back with a sweeper to try it again; a save
    that raises past ``Exception`` ends the run whose slot it gives up."""
    registry: SessionExecutorRegistry

    class Broken(InMemoryCheckpointStore):
        def save(self, key: SessionKey, marking: Checkpoint) -> None:
            with registry._lock:  # pyright: ignore[reportPrivateUsage]
                registry._sweeper = None  # pyright: ignore[reportPrivateUsage]  # it quit meanwhile
            raise OSError("store unreachable") if fails == "exception" else _Interrupted()

    clock = Clock()
    store = Broken()
    registry = SessionExecutorRegistry("strong", store, idle_timeout=IDLE, clock=clock)
    key = _key(17)

    async def start(k: SessionKey) -> PetriRunner:
        return await (
            PetriRunner.builder(TIMED, {"Keep": _keep, "Remind": _remind})
            .environment_place(IN)
            .orchestrator(orchestrator)
            .resume_from(store, k)
            .astart()
        )

    await _one_turn(registry, key, start)
    runner = registry.get(key)
    assert runner is not None
    clock.now += IDLE.total_seconds()
    if fails == "exception":
        assert await registry.aevict_idle() == 0
        assert registry._sweeper is not None  # pyright: ignore[reportPrivateUsage]
        assert not runner.closed
        runner.kill()
    else:
        with pytest.raises(_Interrupted):
            await registry.aevict_idle()
        assert registry.size() == 0
        assert await asyncio.to_thread(runner.await_termination, 5)


async def test_a_run_its_node_cannot_restore_is_neither_evicted_nor_saved(
    orchestrator: OrchestratorLoop,
) -> None:
    """A node names markings it could not resume from (state outside the net):
    the idle sweep keeps such a run, and a close does not checkpoint it."""
    from adk_libpetri.runner.session_registry import UNRESTORABLE

    clock = Clock()
    store = InMemoryCheckpointStore()
    registry = SessionExecutorRegistry(
        "strong", store, idle_timeout=IDLE, clock=clock, checkpoint_timeout=timedelta(seconds=1)
    )
    key = _key(18)

    async def start(k: SessionKey) -> PetriRunner:
        runner = await (
            PetriRunner.builder(TIMED, {"Keep": _keep, "Remind": _remind})
            .environment_place(IN)
            .orchestrator(orchestrator)
            .resume_from(store, k)
            .astart()
        )
        runner.attachments[UNRESTORABLE] = lambda m: "state outside" if m.get(SEEN.name) else None
        return runner

    await _one_turn(registry, key, start)
    store.save(key, {})  # an earlier checkpoint
    clock.now += IDLE.total_seconds()
    assert await registry.aevict_idle() == 0
    runner = registry.get(key)
    assert runner is not None and not runner.closed
    assert await registry.aclose(key)
    assert store.load(key) is None


async def test_a_turn_cancelled_while_waiting_on_a_teardown_leaves_it_intact(
    orchestrator: OrchestratorLoop,
) -> None:
    """A turn waiting for its session's teardown is cancelled (ADK aborted the
    invocation): the teardown and its other waiters are not."""
    from adk_libpetri.runner import session_registry as SR

    registry = SessionExecutorRegistry.strong_owned()
    key = _key(19)
    closing = SR._Closing()  # pyright: ignore[reportPrivateUsage]
    with registry._lock:  # pyright: ignore[reportPrivateUsage]
        registry._slots[key] = closing  # pyright: ignore[reportPrivateUsage]

    async def start(_k: SessionKey) -> PetriRunner:
        return await (
            PetriRunner.builder(TIMED, {"Keep": _keep, "Remind": _remind})
            .environment_place(IN)
            .orchestrator(orchestrator)
            .astart()
        )

    cancelled = asyncio.create_task(registry.aget_or_create(key, start))
    other = asyncio.create_task(registry.aget_or_create(key, start))
    await asyncio.sleep(0.05)
    cancelled.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cancelled
    assert not closing.done.cancelled()
    with registry._lock:  # pyright: ignore[reportPrivateUsage]
        del registry._slots[key]  # pyright: ignore[reportPrivateUsage]
    closing.done.set_result(None)  # the teardown ends as it would
    runner = await asyncio.wait_for(other, 5)
    assert not runner.closed
    registry._kill_all()  # pyright: ignore[reportPrivateUsage]


async def test_a_close_saves_no_marking_older_than_the_input_the_run_took(
    orchestrator: OrchestratorLoop,
) -> None:
    """A close takes the marking it saves (the run never drains: a pending
    timer) with its input already refused: an inject after that is refused,
    never accepted and then missing from the checkpoint."""
    store = InMemoryCheckpointStore()
    registry = SessionExecutorRegistry("strong", store, checkpoint_timeout=timedelta(seconds=1))
    key = _key(20)

    async def start(k: SessionKey) -> PetriRunner:
        return await (
            PetriRunner.builder(TIMED, {"Keep": _keep, "Remind": _remind})
            .environment_place(IN)
            .orchestrator(orchestrator)
            .resume_from(store, k)
            .astart()
        )

    runner = await registry.aget_or_create(key, start)
    runner.inject(IN, "first")
    await asyncio.sleep(0.1)
    took: list[bool] = []
    rest_marking = runner.rest_marking

    def rest_then_inject(timeout: float = 5.0) -> Checkpoint | None:
        marking = rest_marking(timeout)
        took.append(runner.inject(IN, "late"))  # a turn's input, just after
        return marking

    runner.rest_marking = rest_then_inject  # type: ignore[method-assign]
    assert await registry.aclose(key)
    saved = store.load(key)
    assert saved is not None
    seen = sorted(t["value"] for t in saved.get(SEEN.name, []) + saved.get(IN.name, []))
    assert took == [False] or seen == ["first", "late"]
    assert seen == ["first"]


async def test_a_cancelled_wait_for_the_end_leaves_the_runs_end_intact(
    orchestrator: OrchestratorLoop,
) -> None:
    """A caller that gives up waiting for a run's end does not cancel that
    end: the registry's close still ends the run and checkpoints it."""
    store = InMemoryCheckpointStore()
    registry = SessionExecutorRegistry("strong", store, checkpoint_timeout=timedelta(seconds=0.3))
    key = _key(21)

    async def start(k: SessionKey) -> PetriRunner:
        return await (
            PetriRunner.builder(TIMED, {"Keep": _keep, "Remind": _remind})
            .environment_place(IN)
            .orchestrator(orchestrator)
            .resume_from(store, k)
            .astart()
        )

    runner = await registry.aget_or_create(key, start)
    runner.inject(IN, "hello")  # a pending timer: the run never ends by itself
    await asyncio.sleep(0.1)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(runner.wait_closed(), 0.05)
    assert await registry.aclose(key)
    saved = store.load(key)
    assert saved is not None and [t["value"] for t in saved[SEEN.name]] == ["hello"]


async def test_a_turn_cancelled_as_its_runner_starts_leaves_no_run_behind(
    orchestrator: OrchestratorLoop, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The cancel lands after the run started and before the caller got its
    runner: nobody could close that run, so it ends by itself."""
    from adk_libpetri.runner import petri_runner as PR

    start_on_loop = PR.Builder._start_on_loop  # pyright: ignore[reportPrivateUsage]
    started: list[Any] = []
    caller = asyncio.get_running_loop()
    turn: asyncio.Task[Any] | None = None

    async def started_then_cancelled(self: Any, *args: Any) -> Any:
        handle, done = await start_on_loop(self, *args)
        started.append((handle, done))  # held, as a run's handle is while it runs
        assert turn is not None
        caller.call_soon_threadsafe(turn.cancel)  # a client gone, just now
        return handle, done

    monkeypatch.setattr(PR.Builder, "_start_on_loop", started_then_cancelled)
    builder = PetriRunner.builder(TIMED, {"Keep": _keep, "Remind": _remind})
    turn = asyncio.ensure_future(builder.environment_place(IN).orchestrator(orchestrator).astart())
    with pytest.raises(asyncio.CancelledError):
        await turn
    [(handle, done)] = started
    try:
        await asyncio.wait_for(asyncio.wrap_future(done), 5)
    finally:
        handle.close()
