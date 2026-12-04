"""Where a transition failure is signalled (``runner.turn.abort_turns_on_failure``).

Every failure signals ``turnAbort``. ``turnFailed`` says the failed part's
work is gone, so it goes only to the part that failed: an instance's own
``inst/turnFailed`` for a failure of its transitions, the net's
``turnFailed`` for the rest. A net-wide one would let an instance end a turn
whose work is still running elsewhere in it.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Iterator

import pytest

from adk_libpetri import colours as C
from adk_libpetri._aio import OrchestratorLoop
from adk_libpetri._spec import Ctx, NetSpec, Place, TransitionSpec, one, out
from adk_libpetri.runner import PetriRunner
from adk_libpetri.runner.turn import abort_turns_on_failure

GO = Place("go")
INST_GO = Place("inst/go")
INST_FAILED = Place(f"inst/{C.TURN_FAILED.name}")
DONE = Place("done")


@pytest.fixture(scope="module")
def orchestrator() -> Iterator[OrchestratorLoop]:
    loop = OrchestratorLoop()
    yield loop
    loop.close()


def _boom(ctx: Ctx) -> None:
    raise RuntimeError("boom")


async def _counts_after_failing(
    orchestrator: OrchestratorLoop, start: Place[None]
) -> dict[str, int]:
    spec = NetSpec(
        "scoped",
        (
            TransitionSpec("Boom", (one(GO),), out(DONE)),
            TransitionSpec("inst/Boom", (one(INST_GO),), out(DONE)),
        ),
        extra_places=(C.TURN_ABORT, C.TURN_FAILED, INST_FAILED),
    )
    runner = await (
        PetriRunner.builder(spec, {"Boom": _boom, "inst/Boom": _boom})
        .environment_place(GO)
        .environment_place(INST_GO)
        .orchestrator(orchestrator)
        .astart()
    )
    async with runner:
        abort_turns_on_failure(runner)
        assert runner.signal(start)
        names = (C.TURN_ABORT.name, C.TURN_FAILED.name, INST_FAILED.name)
        counts: dict[str, int] = {}
        for _ in range(200):
            marking = (await runner.handle.snapshot()).marking
            counts = {n: marking.count(n) for n in names}
            if counts[C.TURN_ABORT.name] and (
                counts[C.TURN_FAILED.name] or counts[INST_FAILED.name]
            ):
                return counts
            await asyncio.sleep(0.01)
        raise AssertionError(f"no failure signals: {counts}")


async def test_an_instances_failure_is_signalled_on_its_own_turn_failed(
    orchestrator: OrchestratorLoop,
) -> None:
    counts = await _counts_after_failing(orchestrator, INST_GO)
    assert counts == {"turnAbort": 1, "turnFailed": 0, "inst/turnFailed": 1}


async def test_a_failure_outside_any_instance_is_signalled_on_the_nets_turn_failed(
    orchestrator: OrchestratorLoop,
) -> None:
    counts = await _counts_after_failing(orchestrator, GO)
    assert counts == {"turnAbort": 1, "turnFailed": 1, "inst/turnFailed": 0}


@pytest.mark.parametrize("nested", [False, True], ids=["flat", "nested"])
async def test_another_parts_failure_aborts_the_agents_turn_without_failing_it(
    orchestrator: OrchestratorLoop, nested: bool
) -> None:
    """In a flat composition the net's ``turnFailed`` is the agent's own port,
    also when agent and side part sit together inside a composed part. A
    failure of another part only aborts: the agent cancels its model call and
    hands the permit on once that lands (here it ignores the cancel and lands
    late), so the late answer never reaches turn 2."""
    import threading

    from google.genai import types

    from adk_libpetri.subnet import llm_agent as LA
    from support.fake_llm import ScriptedLlm, text

    side: Place[None] = Place("side", type(None))
    started = threading.Event()  # set on the orchestrator loop

    async def slow(_request: object) -> object:
        started.set()
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            await asyncio.sleep(0.3)  # work that finishes despite the cancel
        return text("turn-1 late answer")

    def boom(ctx: Ctx) -> None:
        ctx.input(side)
        raise RuntimeError("side work failed")

    async def second(_request: object) -> object:
        await asyncio.sleep(0.6)  # still running when turn 1's late answer lands
        return text("turn-2 answer")

    llm = ScriptedLlm.of(slow, second)
    side_part = NetSpec("Side", (TransitionSpec("Side_Handle", (one(side),)),))
    spec = (
        NetSpec.compose("app", NetSpec.compose("Assistant", LA.DEF, side_part))
        if nested
        else NetSpec.compose("app", LA.DEF, side_part)
    )
    actions = {**LA.action_bindings(llm, LA.Config(name="agent", model="m")), "Side_Handle": boom}
    runner = await (
        PetriRunner.builder(spec, actions)
        .environment_place(C.USER_IN)
        .environment_place(side)
        .orchestrator(orchestrator)
        .astart()
    )
    try:
        abort_turns_on_failure(runner)
        answers = runner.adk_events().subscribe()

        def said(t: str) -> types.Content:
            return types.Content(role="user", parts=[types.Part(text=t)])

        assert runner.inject(C.USER_IN, said("turn 1"))
        for _ in range(500):
            if started.is_set():
                break
            await asyncio.sleep(0.01)
        assert started.is_set()
        assert runner.signal(side)  # an unrelated transition fails during turn 1
        for _ in range(400):
            if (await runner.snapshot()).marking.count(C.TURN_PERMIT.name):
                break
            await asyncio.sleep(0.01)
        assert runner.inject(C.USER_IN, said("turn 2"))
        first = await asyncio.wait_for(anext(answers), 5)
        assert first.content is not None and first.content.parts
        assert first.content.parts[0].text == "turn-2 answer"
    finally:
        await runner.aclose()


async def test_a_failure_as_a_turn_starts_does_not_leave_its_input_running(
    orchestrator: OrchestratorLoop,
) -> None:
    """A failure published as a turn starts ends that turn, and its abort may
    land before the turn's input does. The turn still aborts its own input,
    or that input would run with nobody waiting and answer the next turn."""
    import logging

    from google.genai import types

    from adk_libpetri.runner import turn as T
    from adk_libpetri.subnet import llm_agent as LA
    from support.fake_llm import ScriptedLlm, text

    poke: Place[None] = Place("poke", type(None))

    def poke_fail(ctx: Ctx) -> None:
        ctx.input(poke)
        raise RuntimeError("a failure between turns")

    async def reply(request: object) -> object:
        await asyncio.sleep(0.05)
        said = request.contents[-1].parts[0].text  # type: ignore[attr-defined]
        return text(f"reply-to:{said}")

    side = NetSpec("Poke", (TransitionSpec("Poke_Fail", (one(poke),)),), extra_places=(poke,))
    spec = NetSpec.compose("App", LA.DEF, side, ports=LA.DEF.ports)
    llm = ScriptedLlm.of(*[reply] * 8)
    actions = {
        **LA.action_bindings(llm, LA.Config(name="agent", model="m")),
        "Poke_Fail": poke_fail,
    }
    runner = await (
        PetriRunner.builder(spec, actions)
        .environment_place(C.USER_IN)
        .environment_place(poke)
        .orchestrator(orchestrator)
        .astart()
    )

    def said(q: str) -> types.Content:
        return types.Content(role="user", parts=[types.Part(text=q)])

    def fail_then_inject() -> bool:
        # The failure lands after the turn subscribed, its abort is taken,
        # and only then does the input go in.
        runner.signal(poke)
        time.sleep(0.2)
        return runner.inject(C.USER_IN, said("q2"))

    async def turn(q: str, inject: Callable[[], bool] | None = None) -> str:
        out: list[str] = []
        try:
            go = inject or (lambda: runner.inject(C.USER_IN, said(q)))
            async for e in T.run_turn("inv", runner, go):
                out.append("".join(p.text or "" for p in e.content.parts))
        except Exception:
            return "failed"
        return out[-1]

    logging.disable(logging.WARNING)
    try:
        abort_turns_on_failure(runner)
        assert await turn("q1") == "reply-to:q1"
        assert await turn("q2", fail_then_inject) == "failed"
        for q in ("q3", "q4", "q5"):
            assert await asyncio.wait_for(turn(q), 5) == f"reply-to:{q}"
    finally:
        logging.disable(logging.NOTSET)
        await runner.aclose()


async def test_a_failure_handled_late_before_a_turn_does_not_fail_that_turn(
    orchestrator: OrchestratorLoop,
) -> None:
    """A failure between turns that the orchestrator handles only as the next
    turn starts is settled before that turn's input goes in; the turn answers."""
    import logging

    from google.genai import types

    from adk_libpetri.runner import turn as T
    from adk_libpetri.subnet import llm_agent as LA
    from support.fake_llm import ScriptedLlm, text

    poke: Place[None] = Place("poke", type(None))

    def poke_fail(ctx: Ctx) -> None:
        ctx.input(poke)
        raise RuntimeError("a failure between turns")

    async def reply(request: object) -> object:
        said = request.contents[-1].parts[0].text  # type: ignore[attr-defined]
        return text(f"reply-to:{said}")

    side = NetSpec("Poke", (TransitionSpec("Poke_Fail", (one(poke),)),), extra_places=(poke,))
    spec = NetSpec.compose("App", LA.DEF, side, ports=LA.DEF.ports)
    llm = ScriptedLlm.of(*[reply] * 8)
    actions = {
        **LA.action_bindings(llm, LA.Config(name="agent", model="m")),
        "Poke_Fail": poke_fail,
    }
    runner = await (
        PetriRunner.builder(spec, actions)
        .environment_place(C.USER_IN)
        .environment_place(poke)
        .orchestrator(orchestrator)
        .astart()
    )

    async def turn(q: str) -> str:
        msg = types.Content(role="user", parts=[types.Part(text=q)])
        out: list[str] = []
        try:
            async for e in T.run_turn("inv", runner, lambda: runner.inject(C.USER_IN, msg)):
                out.append("".join(p.text or "" for p in e.content.parts))
        except Exception:
            return "failed"
        return out[-1]

    async def busy() -> None:
        time.sleep(0.3)  # the orchestrator handles the failure only after this

    logging.disable(logging.WARNING)
    try:
        abort_turns_on_failure(runner)
        assert await turn("q1") == "reply-to:q1"
        runner.loop.submit(busy())
        runner.signal(poke)
        await asyncio.sleep(0.05)  # the failure is published, not yet handled
        assert await asyncio.wait_for(turn("q2"), 5) == "reply-to:q2"
        assert await asyncio.wait_for(turn("q3"), 5) == "reply-to:q3"
    finally:
        logging.disable(logging.NOTSET)
        await runner.aclose()


async def test_a_failed_turn_leaves_no_second_abort_for_a_net_that_drops_none(
    orchestrator: OrchestratorLoop,
) -> None:
    """A net written to 1.0's abort contract takes ``turnAbort`` only with its
    turn marker and drops no stray one. A failed turn's abort is sent once, so
    none is left to cancel the next turn."""
    import logging

    from google.adk.events.event import Event
    from google.genai import types

    from adk_libpetri._spec import and_
    from adk_libpetri.runner import turn as T

    active: Place[None] = Place("active", type(None))
    work: Place[types.Content] = Place("work", types.Content)
    done: Place[types.Content] = Place("done", types.Content)

    def start(ctx: Ctx) -> None:
        ctx.input(C.TURN_PERMIT)
        ctx.output(work, ctx.input(C.USER_IN))
        ctx.signal(active)

    async def do(ctx: Ctx) -> None:
        c = ctx.input(work)
        if c.parts and c.parts[0].text == "boom":
            raise RuntimeError("boom")
        ctx.output(done, c)

    def answer(ctx: Ctx) -> None:
        ctx.input(active)
        c = ctx.input(done)
        said = c.parts[0].text if c.parts else ""
        reply = types.Content(role="model", parts=[types.Part(text=f"re:{said}")])
        ctx.output(C.EVENT_OUT, Event(author="a", content=reply))
        ctx.signal(C.TURN_PERMIT)

    def cancel(ctx: Ctx) -> None:
        ctx.input(C.TURN_ABORT)
        ctx.input(active)
        ctx.signal(C.TURN_PERMIT)

    spec = NetSpec(
        "custom",
        (
            TransitionSpec("Start", (one(C.USER_IN), one(C.TURN_PERMIT)), and_(work, active)),
            TransitionSpec("Work", (one(work),), out(done)),
            TransitionSpec("Answer", (one(active), one(done)), and_(C.EVENT_OUT, C.TURN_PERMIT)),
            TransitionSpec(
                "Cancel", (one(C.TURN_ABORT), one(active)), out(C.TURN_PERMIT), priority=30
            ),
        ),
        extra_places=(C.TURN_ABORT, C.EVENT_OUT, C.TURN_PERMIT),
    )
    actions = {"Start": start, "Work": do, "Answer": answer, "Cancel": cancel}
    runner = await (
        PetriRunner.builder(spec, actions)
        .environment_place(C.USER_IN)
        .orchestrator(orchestrator)
        .astart()
    )

    async def turn(said: str) -> str:
        msg = types.Content(role="user", parts=[types.Part(text=said)])
        async for e in T.run_turn("inv", runner, lambda: runner.inject(C.USER_IN, msg)):
            return "".join(p.text or "" for p in (e.content.parts if e.content else None) or [])
        return ""

    logging.disable(logging.WARNING)
    try:
        abort_turns_on_failure(runner)
        with pytest.raises(Exception, match="boom"):
            await asyncio.wait_for(turn("boom"), 10)
        assert (await runner.snapshot()).marking.count(C.TURN_ABORT.name) == 0
        assert await asyncio.wait_for(turn("hello"), 5) == "re:hello"
    finally:
        logging.disable(logging.NOTSET)
        await runner.aclose()


@pytest.mark.parametrize("mine_in_a_part", [True, False], ids=["a-part", "the-net-itself"])
async def test_two_parts_that_consume_the_nets_turn_failed_are_refused(
    orchestrator: OrchestratorLoop, mine_in_a_part: bool
) -> None:
    """One ``turnFailed`` place cannot route a failure to the part that owns it:
    the agent could take another part's failure and end its turn while its own
    work still runs. A net with two consumers is refused when turns are wired."""
    from adk_libpetri.subnet import llm_agent as LA
    from support.fake_llm import ScriptedLlm

    handled: Place[None] = Place("handled", type(None))
    on_failed = TransitionSpec("Mine_OnFailed", (one(C.TURN_FAILED),), out(handled))
    if mine_in_a_part:
        mine = NetSpec("Mine", (on_failed,), extra_places=(C.TURN_FAILED, handled))
        spec = NetSpec.compose("App", LA.DEF, mine, ports=LA.DEF.ports)
    else:
        spec = NetSpec.compose("App", LA.DEF, ports=LA.DEF.ports).with_transitions(on_failed)
    actions = {
        **LA.action_bindings(ScriptedLlm.of(), LA.Config(name="agent", model="m")),
        "Mine_OnFailed": lambda ctx: ctx.input(C.TURN_FAILED),
    }
    runner = await (
        PetriRunner.builder(spec, actions)
        .environment_place(C.USER_IN)
        .orchestrator(orchestrator)
        .astart()
    )
    async with runner:
        with pytest.raises(ValueError, match="more than one part"):
            abort_turns_on_failure(runner)


async def test_a_failure_racing_a_turns_input_is_aborted_once(
    orchestrator: OrchestratorLoop,
) -> None:
    """A failure the pump handles while a turn's input goes in is numbered and
    aborted wholly before or wholly after that input, never across it: a net
    whose abort needs a turn in flight is left no second abort."""
    import logging

    from google.adk.events.event import Event
    from google.genai import types

    from adk_libpetri._spec import and_
    from adk_libpetri.runner import turn as T

    busy: Place[None] = Place("busy", type(None))
    job: Place[types.Content] = Place("job", types.Content)
    done: Place[types.Content] = Place("done", types.Content)
    boom: Place[None] = Place("boom", type(None))
    # Work waits for go, which only the second turn puts down: the first turn
    # is still in flight when its abort lands, whatever the runner's speed.
    go: Place[None] = Place("go", type(None))

    def start(ctx: Ctx) -> None:
        ctx.output(job, ctx.input(C.USER_IN))
        ctx.signal(busy)

    async def work(ctx: Ctx) -> None:
        ctx.input(go)
        ctx.output(done, ctx.input(job))

    def answer(ctx: Ctx) -> None:
        c = ctx.input(done)
        ctx.input(busy)
        said = c.parts[0].text if c.parts else ""
        reply = types.Content(role="model", parts=[types.Part(text=f"re:{said}")])
        ctx.output(C.EVENT_OUT, Event(author="net", content=reply))

    def cancel(ctx: Ctx) -> None:
        ctx.input(C.TURN_ABORT)
        ctx.input(busy)

    def fail(ctx: Ctx) -> None:
        ctx.input(boom)
        raise RuntimeError("boom")

    spec = NetSpec(
        "dropless",
        (
            TransitionSpec("Start", (one(C.USER_IN),), and_(busy, job)),
            TransitionSpec("Work", (one(job), one(go)), out(done)),
            TransitionSpec("Answer", (one(done), one(busy)), out(C.EVENT_OUT)),
            TransitionSpec(
                "Cancel", (one(C.TURN_ABORT), one(busy)), None, resets=(job, done), priority=30
            ),
            TransitionSpec("Boom", (one(boom),), None),
        ),
    )
    actions = {"Start": start, "Work": work, "Answer": answer, "Cancel": cancel, "Boom": fail}
    runner = await (
        PetriRunner.builder(spec, actions)
        .environment_place(C.USER_IN)
        .environment_place(boom)
        .environment_place(go)
        .orchestrator(orchestrator)
        .astart()
    )

    def msg(said: str) -> types.Content:
        return types.Content(role="user", parts=[types.Part(text=said)])

    def fail_while_injecting() -> bool:
        runner.signal(boom)
        time.sleep(0.3)  # the pump hears the failure meanwhile
        return runner.inject(C.USER_IN, msg("one"))

    async def turn(inject: Callable[[], bool]) -> str:
        try:
            async for e in T.run_turn("inv", runner, inject):
                return "".join(p.text or "" for p in (e.content.parts if e.content else None) or [])
        except Exception:
            return "failed"
        return ""

    logging.disable(logging.WARNING)
    try:
        abort_turns_on_failure(runner)
        assert await asyncio.wait_for(turn(fail_while_injecting), 15) == "failed"
        two = await asyncio.wait_for(
            turn(lambda: runner.inject(C.USER_IN, msg("two")) and runner.signal(go)), 15
        )
        assert two == "re:two"
    finally:
        logging.disable(logging.NOTSET)
        await runner.aclose()
