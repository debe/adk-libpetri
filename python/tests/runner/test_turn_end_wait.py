"""``run_turn`` waits, bounded, until the net has taken its turn-end signals.

When the net never takes one (a consumer that is not enabled), the turn ends
at the bound and the wait leaves nothing running behind it.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from typing import Any

import pytest
from google.genai import types

from adk_libpetri import colours as C
from adk_libpetri._aio import OrchestratorLoop
from adk_libpetri._spec import Ctx, NetSpec, Place, TransitionSpec, one, out
from adk_libpetri.runner import PetriRunner
from adk_libpetri.runner import turn as T

BUSY: Place[None] = Place("busy", type(None))
GOT: Place[None] = Place("got", type(None))


@pytest.fixture(scope="module")
def orchestrator() -> Iterator[OrchestratorLoop]:
    loop = OrchestratorLoop("turn-end-wait")
    yield loop
    loop.close()


def _take(ctx: Ctx) -> None:
    ctx.input(C.USER_IN)
    ctx.output(GOT, None)


def _cancel(ctx: Ctx) -> None:
    ctx.input(C.TURN_ABORT)
    ctx.input(BUSY)


# Cancel consumes turnAbort only while busy, which never holds here.
SPEC = NetSpec(
    "conditional-abort",
    (
        TransitionSpec("Take", (one(C.USER_IN),), out(GOT)),
        TransitionSpec("Cancel", (one(C.TURN_ABORT), one(BUSY)), priority=30),
    ),
    extra_places=(C.TURN_ABORT, C.EVENT_OUT, BUSY),
)


async def test_an_abort_the_net_never_takes_leaves_no_poll_behind(
    orchestrator: OrchestratorLoop, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(T, "_DEPOSIT_S", 0.2)
    runner = await (
        PetriRunner.builder(SPEC, {"Take": _take, "Cancel": _cancel})
        .environment_place(C.USER_IN)
        .orchestrator(orchestrator)
        .astart()
    )
    msg = types.Content(role="user", parts=[types.Part(text="hi")])
    abort = asyncio.Event()

    async def turn() -> None:
        async for _ in T.run_turn(
            "inv", runner, lambda: runner.inject(C.USER_IN, msg), abort_signal=abort
        ):
            pass

    try:
        task = asyncio.create_task(turn())
        await asyncio.sleep(0.05)
        abort.set()
        await asyncio.wait_for(task, 3)
        await asyncio.sleep(0.05)
        left = [t for t in asyncio.all_tasks() if t.get_coro().__qualname__.startswith("_consumed")]
        assert left == []
    finally:
        await runner.aclose()


async def test_a_failure_between_turns_is_settled_before_the_next_input(
    orchestrator: OrchestratorLoop,
) -> None:
    """A failure with no turn in flight signals the aborts with nobody waiting
    for them. The next turn waits until they are consumed before its input
    goes in, so the stale abort never meets (and withdraws) that input."""
    import time

    from google.adk.events.event import Event

    from adk_libpetri._spec import delayed

    side: Place[None] = Place("side", type(None))
    seen: dict[str, float] = {}

    def answer(ctx: Ctx) -> None:
        seen["input"] = time.monotonic()
        ctx.input(C.USER_IN)
        ctx.output(C.EVENT_OUT, Event(author="net", content=types.Content(role="model")))

    def take_abort(ctx: Ctx) -> None:
        seen["abort taken"] = time.monotonic()
        ctx.input(C.TURN_ABORT)

    def boom(ctx: Ctx) -> None:
        ctx.input(side)
        raise RuntimeError("side work failed")

    spec = NetSpec(
        "stale-abort",
        (
            TransitionSpec("Answer", (one(C.USER_IN),), out(C.EVENT_OUT)),
            TransitionSpec("TakeAbort", (one(C.TURN_ABORT),), timing=delayed(300)),
            TransitionSpec("Side", (one(side),)),
        ),
    )
    runner = await (
        PetriRunner.builder(spec, {"Answer": answer, "TakeAbort": take_abort, "Side": boom})
        .environment_place(C.USER_IN)
        .environment_place(side)
        .orchestrator(orchestrator)
        .astart()
    )
    try:
        T.abort_turns_on_failure(runner)
        assert runner.signal(side)  # fails with no turn in flight
        for _ in range(200):
            if (await runner.snapshot()).marking.count(C.TURN_ABORT.name):
                break
            await asyncio.sleep(0.005)
        msg = types.Content(role="user", parts=[types.Part(text="hi")])
        async for _ in T.run_turn("inv", runner, lambda: runner.inject(C.USER_IN, msg)):
            pass
        assert seen["input"] >= seen["abort taken"]
    finally:
        await runner.aclose()


async def test_a_cancel_after_the_abort_does_not_admit_the_next_turn_early(
    orchestrator: OrchestratorLoop,
) -> None:
    """ADK cancels an aborted invocation's task right after its abort signal.
    The turn still waits until the net took its abort, then passes the cancel
    on; only then does the session's next turn put its input down."""
    import time

    from google.adk.events.event import Event

    from adk_libpetri._spec import delayed
    from adk_libpetri.runner.turn_gate import TurnGate

    seen: dict[str, Any] = {"inputs": []}

    def answer(ctx: Ctx) -> None:
        said = ctx.input(C.USER_IN)
        seen["inputs"].append(time.monotonic())
        ctx.output(C.EVENT_OUT, Event(author="net", content=said))

    def take_abort(ctx: Ctx) -> None:
        ctx.input(C.TURN_ABORT)
        seen["abort taken"] = time.monotonic()

    spec = NetSpec(
        "slow-abort",
        (
            TransitionSpec("Answer", (one(C.USER_IN),), out(C.EVENT_OUT), timing=delayed(100)),
            TransitionSpec("TakeAbort", (one(C.TURN_ABORT),), timing=delayed(300)),
        ),
    )
    runner = await (
        PetriRunner.builder(spec, {"Answer": answer, "TakeAbort": take_abort})
        .environment_place(C.USER_IN)
        .orchestrator(orchestrator)
        .astart()
    )
    gate = TurnGate()

    async def turn(said: str, abort: asyncio.Event | None = None) -> Any:
        async with gate.turn():
            msg = types.Content(role="user", parts=[types.Part(text=said)])
            go = lambda: runner.inject(C.USER_IN, msg)  # noqa: E731
            async for e in T.run_turn("inv", runner, go, abort_signal=abort):
                return e
        return None

    abort = asyncio.Event()
    first = asyncio.create_task(turn("one", abort))
    await asyncio.sleep(0.02)
    second = asyncio.create_task(turn("two"))
    await asyncio.sleep(0.02)
    abort.set()
    await asyncio.sleep(0.005)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert "abort taken" in seen  # the cancel came only once the abort was taken
    await asyncio.wait_for(second, 5)
    assert all(t > seen["abort taken"] for t in seen["inputs"][1:])
    await runner.aclose()
