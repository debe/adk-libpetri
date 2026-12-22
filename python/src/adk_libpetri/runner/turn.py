"""One turn against a session runner (``PetriAgent``, ``PetriWorkflow``, ``PetriNet``)."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import threading
from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import TYPE_CHECKING, Any

from google.adk.events.event import Event

from .. import colours as C
from .._aio import HotStream
from ..bridge import TransitionFailure

if TYPE_CHECKING:
    from .petri_runner import PetriRunner

_ABORTS = "adk_libpetri.turn.aborts_wired"
_SIGNALLED = "adk_libpetri.turn.failure_signalled"
_SEQ = "adk_libpetri.turn.failure_seq"  # failures the pump has numbered so far
_DONE = "adk_libpetri.turn.failure_done"  # the last failure whose signals are out
_HANDLED = "adk_libpetri.turn.handled_failures"
_ORDER = "adk_libpetri.turn.order"  # numbering+aborts vs inject+read: one before the other
FAILURE_HOOK = "adk_libpetri.turn.failure_hook"
"""Runner attachment: ``(transition) -> bool``, called by the failure pump before
it signals a failure's turn ends. ``False`` skips the signals (a node run that
failed because its turn was aborted: that turn's own abort is going out)."""
log = logging.getLogger("adk_libpetri.turn")


_DEPOSIT_S = 5.0


def is_abort_place(place: str) -> bool:
    """``turnAbort``, or an instance's ``inst/turnAbort``: each part of a net
    that runs turns hears the abort on its own place."""
    name = C.TURN_ABORT.name
    return place == name or place.endswith("/" + name)


def abort_places(runner: PetriRunner) -> tuple[str, ...]:
    """The runner's declared abort places (:func:`is_abort_place`)."""
    return tuple(
        sorted(
            p.name
            for p in runner.net.places
            if is_abort_place(p.name) and runner.declares_environment_place(p.name)
        )
    )


def _turn_end_places(runner: PetriRunner) -> tuple[str, ...]:
    return tuple(
        sorted(
            p.name
            for p in runner.net.places
            if ends_turn(p.name) and runner.declares_environment_place(p.name)
        )
    )


async def _consumed(runner: PetriRunner, places: tuple[str, ...], *, strict: bool = False) -> None:
    """Return once the turn-end signals sent so far are taken by the net.

    The session's next turn is admitted when this one's ``run_turn`` ends.
    Its input must not meet this turn's abort still on its place: an abort
    that finds an input waiting and no turn in flight is that input's own,
    and cancels it. A place nothing consumes is only waited on until the signal
    is in the marking (libpetri answers a snapshot after every inject before
    it). A compiled workflow always has a consumer and reuses its invocation
    scope, so it must see the signal taken. A custom net may have only a
    conditional consumer: retain the bounded wait for it.
    """
    spec = runner.spec
    watched = (
        tuple(
            p for p in places if any(i.place.name == p for t in spec.transitions for i in t.inputs)
        )
        if spec is not None
        else ()
    )

    async def settle() -> None:
        while True:
            marking = (await runner.snapshot()).marking
            if not any(marking.count(p) for p in watched):
                return
            await asyncio.sleep(0.005)

    # The poll is a task of its own, so a cancel of the turn does not interrupt
    # a snapshot half-way. A cancel does not cut the wait short either: ADK
    # cancels an aborted invocation's task right after its abort signal, and the
    # session's next turn must still find this turn's signals taken. The cancel
    # is passed on once the wait ends.
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _DEPOSIT_S
    poll = asyncio.ensure_future(settle())
    cancelled = False
    try:
        while not poll.done():
            remaining = None if strict else deadline - loop.time()
            if remaining is not None and remaining <= 0:
                log.debug("turn-end signals not confirmed consumed within %ss", _DEPOSIT_S)
                break
            try:
                await asyncio.wait_for(asyncio.shield(poll), remaining)
            except asyncio.CancelledError:
                cancelled = True
            except Exception:
                log.debug("turn-end signals not confirmed consumed", exc_info=True)
                break
    finally:
        if not poll.done():
            poll.cancel()
        elif not poll.cancelled():
            poll.exception()  # retrieved: a closed runner's error is not news
    if cancelled:
        raise asyncio.CancelledError


async def _earlier_failures_settled(runner: PetriRunner) -> int:
    """Before a turn's input goes in: a failure between turns signalled the
    aborts with no turn to wait for them, and an abort still on its place when
    the input lands would withdraw it. Returns the number of the last failure
    settled so: it came before the turn, which goes on past it. The turn is
    subscribed to handled failures already, so a later one ends it."""
    if not runner.attachments.get(_ABORTS):
        return 0

    async def catch_up() -> None:
        for _ in range(3):  # the failure pump handles what was published before
            await asyncio.sleep(0)

    await runner.loop.run(catch_up())
    # Read before the flag: the pump flags a failure before it numbers it.
    settled: int = runner.attachments.get(_DONE, 0)
    if runner.attachments.pop(_SIGNALLED, False):
        await _consumed(runner, _turn_end_places(runner))
    return settled


def _ends_turns(runner: PetriRunner, transition: str) -> bool:
    hook: Callable[[str], bool] | None = runner.attachments.get(FAILURE_HOOK)
    if hook is None:
        return True
    try:
        return hook(transition)
    except Exception:
        log.exception("the runner's failure hook failed")
        return True


def failure_scope(place: str) -> str | None:
    """The transition-name prefix a ``turnFailed`` place reports for: ``""`` for
    the net's own, ``"inst/"`` for an instance's; ``None`` for any other place."""
    name = C.TURN_FAILED.name
    if place == name:
        return ""
    if place.endswith("/" + name):
        return place[: -len(name)]
    return None


def _failure_owners(runner: PetriRunner) -> frozenset[tuple[str, ...]] | None:
    """The innermost composed part (as a composition path) whose transitions
    consume the net's own ``turnFailed``; ``None`` when transitions of no part
    do (the net handles failures itself) or nothing consumes it.

    One place cannot route a failure to the part that owns it: with two
    consumers the failure would go to whichever takes it first, and a part
    whose work is still running could end its turn under it. So two are
    refused: give each its own place (an instance's ``inst/turnFailed``).
    """
    spec = runner.spec
    if spec is None:
        return None
    paths: dict[tuple[str, ...], list[str]] = {}
    for t in spec.transitions:
        if any(i.place.name == C.TURN_FAILED.name for i in t.inputs):
            paths.setdefault(spec.path_of(t.name), []).append(t.name)
    if len(paths) > 1:
        who = "; ".join(
            f"{'/'.join(p) or 'the net itself'} ({', '.join(sorted(ts))})"
            for p, ts in sorted(paths.items())
        )
        raise ValueError(
            f"{C.TURN_FAILED.name!r} is consumed by more than one part: {who}. A failure "
            "would reach whichever takes it first. Mount or instantiate the parts that consume "
            "it (a blueprint mount, or subnet_def(...).instantiate(name)), so each hears its "
            "own inst/turnFailed, or consume it in one part only."
        )
    owners = frozenset(p for p in paths if p)
    return owners or None


def ends_turn(place: str) -> bool:
    """A place the runner signals when a turn ends early: an abort, a ``turnFailed``."""
    return is_abort_place(place) or failure_scope(place) is not None


def _owned(path: tuple[str, ...], owners: frozenset[tuple[str, ...]]) -> bool:
    return any(path[: len(o)] == o for o in owners)


def abort_turns_on_failure(runner: PetriRunner) -> None:
    """One subscription per runner: every failure ends the turn in flight.

    A failed transition keeps its turn from ever ending; on a one-turn-at-a-
    time net every later input would queue behind it. Each failure signals
    every abort place (the net's ``turnAbort`` and each instance's), then
    ``TURN_FAILED`` for the part of the net that failed:
    the ``turnFailed`` place with the longest prefix of the failed
    transition's name (an instance's ``inst/turnFailed`` for its own
    transitions, the net's ``turnFailed`` for the rest). The failure took the
    turn's tokens there, so nothing of it is still running. It runs on the
    orchestrator loop and ends with the run.

    In a flat composition (``NetSpec.compose``) the net's ``turnFailed`` is a
    part's own port: it is signalled only for a failure of the part that
    consumes it (a net where two parts consume it is refused, ``ValueError``).
    Another part's failure only aborts, so the agent's turn waits for its own
    work in flight instead of being cleared under it.

    A failure between turns has no turn to wait for its signals: the next
    turn waits until they are consumed before its input goes in (``run_turn``),
    so a stale abort never withdraws it, and goes on past that failure. Turns
    hear a failure only once its signals are out, numbered, so a turn can tell
    whether its abort went out before or after its own input went in.
    """
    if runner.attachments.get(_ABORTS):
        return
    aborts = abort_places(runner)
    scopes = sorted(
        (
            (prefix, p.name)
            for p in runner.net.places
            if (prefix := failure_scope(p.name)) is not None
            and runner.declares_environment_place(p.name)
        ),
        key=lambda s: -len(s[0]),
    )
    if not aborts and not scopes:
        return
    owners = _failure_owners(runner)  # refuses a net it cannot route failures in
    sub = runner.failure_signal().subscribe(loop=runner.loop.loop)
    handled: HotStream[tuple[TransitionFailure, int]] = HotStream()
    order = threading.Lock()
    runner.attachments[_ORDER] = order
    runner.attachments[_HANDLED] = handled
    runner.attachments[_ABORTS] = True

    async def pump() -> None:
        try:
            async for failure in sub:
                runner.attachments[_SIGNALLED] = True
                name = failure.transition_name
                with order:  # a turn's inject comes wholly before or after these
                    seq = runner.attachments.get(_SEQ, 0) + 1
                    runner.attachments[_SEQ] = seq
                    ends = _ends_turns(runner, name)
                    if ends:
                        for place in aborts:
                            runner.signal(place)
                if not ends:
                    runner.attachments[_DONE] = seq
                    continue  # no turn hears it: its turn is being aborted already
                failed = next((p for prefix, p in scopes if name.startswith(prefix)), None)
                if failed == C.TURN_FAILED.name and owners is not None:
                    spec = runner.spec
                    if spec is None or not _owned(spec.path_of(name), owners):
                        failed = None  # not the failing part's own turnFailed
                if failed is not None:
                    runner.signal(failed)
                runner.attachments[_DONE] = seq
                # Turns hear a failure only now: one that subscribed later finds
                # its signals marked for the settle before its input goes in.
                handled.publish((failure, seq))
        finally:
            handled.complete()

    runner.loop.submit(pump())


async def run_turn(
    invocation_id: str,
    runner: PetriRunner,
    inject: Callable[[], bool],
    *,
    sse: bool = False,
    abort_signal: asyncio.Event | None = None,
    finish: Callable[[Event], Event] = lambda e: e,
    egress: HotStream[Any] | None = None,
    relay: Callable[[Any], bool] | None = None,
    before_abort: Callable[[], Awaitable[None] | None] | None = None,
    strict_abort: bool = False,
) -> AsyncGenerator[Any, None]:
    """The first of (terminal event, failure, abort) settles the turn.

    Both subscriptions are made before the inject (the streams are hot) and
    dropped with the turn, so nothing outlives the invocation on a long-lived
    runner. Every event is stamped with ``invocation_id``. Under ``sse``
    partials are yielded too; otherwise only the first non-partial event.

    ``egress`` replaces :meth:`PetriRunner.adk_events` as the stream the turn
    waits on. An item on it that is not an ``Event`` is terminal and yielded
    as is (``PetriNet`` taps every ``EVENT_OUT`` token that way), unless
    ``relay`` accepts it: then it is yielded and the turn goes on.

    ``before_abort`` runs right before the turn's aborts are signalled: work
    of the turn that lands after it must not reach the net (``PetriNet`` marks
    the turn aborted, so a node run that ends meanwhile puts down no output).
    """
    loop = asyncio.get_running_loop()
    events: Any = (egress if egress is not None else runner.adk_events()).subscribe()
    handled: HotStream[Any] | None = runner.attachments.get(_HANDLED)
    failures: Any = (handled or runner.failure_signal()).subscribe()
    f_task = loop.create_task(failures.__anext__())
    a_task = loop.create_task(abort_signal.wait()) if abort_signal is not None else None
    e_task: asyncio.Task[Any] | None = None
    open_ = False  # injected and not yet settled: leaving now aborts the turn
    failed = False  # a failure ended it: its signals also go out from abort_turns_on_failure
    try:
        settled = await _earlier_failures_settled(runner)
        # Under the pump's lock, so a failure numbered by now had its aborts go
        # out before the input, and a later one after it. Injects never block.
        with runner.attachments.get(_ORDER) or contextlib.nullcontext():
            if not inject():
                raise RuntimeError("the session's runner is closed; it accepted no input")
            open_ = True
            signalled_by_inject: int = runner.attachments.get(_SEQ, 0)
        while True:
            if e_task is None:
                e_task = loop.create_task(events.__anext__())
            waiting: set[asyncio.Task[Any]] = {e_task, f_task}
            if a_task is not None:
                waiting.add(a_task)
            done, _ = await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
            if e_task in done:
                try:
                    event = e_task.result()
                except StopAsyncIteration:
                    raise RuntimeError(
                        "net event stream completed without emitting a terminal Event "
                        "for this invocation"
                    ) from None
                e_task = None
                if relay is not None and relay(event):
                    yield event
                    continue
                if not isinstance(event, Event):
                    open_ = False
                    yield event
                    return
                stamped = event.model_copy(update={"invocation_id": invocation_id})
                if stamped.partial:
                    if sse:
                        yield stamped
                    continue
                open_ = False
                yield finish(stamped)
                return
            if f_task in done:
                try:
                    item = f_task.result()
                except StopAsyncIteration:
                    raise RuntimeError("the session's net ended mid-turn") from None
                failure, seq = item if handled is not None else (item, None)
                if seq is not None and seq <= settled:
                    f_task = loop.create_task(failures.__anext__())
                    continue  # it came before this turn, and its signals are settled
                # The pump's abort for this failure may have gone out before this
                # turn's input went in (a failure between subscribe and inject):
                # then the turn aborts its own input, or that input would run
                # with nobody waiting. One that went out after reached the turn,
                # and a second abort would stay for a net that drops none.
                if seq is None or seq > signalled_by_inject:
                    open_ = False
                failed = True
                raise failure if isinstance(failure, TransitionFailure) else RuntimeError(failure)
            if a_task is not None and a_task in done:
                return  # the finally aborts the turn
    finally:
        # Aborted, cancelled (a client gone, a timeout) or closed mid-turn: the
        # net's turn would otherwise run on with nobody waiting for it.
        aborts = abort_places(runner) if open_ else ()
        cancelled = False
        if aborts and before_abort is not None:
            try:
                prepared = before_abort()
                if inspect.isawaitable(prepared):
                    # Through a cancel (ADK cancels an aborted invocation's task):
                    # the aborts go out only once it is done; the cancel after.
                    hook = asyncio.ensure_future(prepared)
                    while not hook.done():
                        try:
                            await asyncio.shield(hook)
                        except asyncio.CancelledError:
                            cancelled = True
                    hook.result()
            except Exception:
                log.exception("a turn's before_abort hook failed")
        aborted = any([runner.signal(p) for p in aborts])
        for t in (e_task, f_task, a_task):
            if t is not None and not t.done():
                t.cancel()
        await events.aclose()
        await failures.aclose()
        if aborted or failed:
            await _consumed(runner, _turn_end_places(runner), strict=strict_abort)
        if cancelled:
            raise asyncio.CancelledError
