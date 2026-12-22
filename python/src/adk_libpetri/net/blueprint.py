"""Net blueprints: a Petri net as data, parsed into a :class:`Blueprint`.

:func:`parse_blueprint` is a pure function from the YAML mapping of an
``agent_class: adk_libpetri.net.PetriNet`` file (``places``, ``transitions``,
``env``, ``ports``, ``subnets``, ``turn``, ``prove``) and the ADK nodes it names to a
:class:`Blueprint`: one flat :class:`~adk_libpetri.NetSpec`, one
:class:`ActionPlan` per transition, the seeds, the environment places, the
mounted subnets and the proof claims. It does not need ADK's loader; the
:class:`~adk_libpetri.net.PetriNet` node calls it from ``model_post_init``.

Every error is a :class:`BlueprintError` naming the YAML key path it is
about (``transitions.Race_Commit.out.xor[1]``) and how to fix it, so a person
or an agent can repair the file from the message alone.

The format, in short (the full rules are in the docstrings below):

* ``places: {name: {type: dotted.Ref, seed: n | [values]}}`` -- no type is a
  unit place (``Void``); ``userIn``, ``eventOut``, ``turnPermit``,
  ``turnAbort`` and the other catalog colours are implicit with their
  catalog types.
* ``transitions: {Name: {in, out, read, inhibit, reset, priority, timing,
  match, relay, mint, node | action}}``.
* ``env: [place, ...]``, ``ports: {name: {place, direction}}``,
  ``subnets: {inst: {net | stock, from, bind}}``, ``prove: {options, claims}``.
* ``turn: {release: place}`` -- where a turn's admission ends (ADR 0010).
* ``blueprint_version: 1`` -- the format version (optional; 1 is the only one).
"""

from __future__ import annotations

import asyncio
import concurrent.futures as cf
import difflib
import inspect
import logging
import math
import os
import re
import threading
from collections import Counter
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
    Iterable,
    Mapping,
    Sequence,
)
from dataclasses import dataclass, field, is_dataclass, replace
from dataclasses import fields as dataclass_fields
from types import UnionType
from typing import (
    Any,
    Literal,
    NoReturn,
    TypeVar,
    Union,
    cast,
    get_args,
    get_origin,
    get_type_hints,
)

from google.adk.events.event import Event
from google.adk.models.llm_request import LlmRequest
from google.adk.models.llm_response import LlmResponse
from google.genai import types

from .. import colours as C
from .._aio import HotStream, on_future
from .._spec import (
    VOID,
    Action,
    And,
    Ctx,
    In,
    Match,
    NetSpec,
    Out,
    OutPlace,
    Place,
    Port,
    Timeout,
    Timing,
    TransitionSpec,
    Xor,
    _out_places,
    at_least,
    deadline,
    delayed,
    exact,
    exactly,
    one,
    window,
)
from .._spec import (
    Forward as _Forward,
)
from .._spec import (
    all_tokens as _all_tokens,
)
from ..runner.turn import is_abort_place
from ..workflow.compiler import TurnResult, TurnScope

T = TypeVar("T")

# ----------------------------------------------------------------------------
#  Errors and run-time colours
# ----------------------------------------------------------------------------


class BlueprintError(Exception):
    """A blueprint that cannot be built: where (a YAML key path), what, and the fix.

    Not a ``ValueError`` on purpose: pydantic re-wraps a ``ValueError`` raised
    while ADK's loader builds the node, which would bury the key path.
    """

    def __init__(
        self, path: str, message: str, hint: str | None = None, source: str | None = None
    ) -> None:
        self.path = path
        self.message = message
        self.hint = hint
        self.source = source
        super().__init__(str(self))

    def with_source(self, source: str | None) -> BlueprintError:
        if source is None or self.source is not None:
            return self
        return BlueprintError(self.path, self.message, self.hint, source)

    def __str__(self) -> str:
        where = f"{self.source}: " if self.source else ""
        text = f"{where}{self.path}: {self.message}"
        return f"{text}. Fix: {self.hint}" if self.hint else text


class NetRunError(RuntimeError):
    """A blueprint net failed at run time for a reason of its own (not a node's error)."""


class RelayContractError(Exception):
    """A ``node:`` that takes a name put a different one, or none, where its output
    carries it (the relay contract, NU-051, which the ν proofs assume)."""


@dataclass(frozen=True, slots=True)
class NodeError:
    """The token a node's failure puts on its transition's ``error`` branch.

    Plain data (no exception object), so a node can take it as its input.
    """

    node: str
    error_code: str
    message: str


# ----------------------------------------------------------------------------
#  The turn a session's net serves
# ----------------------------------------------------------------------------

TurnPhase = Literal["closed", "waiting", "draining"]


_ABORT_DRAIN_S = 5.0
"""How long an aborted turn waits for its cancelled node runs to end."""

_log = logging.getLogger(__name__)

_START_GRACE_S = 1.0
"""How long a draining turn waits for a node transition the marking enables to
start (it starts in the executor's same pass; this only bounds a wrong guess)."""


def _enabled(t: TransitionSpec, count: Callable[[str], int]) -> bool:
    """Whether ``t``'s arcs are satisfied by the token counts (timing aside)."""
    need = {"one": 1, "all": 1}
    return (
        all(count(i.place.name) >= need.get(i.kind, i.count) for i in t.inputs)
        and all(count(p.name) >= 1 for p in t.reads)
        and all(count(p.name) == 0 for p in t.inhibitors)
    )


class NetLog:
    """The net's marking and firings as the event log tells them, in its order.

    Only the places a ``match`` keys keep their tokens; the others are counted.
    One thread at a time: :class:`NetScope` calls it under its lock.
    """

    def __init__(self, transitions: Iterable[TransitionSpec] = ()) -> None:
        self.keyed = frozenset(
            p.name for t in transitions if t.match is not None for p, _ in t.match.keys
        )
        self.heard = 0
        self._counts: Counter[str] = Counter()
        self._tokens: dict[str, list[Any]] = {p: [] for p in self.keyed}
        self._in_flight = 0
        self._taking = False
        """Tokens were taken by a firing whose start is the next thing to hear."""
        self._early: list[Callable[[], None]] | None = []
        """What was heard before :meth:`start` gave the marking the run began at."""

    def start(self, marking: Mapping[str, Iterable[Any]]) -> None:
        early, self._early = self._early or [], None
        for place, tokens in marking.items():
            for token in tokens:
                self.added(place, token)
        for step in early:
            step()

    def _later(self, step: Callable[[], None]) -> bool:
        self.heard += 1
        if self._early is None:
            return False
        self._early.append(step)
        return True

    def added(self, place: str, token: Any) -> None:
        if self._later(lambda: self.added(place, token)):
            return
        self._counts[place] += 1
        if place in self.keyed:
            self._tokens[place].append(token)

    def removed(self, place: str, token: Any) -> None:
        if self._later(lambda: self.removed(place, token)):
            return
        self._counts[place] -= 1
        self._taking = True
        if place in self.keyed:
            held = self._tokens[place]
            i = next((i for i, x in enumerate(held) if x is token), None)
            held.pop(held.index(token) if i is None else i)

    def fires(self, change: int) -> None:
        """A firing started (1), or ended with every token it puts down heard (-1)."""
        if self._later(lambda: self.fires(change)):
            return
        if change > 0:
            self._taking = False
        self._in_flight += change

    def at_rest(self, transitions: Iterable[TransitionSpec]) -> bool:
        """Nothing is in flight and nothing can fire, now or later, until a token
        comes from outside: timing only delays an enabled transition."""
        return (
            self._early is None
            and self._in_flight == 0
            and not self._taking
            and not any(self._may_fire(t) for t in transitions)
        )

    def _may_fire(self, t: TransitionSpec) -> bool:
        if not _enabled(t, self._counts.__getitem__):
            return False
        if t.match is None:
            return True
        # A join needs one name on every keyed input; no str, no name.
        need = {i.place.name: i.count if i.kind in ("exactly", "at_least") else 1 for i in t.inputs}
        common: set[str] | None = None
        for p, key in t.match.keys:
            held = Counter(n for x in self._tokens[p.name] if isinstance(n := key(x), str))
            names = {name for name, n in held.items() if n >= need.get(p.name, 1)}
            common = names if common is None else common & names
        return bool(common)


@dataclass
class OpenTurn(TurnScope):
    """One turn of a session's net: its invocation, node runs, answer and release.

    ``waiting`` from its open to its answer (its first ``eventOut`` token),
    ``draining`` until every node run counted against it has finished (they run
    inside its invocation, which must outlive them), then ``closed``. ``admits``
    once the next turn may start: at its release (``turn.release``), when it
    fails or is aborted, and, with no release place, when it closes.
    """

    number: int = 0
    phase: TurnPhase = "waiting"
    egress: HotStream[Any] = field(default_factory=HotStream)
    """This turn's ``eventOut`` answer and releases (:meth:`NetScope.route_answer`)."""
    running: int = 0
    firing: int = 0
    """Node firings the executor started against this turn and the egress tap has
    not seen end: their deposits are not in the marking yet."""
    injected: bool = False
    input: Any = field(default=None, repr=False)
    landed: bool = False
    """The tap heard this turn's input reach ``userIn``."""
    answer_routed: bool = False
    failing: bool = False
    """A transition failed while the turn waited: the failure ends it."""
    released: bool = False
    release_reported: bool = False
    forced: bool = False
    _wake: asyncio.Event | None = field(default=None, repr=False)

    @property
    def admits(self) -> bool:
        return self.released or self.forced


@dataclass
class NetScope(TurnScope):
    """The turns a session's blueprint net serves: one at a time, or overlapping.

    A turn waits for admission (:meth:`open_turn`) until the newest turn
    :attr:`OpenTurn.admits`. With no release place that is when it closes, so
    turns are served one at a time; with one, the next turn may open while
    the last one's tail still runs (ADR 0010). A node run counts against the
    newest turn that is not closed and runs in its invocation. A node
    transition that fires while no turn is open (a seeded one, a timed one
    after the answer) keeps its tokens in flight and runs in the next turn's
    invocation; if the session's net closes first, it fails. ``eventOut``
    tokens and releases go to the oldest turn that has injected and still
    lacks one.
    """

    turn: int = 0
    answered_by: list[tuple[str | None, Any]] = field(default_factory=list)
    """Each ``eventOut`` token of the open turns with the transition that put it
    there (None when no event named it), in order; the net's egress tap appends."""
    _turns: list[OpenTurn] = field(default_factory=list, repr=False)
    """Turns not yet both closed and admitting, oldest first."""
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    _deferred: list[tuple[str, cf.Future[OpenTurn]]] = field(default_factory=list, repr=False)
    _closed: bool = field(default=False, repr=False)
    _ended: bool = field(default=False, repr=False)
    _tickets: int = field(default=0, repr=False)
    _serving: int = field(default=0, repr=False)
    _abandoned: set[int] = field(default_factory=set, repr=False)
    _admission: asyncio.Event | None = field(default=None, repr=False)
    _admission_loop: asyncio.AbstractEventLoop | None = field(default=None, repr=False)
    nodes: frozenset[str] = field(default=frozenset(), repr=False)
    """The net's ``node:`` transitions (flat names), whose firings the tap counts."""
    starts: tuple[TransitionSpec, ...] = field(default=(), repr=False)
    """The untimed ``node:`` transitions without a ``match``: a turn whose runs
    are done stays open while the marking enables one (:meth:`drain`)."""
    transitions: tuple[TransitionSpec, ...] | None = field(default=None, repr=False)
    """Every transition, or None if a token from outside (an ``env:`` place other
    than ``userIn``) can still wake the net at rest (:meth:`rests_unanswered`)."""
    log: NetLog = field(default_factory=NetLog, repr=False)
    settle: Callable[[], Awaitable[Any]] | None = field(default=None, repr=False)
    """A snapshot of the session's net (``PetriRunner.snapshot``)."""
    _charged: dict[str, list[OpenTurn | None]] = field(default_factory=dict, repr=False)
    """Per node transition, the turn each firing the tap saw start counts against,
    in start order (None: no turn was open)."""
    _started: int = field(default=0, repr=False)
    _cancelled: dict[str, int] = field(default_factory=dict, repr=False)
    """Per transition, failures of node runs cancelled by their turn's abort
    that the runner's failure pump has not heard yet."""

    # -- admission (on the invocation's loop) ----------------------------------

    async def open_turn(self, net: str, ctx: Any, loop: asyncio.AbstractEventLoop) -> OpenTurn:
        """Wait for the newest turn to admit this one, in arrival order, then open it."""
        with self._lock:
            if any(t.loop is not loop and t.phase != "closed" for t in self._turns):
                raise NetRunError(
                    f"PetriNet {net!r} got a turn from a second event loop while a turn "
                    "is open; a session's net serves its turns on one loop"
                )
            ticket = self._tickets
            self._tickets += 1
        try:
            while True:
                with self._lock:
                    newest = self._turns[-1] if self._turns else None
                    if ticket == self._serving and (newest is None or newest.admits):
                        return self._open(ctx, loop)
                    if self._admission is None or self._admission_loop is not loop:
                        self._admission = asyncio.Event()
                        self._admission_loop = loop
                    wake = self._admission
                    wake.clear()
                await wake.wait()
        except BaseException:
            with self._lock:
                self._abandoned.add(ticket)
                self._skip_abandoned()
            self._wake_admission()
            raise

    def _open(self, ctx: Any, loop: asyncio.AbstractEventLoop) -> OpenTurn:
        """Open the next turn (lock held); release node runs that waited for one."""
        self._serving += 1
        self._skip_abandoned()
        self.turn += 1
        turn = OpenTurn(ctx=ctx, loop=loop, number=self.turn, _wake=asyncio.Event())
        if self._ended:
            turn.egress.complete()
        if not self._turns:
            self.answered_by.clear()
        self._turns.append(turn)
        waiting, self._deferred = self._deferred, []
        turn.running += len(waiting)
        for charged in self._charged.values():
            for i, t in enumerate(charged):
                if t is None:
                    charged[i] = turn
                    turn.firing += 1
        for _, fut in waiting:
            fut.set_result(turn)
        return turn

    def _skip_abandoned(self) -> None:
        while self._serving in self._abandoned:
            self._abandoned.discard(self._serving)
            self._serving += 1

    def _wake_admission(self) -> None:
        with self._lock:
            wake, loop = self._admission, self._admission_loop
        if wake is not None and loop is not None and not loop.is_closed():
            loop.call_soon_threadsafe(wake.set)

    def _wake(self, turn: OpenTurn) -> None:
        wake, loop = turn._wake, turn.loop
        if wake is not None and loop is not None and not loop.is_closed():
            loop.call_soon_threadsafe(wake.set)

    def injected(self, turn: OpenTurn, token: Any) -> None:
        """``turn``'s input is about to go onto ``userIn``: answers may be routed to it."""
        with self._lock:
            turn.injected = True
            turn.input = token

    # -- the egress tap (any thread) -------------------------------------------

    def route_answer(self, token: Any) -> None:
        """An ``eventOut`` token: the answer of the oldest turn still waiting for one.
        A partial event goes to that turn and leaves it waiting (NET-007)."""
        with self._lock:
            waiting = (t for t in self._turns if t.injected and t.phase == "waiting")
            turn = next((t for t in waiting if not t.answer_routed), None)
            if turn is not None and not (isinstance(token, Event) and token.partial):
                turn.answer_routed = True
        if turn is not None:
            turn.egress.publish(token)

    def token_added(self, place: str, token: Any) -> None:
        """A token on ``userIn`` is a turn's input, unless the net put it there."""
        with self._lock:
            self.log.added(place, token)
            if place != C.USER_IN.name:
                return
            for t in self._turns:
                if t.injected and not t.landed and t.input is token:
                    t.landed = True
                    t.input = None
                    return

    def token_removed(self, place: str, token: Any) -> None:
        with self._lock:
            self.log.removed(place, token)

    def firing(self, change: int) -> None:
        """Any transition's firing started (1) or ended (-1), its tokens heard."""
        with self._lock:
            self.log.fires(change)

    def started_at(self, marking: Mapping[str, Iterable[Any]]) -> None:
        """The marking the session's net began at."""
        with self._lock:
            self.log.start(marking)

    def route_release(self, item: Any) -> None:
        """A token on the release place: the release of the oldest turn not yet released."""
        with self._lock:
            turn = next((t for t in self._turns if t.injected and not t.released), None)
            if turn is None:
                return
            turn.released = True
            self._retire()
        turn.egress.publish(item)
        self._wake(turn)
        self._wake_admission()

    def ended(self) -> None:
        """The session's net completed: no turn gets an answer any more."""
        with self._lock:
            self._ended = True
            turns = list(self._turns)
            self._charged.clear()
            for t in turns:
                t.firing = 0
        for t in turns:
            t.egress.complete()
            self._wake(t)

    def started(self, transition: str) -> None:
        """A transition started (the tap, in the executor's order)."""
        with self._lock:
            self._started += 1
            if transition in self.nodes:
                turn = next((t for t in reversed(self._turns) if t.phase != "closed"), None)
                if turn is not None:
                    turn.firing += 1
                self._charged.setdefault(transition, []).append(turn)
            draining = [t for t in self._turns if t.phase == "draining"]
        for t in draining:
            self._wake(t)

    def finished(self, transition: str) -> None:
        """A node transition's firing ended (completed, failed or timed out)."""
        with self._lock:
            charged = self._charged.get(transition)
            if not charged:
                return
            turn = charged.pop(0)
            if turn is None:
                return
            turn.firing -= 1
            done = turn.firing == 0
        if done:
            self._wake(turn)

    def failed(self, transition: str) -> None:
        """A transition failed (the tap, in the executor's order). A run its own
        turn's abort cancelled ends no other turn (:meth:`failure_heard`)."""
        with self._lock:
            if self._cancelled.get(transition):
                return
            for t in self._turns:
                if t.injected and t.phase == "waiting":
                    t.failing = True

    async def rests_unanswered(self, turn: OpenTurn) -> bool:
        """Wait until the net is at rest and ``turn`` has no answer, which no
        later step can give it: ``True``. ``False`` once the turn is answered,
        fails or ends, or if tokens from outside could still move the net. A
        turn released without its answer waits on: the next turn's input may
        still bring it.

        Rest is read off the event log (:class:`NetLog`), not off a snapshot: a
        snapshot shows the marking ahead of the log, so it can be at rest after
        an answer the tap has yet to hear.
        """
        if self.transitions is None:
            return False
        wait, seen = 0.002, -1
        while True:
            with self._lock:
                if turn.phase != "waiting" or turn.answer_routed or turn.failing or self._ended:
                    return False
                if turn.landed and not turn.released and seen != self.log.heard:
                    seen = self.log.heard
                    if self.log.at_rest(self.transitions):
                        return True
            await asyncio.sleep(wait)
            wait = min(2 * wait, 0.25)

    # -- node runs ---------------------------------------------------------------

    def begin_node(self, transition: str) -> OpenTurn | cf.Future[OpenTurn]:
        """Count a node run in (any thread): the newest open turn, or a future of the next."""
        with self._lock:
            if self._closed:
                raise NetRunError(
                    f"transition {transition!r} fired while the session's net is closing"
                )
            for turn in reversed(self._turns):
                if turn.phase != "closed":
                    turn.running += 1
                    return turn
            fut: cf.Future[OpenTurn] = cf.Future()
            fut.set_running_or_notify_cancel()  # only withdraw() takes it back
            self._deferred.append((transition, fut))
            return fut

    def withdraw(self, waiting: cf.Future[OpenTurn]) -> None:
        """The firing that waited for a turn is over (its timeout, say): no node run
        comes of it, so the next turn does not wait for one."""
        with self._lock:
            kept = [d for d in self._deferred if d[1] is not waiting]
            if len(kept) < len(self._deferred):
                self._deferred = kept
                return
            if waiting.exception() is not None:
                return
            turn = waiting.result()  # opened just now, and it counts the run
            turn.running -= 1
            done = turn.running == 0
        if done:
            self._wake(turn)

    def run_node(self, turn: OpenTurn, coro: Coroutine[Any, Any, T]) -> cf.Future[T]:
        """Run ``coro`` (a node run) on ``turn``'s loop; count it out once it ends,
        or once it is cancelled before it ever started (a timeout on a busy loop)."""
        entered = never = False

        def count_out() -> None:
            with self._lock:
                turn.running -= 1
                done = turn.running == 0
            if done:
                self._wake(turn)

        async def run() -> T:
            nonlocal entered
            with self._lock:
                entered = not never
            if not entered:
                raise asyncio.CancelledError
            try:
                return await coro
            finally:
                count_out()

        def ended(_: cf.Future[T]) -> None:
            nonlocal never
            with self._lock:
                never = not entered
            if never:
                coro.close()
                count_out()

        fut: cf.Future[T] = turn.run(run())
        fut.add_done_callback(ended)
        return fut

    def record_failure(self, turn: OpenTurn, result: TurnResult) -> None:
        """A node failed: its turn fails, unless it has its answer already."""
        with self._lock:
            if turn.phase == "waiting":
                turn.result = result

    # -- the turn's end (on its loop) ------------------------------------------

    def answered(self, turn: OpenTurn) -> None:
        with self._lock:
            if turn.phase == "waiting":
                turn.phase = "draining"

    def report_release(self, turn: OpenTurn) -> None:
        with self._lock:
            turn.release_reported = True

    async def drain(self, turn: OpenTurn) -> AsyncIterator[None]:
        """Wait for ``turn``'s node runs; yield once for a release not yet reported.

        The runs are done once the tap has seen each firing end, its deposit
        made. A node transition that deposit enables starts in the same pass
        of the executor, and may follow the tap's event by a moment: while a
        snapshot of the marking enables one, the turn waits for it to start.
        """
        wake = turn._wake
        assert wake is not None
        checked = False
        while True:
            with self._lock:
                report = turn.released and not turn.release_reported
                idle = turn.running == 0 and turn.firing == 0
                if report:
                    turn.release_reported = True
                elif idle and (checked or self.settle is None):
                    return
                if not idle:
                    checked = False
                turn.phase = "draining"
                wake.clear()
                seen = self._started
            if report:
                yield
            elif not idle:
                await wake.wait()
            elif await self._enables_a_node():
                await self._started_since(seen, wake)
            else:
                checked = True

    async def _enables_a_node(self) -> bool:
        assert self.settle is not None
        try:
            snap = await self.settle()
        except Exception:  # the session's net is closed: nothing starts
            return False
        count = snap.marking.count
        return any(_enabled(t, count) for t in self.starts)

    async def _started_since(self, seen: int, wake: asyncio.Event) -> None:
        """Wait for a transition to start after ``seen``: the enabled one, or one
        that took its tokens. Bounded, in case neither ever comes."""
        loop = asyncio.get_running_loop()
        until = loop.time() + _START_GRACE_S
        while True:
            with self._lock:
                if self._started != seen:
                    return
                wake.clear()
            left = until - loop.time()
            if left <= 0:
                return
            try:
                await asyncio.wait_for(wake.wait(), left)
            except TimeoutError:
                return

    async def end(self, turn: OpenTurn, *, admit: bool, aborted: bool = False) -> None:
        """Close ``turn`` once its node runs finish; ``admit`` lets the next turn start.

        An ``aborted`` turn (failed, aborted or cancelled before its answer)
        cancels its node runs first: they run inside its invocation, which ADK
        has stopped serving, so they could wait on it forever. A run that does
        not end within :data:`_ABORT_DRAIN_S` of the cancel is left behind,
        with a warning, rather than holding the session.
        """
        if not aborted:
            async for _ in self.drain(turn):
                pass
        else:
            await self.abort_turn(turn)
        with self._lock:
            turn.phase = "closed"
            # The invocation is over: do not keep it (or its agent tree) alive.
            turn.ctx = None
            turn.forced = turn.forced or admit
            self._retire()
        self._wake_admission()

    def cancelled_run_fails(self, transition: str) -> None:
        """A node run of an aborted turn fails ``transition`` (any thread): the
        abort that cancelled it is that turn's end, so the failure ends none."""
        with self._lock:
            self._cancelled[transition] = self._cancelled.get(transition, 0) + 1

    def failure_heard(self, transition: str) -> bool:
        """The runner's failure hook (``runner.turn.FAILURE_HOOK``), before the
        failure's turn ends are signalled: ``False`` for a cancelled run's
        failure. Otherwise every open turn is marked aborted first, so a node
        run of it that ends after the aborts go out puts down no output (it
        would start a mounted agent's turn that nobody aborts)."""
        with self._lock:
            n = self._cancelled.get(transition, 0)
            if n:
                if n == 1:
                    del self._cancelled[transition]
                else:
                    self._cancelled[transition] = n - 1
                return False
            # Turns whose input went in (under the runner's _ORDER, as this
            # hook): one opened but not yet injected settles the failure first.
            turns = [t for t in self._turns if t.phase != "closed" and t.injected]
        for t in turns:
            t.abort()
        return True

    async def abort_turn(self, turn: OpenTurn) -> None:
        """Cancel ``turn``'s node runs and wait, bounded, until each has ended and
        its deposit (an error branch, or none) is in the marking. Done before the
        turn's aborts go out, so nothing of the turn lands after them."""
        turn.abort()

        async def drained() -> None:
            async for _ in self.drain(turn):
                pass

        try:
            await asyncio.wait_for(drained(), _ABORT_DRAIN_S)
        except TimeoutError:
            _log.warning(
                "turn %d: %d node run(s) did not end within %.0f s of the turn's "
                "abort; the session goes on without them",
                turn.number,
                turn.running,
                _ABORT_DRAIN_S,
            )

    def _retire(self) -> None:
        """Forget closed turns that admit (lock held): no answer, release or run is theirs."""
        self._turns = [t for t in self._turns if not (t.phase == "closed" and t.admits)]

    def close(self) -> None:
        """The session's net is draining: node runs still waiting for a turn fail."""
        with self._lock:
            self._closed = True
            waiting, self._deferred = self._deferred, []
        for transition, fut in waiting:
            fut.set_exception(
                NetRunError(
                    f"transition {transition!r} fired with no turn open, and the session's "
                    "net closed before another turn came to run its node"
                )
            )


# ----------------------------------------------------------------------------
#  The blueprint
# ----------------------------------------------------------------------------

ActionKind = Literal["move", "emit", "node"]


@dataclass(frozen=True, slots=True)
class Branch:
    """One outcome an action can choose: the places it marks."""

    label: str | None
    places: tuple[Place[Any], ...]


@dataclass(frozen=True)
class ActionPlan:
    """What a transition's action does, decided when the blueprint is parsed.

    * ``move`` -- consume the inputs; the single coloured value goes to every
      coloured output place, unit places are signalled;
    * ``emit`` -- as ``move``, with the value turned into an ``Event`` first;
    * ``node`` -- run :attr:`node` on the turn's invocation with the inputs'
      value, put its output on the chosen branch.

    A timeout branch is the executor's and never one the action chooses.
    """

    transition: str
    kind: ActionKind
    takes: tuple[In, ...]
    reads: tuple[Place[Any], ...]
    """Coloured read places: part of a node's input."""
    branches: tuple[Branch, ...]
    routes: Mapping[str, int] = field(default_factory=dict)
    default: int | None = None
    error: int | None = None
    node: Any = None
    author: str = ""
    witnesses: frozenset[str] = frozenset()
    """Inputs of count one a ``match:`` keys by ``self``, left out of the action's
    value: their token is just the join's name, which another matched input
    carries. When no other matched input does, the first of them stays in, so
    the value holds the name."""
    mints: tuple[tuple[str, tuple[str, ...]], ...] = ()
    """``mint:``: per output place, the field path the firing's fresh name goes
    into (``()``: the token is the name)."""
    keys: tuple[tuple[str, tuple[str, ...]], ...] = ()
    """``match:``: per matched input, the field path its token holds the name at."""
    relays: tuple[tuple[str, tuple[str, ...]], ...] = ()
    """``relay:``: per relay target, the field path its token holds the joined name at."""
    contract: tuple[tuple[str, str, tuple[str, ...]], ...] = ()
    """The relay contract (NU-051) a ``node:`` that takes a name keeps: per output
    place, name-carrying input and field path, the output token must hold there
    the name an input token held there. A run that breaks it fails as the node's
    error (:class:`RelayContractError`), so the ν proofs' assumption holds at run
    time. Set by :func:`parse_blueprint`, only where the names are declared."""

    def action(self, scope: NetScope, prefix: str = "") -> Action:
        """The action, for a blueprint mounted at ``prefix`` (``""``: the root)."""
        return _plan_action(self, scope, prefix)


@dataclass(frozen=True)
class Mount:
    """A mounted subnet: its places' names in the parent and its actions."""

    prefix: str
    places: Mapping[str, str]
    """Child place name -> parent place name (a bound port, or ``prefix/name``)."""
    actions: Callable[[Any, str], Mapping[str, Action]]
    """Per session (and the prefix the parent is mounted at): the child's actions
    under the child's own names."""
    asynchronous: tuple[str, ...] = ()
    """The child's transitions (parent names) whose actions do not fire in one step."""
    rest: tuple[str, ...] = ()
    """Unbound child places (parent names) where the child's turn leaves tokens."""
    net: str = ""
    """The child blueprint's name (``stock:<kind>`` for a stock subnet)."""
    node_transitions: tuple[str, ...] = ()
    """The child's ``node:`` transitions (parent names): a turn drains their runs."""
    child: Blueprint | None = field(default=None, compare=False, repr=False)
    """The child blueprint (``net:`` mounts; for drawing it)."""
    agent: str | None = None
    """The ``from:`` LlmAgent's name (stock mounts)."""

    def transition(self, name: str) -> str:
        return f"{self.prefix}/{name}"


EnvMode = tuple[Literal["arrivals", "bounded", "always"], int, int]
"""``(kind, min, max)``: ``arrivals`` uses both, ``bounded`` the max."""


@dataclass(frozen=True)
class ProofOptions:
    initial_marking: Mapping[str, int] | None = None
    environment: tuple[str, ...] | None = None
    mode: EnvMode | None = None
    sinks: tuple[str, ...] | None = None
    sinks_when: Mapping[str, tuple[str, ...]] | None = None
    assume_atomic_firing: bool | None = None
    assume_atomic_nodes: bool | None = None
    """The author's word that ``assume_atomic_firing`` is exact on a net with nodes."""
    budget_places: tuple[str, ...] | None = None
    """Places whose tokens bound the live names a net mints (libpetri's ``budget_places``,
    NU-040): a transition that takes one and puts down a name without taking one is
    read as minting it."""
    nu_max_classes: int | None = None
    """libpetri's class limit for the name-aware state-class graph (Route B)."""
    enumeration_max_classes: int | None = None
    """libpetri's class limit for the state-class enumeration, which libpetri runs only
    on a net without ``match:``, always or bounded environment places, or a deadline, exact
    or window timing (``verify`` reads a delay on a transition with inputs as immediate)."""

    def over(self, base: ProofOptions) -> ProofOptions:
        """These options, falling back to ``base`` key by key."""

        def pick(mine: Any, theirs: Any) -> Any:
            return mine if mine is not None else theirs

        return ProofOptions(
            pick(self.initial_marking, base.initial_marking),
            pick(self.environment, base.environment),
            pick(self.mode, base.mode),
            pick(self.sinks, base.sinks),
            pick(self.sinks_when, base.sinks_when),
            pick(self.assume_atomic_firing, base.assume_atomic_firing),
            pick(self.assume_atomic_nodes, base.assume_atomic_nodes),
            pick(self.budget_places, base.budget_places),
            pick(self.nu_max_classes, base.nu_max_classes),
            pick(self.enumeration_max_classes, base.enumeration_max_classes),
        )


ClaimKind = Literal[
    "deadlock_free",
    "place_bound",
    "unreachable",
    "mutual_exclusion",
    "joined_or_dead_lettered",
    "quiescent_count",
    "terminates_at_sink",
    "name_aligned",
    "quiescent_name_aligned",
]

_ALIGNMENT_CLAIMS = frozenset({"name_aligned", "quiescent_name_aligned"})
_FINAL_REST_CLAIMS = frozenset({"quiescent_count", "terminates_at_sink", "quiescent_name_aligned"})
_AT_REST_CLAIMS = _FINAL_REST_CLAIMS | {"deadlock_free", "joined_or_dead_lettered"}


@dataclass(frozen=True)
class Claim:
    kind: ClaimKind
    label: str
    places: tuple[str, ...] = ()
    bound: int = 0
    options: ProofOptions = field(default_factory=ProofOptions)
    count_range: tuple[int, int | None] | None = None
    waived_by: tuple[str, ...] = ()


ContractArrival = tuple[tuple[str, ...], int, int]
"""One ``contract.arrive`` group: ``(places, min, max)``; each arrival picks one place."""
ContractExpectation = tuple[str, tuple[str, ...], int, int | None]
"""One ``contract.expect`` entry: ``(label, places, min, max)``; ``None`` is unbounded."""


@dataclass(frozen=True)
class ContractClaim:
    """``contract:``, a native open-net contract proved on the net alone.

    ``arrive``/``expect`` are ``None`` when omitted (inferred from the ports) and ``()``
    when the author asks for none."""

    label: str
    arrive: tuple[ContractArrival, ...] | None = None
    expect: tuple[ContractExpectation, ...] | None = None
    max_classes: int | None = None
    smt: bool | None = None
    kind: Literal["contract"] = field(default="contract", init=False)


@dataclass(frozen=True)
class ProofPlan:
    claims: tuple[Claim | ContractClaim, ...] = ()
    options: ProofOptions = field(default_factory=ProofOptions)
    on_load: bool = False


@dataclass(frozen=True)
class Blueprint:
    """A parsed net: structure, actions, seeds, environment, mounts, proofs."""

    name: str
    spec: NetSpec
    seeds: Mapping[str, tuple[Any, ...]]
    """Tokens each place starts with (``turnPermit`` included when present)."""
    env: tuple[str, ...]
    """Environment places: ``userIn`` (when present) and ``env:``."""
    plans: Mapping[str, ActionPlan]
    mounts: tuple[Mount, ...] = ()
    proof: ProofPlan = field(default_factory=ProofPlan)
    source: str | None = None
    asynchronous: tuple[str, ...] = ()
    """Transitions whose action does not fire in one step: nodes, and the stock
    subnets' (which await a model or a tool)."""
    rest: tuple[str, ...] = ()
    """Where a turn leaves tokens: ``eventOut``, ``turnPermit``, the release
    place and each mounted subnet's unbound ones (the default ``deadlock_free``
    sinks)."""
    node_transitions: tuple[str, ...] = ()
    """``node:`` transitions, mounted ones included: the runs a turn drains
    before the next turn can start."""
    release: str | None = None
    """``turn.release``: the unit place whose token releases the turn (ADR 0010),
    or ``None``."""

    def initial_marking(self) -> dict[str, list[Any]]:
        return {p: list(ts) for p, ts in self.seeds.items()}

    def initial_counts(self) -> dict[str, int]:
        return {p: len(ts) for p, ts in self.seeds.items() if ts}

    def actions(self, scope: NetScope, prefix: str = "") -> dict[str, Action]:
        """Per-session bindings for every transition, mounted ones included.

        ``prefix``: where this blueprint is mounted (``""`` at the root). A
        function node mounted under a prefix runs under a name of its own
        (:func:`run_name`).
        """
        acts: dict[str, Action] = {t: plan.action(scope, prefix) for t, plan in self.plans.items()}
        for m in self.mounts:
            for name, act in m.actions(scope, f"{prefix}/{m.prefix}".strip("/")).items():
                acts[m.transition(name)] = _renamed(act, m.places)
        self.spec.check_bindings(acts)
        return acts


# ----------------------------------------------------------------------------
#  Parsing
# ----------------------------------------------------------------------------

CATALOG: dict[str, Place[Any]] = {
    p.name: p
    for p in (
        C.USER_IN,
        C.EVENT_OUT,
        C.TURN_PERMIT,
        C.TURN_ABORT,
        C.LLM_REQUEST,
        C.LLM_RESPONSE,
        C.TOOL_CALLS,
        C.TOOL_RESULTS,
        C.TRANSFER,
        C.LEGACY_SESSION_WRITE,
        C.END_INVOCATION,
    )
}
"""Places a blueprint may use without declaring them, with their catalog types."""

TYPE_ALIASES: dict[str, Any] = {
    "Void": VOID,
    "str": str,
    "int": int,
    "float": float,
    "bool": bool,
    "dict": dict,
    "list": list,
    "object": object,
    "Any": object,
    "Content": types.Content,
    "Event": Event,
    "LlmRequest": LlmRequest,
    "LlmResponse": LlmResponse,
    "ToolCalls": C.ToolCalls,
    "ToolResults": C.ToolResults,
    "TransferTarget": C.TransferTarget,
    "NodeError": NodeError,
}
"""Short type names a place may use instead of a dotted reference."""

TOP_KEYS = (
    "blueprint_version",
    "places",
    "transitions",
    "env",
    "ports",
    "subnets",
    "turn",
    "prove",
)
BLUEPRINT_VERSION = 1
"""The blueprint format version this release reads (``blueprint_version:``, default 1)."""
_TRANSITION_KEYS = (
    "in",
    "out",
    "read",
    "inhibit",
    "reset",
    "priority",
    "timing",
    "node",
    "action",
    "match",
    "relay",
    "mint",
)
_SELF = "self"
"""A ``match:``/``relay:`` key or a ``mint:`` target that is the token itself (a ``str`` place)."""
_STOCK = ("llm_agent", "llm_step", "tool_dispatch", "router")


def _suggest(word: str, choices: Iterable[str]) -> str | None:
    close = difflib.get_close_matches(word, list(choices), n=1)
    return f"did you mean {close[0]!r}?" if close else None


def _keys(path: str, d: Any, allowed: Sequence[str], what: str) -> Mapping[str, Any]:
    if d is None:
        return {}
    if not isinstance(d, Mapping):
        raise BlueprintError(path, f"{what} must be a mapping, got {type(d).__name__}")
    for k in d:
        if k not in allowed:
            hint = _suggest(str(k), allowed) or f"the allowed keys are {list(allowed)}"
            raise BlueprintError(f"{path}.{k}" if path else str(k), f"unknown key {k!r}", hint)
    return cast(Mapping[str, Any], d)


def _name(path: str, n: Any, what: str) -> str:
    if not isinstance(n, str) or not n:
        raise BlueprintError(path, f"{what} name must be a non-empty string, got {n!r}")
    if "/" in n:
        raise BlueprintError(
            path, f"{what} name {n!r} contains '/'", "'/' separates a subnet prefix; rename it"
        )
    return n


def _int(path: str, v: Any, *, minimum: int | None = None) -> int:
    if isinstance(v, bool) or not isinstance(v, int):
        raise BlueprintError(path, f"expected an integer, got {v!r}")
    if minimum is not None and v < minimum:
        raise BlueprintError(path, f"expected an integer >= {minimum}, got {v}")
    return v


def _str_list(path: str, v: Any) -> list[str]:
    if v is None:
        return []
    if isinstance(v, str):
        return [v]
    if not isinstance(v, list) or not all(isinstance(x, str) for x in v):
        raise BlueprintError(path, f"expected a place name or a list of place names, got {v!r}")
    return list(v)


def resolve_type(path: str, ref: Any, package: str | None) -> Any:
    """A place type: an alias, ``dotted.module.Name``, or ``.module.Name`` in the YAML's package."""
    from google.adk.agents.config_agent_utils import resolve_fully_qualified_name

    if ref is None:
        return VOID
    if not isinstance(ref, str) or not ref:
        raise BlueprintError(path, f"a type is a dotted name, got {ref!r}")
    if ref in TYPE_ALIASES:
        return TYPE_ALIASES[ref]
    name = ref
    if ref.startswith("."):
        if package is None:
            raise BlueprintError(
                path,
                f"leading-dot type {ref!r} needs the YAML file it is relative to",
                "write the fully qualified name (my_pkg.module.Name)",
            )
        name = package + ref
    if "." not in name:
        raise BlueprintError(
            path,
            f"unknown type {ref!r}",
            _suggest(ref, TYPE_ALIASES) or f"use one of {sorted(TYPE_ALIASES)} or a dotted name",
        )
    try:
        t = resolve_fully_qualified_name(name)
    except ValueError as err:
        raise BlueprintError(
            path, f"cannot import type {name!r} ({err.__cause__ or err})", None
        ) from err
    return t


def package_of(source: str | None) -> str | None:
    """The package a YAML file's leading-dot references resolve in (ADK's rule)."""
    if source is None:
        return None
    return os.path.basename(os.path.dirname(os.path.abspath(source)))


class _Places:
    """The places a blueprint knows, with where each was declared."""

    def __init__(self, net: str) -> None:
        self.net = net
        self.by_name: dict[str, Place[Any]] = {}

    def add(self, p: Place[Any], path: str) -> Place[Any]:
        prior = self.by_name.get(p.name)
        if prior is not None and prior.token_type is not p.token_type and prior != p:
            raise BlueprintError(
                path,
                f"place {p.name!r} is {prior.type_name} here and {p.type_name} where it is bound",
                "give both sides one type",
            )
        self.by_name.setdefault(p.name, p)
        return self.by_name[p.name]

    def get(self, path: str, name: Any) -> Place[Any]:
        if not isinstance(name, str):
            raise BlueprintError(path, f"expected a place name, got {name!r}")
        p = self.by_name.get(name)
        if p is None:
            p = CATALOG.get(name)
            if p is None:
                hint = _suggest(name, [*self.by_name, *CATALOG]) or "declare it under places:"
                raise BlueprintError(path, f"unknown place {name!r}", hint)
            self.by_name[name] = p
        return p


def parse_blueprint(
    name: str,
    data: Mapping[str, Any],
    *,
    nodes: Mapping[str, Any] | None = None,
    package: str | None = None,
    source: str | None = None,
) -> Blueprint:
    """Parse a blueprint mapping (the YAML keys :data:`TOP_KEYS`) into a :class:`Blueprint`.

    ``nodes`` are the ADK nodes transitions and subnets name, by node name (a
    child ``PetriNet`` among them can be mounted with ``subnets: {x: {net:
    name}}``). ``package`` resolves leading-dot type references; ``source``
    (the YAML path) only labels errors. Raises :class:`BlueprintError`.
    """
    try:
        return _parse(name, data, dict(nodes or {}), package, source)
    except BlueprintError as err:
        raise err.with_source(source) from None


def _parse(
    name: str,
    data: Mapping[str, Any],
    nodes: dict[str, Any],
    package: str | None,
    source: str | None,
) -> Blueprint:
    data = _keys("", data, TOP_KEYS, "a blueprint")
    _version(data.get("blueprint_version", BLUEPRINT_VERSION))
    _no_blocked_keys("", data)
    places = _Places(name)
    seeds: dict[str, tuple[Any, ...]] = {}

    # -- places ------------------------------------------------------------
    raw_places = _keys("places", data.get("places"), _AnyKeys(), "places")
    for pname, decl in raw_places.items():
        path = f"places.{pname}"
        _name(path, pname, "place")
        decl = _keys(path, decl, ("type", "seed"), f"place {pname!r}")
        t = resolve_type(f"{path}.type", decl.get("type"), package) if "type" in decl else VOID
        p = places.add(Place(pname, t), path)
        if "seed" in decl:
            seeds[pname] = _seed(f"{path}.seed", p, decl["seed"])

    # -- subnets -----------------------------------------------------------
    mounts: list[Mount] = []
    mounted_specs: list[NetSpec] = []
    env: list[str] = []
    raw_subnets = _keys("subnets", data.get("subnets"), _AnyKeys(), "subnets")
    # A net that puts down its own turnAbort (a transition of its own, or a
    # mount's out-port bound to it), or hands it to a parent through a port,
    # aborts its mounts through it, as in 1.0: their turnAbort fuses with it.
    own_abort = (
        _outputs_to(data.get("transitions"), C.TURN_ABORT.name)
        or _binds_to(raw_subnets, nodes, C.TURN_ABORT.name)
        or _port_on(data.get("ports"), C.TURN_ABORT.name)
    )
    for inst, decl in raw_subnets.items():
        path = f"subnets.{inst}"
        _name(path, inst, "subnet instance")
        mount, spec, child_seeds, child_env = _mount(
            path, inst, decl, nodes, places, own_abort=own_abort
        )
        mounts.append(mount)
        env.extend(child_env)
        mounted_specs.append(spec)
        for p, ts in child_seeds.items():
            seeds[p] = ts
        for p in spec.places:
            places.by_name.setdefault(p.name, p)
    if seeds.get(C.EVENT_OUT.name):
        raise BlueprintError(
            f"places.{C.EVENT_OUT.name}.seed",
            "eventOut cannot be seeded: a turn's answer is a token the net puts there, "
            "and a seed is never sent",
            "seed a place of your own and answer from it in a transition",
        )

    # -- transitions -------------------------------------------------------
    raw_ts = _keys("transitions", data.get("transitions"), _AnyKeys(), "transitions")
    own: list[TransitionSpec] = []
    plans: dict[str, ActionPlan] = {}
    for tname, decl in raw_ts.items():
        path = f"transitions.{tname}"
        _name(path, tname, "transition")
        t, plan = _transition(path, tname, decl, places, nodes, name)
        own.append(t)
        plans[tname] = plan
    if not own and not mounts:
        raise BlueprintError("transitions", "a net needs at least one transition or subnet")
    for m in mounts:
        # The drawing titles a collapsed subnet by its prefix, as it titles a
        # place or transition by its name; one name may not mean both.
        clash = (
            "place" if m.prefix in places.by_name else "transition" if m.prefix in plans else None
        )
        if clash is not None:
            raise BlueprintError(
                f"subnets.{m.prefix}",
                f"subnet instance {m.prefix!r} has the name of a {clash}",
                "rename the instance or the " + clash,
            )

    # -- env -----------------------------------------------------------------
    for i, pn in enumerate(_list("env", data.get("env"))):
        p = places.get(f"env[{i}]", pn)
        if p.name not in env:
            env.append(p.name)

    # -- the spec ----------------------------------------------------------
    declared = [places.by_name[n] for n in raw_places]
    try:
        spec = NetSpec.compose(name, *own, *mounted_specs, extra_places=declared)
    except (TypeError, ValueError) as err:
        raise BlueprintError("transitions", str(err), "give each place one type") from err
    for t in spec.transitions:
        if t.name in plans or any(t.name.startswith(m.prefix + "/") for m in mounts):
            continue
        raise BlueprintError(f"transitions.{t.name}", "transition without an action plan")
    if spec.has_place(C.USER_IN) and C.USER_IN.name not in env:
        env.insert(0, C.USER_IN.name)

    # -- ports ---------------------------------------------------------------
    ports = _ports(data.get("ports"), spec, places)
    spec = NetSpec(spec.name, spec.transitions, spec.extra_places, ports, spec.membership)
    _libpetri_builds(spec)

    if spec.has_place(C.TURN_PERMIT) and C.TURN_PERMIT.name not in seeds:
        seeds[C.TURN_PERMIT.name] = (None,)
    node_transitions = (
        *(t for t, plan in plans.items() if plan.kind == "node"),
        *(t for m in mounts for t in m.node_transitions),
    )
    asynchronous = (
        *(t for t, plan in plans.items() if plan.kind == "node"),
        *(t for m in mounts for t in m.asynchronous),
    )
    release = _release(data.get("turn"), spec, env, seeds)
    rest = (
        *(p.name for p in (C.EVENT_OUT, C.TURN_PERMIT) if spec.has_place(p)),
        *((release,) if release is not None else ()),
        *(p for m in mounts for p in m.rest),
    )
    proof = _proof(data.get("prove"), spec, tuple(env), asynchronous, mounts)
    bp = Blueprint(
        name=name,
        spec=spec,
        seeds=seeds,
        env=tuple(env),
        plans=plans,
        mounts=tuple(mounts),
        proof=proof,
        source=source,
        asynchronous=asynchronous,
        rest=tuple(dict.fromkeys(rest)),
        node_transitions=node_transitions,
        release=release,
    )
    from .proofs import _validate_alignment, relay_contract

    contract = relay_contract(bp)
    if contract:
        plans = {t: replace(p, contract=contract.get(t, ())) for t, p in bp.plans.items()}
        bp = replace(bp, plans=plans)
    _validate_alignment(bp)
    if any(isinstance(c, ContractClaim) for c in bp.proof.claims):
        from .proofs import _contract_boundary

        for i, c in enumerate(bp.proof.claims):
            if isinstance(c, ContractClaim):
                _contract_boundary(bp, c, f"prove.claims[{i}].contract")
    return bp


def _libpetri_builds(spec: NetSpec) -> None:
    """libpetri's build-time checks (an ambiguous xor, a timeout's child, an input
    and a read arc on one place), at load rather than at the session's first turn.
    A mounted subnet's transitions are in ``spec`` with host places already."""
    import libpetri as lp

    for t in spec.transitions:
        try:
            t.build(None)
        except lp.StructureError as err:
            raise BlueprintError(f"transitions.{t.name}", str(err)) from err


def _version(v: Any) -> None:
    if isinstance(v, bool) or not isinstance(v, int) or v != BLUEPRINT_VERSION:
        raise BlueprintError(
            "blueprint_version",
            f"unsupported blueprint_version {v!r}",
            f"this adk-libpetri reads blueprint_version {BLUEPRINT_VERSION}; write "
            f"{BLUEPRINT_VERSION}, or upgrade adk-libpetri for a newer format",
        )


def _release(raw: Any, spec: NetSpec, env: Sequence[str], seeds: Mapping[str, Any]) -> str | None:
    """``turn.release``: a unit place some transition marks and none tests."""
    d = _keys("turn", raw, ("release",), "turn")
    if "release" not in d:
        return None
    path = "turn.release"
    name = d["release"]
    p = spec.place_named(name) if isinstance(name, str) else None
    if p is None:
        raise BlueprintError(
            path, f"{name!r} is not a place of the net", "name a declared unit place"
        )
    if name in (C.USER_IN.name, C.EVENT_OUT.name) or name in env or name in seeds:
        raise BlueprintError(
            path,
            f"{name!r} cannot release the turn: it is userIn, eventOut, an env: place "
            "or a seeded place",
            "declare a unit place of its own, e.g. turnReleased: {}",
        )
    if not p.is_unit:
        raise BlueprintError(path, f"{name!r} has type {p.type_name}", f"declare {name}: {{}}")
    for t in spec.transitions:
        tests = (
            [("in", i.place) for i in t.inputs]
            + [("read", q) for q in t.reads]
            + [("inhibit", q) for q in t.inhibitors]
            + [("reset", q) for q in t.resets]
        )
        for key, q in tests:
            if q.name == name:
                raise BlueprintError(
                    f"transitions.{t.name}.{key}",
                    f"{name!r} releases the turn and keeps every release: no transition "
                    "may consume, read, inhibit or reset it",
                    "mark a place of your own next to it and test that",
                )
    if not any(q.name == name for t in spec.transitions if t.output for q in _out_places(t.output)):
        raise BlueprintError(
            path, f"no transition puts a token on {name!r}, so no turn would be released"
        )
    return name


_BLOCKED_KEYS = frozenset({"args"})
"""Keys ADK's web UI refuses anywhere in an agent YAML (``config_agent_utils``)."""


def _no_blocked_keys(path: str, v: Any) -> None:
    """``adk web`` refuses a file with a key named ``args`` at any depth: so do we."""
    if isinstance(v, Mapping):
        for k, child in cast(Mapping[Any, Any], v).items():
            where = f"{path}.{k}" if path else str(k)
            if k in _BLOCKED_KEYS:
                raise BlueprintError(
                    where,
                    f"ADK's web UI refuses any YAML key named {k!r}, so adk web would not "
                    "load this file",
                    f"rename {k!r} (a place, transition, port, subnet or route label)",
                )
            _no_blocked_keys(where, child)
    elif isinstance(v, list):
        for i, child in enumerate(cast(list[Any], v)):
            _no_blocked_keys(f"{path}[{i}]", child)


class _AnyKeys(tuple[str, ...]):
    """``allowed`` for a mapping whose keys are names (every key is allowed)."""

    def __contains__(self, _: object) -> bool:
        return True


def _list(path: str, v: Any) -> list[Any]:
    if v is None:
        return []
    if not isinstance(v, list):
        raise BlueprintError(path, f"expected a list, got {v!r}")
    return v


def _seed(path: str, p: Place[Any], v: Any) -> tuple[Any, ...]:
    if p.is_unit:
        return (None,) * _int(path, v, minimum=0)
    if not isinstance(v, list):
        raise BlueprintError(
            path,
            f"place {p.name!r} is coloured ({p.type_name}): its seed lists the tokens",
            "write seed: [value, ...], or make it a unit place to seed a count",
        )
    return tuple(v)


# -- arcs ---------------------------------------------------------------------


def _in(path: str, item: Any, places: _Places) -> In:
    if isinstance(item, str):
        return one(places.get(path, item))
    d = _keys(path, item, ("place", "count", "at_least", "all"), "an input arc")
    if "place" not in d:
        raise BlueprintError(path, "an input arc needs 'place'", "write {place: p, count: n}")
    p = places.get(f"{path}.place", d["place"])
    forms = [k for k in ("count", "at_least", "all") if k in d]
    if len(forms) > 1:
        raise BlueprintError(path, f"an input arc takes one of count, at_least, all; got {forms}")
    if not forms:
        return one(p)
    form = forms[0]
    if form == "all":
        if d["all"] is not True:
            raise BlueprintError(f"{path}.all", "write all: true")
        return _all_tokens(p)
    n = _int(f"{path}.{form}", d[form], minimum=1)
    if form == "count":
        return one(p) if n == 1 else exactly(n, p)
    return at_least(n, p)


def _out(path: str, v: Any, places: _Places) -> tuple[Out, tuple[str | None, ...] | None]:
    """The output tree, and the top-level xor's labels (``None`` if not an xor)."""
    if isinstance(v, str):
        return OutPlace(places.get(path, v)), None
    if not isinstance(v, Mapping) or len(v) == 0:
        raise BlueprintError(
            path,
            f"an output is a place, {{and: [...]}}, {{xor: ...}} or {{timeout: ms, child: ...}}, "
            f"got {v!r}",
            f"to mark several places write {{and: [{', '.join(map(str, cast(list[Any], v)))}]}}"
            if isinstance(v, list)
            else None,
        )
    v = cast(Mapping[str, Any], v)
    if "timeout" in v:
        d = _keys(path, v, ("timeout", "child"), "a timeout output")
        if "child" not in d:
            raise BlueprintError(path, "a timeout output needs 'child'")
        ms = _int(f"{path}.timeout", d["timeout"], minimum=1)
        child, inner = _out(f"{path}.child", d["child"], places)
        if inner is not None:
            raise BlueprintError(
                f"{path}.child",
                "a timeout's child cannot be an xor",
                "put the xor at the top: {xor: [done, {timeout: ms, child: late}]}",
            )
        return Timeout(ms, child), None
    if len(v) != 1:
        raise BlueprintError(path, f"an output has one key (and, xor, timeout), got {list(v)}")
    ((key, body),) = v.items()
    if key == "and":
        items = _list(f"{path}.and", body)
        if not items:
            raise BlueprintError(f"{path}.and", "an and needs at least one output")
        return And(tuple(_out(f"{path}.and[{i}]", c, places)[0] for i, c in enumerate(items))), None
    if key == "xor":
        if isinstance(body, Mapping):
            labelled = cast(Mapping[str, Any], body)
            if len(labelled) < 2:
                raise BlueprintError(f"{path}.xor", "an xor needs at least two branches")
            children: list[Out] = []
            labels: list[str | None] = []
            for label, c in labelled.items():
                if not isinstance(label, str):
                    raise BlueprintError(f"{path}.xor", f"route label {label!r} is not a string")
                child, _ = _out(f"{path}.xor.{label}", c, places)
                children.append(child)
                labels.append(label)
            return Xor(tuple(children)), tuple(labels)
        items = _list(f"{path}.xor", body)
        if len(items) < 2:
            raise BlueprintError(f"{path}.xor", "an xor needs at least two branches")
        children = []
        list_labels: list[str | None] = []
        for i, c in enumerate(items):
            child, _ = _out(f"{path}.xor[{i}]", c, places)
            children.append(child)
            list_labels.append(child.place.name if isinstance(child, OutPlace) else None)
        return Xor(tuple(children)), tuple(list_labels)
    raise BlueprintError(
        f"{path}.{key}", f"unknown output form {key!r}", _suggest(key, ("and", "xor", "timeout"))
    )


def _timing(path: str, v: Any) -> Timing:
    if v is None or v == "immediate":
        return Timing("immediate")
    d = _keys(path, v, ("delayed", "deadline", "exact", "window"), "a timing")
    if len(d) != 1:
        raise BlueprintError(path, "a timing has one key: delayed, deadline, exact or window")
    ((kind, ms),) = d.items()
    if kind == "window":
        if not (isinstance(ms, list) and len(ms) == 2):
            raise BlueprintError(f"{path}.window", "write window: [earliest_ms, latest_ms]")
        a = _int(f"{path}.window[0]", ms[0], minimum=0)
        b = _int(f"{path}.window[1]", ms[1], minimum=0)
        if b < a:
            raise BlueprintError(f"{path}.window", f"latest {b} is before earliest {a}")
        return window(a, b)
    n = _int(f"{path}.{kind}", ms, minimum=0)
    return {"delayed": delayed, "deadline": deadline, "exact": exact}[kind](n)


# -- transitions and their actions --------------------------------------------


def _places_of(o: Out) -> list[Place[Any]]:
    match o:
        case OutPlace(p):
            return [p]
        case And(cs) | Xor(cs):
            return [p for c in cs for p in _places_of(c)]
        case Timeout(_, c):
            return _places_of(c)
        case _Forward(_, b):
            return [b]


def _branch_places(path: str, o: Out) -> tuple[Place[Any], ...]:
    """The places an action marks when it takes ``o``: and/timeout are transparent."""
    match o:
        case OutPlace(p):
            return (p,)
        case And(cs):
            return tuple(p for i, c in enumerate(cs) for p in _branch_places(f"{path}.and[{i}]", c))
        case Timeout(_, c):
            return _branch_places(f"{path}.child", c)
        case Xor():
            raise BlueprintError(
                path,
                "a nested xor: nothing chooses its branch",
                "put the choice at the top of out, as {xor: {label: out}}",
            )
        case _Forward(_, b):
            return (b,)


def _accepts(dst: Place[Any], src: Any) -> bool:
    t = dst.token_type
    if t is object or t is src or t == src:
        return True
    return isinstance(t, type) and isinstance(src, type) and issubclass(src, t)


def _transition(
    path: str,
    tname: str,
    decl: Any,
    places: _Places,
    nodes: Mapping[str, Any],
    net: str,
) -> tuple[TransitionSpec, ActionPlan]:
    d = _keys(path, decl, _TRANSITION_KEYS, f"transition {tname!r}")
    raw_in = d.get("in")
    in_items = [raw_in] if isinstance(raw_in, str | Mapping) else _list(f"{path}.in", raw_in)
    inputs = tuple(_in(f"{path}.in[{i}]", x, places) for i, x in enumerate(in_items))
    output: Out | None = None
    labels: tuple[str | None, ...] | None = None
    if d.get("out") is not None:
        output, labels = _out(f"{path}.out", d["out"], places)
    reads = tuple(
        places.get(f"{path}.read[{i}]", n)
        for i, n in enumerate(_str_list(f"{path}.read", d.get("read")))
    )
    inhibitors = tuple(
        places.get(f"{path}.inhibit[{i}]", n)
        for i, n in enumerate(_str_list(f"{path}.inhibit", d.get("inhibit")))
    )
    resets = tuple(
        places.get(f"{path}.reset[{i}]", n)
        for i, n in enumerate(_str_list(f"{path}.reset", d.get("reset")))
    )
    priority = _int(f"{path}.priority", d["priority"]) if "priority" in d else 0
    timing = _timing(f"{path}.timing", d.get("timing"))
    if not inputs and timing.kind == "immediate":
        raise BlueprintError(
            f"{path}.in",
            "a transition with no input arc is always enabled and fires without end",
            "give it an input place",
        )
    egress = C.EVENT_OUT.name
    for key, ps in (("in", [i.place for i in inputs]), ("read", reads), ("inhibit", inhibitors)):
        if any(p.name == egress for p in ps):
            raise BlueprintError(
                f"{path}.{key}",
                "eventOut is the turn's answer, taken by the turn: no transition may consume, "
                "read or inhibit it (the proofs take each answer when the next turn starts, "
                "and an arc on it would see the answers of earlier turns)",
                "mark a place of your own next to eventOut, {and: [eventOut, answered]}, "
                "reset it when the turn starts, and test that",
            )
    join = _match(path, d, inputs, reads, output)
    spec = TransitionSpec(
        tname, inputs, output, reads, inhibitors, resets, priority, timing, join.match
    )
    plan = _plan(path, spec, labels, d, nodes, net, join)
    return spec, plan


# -- names: match, relay, mint ---------------------------------------------------


@dataclass(frozen=True)
class _Unresolved:
    """A field annotation that does not resolve at run time (a ``TYPE_CHECKING`` import)."""

    annotation: str
    error: str


def _fields_of(t: Any) -> dict[str, Any] | None:
    """A token type's fields and their types (a dataclass's or a pydantic model's), or ``None``."""
    from pydantic import BaseModel

    if isinstance(t, type) and is_dataclass(t):
        try:
            hints = get_type_hints(t)
        except Exception:  # one annotation does not resolve: resolve each field on its own
            return {f.name: _field_hint(t, f.name, f.type) for f in dataclass_fields(t)}
        return {f.name: hints.get(f.name, f.type) for f in dataclass_fields(t)}
    if isinstance(t, type) and issubclass(t, BaseModel):
        return {n: f.annotation for n, f in t.model_fields.items()}
    return None


def _field_hint(t: type, name: str, hint: Any) -> Any:
    """Field ``name``'s type, resolved in the module of the class that annotates it."""
    if not isinstance(hint, str):
        return hint
    owner = next((c for c in t.__mro__ if name in inspect.get_annotations(c)), t)
    probe = type(owner.__name__, (), {"__annotations__": {name: hint}})
    probe.__module__ = owner.__module__
    try:
        return get_type_hints(probe, localns=dict(vars(owner)))[name]
    except Exception as err:
        return _Unresolved(hint, f"{type(err).__name__}: {err}")


def _is_str(hint: Any, mint: bool = False) -> bool:
    """A name's type: ``str``, a str subclass (a ``StrEnum``), a ``Literal`` of strs, a
    ``NewType`` of one, or one of these ``| None`` (a ``None`` has no name: it never joins).

    ``mint``: a type the plain ``str`` of ``ctx.fresh_name()`` is, ``str`` or a
    ``NewType`` of it.
    """
    if get_origin(hint) in (Union, UnionType):
        args = [a for a in get_args(hint) if a is not type(None)]
        return bool(args) and all(_is_str(a, mint) for a in args)
    supertype = getattr(hint, "__supertype__", None)
    if supertype is not None:
        return _is_str(supertype, mint)
    if mint:
        return hint is str
    if get_origin(hint) is Literal:
        return all(isinstance(a, str) for a in get_args(hint))
    return isinstance(hint, type) and issubclass(hint, str)


def _not_a_mint(hint: Any) -> str | None:
    """Why a mint cannot write a plain ``str`` into a field or place of type ``hint``."""
    if _is_str(hint, mint=True):
        return None
    return f"a mint writes the plain str of ctx.fresh_name(), which is no {_type_label(hint)}"


def _field_path(
    path: str, p: Place[Any], raw: Any, what: str, mint: bool = False
) -> tuple[str, ...]:
    """Where a token of ``p`` holds its name: a ``str`` field path, ``()`` for ``self``.

    ``mint``: the path a mint writes, so each field on it must be one a copy can set.
    """
    if p.is_unit:
        raise BlueprintError(
            path,
            f"{what} {p.name!r} is a unit place: its tokens carry no name",
            "make it a str place, or give it a type with a str field",
        )
    if not isinstance(raw, str) or not raw:
        raise BlueprintError(path, f"expected a field path or {_SELF!r}, got {raw!r}")
    if raw == _SELF:
        if not _is_str(p.token_type):
            raise BlueprintError(
                path,
                f"place {p.name!r} takes {p.type_name}, so its token itself is no name",
                f"name a str field of {p.type_name} (field or field.sub), "
                f"or make {p.name} a str place",
            )
        if mint and (why := _not_a_mint(p.token_type)):
            raise BlueprintError(
                path,
                f"place {p.name!r} takes {p.type_name}: {why}",
                f"make {p.name} a str place, or mint into a str field of its token",
            )
        return ()
    t: Any = p.token_type
    parts = tuple(raw.split("."))
    for i, part in enumerate(parts):
        at = ".".join((p.name, *parts[:i]))
        if (inner := _unless_none(t)) is not t:
            if mint:
                raise BlueprintError(
                    path,
                    f"{at} is {_type_label(t)}: a mint cannot write into a None",
                    "make the field required, or mint into another one",
                )
            t = inner  # a None on the way has no name: that token never joins (NU-020)
        fields = _fields_of(t)
        if fields is None:
            raise BlueprintError(
                path,
                f"{at} is {_type_label(t)}, which has no fields",
                f"name a field of a dataclass or pydantic type, or {_SELF} on a str place",
            )
        if part not in fields:
            raise BlueprintError(
                path,
                f"{_type_label(t)} has no field {part!r}",
                _suggest(part, fields) or f"its fields are {sorted(fields)}",
            )
        owner, t = t, fields[part]
        if isinstance(t, _Unresolved):
            raise BlueprintError(
                path,
                f"field {part!r} of {_type_label(owner)} is annotated {t.annotation!r}, "
                f"which does not resolve ({t.error})",
                "import the type at module level, not under TYPE_CHECKING",
            )
        if mint and isinstance(owner, type) and is_dataclass(owner):
            _check_replaceable(path, owner, part)
    if not _is_str(t):
        raise BlueprintError(
            path,
            f"field {raw!r} of {p.type_name} is {_type_label(t)}, not str",
            "a name is a str: name a str field",
        )
    if mint and (why := _not_a_mint(t)):
        raise BlueprintError(
            path,
            f"field {raw!r} of {p.type_name} is {_type_label(t)}: {why}",
            "mint into a str field (or a NewType of str)",
        )
    return parts


def _unless_none(t: Any) -> Any:
    """``X`` for ``X | None``, else ``t``."""
    if get_origin(t) in (Union, UnionType):
        args = [a for a in get_args(t) if a is not type(None)]
        if len(args) == 1:
            return args[0]
    return t


def _check_replaceable(path: str, owner: type, part: str) -> None:
    """A mint copies ``owner`` with ``dataclasses.replace``, which must set ``part``
    and can pass no InitVar: one without a default fails every copy."""
    fs = {f.name: f for f in dataclass_fields(owner)}
    if not fs[part].init:
        raise BlueprintError(
            path,
            f"field {part!r} of {_type_label(owner)} is init=False, so a mint cannot set it",
            "mint into a field the constructor takes, or drop its init=False",
        )
    for n, prm in inspect.signature(owner).parameters.items():
        if n not in fs and prm.default is prm.empty:
            raise BlueprintError(
                path,
                f"{_type_label(owner)} takes InitVar {n!r} with no default, so a mint "
                "cannot copy it",
                "give the InitVar a default, or mint into a type without one",
            )


def _projection(fields: tuple[str, ...]) -> Callable[[Any], Any]:
    """A token's name: itself, or the value at ``fields`` (anything not a str has no name)."""

    def key(v: Any) -> Any:
        for f in fields:
            v = getattr(v, f, None)
        return v

    return key


@dataclass(frozen=True)
class _Join:
    """A transition's ``match:`` and ``relay:``, with the field paths :func:`_plan` checks."""

    match: Match | None = None
    keys: Mapping[str, tuple[str, ...]] = field(default_factory=dict[str, tuple[str, ...]])
    """Per matched input, where its token holds the name (``()``: ``self``)."""
    relays: Mapping[str, tuple[str, ...]] = field(default_factory=dict[str, tuple[str, ...]])
    """Per relay target, where its token holds the joined name."""
    witnesses: frozenset[str] = frozenset()
    """See :attr:`ActionPlan.witnesses`."""


def _timeout_places(o: Out | None) -> set[str]:
    """The places a timeout of ``o`` marks (with a unit token: it has no name)."""
    match o:
        case Timeout(_, c):
            return {p.name for p in _places_of(c)}
        case And(cs) | Xor(cs):
            return {p for c in cs for p in _timeout_places(c)}
        case _:
            return set()


def _match(
    path: str,
    d: Mapping[str, Any],
    inputs: tuple[In, ...],
    reads: tuple[Place[Any], ...],
    output: Out | None,
) -> _Join:
    """``match:`` and ``relay:``, and the inputs left out of the action's value (witnesses)."""
    if "match" not in d:
        if "relay" in d:
            raise BlueprintError(
                f"{path}.relay",
                "a relay declares where an output carries the name a match joined, and this "
                "transition has no match",
                "add match: {place: field, ...} over its inputs, or drop relay:",
            )
        return _Join()
    mpath = f"{path}.match"
    raw = d["match"]
    if not isinstance(raw, Mapping) or len(cast(Mapping[Any, Any], raw)) < 2:
        raise BlueprintError(
            mpath,
            f"a match keys at least two input places, each by where its token holds the "
            f"name, got {raw!r}",
            "write match: {work: turn, waiting: self}",
        )
    by_name = {i.place.name: i for i in inputs}
    keys: list[tuple[Place[Any], Callable[[Any], Any]]] = []
    paths: dict[str, tuple[str, ...]] = {}
    for pname, f in cast(Mapping[Any, Any], raw).items():
        where = f"{mpath}.{pname}"
        arc = by_name.get(pname)
        if arc is None:
            if any(p.name == pname for p in reads):
                hint = (
                    "libpetri joins only tokens the transition consumes (NU-020): "
                    "make it an in: arc"
                )
            else:
                hint = _suggest(str(pname), by_name) or f"key its inputs {sorted(by_name)}"
            raise BlueprintError(where, f"{pname!r} is not an input place of the transition", hint)
        paths[arc.place.name] = _field_path(where, arc.place, f, "match key")
        keys.append((arc.place, _projection(paths[arc.place.name])))
    # A self input of count one holds just the name. Another matched input carries
    # it, so the action's value leaves it out; with none, the first one stays.
    selves = [i.place.name for i in inputs if paths.get(i.place.name) == () and i.kind == "one"]
    witnesses = selves if any(n not in selves for n in paths) else selves[1:]
    relay: list[tuple[Place[Any], Callable[[Any], Any]]] = []
    relays: dict[str, tuple[str, ...]] = {}
    if "relay" in d:
        rpath = f"{path}.relay"
        rraw = d["relay"]
        if not isinstance(rraw, Mapping) or not rraw:
            raise BlueprintError(
                rpath,
                f"a relay maps output places to where their token holds the joined name, "
                f"got {rraw!r}",
                "write relay: {refund: turn}",
            )
        outs = {p.name: p for p in (_places_of(output) if output is not None else [])}
        timed = _timeout_places(output)
        for pname, f in cast(Mapping[Any, Any], rraw).items():
            where = f"{rpath}.{pname}"
            p = outs.get(pname)
            if p is None:
                raise BlueprintError(
                    where,
                    f"{pname!r} is not an output place of the transition",
                    _suggest(str(pname), outs) or f"relay to one of its outputs {sorted(outs)}",
                )
            if pname in timed:
                raise BlueprintError(
                    where,
                    f"the transition's timeout marks {pname!r} with a token that has no name, "
                    "so every firing that times out fails the relay (NU-054)",
                    "relay to a place only the action marks",
                )
            relays[pname] = _field_path(where, p, f, "relay target")
            relay.append((p, _projection(relays[pname])))
    return _Join(Match(tuple(keys), tuple(relay)), paths, relays, frozenset(witnesses))


def _mints(
    path: str,
    raw: Any,
    branches: Sequence[Branch],
    output: Out | None,
    relays: Mapping[str, tuple[str, ...]],
) -> tuple[tuple[str, tuple[str, ...]], ...]:
    """``mint:``: ``place`` (a str place: the token is the name) or ``place.field``."""
    items = [raw] if isinstance(raw, str) else raw
    if not isinstance(items, list) or not items or not all(isinstance(x, str) for x in items):
        raise BlueprintError(
            path,
            f"mint lists the output places a fresh name goes into, got {raw!r}",
            "write mint: [waiting, work.turn]",
        )
    marked = {p.name: p for b in branches for p in b.places}
    outs = {p.name for p in (_places_of(output) if output is not None else [])}
    mints: dict[str, tuple[str, ...]] = {}
    for i, item in enumerate(cast(list[str], items)):
        where = f"{path}[{i}]"
        pname, sep, rest = (item, "", "") if item in marked else item.partition(".")
        if sep and rest in ("", _SELF):
            raise BlueprintError(
                where,
                f"expected place or place.field, got {item!r}",
                f"write mint: [{pname}] to mint the token itself",
            )
        p = marked.get(pname)
        if p is None:
            if pname in outs:
                raise BlueprintError(
                    where,
                    f"only the transition's timeout marks {pname!r}, so its action puts no "
                    "name there",
                    "mint into a place the action marks",
                )
            raise BlueprintError(
                where,
                f"{pname!r} is not an output place of the transition",
                _suggest(pname, marked) or f"mint into one of its outputs {sorted(marked)}",
            )
        if pname in mints:
            raise BlueprintError(where, f"{pname!r} is minted into twice", "list it once")
        mints[pname] = _field_path(where, p, rest or _SELF, "mint target", mint=True)
        if relays.get(pname) == mints[pname]:
            raise BlueprintError(
                where,
                f"{item!r} is a relay target: it carries the name the match joined, and a "
                "mint writes a fresh one there, so every firing fails the relay (NU-054)",
                "drop it from mint: or from relay:",
            )
    return tuple(mints.items())


def _plan(
    path: str,
    spec: TransitionSpec,
    labels: tuple[str | None, ...] | None,
    d: Mapping[str, Any],
    nodes: Mapping[str, Any],
    net: str,
    join: _Join,
) -> ActionPlan:
    if "node" in d and "action" in d:
        raise BlueprintError(
            path,
            "a transition has at most one action: node or action",
            "drop action:, and put the node's output on a place another transition emits: "
            "{in: [p], out: eventOut, action: emit}. A node's output on eventOut becomes an "
            "Event by itself",
        )
    kind: ActionKind = "move"
    node = None
    if "node" in d:
        nname = d["node"]
        node = nodes.get(nname) if isinstance(nname, str) else None
        if node is None:
            raise BlueprintError(
                f"{path}.node",
                f"unknown node {nname!r}",
                _suggest(str(nname), nodes) or "list the node under nodes: (- [file.yaml])",
            )
        kind = "node"
    elif "action" in d:
        if d["action"] not in ("emit", "move"):
            raise BlueprintError(
                f"{path}.action", f"unknown action {d['action']!r}", "use emit or move"
            )
        kind = d["action"]

    # The branches the action chooses from; timeout branches are the executor's.
    out_path = f"{path}.out"
    branches: list[Branch] = []
    if spec.output is not None:
        if isinstance(spec.output, Xor):
            assert labels is not None
            for i, (c, label) in enumerate(zip(spec.output.children, labels, strict=True)):
                if isinstance(c, Timeout):
                    continue
                where = f"{out_path}.xor.{label}" if _is_labelled(d) else f"{out_path}.xor[{i}]"
                branches.append(Branch(label, _branch_places(where, c)))
        else:
            branches.append(Branch(None, _branch_places(out_path, spec.output)))

    mints = (
        _mints(f"{path}.mint", d["mint"], branches, spec.output, join.relays) if "mint" in d else ()
    )
    named = {p for p, fields in mints if not fields}
    witnesses = join.witnesses
    coloured_in = [i for i in spec.inputs if not i.place.is_unit and i.place.name not in witnesses]
    coloured_reads = tuple(p for p in spec.reads if not p.is_unit)
    if kind in ("move", "emit"):
        if len(branches) > 1:
            raise BlueprintError(
                out_path,
                f"an xor without a node: nothing chooses its branch ({kind})",
                "name a node: that decides by its route, or split it into one transition "
                "per branch",
            )
        outs = branches[0].places if branches else ()
        # A minted self place gets the fresh name, not the forwarded value.
        coloured_out = [p for p in outs if not p.is_unit and p.name not in named]
        if (kind == "emit" or coloured_out) and (
            len(coloured_in) != 1 or coloured_in[0].kind != "one"
        ):
            raise BlueprintError(
                f"{path}.in",
                f"{kind} forwards one coloured token, but this transition consumes "
                f"{[f'{i.place.name} ({i.kind})' for i in coloured_in] or 'none'}",
                "consume exactly one token of one coloured place, or run a node"
                + (
                    " (a count, at_least or all arc hands a list: run a node to fold it)"
                    if any(i.kind != "one" for i in coloured_in)
                    else ""
                ),
            )
        src = coloured_in[0].place.token_type if coloured_in else None
        for p in coloured_out:
            want = Event if kind == "emit" else src
            if not _accepts(p, want):
                raise BlueprintError(
                    out_path,
                    f"place {p.name!r} takes {p.type_name}, but {kind} puts "
                    f"{getattr(want, '__name__', want)} there",
                    "give the places one type, or run a node to convert",
                )
        _check_forwarded_relays(path, kind, coloured_in, join)
        return ActionPlan(
            spec.name,
            kind,
            spec.inputs,
            (),
            tuple(branches),
            author=net,
            witnesses=witnesses,
            mints=mints,
            keys=tuple(join.keys.items()),
            relays=tuple(join.relays.items()),
        )

    # A node: its route picks a labelled branch; a failure takes `error`.
    routes: dict[str, int] = {}
    default: int | None = None
    error: int | None = None
    for i, b in enumerate(branches):
        if b.label == "error":
            error = i
            for p in b.places:
                if not p.is_unit and not _accepts(p, NodeError):
                    raise BlueprintError(
                        f"{out_path}.xor.error",
                        f"place {p.name!r} takes {p.type_name}; the error branch carries a "
                        "NodeError",
                        f"declare {p.name} with type: NodeError, or make it a unit place",
                    )
                if p.name in join.relays:
                    raise BlueprintError(
                        f"{path}.relay.{p.name}",
                        f"the error branch marks {p.name!r} with a NodeError, which holds the "
                        "node's name, not the joined one, so every failure of the node fails "
                        "the relay (NU-054)",
                        "relay to a place the node's own output marks",
                    )
                if p.name in (minted := [m for m, _ in mints]):
                    raise BlueprintError(
                        f"{path}.mint[{minted.index(p.name)}]",
                        f"the error branch marks {p.name!r} with a NodeError, whose fields name "
                        "the failed node and its error, so a mint would overwrite one",
                        "mint into a place the node's own output marks",
                    )
        elif b.label == "default":
            default = i
        elif b.label is not None:
            routes[b.label] = i
    if len(branches) > 1 and any(b.label is None for b in branches):
        raise BlueprintError(
            out_path,
            "an xor branch that is not a single place has no route label",
            "label every branch: {xor: {route_a: out_a, route_b: out_b, default: ...}}",
        )
    return ActionPlan(
        spec.name,
        "node",
        spec.inputs,
        coloured_reads,
        tuple(branches),
        routes,
        default,
        error,
        node,
        net,
        witnesses,
        mints,
        tuple(join.keys.items()),
        tuple(join.relays.items()),
    )


def _check_forwarded_relays(
    path: str, kind: ActionKind, coloured_in: Sequence[In], join: _Join
) -> None:
    """A move or emit puts the forwarded token on each relay target, so its name is
    known now: the forwarded input's key must be where the relay looks."""
    if not join.relays:
        return
    # The forwarded input is a matched one: only witnesses leave the value.
    src = coloured_in[0].place
    carried: tuple[str, ...] | None = join.keys[src.name]
    t = src.token_type
    if kind == "emit" and not (isinstance(t, type) and issubclass(t, Event)):
        carried = None  # emit wraps it in a new Event, which holds no joined name
    for pname, fields in join.relays.items():
        if fields == carried:
            continue
        if carried is None:
            why = f"emit puts a new Event on {pname!r}, not {src.name}'s token"
            fix = "run a node that puts the joined name there, or drop the relay"
        else:
            why = (
                f"{kind} forwards {src.name}'s token, which holds the joined name at "
                f"{'.'.join(carried) or _SELF}, not at {'.'.join(fields) or _SELF}"
            )
            fix = f"relay: {{{pname}: {'.'.join(carried) or _SELF}}}"
        raise BlueprintError(
            f"{path}.relay.{pname}", f"{why}, so every firing fails the relay (NU-054)", fix
        )


def _is_labelled(d: Mapping[str, Any]) -> bool:
    o = d.get("out")
    return isinstance(o, Mapping) and isinstance(o.get("xor"), Mapping)


# -- ports --------------------------------------------------------------------


def _ports(raw: Any, spec: NetSpec, places: _Places) -> tuple[Port, ...]:
    if raw is None:
        defaults: list[Port] = []
        if spec.has_place(C.USER_IN):
            defaults.append(
                Port(C.USER_IN.name, "in", cast(Place[Any], spec.place_named("userIn")))
            )
        if spec.has_place(C.EVENT_OUT):
            defaults.append(
                Port(C.EVENT_OUT.name, "out", cast(Place[Any], spec.place_named("eventOut")))
            )
        return tuple(defaults)
    ports: list[Port] = []
    for pname, decl in _keys("ports", raw, _AnyKeys(), "ports").items():
        path = f"ports.{pname}"
        _name(path, pname, "port")
        d = _keys(path, decl, ("place", "direction"), f"port {pname!r}")
        direction = d.get("direction")
        if direction not in ("in", "out", "inout"):
            raise BlueprintError(
                f"{path}.direction", f"expected in, out or inout, got {direction!r}"
            )
        place_name = d.get("place", pname)
        if not spec.has_place(place_name if isinstance(place_name, str) else ""):
            raise BlueprintError(
                f"{path}.place",
                f"port {pname!r} names place {place_name!r}, which no transition uses",
                _suggest(str(place_name), [p.name for p in spec.places]),
            )
        ports.append(Port(pname, direction, cast(Place[Any], spec.place_named(place_name))))
    return tuple(ports)


# -- subnets ------------------------------------------------------------------


def _rename_place(p: Place[Any], m: Mapping[str, str]) -> Place[Any]:
    return Place(m[p.name], p.token_type) if p.name in m else p


def _rename_out(o: Out, m: Mapping[str, str]) -> Out:
    match o:
        case OutPlace(p):
            return OutPlace(_rename_place(p, m))
        case And(cs):
            return And(tuple(_rename_out(c, m) for c in cs))
        case Xor(cs):
            return Xor(tuple(_rename_out(c, m) for c in cs))
        case Timeout(ms, c):
            return Timeout(ms, _rename_out(c, m))
        case _Forward(a, b):
            return _Forward(_rename_place(a, m), _rename_place(b, m))


def rename_spec(spec: NetSpec, name: str, places: Mapping[str, str], prefix: str) -> NetSpec:
    """``spec`` with places renamed by ``places`` and transitions prefixed ``prefix/``.

    Ports are dropped: a mounted subnet's interface is its binding.
    """

    def rp(p: Place[Any]) -> Place[Any]:
        return _rename_place(p, places)

    ts = tuple(
        replace(
            t,
            name=f"{prefix}/{t.name}",
            inputs=tuple(In(i.kind, rp(i.place), i.count) for i in t.inputs),
            output=None if t.output is None else _rename_out(t.output, places),
            reads=tuple(rp(p) for p in t.reads),
            inhibitors=tuple(rp(p) for p in t.inhibitors),
            resets=tuple(rp(p) for p in t.resets),
            match=None
            if t.match is None
            else Match(
                tuple((rp(p), k) for p, k in t.match.keys),
                tuple((rp(p), k) for p, k in t.match.relay_to),
            ),
        )
        for t in spec.transitions
    )
    return NetSpec(name, ts, tuple(rp(p) for p in spec.extra_places))


def _port_on(raw_ports: Any, place: str) -> bool:
    """Whether a port names ``place`` (before parsing)."""
    if not isinstance(raw_ports, Mapping):
        return False
    return any(
        isinstance(d, Mapping) and cast(Mapping[str, Any], d).get("place") == place
        for d in cast(Mapping[Any, Any], raw_ports).values()
    )


def _outputs_to(raw_transitions: Any, place: str) -> bool:
    """Whether any transition's ``out:`` names ``place`` (before parsing)."""

    def names(value: Any) -> bool:
        if isinstance(value, str):
            return value == place
        if isinstance(value, Mapping):
            return any(names(v) for v in cast(Mapping[Any, Any], value).values())
        if isinstance(value, list):
            return any(names(v) for v in cast(list[Any], value))
        return False

    if not isinstance(raw_transitions, Mapping):
        return False
    return any(
        isinstance(d, Mapping) and names(cast(Mapping[str, Any], d).get("out"))
        for d in cast(Mapping[Any, Any], raw_transitions).values()
    )


def _binds_to(raw_subnets: Mapping[str, Any], nodes: Mapping[str, Any], place: str) -> bool:
    """Whether a mount binds a port that puts tokens down (``out``/``inout``)
    to ``place`` (before mounting): a child that feeds the net's ``place``. A
    declaration this cannot read is left to ``_mount`` to report."""
    from ..subnet import llm_agent, llm_step, router, tool_dispatch

    stock = {
        "llm_agent": llm_agent.DEF,
        "llm_step": llm_step.DEF,
        "router": router.DEF,
        "tool_dispatch": tool_dispatch.DEF,
    }
    for decl in raw_subnets.values():
        if not isinstance(decl, Mapping):
            continue
        d = cast(Mapping[str, Any], decl)
        bind = d.get("bind")
        if not isinstance(bind, Mapping):
            continue
        if "net" in d:
            bp = getattr(
                nodes.get(d["net"]) if isinstance(d["net"], str) else None, "blueprint", None
            )
            ports = bp.spec.ports if isinstance(bp, Blueprint) else ()
        else:
            kind = d.get("stock")
            spec = stock.get(kind) if isinstance(kind, str) else None
            ports = spec.ports if spec is not None else ()
        by_name = {p.name: p for p in ports}
        for port_name, parent in cast(Mapping[Any, Any], bind).items():
            port = by_name.get(port_name)
            if parent == place and port is not None and port.direction != "in":
                return True
    return False


def _mount(
    path: str,
    inst: str,
    decl: Any,
    nodes: Mapping[str, Any],
    places: _Places,
    *,
    own_abort: bool = False,
) -> tuple[Mount, NetSpec, dict[str, tuple[Any, ...]], tuple[str, ...]]:
    d = _keys(path, decl, ("net", "stock", "from", "bind"), f"subnet {inst!r}")
    if ("net" in d) == ("stock" in d):
        raise BlueprintError(
            path,
            "a subnet is either net: <a PetriNet node> or stock: <kind>",
            f"write net: <name> or stock: one of {list(_STOCK)}",
        )
    if "net" in d:
        if "from" in d:
            raise BlueprintError(f"{path}.from", "from: configures a stock subnet only")
        child_name = d["net"]
        child = nodes.get(child_name) if isinstance(child_name, str) else None
        bp = getattr(child, "blueprint", None)
        if not isinstance(bp, Blueprint):
            raise BlueprintError(
                f"{path}.net",
                f"{child_name!r} is not a PetriNet node of this net"
                + (f" (it is a {type(child).__name__})" if child is not None else ""),
                _suggest(str(child_name), [n for n, v in nodes.items() if hasattr(v, "blueprint")])
                or "list the child blueprint under nodes: (- [child.yaml])",
            )
        spec, ports, seeds, env = bp.spec, bp.spec.ports, bp.seeds, bp.env
        source: Callable[[Any, str], Mapping[str, Action]] = bp.actions
        child_async, child_rest, net = bp.asynchronous, bp.rest, bp.name
        child_nodes = bp.node_transitions
        child_bp: Blueprint | None = bp
        agent_name: str | None = None
    else:
        spec, ports, seeds, stock_source = _stock(path, d, nodes)
        source = _ignoring_prefix(stock_source)

        env = ()
        child_async = spec.transition_names
        net = f"stock:{d['stock']}"
        child_nodes = ()
        child_bp = None
        agent_name = getattr(nodes.get(d.get("from", "")), "name", None)
        child_rest = tuple(
            p.name for p in (C.EVENT_OUT, C.TURN_PERMIT, C.TRANSFER) if spec.has_place(p)
        )

    by_port = {p.name: p for p in ports}
    bind = _keys(f"{path}.bind", d.get("bind"), _AnyKeys(), "bind")
    mapping: dict[str, str] = {}
    for port_name, parent_name in bind.items():
        bpath = f"{path}.bind.{port_name}"
        port = by_port.get(port_name)
        if port is None:
            raise BlueprintError(
                bpath,
                f"unknown port {port_name!r}",
                _suggest(str(port_name), by_port) or f"the ports are {sorted(by_port)}",
            )
        if not isinstance(parent_name, str):
            raise BlueprintError(bpath, f"bind a port to a place name, got {parent_name!r}")
        _name(bpath, parent_name, "place")
        if port.place.name == C.TURN_FAILED.name:
            raise BlueprintError(
                bpath,
                f"port {port_name!r} is signalled by the runner, for this instance's own "
                "failures only",
                f"leave {port_name!r} unbound",
            )
        if (
            port.place.name == C.TURN_ABORT.name
            and parent_name == C.TURN_ABORT.name
            and port.direction == "in"
            and not own_abort
        ):
            continue  # the instance's own turnAbort, as unbound: see below
        if parent_name in places.by_name or parent_name in CATALOG:
            parent = places.get(bpath, parent_name)
            want = port.place.token_type
            if parent.token_type is not want and parent.token_type != want:
                raise BlueprintError(
                    bpath,
                    f"port {port_name!r} carries {port.place.type_name}, but place "
                    f"{parent_name!r} is {parent.type_name}",
                    "bind it to a place of the port's type, or convert with a node",
                )
        else:
            places.add(Place(parent_name, port.place.token_type), bpath)
        if port.place.name in mapping and mapping[port.place.name] != parent_name:
            raise BlueprintError(bpath, f"place {port.place.name!r} is bound twice")
        mapping[port.place.name] = parent_name
    # The runner signals every turnAbort, the net's and each instance's own
    # inst/turnAbort (runner.turn.abort_places): one shared place would go to
    # whichever instance takes it first, an idle one included, and the busy
    # one would never hear the abort. A failure of the instance's own
    # transitions is signalled on its own inst/turnFailed: never a parent's,
    # which would end the turn while the instance still has work running.
    # Bound to another place, turnAbort is the blueprint's own abort signal.
    # A net that puts down its own turnAbort keeps 1.0's wiring: an instance's
    # turnAbort left unbound (or bound to it) is the net's turnAbort, and so is
    # every abort place nested in it (a child blueprint's own mounts).
    if own_abort:
        for p in spec.places:
            if is_abort_place(p.name) and p.name not in mapping:
                mapping[p.name] = C.TURN_ABORT.name
    signalled = (C.TURN_ABORT.name, C.TURN_FAILED.name)
    bound = set(mapping)  # the child places bound to the parent's
    unbound_in = sorted(
        p.name
        for p in ports
        if p.direction == "in"
        and p.name not in bind
        and p.place.name not in mapping
        and p.place.name not in signalled
    )
    if unbound_in:
        raise BlueprintError(
            f"{path}.bind",
            f"in-port(s) {unbound_in} are not bound: nothing could ever reach them",
            "bind each to a place of this net: " + ", ".join(f"{p}: <place>" for p in unbound_in),
        )
    for p in spec.places:
        mapping.setdefault(p.name, f"{inst}/{p.name}")
    renamed = rename_spec(spec, inst, mapping, inst)
    # A bound place is the parent's: its seeds are the parent's to declare.
    child_seeds = {mapping[p]: ts for p, ts in seeds.items() if p not in bound}
    # An unbound environment place stays one (under its prefix); a bound one
    # is now fed by the parent's net.
    child_env = tuple(mapping[p] for p in env if p not in bound)
    asynchronous = tuple(f"{inst}/{t}" for t in child_async)
    rest = tuple(mapping[p] for p in child_rest if mapping[p].startswith(f"{inst}/"))
    nodes_of = tuple(f"{inst}/{t}" for t in child_nodes)
    mount = Mount(inst, mapping, source, asynchronous, rest, net, nodes_of, child_bp, agent_name)
    return mount, renamed, child_seeds, child_env


def _ignoring_prefix(
    actions: Callable[[Any], Mapping[str, Action]],
) -> Callable[[Any, str], Mapping[str, Action]]:
    """A stock subnet's actions, as a mount's source (it runs no named nodes)."""

    def source(scope: Any, prefix: str = "") -> Mapping[str, Action]:
        return actions(scope)

    return source


def _stock(
    path: str, d: Mapping[str, Any], nodes: Mapping[str, Any]
) -> tuple[
    NetSpec, tuple[Port, ...], dict[str, tuple[Any, ...]], Callable[[Any], Mapping[str, Action]]
]:
    from google.adk.agents.llm_agent import LlmAgent

    from ..subnet import llm_agent, llm_step, router, tool_dispatch

    kind = d["stock"]
    if kind not in _STOCK:
        raise BlueprintError(
            f"{path}.stock", f"unknown stock subnet {kind!r}", _suggest(str(kind), _STOCK)
        )
    agent: LlmAgent | None = None
    if "from" in d:
        node = nodes.get(d["from"]) if isinstance(d["from"], str) else None
        if not isinstance(node, LlmAgent):
            raise BlueprintError(
                f"{path}.from",
                f"{d['from']!r} is not an LlmAgent node of this net"
                + (f" (it is a {type(node).__name__})" if node is not None else ""),
                "list the agent under nodes: (- [agent.yaml]) and name it here",
            )
        agent = node
    elif kind in ("llm_agent", "llm_step"):
        raise BlueprintError(
            path, f"stock {kind} takes its model from an LlmAgent", "add from: <LlmAgent node>"
        )
    if agent is not None and kind in ("llm_agent", "llm_step"):
        _check_model(f"{path}.from", agent)
    tools = _tools(f"{path}.from", agent) if agent is not None else {}
    if agent is not None and kind == "llm_agent" and not isinstance(agent.instruction, str):
        raise BlueprintError(
            f"{path}.from",
            f"agent {agent.name!r} has an instruction provider; stock llm_agent takes a string",
            "give the agent a string instruction",
        )

    seeds: dict[str, tuple[Any, ...]] = {}
    if kind == "llm_agent":
        assert agent is not None
        a = agent

        def agent_actions(_scope: Any) -> Mapping[str, Action]:
            llm = _llm(a)
            config = llm_agent.Config(
                name=a.name,
                model=llm.model,
                system_instruction=cast(str, a.instruction) or None,
                tools=tools,
            )
            return llm_agent.action_bindings(llm, config)

        seeds[C.TURN_PERMIT.name] = (None,)
        return llm_agent.DEF, llm_agent.DEF.ports, seeds, agent_actions
    if kind == "llm_step":
        assert agent is not None
        a = agent
        return llm_step.DEF, llm_step.DEF.ports, seeds, lambda _s: llm_step.action_bindings(_llm(a))
    if kind == "tool_dispatch":
        return (
            tool_dispatch.DEF,
            tool_dispatch.DEF.ports,
            seeds,
            lambda _s: tool_dispatch.action_bindings(tools),
        )
    author = agent.name if agent is not None else path.rsplit(".", 1)[-1]
    return (
        router.DEF,
        router.DEF.ports,
        seeds,
        lambda _s: router.action_bindings(router.Config(author)),
    )


def _check_model(path: str, agent: Any) -> None:
    from google.adk.models.base_llm import BaseLlm
    from google.adk.models.registry import LLMRegistry

    model = agent.model
    if isinstance(model, BaseLlm):
        return
    if not model:
        raise BlueprintError(
            path, f"agent {agent.name!r} names no model", "set model: on the LlmAgent"
        )
    try:
        LLMRegistry.resolve(model)
    except ValueError as err:
        raise BlueprintError(path, f"agent {agent.name!r}: {err}") from err


def _llm(agent: Any) -> Any:
    """The agent's model now (a session's runner resolves it when it starts)."""
    from google.adk.models.base_llm import BaseLlm
    from google.adk.models.registry import LLMRegistry

    model = agent.model
    return model if isinstance(model, BaseLlm) else LLMRegistry.new_llm(model)


def _tools(path: str, agent: Any) -> dict[str, Any]:
    from google.adk.tools.base_tool import BaseTool
    from google.adk.tools.function_tool import FunctionTool

    tools: dict[str, Any] = {}
    for t in agent.tools:
        if isinstance(t, BaseTool):
            tool = t
        elif callable(t) and not inspect.isclass(t):
            tool = FunctionTool(t)
        else:
            raise BlueprintError(
                path,
                f"agent {agent.name!r}: tool {type(t).__name__} is not supported by the stock "
                "subnets (toolsets are not)",
                "list plain tools or functions",
            )
        tools[tool.name] = tool
    return tools


# -- proofs -------------------------------------------------------------------

_OPTION_KEYS = (
    "initial_marking",
    "environment",
    "sinks",
    "sinks_when",
    "assume_atomic_firing",
    "assume_atomic_nodes",
    "budget_places",
    "nu_max_classes",
    "enumeration_max_classes",
)
_CLAIMS: tuple[str, ...] = (
    "deadlock_free",
    "place_bound",
    "unreachable",
    "mutual_exclusion",
    "joined_or_dead_lettered",
    "quiescent_count",
    "terminates_at_sink",
    "name_aligned",
    "quiescent_name_aligned",
    "contract",
)


class _Names:
    """The composed net's places, for claims: did-you-mean, and subnet-prefix hints."""

    def __init__(self, spec: NetSpec, mounts: Sequence[Mount]) -> None:
        self.spec = spec
        self.mounts = {m.prefix: m for m in mounts}

    def known(self, path: str, name: Any) -> str:
        if isinstance(name, str) and self.spec.has_place(name):
            return name
        raise BlueprintError(path, f"unknown place {name!r}", self._hint(str(name)))

    def _hint(self, name: str) -> str | None:
        head, sep, tail = name.partition("/")
        if sep:
            m = self.mounts.get(head)
            if m is not None and tail in m.places and not m.places[tail].startswith(head + "/"):
                return f"port {tail!r} of {head!r} is bound to {m.places[tail]!r}: name that place"
            if m is None:
                insts = [i for i, mm in self.mounts.items() if mm.net == head]
                if insts:
                    return (
                        f"{head!r} is the child net's name; its places are named by instance: "
                        + ", ".join(f"{i}/{tail}" for i in insts)
                    )
        return _suggest(name, [p.name for p in self.spec.places])


_COUNT_MAX = (1 << 63) - 1  # libpetri's signed count bound (i64).


def _count_bound(path: str, raw: Any) -> int:
    n = _int(path, raw, minimum=0)
    if n > _COUNT_MAX:
        raise BlueprintError(path, f"expected an integer <= {_COUNT_MAX}, got {n}")
    return n


def _distinct_places(
    path: str, raw: Any, names: _Names, *, nonempty: bool = True
) -> tuple[str, ...]:
    if not isinstance(raw, list) or (nonempty and not raw):
        size = "nonempty " if nonempty else ""
        raise BlueprintError(path, f"expected a {size}list of distinct places")
    ps: dict[str, None] = {}
    for i, v in enumerate(raw):
        item = f"{path}[{i}]"
        p = names.known(item, v)
        if p in ps:
            raise BlueprintError(item, f"duplicate place {p!r}")
        ps[p] = None
    return tuple(ps)


def _count_range(path: str, d: Mapping[str, Any]) -> tuple[int, int | None]:
    lo = _count_bound(f"{path}.min", d["min"])
    if d["max"] == math.inf:
        raise BlueprintError(f"{path}.max", "write max: inf (the string), not .inf")
    hi = None if d["max"] == "inf" else _count_bound(f"{path}.max", d["max"])
    if hi is not None and lo > hi:
        raise BlueprintError(f"{path}.max", f"max must be at least min ({lo}), got {hi}")
    return lo, hi


def _count_claim(path: str, raw: Any, names: _Names, label: str | None, o: ProofOptions) -> Claim:
    d = _keys(path, raw, ("places", "min", "max", "waived_by"), "quiescent_count")
    if not {"places", "min", "max"} <= d.keys():
        raise BlueprintError(path, "write quiescent_count: {places: [p], min: n, max: n}")
    ps = _distinct_places(f"{path}.places", d["places"], names)
    lo, hi = _count_range(path, d)
    if (lo, hi) == (0, None):
        raise BlueprintError(path, "quiescent_count 0..inf does not constrain the count")
    waived = _distinct_places(f"{path}.waived_by", d.get("waived_by", []), names, nonempty=False)
    bounds = f"{lo}..{'inf' if hi is None else hi}"
    return Claim(
        "quiescent_count",
        label or f"quiescent_count({list(ps)}, {bounds})",
        ps,
        options=o,
        count_range=(lo, hi),
        waived_by=waived,
    )


_CONTRACT_KEYS = ("arrive", "expect", "max_classes", "smt")
_CONTRACT_HINT = (
    "write contract: default, or contract: {arrive: [{places: [p], min: n, max: n}], "
    "expect: {label: {places: [p], min: n, max: n}}, max_classes: n, smt: true}"
)


def _contract_group(path: str, raw: Any, names: _Names, what: str) -> tuple[str, ...]:
    d = _keys(path, raw, ("places", "min", "max"), what)
    if not {"places", "min", "max"} <= d.keys():
        raise BlueprintError(path, f"write {what}: {{places: [p], min: n, max: n}}")
    return _distinct_places(f"{path}.places", d["places"], names)


def _arrival(path: str, raw: Any, names: _Names) -> ContractArrival:
    ps = _contract_group(path, raw, names, "an arrival")
    lo = _count_bound(f"{path}.min", raw["min"])
    if raw["max"] == "inf" or raw["max"] == math.inf:
        raise BlueprintError(
            f"{path}.max",
            "an arrival's max is finite",
            "the contract lets at most max tokens arrive; write a number",
        )
    hi = _count_bound(f"{path}.max", raw["max"])
    if hi < 1:
        raise BlueprintError(
            f"{path}.max", "an arrival's max must be at least 1, got 0", "drop the group instead"
        )
    if lo > hi:
        raise BlueprintError(f"{path}.max", f"max must be at least min ({lo}), got {hi}")
    return ps, lo, hi


def _expectation(path: str, label: Any, raw: Any, names: _Names) -> ContractExpectation:
    item = f"{path}.{label}"
    if not isinstance(label, str) or not label:
        raise BlueprintError(item, f"an expectation label is a non-empty string, got {label!r}")
    ps = _contract_group(item, raw, names, "an expectation")
    lo, hi = _count_range(item, raw)
    return label, ps, lo, hi


def _contract_claim(path: str, raw: Any, names: _Names, label: str | None) -> ContractClaim:
    if raw == "default":
        return ContractClaim(label or "contract")
    if not isinstance(raw, Mapping):
        raise BlueprintError(
            path, f"a contract is default or a mapping, got {raw!r}", _CONTRACT_HINT
        )
    d = _keys(path, raw, _CONTRACT_KEYS, "contract")
    arrive = expect = None
    if "arrive" in d:
        groups = d["arrive"]
        if not isinstance(groups, list):
            raise BlueprintError(
                f"{path}.arrive",
                f"arrive is a list of {{places, min, max}} groups, got {groups!r}",
                "write arrive: [] for no arrivals",
            )
        arrive = tuple(_arrival(f"{path}.arrive[{i}]", g, names) for i, g in enumerate(groups))
    if "expect" in d:
        e = d["expect"]
        if not isinstance(e, Mapping):
            raise BlueprintError(
                f"{path}.expect",
                f"expect maps labels to {{places, min, max}}, got {e!r}",
                "write expect: {} for no expectations",
            )
        e = cast(Mapping[Any, Any], e)
        expect = tuple(_expectation(f"{path}.expect", k, v, names) for k, v in e.items())
    max_classes = (
        _count_bound(f"{path}.max_classes", d["max_classes"]) if "max_classes" in d else None
    )
    return ContractClaim(label or "contract", arrive, expect, max_classes, _bool(path, d, "smt"))


def _mode_yaml(mode: EnvMode) -> str:
    kind, lo, hi = mode
    if kind == "always":
        return "always"
    if kind == "bounded":
        return f"{{bounded: {hi}}}"
    return f"{{arrivals: {hi}}}" if lo == 0 else f"{{arrivals: [{lo}, {hi}]}}"


def _env_mode(path: str, v: Any) -> EnvMode:
    if v == "always":
        return ("always", 0, 0)
    d = _keys(path, v, ("arrivals", "bounded"), "an environment mode")
    if len(d) != 1:
        raise BlueprintError(
            path, "write always, {arrivals: k}, {arrivals: [min, max]} or {bounded: k}"
        )
    ((kind, n),) = d.items()
    if kind == "bounded":
        k = _int(f"{path}.bounded", n, minimum=1)
        return ("bounded", 0, k)
    if isinstance(n, list):
        if len(n) != 2:
            raise BlueprintError(f"{path}.arrivals", "write arrivals: [min, max]")
        lo = _int(f"{path}.arrivals[0]", n[0], minimum=0)
        hi = _int(f"{path}.arrivals[1]", n[1], minimum=max(lo, 1))
        return ("arrivals", lo, hi)
    # arrivals: 0 lets nothing arrive, and every claim about the net would hold vacuously.
    return ("arrivals", 0, _int(f"{path}.arrivals", n, minimum=1))


def _bool(path: str, d: Mapping[str, Any], key: str) -> bool | None:
    if key not in d:
        return None
    if not isinstance(d[key], bool):
        raise BlueprintError(f"{path}.{key}", "expected true or false")
    return d[key]


def _options(path: str, raw: Any, names: _Names) -> ProofOptions:
    d = _keys(path, raw, _OPTION_KEYS, "proof options")
    initial = None
    if "initial_marking" in d:
        m = _keys(f"{path}.initial_marking", d["initial_marking"], _AnyKeys(), "a marking")
        initial = {
            names.known(f"{path}.initial_marking.{p}", p): _int(
                f"{path}.initial_marking.{p}", n, minimum=0
            )
            for p, n in m.items()
        }
    env = mode = None
    if "environment" in d:
        e = _keys(f"{path}.environment", d["environment"], _AnyKeys(), "an environment")
        modes = {
            names.known(f"{path}.environment.{p}", p): _env_mode(f"{path}.environment.{p}", v)
            for p, v in e.items()
        }
        if len(set(modes.values())) > 1:
            shown = ", ".join(f"{p}: {_mode_yaml(m)}" for p, m in modes.items())
            raise BlueprintError(
                f"{path}.environment",
                f"libpetri models every environment place under one mode, got {shown}",
                "give every place the same mode; for an optional input (an approval, a "
                "webhook) {arrivals: k} lets it come at most k times and also lets userIn not "
                "come, {arrivals: [k, k]} makes every place come exactly k times",
            )
        env = tuple(modes)
        mode = next(iter(modes.values()), None)
    sinks = None
    if "sinks" in d:
        sinks = tuple(
            names.known(f"{path}.sinks[{i}]", p)
            for i, p in enumerate(_str_list(f"{path}.sinks", d["sinks"]))
        )
    when = None
    if "sinks_when" in d:
        w = _keys(f"{path}.sinks_when", d["sinks_when"], _AnyKeys(), "sinks_when")
        when = {
            names.known(f"{path}.sinks_when.{m}", m): tuple(
                names.known(f"{path}.sinks_when.{m}[{i}]", p)
                for i, p in enumerate(_str_list(f"{path}.sinks_when.{m}", ps))
            )
            for m, ps in w.items()
        }
    atomic = _bool(path, d, "assume_atomic_firing")
    atomic_nodes = _bool(path, d, "assume_atomic_nodes")
    budget = None
    if "budget_places" in d:
        bpath = f"{path}.budget_places"
        raw_budget = d["budget_places"]
        if not isinstance(raw_budget, list) or not raw_budget:
            raise BlueprintError(
                bpath,
                f"budget_places lists one or more places, got {raw_budget!r}",
                "write budget_places: [turnBudget]",
            )
        budget = tuple(names.known(f"{bpath}[{i}]", b) for i, b in enumerate(raw_budget))
        twice = sorted({b for b in budget if budget.count(b) > 1})
        if twice:
            raise BlueprintError(bpath, f"{twice[0]!r} is listed twice", "list each place once")
    nu_max, enum_max = (
        _int(f"{path}.{key}", d[key], minimum=1) if key in d else None
        for key in ("nu_max_classes", "enumeration_max_classes")
    )
    return ProofOptions(
        initial, env, mode, sinks, when, atomic, atomic_nodes, budget, nu_max, enum_max
    )


def _label(path: str, raw: Mapping[str, Any]) -> str | None:
    label = raw.get("label")
    if label is not None and not isinstance(label, str):
        raise BlueprintError(f"{path}.label", "a label is a string")
    return label


def _claim(path: str, raw: Any, names: _Names) -> Claim | ContractClaim:
    if raw == "deadlock_free":
        return Claim("deadlock_free", "deadlock_free")
    if not isinstance(raw, Mapping):
        raise BlueprintError(
            path, f"a claim is deadlock_free or {{kind: ...}}, got {raw!r}", f"kinds: {_CLAIMS}"
        )
    raw = cast(Mapping[str, Any], raw)
    kinds = [k for k in raw if k in _CLAIMS]
    extra = [k for k in raw if k not in (*_CLAIMS, "label", "options")]
    if extra:
        raise BlueprintError(
            f"{path}.{extra[0]}",
            f"unknown claim key {extra[0]!r}",
            _suggest(str(extra[0]), (*_CLAIMS, "label", "options")),
        )
    if len(kinds) != 1:
        raise BlueprintError(path, f"a claim names exactly one of {list(_CLAIMS)}, got {kinds}")
    kind = kinds[0]
    body = raw[kind]
    kp = f"{path}.{kind}"
    if kind == "contract":
        if "options" in raw:
            raise BlueprintError(
                f"{path}.options",
                "a contract claim takes no options",
                "an open-net contract states its own arrivals and expectations; drop options",
            )
        return _contract_claim(kp, body, names, _label(path, raw))
    options = _options(f"{path}.options", raw.get("options"), names)
    label = _label(path, raw)
    if kind == "deadlock_free":
        if body not in (None, {}, True):
            raise BlueprintError(kp, "deadlock_free takes no arguments")
        return Claim(kind, label or "deadlock_free", options=options)
    if kind == "place_bound":
        b = _keys(kp, body, ("place", "bound"), "place_bound")
        if "place" not in b or "bound" not in b:
            raise BlueprintError(kp, "write place_bound: {place: p, bound: n}")
        p = names.known(f"{kp}.place", b["place"])
        n = _int(f"{kp}.bound", b["bound"], minimum=0)
        return Claim(kind, label or f"place_bound({p}, {n})", (p,), n, options)
    if kind == "joined_or_dead_lettered":
        if not isinstance(body, str):
            raise BlueprintError(
                kp,
                f"joined_or_dead_lettered names one place, got {body!r}",
                "write joined_or_dead_lettered: reply",
            )
        p = names.known(kp, body)
        return Claim(kind, label or f"joined_or_dead_lettered({p})", (p,), 0, options)
    if kind == "quiescent_count":
        return _count_claim(kp, body, names, label, options)
    if kind == "terminates_at_sink" or kind in _ALIGNMENT_CLAIMS:
        ps = _distinct_places(kp, body, names)
        if kind == "terminates_at_sink" and (
            options.sinks is not None or options.sinks_when is not None
        ):
            raise BlueprintError(
                f"{path}.options",
                "terminates_at_sink uses only the places named in the claim",
                "drop sinks and sinks_when; they are deadlock_free options",
            )
        return Claim(cast(ClaimKind, kind), label or f"{kind}({list(ps)})", ps, options=options)
    ps = tuple(names.known(f"{kp}[{i}]", p) for i, p in enumerate(_str_list(kp, body)))
    if not ps or (kind == "mutual_exclusion" and len(ps) < 2):
        need = "two places" if kind == "mutual_exclusion" else "a place"
        raise BlueprintError(kp, f"{kind} needs {need}")
    return Claim(cast(ClaimKind, kind), label or f"{kind}({list(ps)})", ps, 0, options)


def _check_claim(
    i: int,
    claim: Claim,
    shared: ProofOptions,
    env: tuple[str, ...],
    asynchronous: tuple[str, ...],
) -> None:
    """What a claim's options leave out of the run they prove, as a load error."""
    o = claim.options.over(shared)

    def where(key: str) -> str:
        own = getattr(claim.options, key) is not None
        return f"prove.claims[{i}].options.{key}" if own else f"prove.options.{key}"

    closed = [p for p, n in (o.initial_marking or {}).items() if p in env and n == 0]
    if closed:
        raise BlueprintError(
            where("initial_marking"),
            f"initial_marking closes the environment place {closed[0]} with 0 tokens: nothing "
            "arrives on it, and a claim about what the net does with it holds vacuously",
            f"seed {closed[0]} with at least 1, or leave it out to keep it open",
        )
    marking = o.initial_marking or {}
    by_turns = o.environment is None and C.USER_IN.name not in marking
    if claim.kind == "deadlock_free" and by_turns and marking.get(C.EVENT_OUT.name):
        raise BlueprintError(
            where("initial_marking"),
            "initial_marking puts an answer on eventOut: deadlock_free would take it for the "
            "first turn's",
            "leave eventOut out, and let the net answer",
        )
    if o.environment is not None:
        seeded = set(o.initial_marking or ())
        missing = [p for p in env if p not in o.environment and p not in seeded]
        if missing:
            assert o.mode is not None
            listed = ", ".join(f"{p}: {_mode_yaml(o.mode)}" for p in (*o.environment, *missing))
            raise BlueprintError(
                where("environment"),
                f"environment leaves out the net's environment place(s) {missing}: the proof "
                "would give them no token, and a claim about what they do would hold vacuously",
                f"list every environment place, in one mode: environment: {{{listed}}}",
            )
    if o.assume_atomic_firing and not o.assume_atomic_nodes and asynchronous:
        raise BlueprintError(
            where("assume_atomic_firing"),
            "assume_atomic_firing reads every firing as one step, but "
            f"{asynchronous[0]!r} runs a node (or a model or tool call), which other "
            "transitions fire during: a bound proven so need not hold at run time",
            "drop it; or, if the claim's counterexample without it needs only move and emit "
            "transitions to be atomic, add assume_atomic_nodes: true to say so",
        )


def _proof(
    raw: Any,
    spec: NetSpec,
    env: tuple[str, ...],
    asynchronous: tuple[str, ...],
    mounts: Sequence[Mount],
) -> ProofPlan:
    if raw is None:
        return ProofPlan()
    names = _Names(spec, mounts)
    d = _keys("prove", raw, ("options", "claims", "on_load"), "prove")
    options = _options("prove.options", d.get("options"), names)
    claims = tuple(
        _claim(f"prove.claims[{i}]", c, names)
        for i, c in enumerate(_list("prove.claims", d.get("claims")))
    )
    if claims and options != ProofOptions() and all(isinstance(c, ContractClaim) for c in claims):
        raise BlueprintError(
            "prove.options",
            "prove.options apply to ordinary claims, and every claim here is a contract",
            "drop prove.options; a contract states its own arrivals and expectations",
        )
    for i, c in enumerate(claims):
        if isinstance(c, Claim):
            _check_claim(i, c, options, env, asynchronous)
    on_load = d.get("on_load", False)
    if not isinstance(on_load, bool):
        raise BlueprintError("prove.on_load", "expected true or false")
    if on_load and not claims:
        raise BlueprintError("prove.on_load", "on_load proves the claims, but none are listed")
    return ProofPlan(claims, options, on_load)


# ----------------------------------------------------------------------------
#  Actions
# ----------------------------------------------------------------------------


class _RenamedContext:
    """A transition context that maps a mounted subnet's place names to the parent's."""

    __slots__ = ("_c", "_m")

    def __init__(self, c: Any, m: Mapping[str, str]) -> None:
        self._c = c
        self._m = m

    @property
    def transition_name(self) -> str:
        return self._c.transition_name

    def fresh_name(self) -> str:
        return self._c.fresh_name()

    def input(self, name: str) -> Any:
        return self._c.input(self._m.get(name, name))

    def inputs(self, name: str) -> list[Any]:
        return self._c.inputs(self._m.get(name, name))

    def read(self, name: str) -> Any:
        return self._c.read(self._m.get(name, name))

    def reads(self, name: str) -> list[Any]:
        return self._c.reads(self._m.get(name, name))

    def output(self, name: str, value: Any) -> None:
        self._c.output(self._m.get(name, name), value)

    def output_many(self, name: str, values: Iterable[Any]) -> None:
        self._c.output_many(self._m.get(name, name), values)

    def flush(self) -> None:
        self._c.flush()


def _renamed(action: Action, places: Mapping[str, str]) -> Action:
    if inspect.iscoroutinefunction(action):
        inner_async = cast(Callable[[Ctx], Any], action)

        async def run_async(ctx: Ctx) -> None:
            await inner_async(Ctx(cast(Any, _RenamedContext(ctx.raw, places)), ctx.net))

        return run_async

    inner = cast(Callable[[Ctx], Any], action)

    def run(ctx: Ctx) -> None:
        inner(Ctx(cast(Any, _RenamedContext(ctx.raw, places)), ctx.net))

    return run


def _take(ctx: Ctx, plan: ActionPlan, *, with_reads: bool) -> Any:
    """Consume the inputs; the coloured value (one value, or ``{place: value}``)."""
    values: dict[str, Any] = {}
    for i in plan.takes:
        v = ctx.input(i.place) if i.kind == "one" else ctx.inputs(i.place)
        if not i.place.is_unit and i.place.name not in plan.witnesses:
            values[i.place.name] = v
    if with_reads:
        for p in plan.reads:
            values[p.name] = ctx.read(p)
    if not values:
        return None
    if len(values) == 1:
        return next(iter(values.values()))
    return values


def _mark(ctx: Ctx, branch: Branch, value: Any, stamp: _Stamp | None = None) -> None:
    for p in branch.places:
        if p.is_unit:
            ctx.signal(p)
        else:
            ctx.output(p, value if stamp is None else stamp(p, value))


_Stamp = Callable[[Place[Any], Any], Any]


def _stamp(plan: ActionPlan, ctx: Ctx) -> _Stamp | None:
    """``mint:``: one fresh name for this firing, put into each minted place's token."""
    if not plan.mints:
        return None
    name = ctx.fresh_name()
    where = dict(plan.mints)

    def stamp(p: Place[Any], value: Any) -> Any:
        fields = where.get(p.name)
        if fields is None:
            return value
        if not fields:
            return name
        try:
            return _with_field(value, fields, name)
        except Exception as err:
            raise NetRunError(
                f"transition {plan.transition!r} cannot mint into {p.name}."
                f"{'.'.join(fields)} of {value!r}: {err}"
            ) from err

    return stamp


def _with_field(value: Any, fields: tuple[str, ...], name: str) -> Any:
    """``value`` with ``name`` at the field path ``fields``: frozen tokens are copied."""
    from pydantic import BaseModel

    head, *rest = fields
    new = _with_field(getattr(value, head), tuple(rest), name) if rest else name
    if isinstance(value, BaseModel):
        return value.model_copy(update={head: new})
    return replace(value, **{head: new})


def to_event(value: Any, author: str) -> Event:
    """``emit``: an ``Event`` as is, ``Content`` as content, text as a model message,
    anything else as the event's ``output``.

    A ``str`` or ``Content`` is the event's ``output`` as well, as ADK's own
    nodes set it: a ``Workflow`` hands the next node only the ``output``.
    """
    if isinstance(value, Event):
        return value
    if isinstance(value, types.Content):
        return Event(author=author, content=value, output=value)
    if isinstance(value, str):
        return Event(
            author=author,
            content=types.Content(role="model", parts=[types.Part(text=value)]),
            output=value,
        )
    return Event(author=author, output=value)


def _type_label(t: Any) -> str:
    # A union prints its members (`Job | None`): since Python 3.14 it also has a
    # __name__, which is only "Union".
    if get_origin(t) is Union or isinstance(t, UnionType):
        return str(t)
    return getattr(t, "__name__", None) or str(t)


def _node_value(plan: ActionPlan, place: Place[Any], value: Any) -> Any:
    """The token a node's output puts on ``place``, or :class:`NetRunError`.

    An ``Event`` place gets the output as ``emit`` makes it (so a node can
    answer the turn itself); a pydantic model, which ADK hands on dumped, is
    rebuilt; anything else must be of the place's type.
    """
    from pydantic import BaseModel

    name = plan.node.name
    t = place.token_type
    if value is None:
        raise NetRunError(
            f"node {name!r} of transition {plan.transition!r} gave no output for place "
            f"{place.name!r} ({place.type_name}). A node that returns a types.Content "
            "hands ADK content but no output: return Event(output=content), or the value"
        )
    if t is Event:
        return to_event(value, plan.author)
    if not isinstance(t, type) or t is object:
        return value
    if issubclass(t, BaseModel) and isinstance(value, Mapping) and not isinstance(value, t):
        return t.model_validate(value)
    if not isinstance(value, t):
        raise NetRunError(
            f"node {name!r} of transition {plan.transition!r} gave a "
            f"{type(value).__name__}, but place {place.name!r} takes {place.type_name}"
        )
    return value


def run_name(prefix: str, node: Any) -> str:
    """The name a ``node:`` transition's node runs under, mounted at ``prefix``.

    A function node mounted in a subnet runs as ``<prefix>·<name>``
    (``second·fast``; a nested mount ``first·inner·leaf``): its event path
    then says which mount ran it, in ADK's Events tab and for the dev UI's
    graph, where two mounts of one blueprint would otherwise be told apart by
    nothing. Any other node (an agent, a workflow, a net) keeps its own name.
    """
    from google.adk.workflow import FunctionNode

    name = str(getattr(node, "name", ""))
    if not prefix or not isinstance(node, FunctionNode):
        return name
    parts = [re.sub(r"\W", "_", part) for part in prefix.split("/") if part]
    return "·".join([*parts, name])


def _plan_action(plan: ActionPlan, scope: NetScope, prefix: str = "") -> Action:
    if plan.kind == "move":

        def move(ctx: Ctx) -> None:
            value = _take(ctx, plan, with_reads=False)
            if plan.branches:
                _mark(ctx, plan.branches[0], value, _stamp(plan, ctx))

        return move

    if plan.kind == "emit":

        def emit(ctx: Ctx) -> None:
            value = _take(ctx, plan, with_reads=False)
            if plan.branches:
                _mark(ctx, plan.branches[0], to_event(value, plan.author), _stamp(plan, ctx))

        return emit

    return _node_action(plan, scope, prefix)


def _node_action(plan: ActionPlan, scope: NetScope, prefix: str = "") -> Action:
    from ..workflow.compiler import _error_code, _run_node
    from ..workflow.tokens import WfToken, WorkflowFailure

    node = plan.node
    name = node.name
    run_as = run_name(prefix, node)
    if run_as != name:
        node = node.model_copy(update={"name": run_as})

    def fail(failure: WorkflowFailure, turn: OpenTurn) -> NoReturn:
        scope.record_failure(turn, TurnResult("failed", failure=failure))
        raise NetRunError(f"transition {plan.transition!r}: {failure.message}")

    async def run(ctx: Ctx) -> None:
        value = _take(ctx, plan, with_reads=True)
        held = _contract_names(plan, value)  # before the node, which may change its input
        begun = scope.begin_node(plan.transition)
        # No turn open: the tokens stay in flight until the next turn runs the node.
        if isinstance(begun, OpenTurn):
            turn = begun
        else:
            try:
                turn = await on_future(begun)
            except BaseException:  # GeneratorExit when the firing times out
                scope.withdraw(begun)
                raise
        assert turn.loop is not None
        run_id = turn.next_run_id(run_as)
        outcome: Any = None
        try:
            outcome = await on_future(
                scope.run_node(turn, _run_node(turn, node, WfToken(value), run_id, False))
            )
            cancelled = turn.aborted  # it ended as the turn's aborts were going out
        except (asyncio.CancelledError, cf.CancelledError):
            cancelled = True
        if cancelled:
            # Its turn was aborted or failed (ADK's stop, a client gone, a timeout):
            # the run takes its error branch if it has one, else fails. Its output
            # would land after the turn's aborts, where a mounted agent would
            # start a turn nobody aborts and answer the next turn with it.
            why = "its turn was aborted before the node finished"
            if plan.error is None:
                scope.cancelled_run_fails(ctx.transition_name)
                # The turn is closing: it counts this firing out before the next
                # turn opens, so the failure reaches no other turn.
                raise NetRunError(f"transition {plan.transition!r}: {why}") from None
            _mark(ctx, plan.branches[plan.error], NodeError(name, "Cancelled", why))
            return
        err: BaseException | None = outcome.error
        if err is None and outcome.interrupts:
            err = NetRunError(
                f"node {name!r} requested input {list(outcome.interrupts)}; a PetriNet "
                "node cannot interrupt"
            )
        index: int | None = None
        tokens: list[tuple[Place[Any], Any]] = []
        stamp = _stamp(plan, ctx)
        minted = {p for p, fields in plan.mints if not fields}

        def token_for(p: Place[Any]) -> Any:
            if p.is_unit:
                return None
            if p.name in minted:  # the token is the fresh name
                assert stamp is not None
                return stamp(p, None)
            value = _node_value(plan, p, outcome.output)
            return value if stamp is None else stamp(p, value)

        if err is None:
            index = _route(plan, outcome.route)
            if index is None:
                msg = (
                    f"node {name!r} routed {outcome.route!r}, which matches no branch of "
                    f"{plan.transition!r} ({sorted(plan.routes)}) and there is no default"
                )
                fail(WorkflowFailure(run_as, "NetRunError", msg, NetRunError(msg)), turn)
            if plan.branches:
                try:
                    tokens = [(p, token_for(p)) for p in plan.branches[index].places]
                    _keep_contract(plan, held, tokens)
                except Exception as bad:  # a wrong output is the node's error
                    err = bad
        if err is not None:
            code = _error_code(err)
            if plan.error is not None:
                _mark(ctx, plan.branches[plan.error], NodeError(name, code, str(err)))
                return
            fail(
                WorkflowFailure(
                    run_as,
                    code,
                    str(err),
                    err,
                    outcome.error_node_path,
                    from_node=outcome.error is not None,
                ),
                turn,
            )
        for p, token in tokens:
            if p.is_unit:
                ctx.signal(p)
            else:
                ctx.output(p, token)

    return run


_Held = dict[tuple[str, tuple[str, ...]], list[Any]]


def _contract_names(plan: ActionPlan, value: Any) -> _Held:
    """Per output place and field path of ``plan.contract``, the names the taken
    tokens held there."""
    wants: _Held = {}
    for place, taken, path in plan.contract:
        wants.setdefault((place, path), []).extend(
            _at(t, path) for t in _tokens_of(plan, value, taken)
        )
    return wants


def _keep_contract(plan: ActionPlan, wants: _Held, tokens: list[tuple[Place[Any], Any]]) -> None:
    """Raise :class:`RelayContractError` when an output token breaks ``plan.contract``
    (``wants``: :func:`_contract_names`, read before the node ran)."""
    out = {p.name: token for p, token in tokens}
    for (place, path), want in wants.items():
        if place not in out:
            continue
        got = _at(out[place], path)
        if got not in want:
            where = ".".join(path) or "the token"
            took = want[0] if len(want) == 1 else want
            raise RelayContractError(
                f"{plan.transition} took the name {took!r} and put {got!r} at {where} on "
                f"{place}: a node that takes a name must pass it on unchanged (NU-051)"
            )


def _tokens_of(plan: ActionPlan, value: Any, place: str) -> list[Any]:
    """The tokens :func:`_take` (``with_reads``) put into ``value`` for ``place``."""
    taken = [i.place.name for i in plan.takes if not i.place.is_unit]
    taken = [n for n in taken if n not in plan.witnesses] + [p.name for p in plan.reads]
    token = value if len(set(taken)) == 1 else value[place]
    one = all(i.kind == "one" for i in plan.takes if i.place.name == place)
    return [token] if one else list(token)


def _at(token: Any, path: tuple[str, ...]) -> Any:
    for f in path:
        token = token.get(f) if isinstance(token, Mapping) else getattr(token, f, None)
    return token


def _route(plan: ActionPlan, route: Any) -> int | None:
    """The branch a node's route picks: the only one, a labelled one, or ``default``."""
    if not plan.branches:
        return 0
    choosable = [i for i in range(len(plan.branches)) if i != plan.error]
    if len(choosable) == 1:
        return choosable[0]
    for r in route if isinstance(route, list) else [route]:
        if isinstance(r, str) and r in plan.routes:
            return plan.routes[r]
    return plan.default
