"""The turn model of a compiled workflow's net, the net its turn claims are
proved on (ADR 0014; Java's ``TurnModel``, which writes the turn models of its
probe shapes to ``spec/fixtures/turn-models`` for this module to match).

A run net marks no turn: a token of an aborted turn and one of the turn after
it look the same. The turn model tells them apart. It copies every
turn-scoped place once per epoch (``p@0``, ``p@1``) and keeps the places that
span turns (:attr:`Roles.spanning`) single; it copies every transition once
per epoch, each copy taking, reading and putting down only tokens of its own
epoch, while an inhibitor or reset on a turn-scoped place tests both epochs.
Two epochs are enough: a turn can leave tokens only to the one after it,
which a third input would find gone.

A client sends the inputs, as the adapters do: an input of epoch ``e`` only
once the turn before it has answered or its abort was taken, and an abort
only after its own input. With ``"free"`` it may abort any turn it sent; with
``"bound"`` only one with a cancelled run and no failure, the only way a run
of the run net ends cancelled without an abort or a failure. A turn that
parks (``Wf_EndTurnWaiting``) may be resumed in its own epoch. The copy is
untimed and priority-free, which is what the verifier reads of the run net
anyway (VER-004, priority semantics ``none``); the in-flight split of
VER-004, reimplemented here as libpetri-py offers none, then splits every
firing another transition tests, so a firing in flight is a state of its own.

Watched, the model adds monitors: transitions that mark an
``obs/*`` place when the run net does something a turn must not, so each
claim is that its place stays empty. Every monitor is inhibited by every
``obs/*`` place: a count test can consume tokens, but no observation uses the
resulting marking. The liveness models have no monitors.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from itertools import product
from typing import Any, Literal

import libpetri as lp

from adk_libpetri import colours as C
from adk_libpetri._spec import (
    And,
    Forward,
    In,
    NetSpec,
    OutPlace,
    Place,
    Timeout,
    TransitionSpec,
    Xor,
    and_,
    exactly,
    one,
    out,
    place,
)
from adk_libpetri._spec import Out as OutSpec

Client = Literal["free", "bound"]

ACCOUNT = "acct/aborted"
CLIENT_SINKS = (
    "c/left",
    "c/ready@0",
    "c/ready@1",
    "c/ended@0",
    "c/ended@1",
    "c/aborted@0",
    "c/aborted@1",
)
INPUT = C.USER_IN.name
ABORT = C.TURN_ABORT.name
ACTIVE = "wf/turnActive"
FAILED = "wf/failed"
PARKED = "wf/parked"
RESUME = "wf/resumeIn"
RESUMED = "wf/resumed"
PAUSED = "c/paused"
RESUMES = "c/resumes"

CLAIMS: dict[str, str] = {
    "each firing consumes its prerequisites and delivers its complete outcome": "obs/flow",
    "a turn starts with nothing of an earlier one": "obs/stale",
    "no firing takes tokens of two turns": "obs/mixed",
    "an abort ends only its own turn": "obs/wrongAbort",
    "nothing of a running turn is dropped": "obs/lost",
    "no work once the turn failed, was aborted or ended": "obs/busy",
    "a turn ends once its work is done, by the end its outputs call for": "obs/early",
    "work waits for its prerequisites and a budget fails only when spent": "obs/unready",
    "the run respects its permit, output and budget bounds": "obs/bounds",
}
"""The claim each ``obs/*`` place stands for, by name (Java's ``TurnModel.claims``)."""
OBSERVED = tuple(CLAIMS.values())


@dataclass(frozen=True)
class Flow:
    """An action's required transfers, derived from the graph. A missing
    alternative matters too: the action may need that exact outcome."""

    takes: frozenset[str]
    outcomes: frozenset[frozenset[str]]

    def accepts(self, t: TransitionSpec) -> bool:
        inputs = set()
        for i in t.inputs:
            if i.kind == "one":
                inputs.add(i.place.name)
            elif i.kind == "at_least" and i.count == 1:
                inputs.add("*" + i.place.name)
            else:
                raise ValueError(f"unmodelled workflow input: {i}")
        return self.takes == inputs and self.outcomes == frozenset(outcomes(t.output))


def outcomes(o: OutSpec | None) -> Iterable[frozenset[str]]:
    """Complete alternative output sets of the workflow fragment (IO-015/016)."""
    match o:
        case None:
            yield frozenset()
        case OutPlace(p):
            yield frozenset({p.name})
        case And(cs):
            for parts in product(*(outcomes(k) for k in cs)):
                yield frozenset().union(*parts)
        case Xor(cs):
            for child in cs:
                yield from outcomes(child)
        case _:
            raise ValueError(f"unmodelled workflow output: {o}")


@dataclass(frozen=True)
class ArrivalQueue:
    """The destination carried by a queued join arrival or parked request.

    Requests go through an extra staging place and mover: a miss goes
    back there, keeping its owner and waiting out the rest of this scan.
    """

    queue: str
    dispatch: str
    writers: dict[str, str]
    stage: tuple[str, str] | None = None

    def at(self, epoch: int) -> ArrivalQueue:
        return ArrivalQueue(
            f"{self.queue}@{epoch}",
            f"{self.dispatch}@{epoch}",
            {f"{t}@{epoch}": f"{p}@{epoch}" for t, p in self.writers.items()},
            (f"{self.stage[0]}@{epoch}", f"{self.stage[1]}@{epoch}") if self.stage else None,
        )

    def heads(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(self.writers.values()))

    def colours(self) -> dict[str, dict[str, Place[Any]]]:
        """A place per owner, including while the token is in flight."""
        heads = self.heads()
        places = {
            self.queue: {h: _p(f"queued:{h}") for h in heads},
            f"inflight:{self.dispatch}": {h: _p(f"serving:{h}") for h in heads},
        }
        if self.stage:
            staging, move = self.stage
            places[staging] = {h: _p(f"staged:{h}") for h in heads}
            places[f"inflight:{move}"] = {h: _p(f"moving:{h}") for h in heads}
        return places


@dataclass(frozen=True)
class Roles:
    """The run net's transitions and places by what they are to a turn.

    ``work`` does the turn's work, ``ends`` end it, ``exits`` give back or drop
    what a turn left, ``spanning`` places span turns, ``outputs`` are the
    places a turn's outputs wait on for its end. ``start`` and ``abort_turn``
    start a turn and end one on an abort; ``resume`` (if any) resumes a
    parked turn and ``waiting`` (if any) is the end that parks one.
    """

    work: frozenset[str]
    ends: frozenset[str]
    exits: frozenset[str]
    spanning: frozenset[str]
    outputs: frozenset[str]
    start: str = "Wf_Start"
    abort_turn: str = "Wf_AbortTurn"
    resume: str | None = None
    waiting: str | None = None
    joins: dict[str, tuple[str, ...]] = field(default_factory=dict)
    missing: frozenset[str] = frozenset()
    dispatch: tuple[str, ...] = ()
    arrivals: tuple[ArrivalQueue, ...] = ()
    replacements: dict[str, tuple[str, ...]] = field(default_factory=dict)
    exhaustion: dict[str, str] = field(default_factory=dict)
    conflicts: frozenset[str] = frozenset()
    heads: dict[str, tuple[str, ...]] = field(default_factory=dict)
    refunds: dict[str, str] = field(default_factory=dict)
    flows: dict[str, Flow] = field(default_factory=dict)
    queues: frozenset[str] = frozenset()

    def suspended(self) -> set[str]:
        """A waiting run keeps its arrivals and empty slots for its next invocation."""
        return {
            PARKED,
            *(p for ps in self.joins.values() for p in ps),
            *self.missing,
        }


@dataclass(frozen=True)
class Model:
    """A turn model: the net spec the verifier runs, its initial marking and
    sink places by name, the copy before the in-flight split, and each copy
    transition's origin (run transition, epoch)."""

    spec: NetSpec
    marking: dict[str, int]
    sinks: tuple[str, ...]
    copy: NetSpec
    origins: dict[str, tuple[str, int]]
    paused_sinks: tuple[str, ...] = ()
    faults: frozenset[str] = frozenset()
    queues: frozenset[str] = frozenset()
    arrivals: tuple[ArrivalQueue, ...] = ()


def _p(name: str) -> Place[Any]:
    # The verifier identifies places by name; every copy place has one type.
    return place(name)


class _Copy:
    def __init__(self, roles: Roles) -> None:
        self.roles = roles
        self.places: dict[str, Place[Any]] = {}
        self.transitions: list[TransitionSpec] = []
        self.origins: dict[str, tuple[str, int]] = {}
        self.client: list[str] = []

    def place(self, name: str) -> Place[Any]:
        if name not in self.places:
            self.places[name] = _p(name)
        return self.places[name]

    def spanning(self, name: str) -> bool:
        return name in self.roles.spanning

    def at(self, name: str, e: int) -> Place[Any]:
        return self.place(name) if self.spanning(name) else self.place(f"{name}@{e}")

    def both(self, name: str) -> list[Place[Any]]:
        return [self.place(name)] if self.spanning(name) else [self.at(name, 0), self.at(name, 1)]

    def spec(self, name: str, ts: Iterable[TransitionSpec]) -> NetSpec:
        return NetSpec(name, tuple(ts), tuple(self.places.values()))


def _tagged(c: _Copy, t: TransitionSpec) -> list[str]:
    tagged: list[str] = []
    for name in [i.place.name for i in t.inputs] + [r.name for r in t.reads]:
        if not c.spanning(name) and name not in tagged:
            tagged.append(name)
    # A fault can remove the last scoped input. Both copies then have
    # identical prerequisites and can witness the offending activation.
    return tagged


def _in(c: _Copy, i: In, e: int) -> In:
    return replace(i, place=c.at(i.place.name, e))


def _out(c: _Copy, o: OutSpec, e: int) -> OutSpec:
    match o:
        case OutPlace(p):
            return OutPlace(c.at(p.name, e))
        case And(cs):
            return And(tuple(_out(c, k, e) for k in cs))
        case Xor(cs):
            return Xor(tuple(_out(c, k, e) for k in cs))
        case Timeout(ms, k):
            return Timeout(ms, _out(c, k, e))
        case Forward(a, b):
            return Forward(c.at(a.name, e), c.at(b.name, e))


def _epoch_copy(c: _Copy, t: TransitionSpec, e: int, extra: list[str]) -> TransitionSpec:
    output = None if t.output is None else _out(c, t.output, e)
    if extra:
        kids: list[OutSpec] = [OutPlace(c.place(x)) for x in extra]
        if output is not None:
            kids.append(output)
        output = And(tuple(kids))
    return TransitionSpec(
        f"{t.name}@{e}",
        tuple(_in(c, i, e) for i in t.inputs),
        output,
        reads=tuple(c.at(r.name, e) for r in t.reads),
        inhibitors=tuple(q for i in t.inhibitors for q in c.both(i.name)),
        resets=tuple(q for r in t.resets for q in c.both(r.name)),
    )


def _client(c: _Copy, run: NetSpec, mode: Client) -> None:
    def add(t: TransitionSpec) -> None:
        c.transitions.append(t)
        c.client.append(t.name)

    resumes = c.roles.resume is not None
    for e in (0, 1):
        f = 1 - e
        aborts = and_(c.place(f"{ABORT}@{e}"), c.place(f"c/aborted@{e}"), c.place(f"c/waiting@{e}"))
        add(
            TransitionSpec(
                f"C_In@{e}",
                (one(c.place("c/left")), one(c.place(f"c/ready@{e}"))),
                and_(c.place(f"{INPUT}@{e}"), c.place(f"c/sent@{e}")),
                resets=(c.place(f"c/aborted@{e}"), c.place(f"c/ended@{e}"))
                + ((c.place(PAUSED),) if resumes else ()),
            )
        )
        if mode == "free":
            add(TransitionSpec(f"C_Abort@{e}", (one(c.place(f"c/sent@{e}")),), aborts))
        else:
            for p in run.places:
                if p.name.endswith("/cancelled"):
                    add(
                        TransitionSpec(
                            f"C_AbortOnCancel@{e}-{p.name}",
                            (one(c.place(f"c/sent@{e}")),),
                            aborts,
                            reads=(c.place(f"{p.name}@{e}"),),
                            inhibitors=(c.place(f"{FAILED}@{e}"),),
                        )
                    )
        add(
            TransitionSpec(
                f"C_Answered@{e}",
                (one(c.place(f"c/sent@{e}")), one(c.place(f"c/ended@{e}"))),
                out(c.place(f"c/ready@{f}")),
            )
        )
        add(
            TransitionSpec(
                f"C_Taken@{e}",
                (one(c.place(f"c/waiting@{e}")),),
                out(c.place(f"c/ready@{f}")),
                inhibitors=(c.place(f"{ABORT}@0"), c.place(f"{ABORT}@1")),
            )
        )
        if resumes:
            # Each resume is optional. The client can stop after the last
            # input, leaving the unused opportunities to count at rest. This
            # avoids interleaving a decline of each one with every firing.
            add(
                TransitionSpec(
                    f"C_Done@{e}",
                    (one(c.place(f"c/ready@{e}")),),
                    inhibitors=(c.place("c/left"),),
                )
            )
            # The preceding answer (including one racing disposal) decides
            # whether an answer continues a run or is unsolicited. Never
            # rely on an arc under test to decide what the client may send.
            for parked in (True, False):
                epoch = f if parked else e
                add(
                    TransitionSpec(
                        f"C_Resume{'Parked' if parked else 'Empty'}@{epoch}",
                        (one(c.place(RESUMES)), one(c.place(f"c/ready@{e}")))
                        + ((one(c.place(PAUSED)),) if parked else ()),
                        and_(c.place(f"{RESUME}@{epoch}"), c.place(f"c/sent@{epoch}")),
                        inhibitors=() if parked else (c.place(PAUSED),),
                        resets=(c.place(f"c/aborted@{epoch}"), c.place(f"c/ended@{epoch}")),
                    )
                )


def _non_monotone(spec: NetSpec) -> set[str]:
    tested: set[str] = set()
    for t in spec.transitions:
        tested.update(p.name for p in t.inhibitors)
        tested.update(p.name for p in t.resets)
        tested.update(i.place.name for i in t.inputs if i.kind in ("all", "at_least"))
    return tested


def _out_names(o: OutSpec | None) -> list[str]:
    match o:
        case None:
            return []
        case OutPlace(p):
            return [p.name]
        case And(cs) | Xor(cs):
            return [n for k in cs for n in _out_names(k)]
        case Timeout(_, k):
            return _out_names(k)
        case Forward(_, b):
            return [b.name]


def in_flight_split(spec: NetSpec, environment: Iterable[str]) -> tuple[NetSpec, list[str]]:
    """VER-004's split (libpetri's ``InFlight.split``): every transition, but an
    environment step or a completion step, with an output place some
    transition tests by an inhibitor, a reset or a drain becomes itself with
    ``inflight:<t>`` as its only output, and ``complete:<t>``, which takes that
    token and puts down ``t``'s outputs. Returns the net and the split names."""
    env = set(environment)
    tested = _non_monotone(spec)
    split: list[str] = []
    ts: list[TransitionSpec] = []
    extra: list[Place[Any]] = []
    for t in spec.transitions:
        completion = (
            t.name.startswith("complete:")
            and len(t.inputs) == 1
            and t.inputs[0].kind == "one"
            and t.inputs[0].place.name == f"inflight:{t.name[len('complete:') :]}"
            and not t.reads
            and not t.resets
        )
        if completion or t.name in env or not any(n in tested for n in _out_names(t.output)):
            ts.append(t)
            continue
        if t.match is not None:
            raise ValueError(f"transition '{t.name}' is a ν-join and cannot be split (VER-004)")
        flying = _p(f"inflight:{t.name}")
        extra.append(flying)
        split.append(t.name)
        ts.append(replace(t, output=out(flying)))
        ts.append(
            TransitionSpec(f"complete:{t.name}", (one(flying),), t.output, priority=t.priority)
        )
    return NetSpec(spec.name, tuple(ts), (*spec.extra_places, *extra)), split


def turn_model(
    run: NetSpec,
    roles: Roles,
    marking: Mapping[str, int],
    sinks: Iterable[str],
    k: int,
    client: Client,
    watched: bool,
) -> Model:
    """The turn model of ``run``, whose initial marking and sinks are
    ``marking`` and ``sinks`` (by place name)."""
    c = _Copy(roles)
    for p in run.places:
        c.both(p.name)
    for t in run.transitions:
        for e in (0, 1):
            extra: list[str] = []
            if t.name == roles.abort_turn:
                extra.append(ACCOUNT)
            if t.name in roles.ends:
                extra.append(f"c/ended@{e}")
                if t.name == roles.waiting:
                    extra.append(PAUSED)
            copy = _epoch_copy(c, t, e, extra)
            c.transitions.append(copy)
            c.origins[copy.name] = (t.name, e)
    _client(c, run, client)
    c.place(ACCOUNT)
    for o in OBSERVED:
        c.place(o)
    copy_spec = c.spec(f"{run.name}-turns", c.transitions)
    split, flying = in_flight_split(copy_spec, c.client)
    for p in split.places:
        c.places.setdefault(p.name, p)
    all_ts = list(split.transitions)
    faults: frozenset[str] = frozenset()
    if watched:
        faults = frozenset(t.name for t in run.transitions if not roles.flows[t.name].accepts(t))
        all_ts += _monitors(c, run, flying, faults)
        all_ts += _bounds(c, marking)
    initial = dict(marking)
    initial[C.TURN_PERMIT.name] = 1
    initial["c/left"] = k
    initial["c/ready@0"] = 1
    all_sinks = (*sinks, *CLIENT_SINKS, ACCOUNT, *OBSERVED)
    arrivals = tuple(fifo.at(e) for fifo in roles.arrivals for e in (0, 1))
    paused_sinks: tuple[str, ...] = ()
    if roles.resume:
        initial[RESUMES] = k
        all_sinks += (PAUSED, RESUMES)
        paused_sinks = tuple(f"{p}@{e}" for p in sorted(roles.suspended()) for e in (0, 1))
        paused_sinks += tuple(f"queued:{h}" for q in arrivals if q.stage for h in q.heads())
    queues = frozenset(p.name for q in roles.queues for p in c.both(q))
    return Model(
        c.spec(f"{run.name}-turns", all_ts),
        initial,
        all_sinks,
        copy_spec,
        c.origins,
        paused_sinks,
        faults,
        queues,
        arrivals,
    )


def _read(c: _Copy, name: str) -> tuple[str, Any]:
    return ("read", c.place(name).name)


def _observation(c: _Copy, name: str, obs: str, *inputs: In) -> TransitionSpec:
    return TransitionSpec(
        name, inputs, out(c.place(obs)), inhibitors=tuple(c.place(p) for p in OBSERVED)
    )


def _bounds(c: _Copy, marking: Mapping[str, int]) -> list[TransitionSpec]:
    limits = dict(marking)
    limits[C.TURN_PERMIT.name] = 1
    for spent in c.roles.refunds.values():
        limits[spent] = marking[spent.replace("wf/spent/", "wf/budget/")]
    slots = {p for ps in c.roles.joins.values() for p in ps}
    for e in (0, 1):
        for p in (ACTIVE, *c.roles.outputs, *slots):
            limits[f"{p}@{e}"] = 1
    return [
        _observation(c, f"Mon_bound_{p}", "obs/bounds", exactly(k + 1, c.place(p)))
        for p, k in limits.items()
    ]


def _mixed(c: _Copy, t: TransitionSpec, tagged: list[str]) -> Iterable[TransitionSpec]:
    # A mixed firing needs two sources marked in different epochs. Check
    # that stronger condition directly, even for a drain on one source.
    obs = "obs/wrongAbort" if ABORT in tagged else "obs/mixed"
    drains = {i.place.name for i in t.inputs if i.kind != "one"}
    for a in tagged:
        for b in tagged:
            if a != b or a in drains:
                yield _observation(
                    c, f"Mon_mixed_{t.name}@{a}@{b}", obs, one(c.at(a, 0)), one(c.at(b, 1))
                )


def _prerequisites(c: _Copy, t: TransitionSpec, e: int) -> Iterable[TransitionSpec | None]:
    at = f"{t.name}@{e}"
    if c.roles.dispatch and "wf/concurrency" in c.roles.flows[t.name].takes:
        yield _monitor(c, f"Mon_dispatch_{at}", t, e, [("inhibitor", "wf/quiet")], "obs/unready")
        for p in c.roles.dispatch:
            yield _monitor(
                c, f"Mon_dispatch_{at}_{p}", t, e, [_read(c, c.at(p, e).name)], "obs/unready"
            )
    for p in c.roles.joins.get(t.name, ()):
        yield _monitor(
            c, f"Mon_join_{at}_{p}", t, e, [("inhibitor", c.at(p, e).name)], "obs/unready"
        )
    if t.name == c.roles.start:
        for spent in c.roles.refunds.values():
            yield _monitor(c, f"Mon_credit_{at}_{spent}", t, e, [_read(c, spent)], "obs/unready")
    if t.name in c.roles.refunds:
        yield _monitor(
            c,
            f"Mon_refund_{at}",
            t,
            e,
            [("inhibitor", f"{INPUT}@{x}") for x in (0, 1)],
            "obs/unready",
        )
    for head in c.roles.heads.get(t.name, ()):
        # At most one head can leave the arrival FIFO until it is installed.
        yield _monitor(c, f"Mon_head_{at}_{head}", t, e, [_read(c, f"{head}@{e}")], "obs/unready")
    if budget := c.roles.exhaustion.get(t.name):
        yield _monitor(c, f"Mon_exhausted_{at}", t, e, [_read(c, budget)], "obs/unready")
    if slots := c.roles.replacements.get(t.name):
        # ADK buffers a join's complete input. A later arrival must not
        # overwrite that input while the join waits to run.
        ready = [_read(c, f"{p}@{e}") for p in slots]
        yield _monitor(c, f"Mon_latest_{at}", t, e, ready, "obs/unready")
    if c.roles.resume:
        # Do not admit new asks to the current scan, discard the batch
        # with unchecked requests, or claim to be waiting without an ask.
        if t.name == c.roles.resume:
            yield _monitor(
                c, f"Mon_resume_{at}", t, e, [("inhibitor", f"{PARKED}@{e}")], "obs/unready"
            )
        if t.name == "Wf_Park":
            yield _monitor(c, f"Mon_scan_{at}", t, e, [_read(c, f"{RESUMED}@{e}")], "obs/unready")
        if t.name in ("Wf_DropResume", "Wf_ResumeEmpty"):
            yield _monitor(c, f"Mon_answers_{at}", t, e, [_read(c, f"{PARKED}@{e}")], "obs/lost")
        if t.name == c.roles.waiting:
            yield _monitor(
                c, f"Mon_ask_{at}", t, e, [("inhibitor", f"{PARKED}@{e}")], "obs/unready"
            )


def _monitors(
    c: _Copy, run: NetSpec, flying: list[str], faults: frozenset[str]
) -> list[TransitionSpec]:
    roles = c.roles
    turn_scoped = [
        p.name
        for p in run.places
        if not c.spanning(p.name) and p.name not in (INPUT, ABORT, RESUME)
    ]
    suspended = roles.suspended() if roles.resume else set()
    monitors: list[TransitionSpec | None] = []
    for t in run.transitions:
        n = t.name
        tagged = _tagged(c, t)
        monitors.extend(_mixed(c, t, tagged))
        for e in (0, 1):
            monitors.extend(_prerequisites(c, t, e))
            at = f"{n}@{e}"
            if n in faults:
                monitors.append(_monitor(c, f"Mon_flow_{at}", t, e, [], "obs/flow"))
            if n in roles.exits and all(r.name != FAILED for r in t.reads):
                # An exit that is no failure's cleanup fires while its turn is live.
                monitors.append(
                    _monitor(c, f"Mon_lost_{at}", t, e, [_read(c, f"{ACTIVE}@{e}")], "obs/lost")
                )
                if any(i.place.name in suspended for i in t.inputs):
                    monitors.append(
                        _monitor(
                            c, f"Mon_paused_{at}", t, e, [_read(c, f"{PARKED}@{e}")], "obs/lost"
                        )
                    )
            if n in roles.work:
                monitors.append(
                    _monitor(c, f"Mon_failing_{at}", t, e, [_read(c, f"{FAILED}@{e}")], "obs/busy")
                )
                for x in (0, 1):
                    monitors.append(
                        _monitor(
                            c,
                            f"Mon_aborting{x}_{at}",
                            t,
                            e,
                            [_read(c, f"{ABORT}@{x}")],
                            "obs/busy",
                        )
                    )
                monitors.append(
                    _monitor(
                        c,
                        f"Mon_outside_{at}",
                        t,
                        e,
                        [("inhibitor", c.place(f"{ACTIVE}@{e}").name)],
                        "obs/busy",
                    )
                )
            if n in roles.ends:
                monitors.append(
                    _monitor(
                        c,
                        f"Mon_afterAbort_{at}",
                        t,
                        e,
                        [_read(c, f"c/aborted@{e}")],
                        "obs/wrongAbort",
                    )
                )
                _early(c, run, t, e, flying, monitors)
            if n in (roles.start, roles.resume, "Wf_ResumeEmpty"):
                # A resume inherits only the paused run's requests and join
                # slots. A fresh run must clear them or wait for their drops.
                cleared = {r.name for r in t.resets}
                for p in turn_scoped:
                    if p in cleared or (n == roles.resume and p in suspended):
                        continue
                    for x in (0, 1):
                        monitors.append(
                            _monitor(
                                c,
                                f"Mon_stale_{at}_{p}@{x}",
                                t,
                                e,
                                [_read(c, f"{p}@{x}")],
                                "obs/stale",
                            )
                        )
                for fly in flying:
                    monitors.append(
                        _monitor(
                            c,
                            f"Mon_stale_{at}_{fly}",
                            t,
                            e,
                            [_read(c, f"inflight:{fly}")],
                            "obs/stale",
                        )
                    )
    return [m for m in monitors if m is not None]


def _early(
    c: _Copy,
    run: NetSpec,
    t: TransitionSpec,
    e: int,
    flying: list[str],
    monitors: list[TransitionSpec | None],
) -> None:
    at = f"{t.name}@{e}"
    for w in run.transitions:
        if w.name not in c.roles.work:
            continue
        also: list[tuple[str, Any]] = []
        for i in w.inputs:
            name = c.at(i.place.name, e).name
            if i.kind == "exactly" and i.count > 1:
                also.append(("exactly", (name, i.count)))
            else:
                also.append(("read", name))
        also += [("read", c.at(r.name, e).name) for r in w.reads]
        also += [("inhibitor", q.name) for i in w.inhibitors for q in c.both(i.name)]
        monitors.append(_monitor(c, f"Mon_early_{at}_{w.name}", t, e, also, "obs/early"))
    # Failure comes first, then waiting. A waiting end clears retained
    # outputs; unlike native ADK, the net does not replay them on resume.
    # A conflict end needs just a pair; a single-output end needs exclusivity.
    takes = {i.place.name for i in t.inputs}
    for output in sorted(c.roles.outputs):
        if (
            output not in takes
            and FAILED not in takes
            and t.name != c.roles.waiting
            and t.name not in c.roles.conflicts
        ):
            monitors.append(
                _monitor(
                    c,
                    f"Mon_wrongEnd_{at}_{output}",
                    t,
                    e,
                    [_read(c, f"{output}@{e}")],
                    "obs/early",
                )
            )
    if FAILED not in takes:
        monitors.append(
            _monitor(
                c, f"Mon_wrongEnd_{at}_{FAILED}", t, e, [_read(c, f"{FAILED}@{e}")], "obs/early"
            )
        )
        # A parked run calls for the waiting end, unless the turn failed.
        if c.roles.waiting is not None and t.name != c.roles.waiting:
            monitors.append(
                _monitor(
                    c,
                    f"Mon_wrongEnd_{at}_{PARKED}",
                    t,
                    e,
                    [_read(c, f"{PARKED}@{e}")],
                    "obs/early",
                )
            )
    for fly in flying:
        origin = fly[: fly.rindex("@")]
        if origin in c.roles.work and fly.endswith(f"@{e}"):
            monitors.append(
                _monitor(
                    c,
                    f"Mon_earlyFly_{at}_{fly}",
                    t,
                    e,
                    [_read(c, f"inflight:{fly}")],
                    "obs/early",
                )
            )


def _monitor(
    c: _Copy,
    name: str,
    t: TransitionSpec,
    e: int,
    extra: list[tuple[str, Any]],
    obs: str,
) -> TransitionSpec | None:
    """A monitor that marks ``obs`` when ``t`` is enabled in epoch ``e``
    and ``extra`` holds; ``None`` when its
    arcs contradict each other. It tests what ``t`` needs by reads, a count of
    more than one by taking it (the monitor ends the watch), and is inhibited
    by every ``obs/*``."""
    present: dict[str, None] = {}
    counted: dict[str, int] = {}
    absent: dict[str, None] = dict.fromkeys(OBSERVED)
    for i in t.inputs:
        p = c.at(i.place.name, e).name
        if i.kind in ("exactly", "at_least") and i.count > 1:
            counted[p] = max(counted.get(p, 0), i.count)
        else:
            present[p] = None
    for r in t.reads:
        present[c.at(r.name, e).name] = None
    for i in t.inhibitors:
        for q in c.both(i.name):
            absent[q.name] = None
    for kind, value in extra:
        if kind == "read":
            present[value] = None
        elif kind == "exactly":
            p, count = value
            counted[p] = max(counted.get(p, 0), count)
        else:
            absent[value] = None
    for p in counted:
        present.pop(p, None)
    if any(p in absent for p in present) or any(p in absent for p in counted):
        return None
    return TransitionSpec(
        name,
        tuple(exactly(n, c.place(p)) for p, n in counted.items()),
        out(c.place(obs)),
        reads=tuple(c.place(p) for p in present),
        inhibitors=tuple(c.place(p) for p in absent),
    )


def _deposit(o: OutSpec, slots: dict[str, Place[Any]]) -> OutSpec:
    """Carry a known source through an output, preserving other writes."""
    match o:
        case OutPlace(p):
            return out(slots[p.name]) if p.name in slots else o
        case And(cs) | Xor(cs):
            return type(o)(tuple(_deposit(k, slots) for k in cs))
        case _:
            raise ValueError(f"unmodelled workflow output: {o}")


def _dispatch(o: OutSpec, fifo: ArrivalQueue, head: str) -> OutSpec | None:
    """Dispatch to this owner, or (for requests) send a miss back to staging."""
    allowed = {head}
    if fifo.stage:
        allowed.add(fifo.stage[0])
    legs = o.children if isinstance(o, Xor) else (o,)
    kept = tuple(leg for leg in legs if not allowed.isdisjoint(_out_names(leg)))
    if not kept:
        return None  # A missing alternative: the flow monitor checks its activation.
    return kept[0] if len(kept) == 1 else Xor(kept)


def _by_source(
    spec: NetSpec, fifo: ArrivalQueue, colours: dict[str, dict[str, Place[Any]]]
) -> NetSpec:
    """Forget order, not ownership, including in the monitors.

    A positive test chooses a marked source; an empty test, reset or
    drain covers every source. A mover carries a single source through
    its in-flight token. A monitor can test several places independently.
    """
    moves = {fifo.dispatch}
    if fifo.stage:
        moves.add(fifo.stage[1])
    slots = {h: {p: bins[h] for p, bins in colours.items()} for h in fifo.heads()}

    def expand(places: tuple[Place[Any], ...]) -> tuple[Place[Any], ...]:
        if not any(p.name in colours for p in places):
            return places
        return tuple(
            q for p in places for q in (colours[p.name].values() if p.name in colours else (p,))
        )

    ts: list[TransitionSpec] = []
    for t in spec.transitions:
        origin = t.name.removeprefix("complete:")
        if origin in fifo.writers and t.output is not None:
            t = replace(t, output=_deposit(t.output, slots[fifo.writers[origin]]))
        inhibitors, resets = expand(t.inhibitors), expand(t.resets)
        tests = {
            p.name: colours[p.name]
            for p in (*t.reads, *(i.place for i in t.inputs))
            if p.name in colours
        }
        if not tests:
            if inhibitors is not t.inhibitors or resets is not t.resets:
                t = replace(t, inhibitors=inhibitors, resets=resets)
            ts.append(t)
            continue
        for index, choice in enumerate(product(*tests.values())):
            selected = {p: tests[p][h] for p, h in zip(tests, choice, strict=True)}
            output = t.output
            if origin in moves and output is not None:
                (head,) = choice
                if t.name == f"complete:{fifo.dispatch}":
                    output = _dispatch(output, fifo, head)
                    if output is None:
                        continue
                output = _deposit(output, slots[head])
            clear = resets
            for i in t.inputs:
                p = i.place.name
                if p in selected and i.kind == "at_least":
                    clear += tuple(q for q in tests[p].values() if q != selected[p])
            ts.append(
                replace(
                    t,
                    name=f"source:{index}:{t.name}",
                    inputs=tuple(
                        replace(i, place=selected[i.place.name]) if i.place.name in selected else i
                        for i in t.inputs
                    ),
                    reads=tuple(selected.get(p.name, p) for p in t.reads),
                    inhibitors=inhibitors,
                    resets=clear,
                    output=output,
                )
            )
    return replace(spec, transitions=tuple(ts))


def proof_spec(
    split: NetSpec, queues: frozenset[str], arrivals: tuple[ArrivalQueue, ...]
) -> NetSpec:
    """Preserve producer identity before abstracting any unbounded lengths."""
    for fifo in arrivals:
        colours = fifo.colours()
        split = _by_source(split, fifo, colours)
        for name, bins in colours.items():
            if name in queues:
                queues = (queues - {name}) | {p.name for p in bins.values()}
    return project_queues(split, queues)


def project_queues(split: NetSpec, queues: frozenset[str]) -> NetSpec:
    """After VER-004, map positive queue lengths to one. As in Java's
    WorkflowQueues, a deposit leaves one, a drain leaves zero, a dequeue
    can leave either. No test counts these places, so enabledness (and
    quiescence) is preserved. This may add traces, not remove them.
    """
    if not queues:
        return split
    places = {p.name: p for p in split.places}
    ts: list[TransitionSpec] = []
    for t in split.transitions:
        taken: list[str] = []
        for i in t.inputs:
            if i.place.name in queues:
                if i.kind == "one":
                    taken.append(i.place.name)
                elif i.kind != "at_least" or i.count != 1:
                    raise ValueError(f"a queue is counted: {i}")
        if not taken and queues.isdisjoint(_out_names(t.output)):
            ts.append(t)
            continue
        index = 0
        for branch in outcomes(t.output):
            reset = tuple(places[p] for p in sorted((branch & queues).difference(taken)))
            # Java doubles the choices for each input, so the first input
            # varies fastest. product varies its last argument fastest.
            optional = [p for p in reversed(taken) if p not in branch]
            for keep in product((False, True), repeat=len(optional)):
                writes = branch | {p for p, retain in zip(optional, keep, strict=True) if retain}
                ts.append(
                    replace(
                        t,
                        name=f"queue:{index}:{t.name}",
                        resets=(*t.resets, *reset),
                        output=and_(*(places[p] for p in sorted(writes))) if writes else None,
                    )
                )
                index += 1
    return NetSpec(split.name, tuple(ts), split.places)


def _before_fault(m: Model) -> Model:
    """A first invalid transfer is enabled after a prefix of valid ones.
    Keep the offending activation's monitor but not its unbounded effects.
    No other monitor can fire on this prefix: it would disable the transfer
    monitor forever. Only the flow claim uses this prefix."""
    keep = tuple(
        t
        for t in m.spec.transitions
        if (not t.name.startswith("Mon_") or t.name.startswith("Mon_flow_"))
        and (t.name not in m.origins or m.origins[t.name][0] not in m.faults)
    )
    return replace(m, spec=replace(m.spec, transitions=keep))


def _never(ctx: Any) -> None:
    """The action of every model transition: the verifier never runs one, and
    an unbound transition with outputs fails libpetri's IO-015 check."""
    raise AssertionError("verification transitions cannot be executed")


def _verifier(
    m: Model, options: dict[str, Any]
) -> Callable[[lp.SmtProperty], lp.VerificationResult]:
    # VER-017 keys the cache by net identity: build and enumerate once
    # for the whole group of properties, not once per question.
    spec = proof_spec(m.spec, m.queues, m.arrivals)
    net = spec.build({t.name: _never for t in spec.transitions})
    kwargs: dict[str, Any] = {"enumeration_max_classes": 250_000, "linear_bound": False, **options}
    if "state_space_cache" not in kwargs:
        kwargs["state_space_cache"] = lp.StateSpaceCache()
    if m.paused_sinks:
        kwargs["sink_places_when"] = {PAUSED: m.paused_sinks}
    kwargs["assume_atomic_firing"] = True  # already split above

    def prove(prop: lp.SmtProperty) -> lp.VerificationResult:
        return lp.verify(net, prop, initial_marking=m.marking, sink_places=m.sinks, **kwargs)

    return prove


def verify_turns(
    run: NetSpec,
    roles: Roles,
    marking: Mapping[str, int],
    sinks: Iterable[str],
    k: int,
    *,
    deadlock: bool = True,
    until_broken: bool = False,
    **verify_options: Any,
) -> dict[str, lp.VerificationResult]:
    """Prove observations on the watched model and liveness on unobserved
    models. A probe may stop at the first non-proof, never count Unknown."""
    sinks = tuple(sinks)
    results: dict[str, lp.VerificationResult] = {}
    model = turn_model(run, roles, marking, sinks, k, "free", True)
    watched = None
    for claim, obs in CLAIMS.items():
        if obs == "obs/flow" and model.faults:
            check = _verifier(_before_fault(model), verify_options)
        else:
            if watched is None:
                watched = _verifier(model, verify_options)
            check = watched
        results[claim] = check(lp.place_bound(obs, 0))
        if until_broken and not results[claim].is_proven():
            return results
    if not deadlock:
        return results
    bound = _verifier(turn_model(run, roles, marking, sinks, k, "bound", False), verify_options)
    strict = bound(lp.deadlock_free())
    results["deadlock free, aborted only for a cancelled run"] = strict
    if until_broken and not strict.is_proven():
        return results
    free = _verifier(turn_model(run, roles, marking, sinks, k, "free", False), verify_options)
    recovery = free(lp.deadlock_free())
    results["recovers from an abort"] = recovery
    if not until_broken or recovery.is_proven():
        outcomes = [C.EVENT_OUT.name, ACCOUNT]
        expected = k
        if roles.resume:
            outcomes.append(RESUMES)
            expected += k
        results["one end or abort per input"] = free(
            lp.quiescent_count(outcomes, expected, expected)
        )
    return results
