"""``prove:``: a blueprint's claims, checked by libpetri.

Each ordinary claim is one ``verify()`` call on the blueprint's structure (actions
never run). The caller's ``verify_options`` (``timeout_ms``, ``total_budget_ms``)
apply to each ordinary call; a ``priority_semantics`` other than the default raises
``TypeError``. A class limit the caller passes
(``nu_max_classes``, ``enumeration_max_classes``), other than ``None``, wins over
the blueprint's; ``None`` keeps the blueprint's. Name-model inputs are owned by
the blueprint and cannot be passed by the caller. Any other keyword the
blueprint also sets raises ``TypeError``. A claim's options
are the shared ``prove.options`` with the claim's own ``options`` laid over
them key by key.

* **class limits** -- ``nu_max_classes`` and ``enumeration_max_classes`` go
  to libpetri as they are: the state-class graphs it builds stop there, and a
  claim they truncate falls to its other routes or stays unknown.

* **initial marking** -- the blueprint's seeds (``turnPermit`` included),
  then ``initial_marking`` place by place.
* **turns** -- with no ``environment``, the user's inputs come as the
  session's turns do, one after another: ``userIn`` starts with one token,
  and each next turn's input arrives only after an answer is on ``eventOut``
  (a verification-only transition ``turn:next`` moves that answer to
  ``turn:answered`` and puts the next input down). ``deadlock_free`` and
  ``joined_or_dead_lettered`` cover two turns; other claims cover one by default.
  ``k`` sets the number for ordinary claims. Count, sink and quiescent alignment
  check the final rest of the modeled run, not the earlier turn boundaries.
  ``turn: {release: place}`` the next input waits for the release instead
  (``turn:next`` moves it to ``turn:released``), and node runs of earlier
  turns may still be in flight (ADR 0010). Without a release, a ν relay node
  (:attr:`Names.relays`) is not split either, so ``turn:next`` does not wait
  for its runs (see :func:`turn_spec`). ``deadlock_free`` asks every turn for
  an answer (and a release) of its own: see ``answers`` in :func:`turn_spec`.
* **environment** -- the places tokens arrive on from outside: the ``env:``
  places, and for a safety claim ``turnAbort`` too (the runner signals it on
  any failure or abort, at any time). By default each arrives at most ``k``
  times (exactly ``k`` for the claims about the net at rest). As written under
  ``environment``, which must list every ``env:`` place and then models
  ``userIn`` as one of them (no turn order); ``k`` replaces every
  ``arrivals`` bound. An environment place ``initial_marking`` seeds is
  closed: its tokens are the seeded ones. Claims about the net at rest omit
  implicit ``turnAbort`` and ``turnFailed`` arrivals: an abort could clear a turn
  that would otherwise hang.
* **sinks** (deadlock freedom only) -- as written; else where the turn
  protocol leaves its tokens: ``eventOut``, ``turnPermit``, and each mounted
  subnet's unbound ones (a stock ``llm_agent``'s ``inst/turnPermit``, say).
  The ``turn.release`` place is a sink either way.
* **names** (a net with ``match:``) -- the ``mint:`` transitions are declared
  to libpetri as minting (``mint_transitions``; a split node, under ordered
  turns, mints at its ``complete:T:run`` step), and the places a name flows
  through toward a join's key (from a mint's target, a key or a relay target)
  are its ``carrier_places``, under ``fragment_mode="extended"`` (NU-010,
  NU-051). :func:`names` says which, and declares none when the net leaves
  the contract that rests on (a key reached by a token that does not hold
  its name in the field the key reads: another field, an emit's new Event, a
  node's NodeError, or a transition no blueprint plans; or a mint that takes
  a name and mints into a place that carries one). A single mint that marks
  a name-carrying place it does not mint into is left undeclared, with a note.

Open-net contracts use ``verify_open_net()`` on the raw blueprint, with their own
initial marking, arrivals and limits. They do not inherit the turn driver, ``k``
or ordinary proof options.
"""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any, Generic, Literal, assert_never, overload

import libpetri as lp
from typing_extensions import TypeVar

from .. import colours as C
from .._spec import (
    IMMEDIATE,
    VOID,
    And,
    NetSpec,
    Out,
    OutPlace,
    Place,
    TransitionSpec,
    _out_places,
    one,
)
from ..runner.turn import ends_turn, is_abort_place
from .blueprint import (
    _ALIGNMENT_CLAIMS,
    _AT_REST_CLAIMS,
    _FINAL_REST_CLAIMS,
    ActionPlan,
    Blueprint,
    BlueprintError,
    Claim,
    ClaimKind,
    ContractArrival,
    ContractClaim,
    ContractExpectation,
    EnvMode,
    ProofOptions,
    _field_path,
    _timeout_places,
)

TURN_NEXT = "turn:next"
TURNS_LEFT = "turn:remaining"
TURNS_ANSWERED = "turn:answered"
TURNS_QUIET = "turn:quiet"
TURNS_RELEASED = "turn:released"
TURNS_BUSY = "turn:busy"
TURNS_WAITING = "turn:waiting"
TURNS_UNRELEASED = "turn:unreleased"
TURN_ANSWER = "turn:answer"
TURN_RELEASE = "turn:release"
TURN_DROP_ANSWER = "turn:drop:answer"
TURN_DROP_RELEASE = "turn:drop:release"

# Every-turn proofs (:func:`turn_spec` with ``session=True``) wait for libpetri to
# fire turn:next only at rest (a verify option naming rest transitions). Without
# it the untimed verifier may start the next turn while a transition of this one
# is still enabled, which the eager executor never does, and reports violations
# no run has. Until then claims keep the bounded turns their scope names.
SESSION_PROOFS = False


def _drained(spec: NetSpec) -> set[str]:
    """Places a transition tests non-monotonically: an inhibitor, a reset, or an
    ``all`` or ``at_least`` input (VER-004's split criterion)."""
    out = {p.name for t in spec.transitions for p in (*t.inhibitors, *t.resets)}
    return out | {
        i.place.name for t in spec.transitions for i in t.inputs if i.kind in ("all", "at_least")
    }


def _out_names(t: TransitionSpec) -> set[str]:
    return {p.name for p in _out_places(t.output)} if t.output is not None else set()


def quiet_place(transition: str) -> str:
    """The place holding node transition ``transition``'s ``turn:quiet`` token."""
    return f"{TURNS_QUIET}:{transition}"


_Result = TypeVar(
    "_Result", bound=lp.VerificationResult | lp.OpenNetResult, default=lp.VerificationResult
)


@dataclass(frozen=True)
class NetProof(Generic[_Result]):
    """One claim's verdict. Read :attr:`proven`: ``unknown`` is not a proof."""

    label: str
    result: _Result
    kind: ClaimKind | Literal["contract"]
    scope: str = ""
    """What the proof assumed arrives from outside, e.g. ``the first turn only;
    turnAbort: at most 1 arrival(s)``: a claim proven over one turn says nothing
    about the second."""
    notes: tuple[str, ...] = ()
    """Assumptions the verdict rests on, and options that had no effect."""

    @property
    def proven(self) -> bool:
        return self.result.is_proven()

    @property
    def violated(self) -> bool:
        return self.result.is_violated()


_BlueprintProof = NetProof | NetProof[lp.OpenNetResult]


def _structural(ctx: Any) -> None:
    raise AssertionError("verification never runs an action")


def _property(c: Claim) -> lp.SmtProperty:
    match c.kind:
        case "joined_or_dead_lettered":
            return lp.joined_or_dead_lettered(c.places[0])
        case "deadlock_free":
            return lp.deadlock_free()
        case "place_bound":
            return lp.place_bound(c.places[0], c.bound)
        case "unreachable":
            return lp.unreachable(list(c.places))
        case "mutual_exclusion":
            return lp.mutual_exclusion(list(c.places))
        case "quiescent_count":
            assert c.count_range is not None
            lo, hi = c.count_range
            return lp.quiescent_count(c.places, lo, math.inf if hi is None else hi, c.waived_by)
        case "terminates_at_sink":
            return lp.terminates_at_sink()
        case "name_aligned":
            return lp.name_aligned(c.places)
        case "quiescent_name_aligned":
            return lp.quiescent_name_aligned(c.places)


def _with_k(mode: EnvMode, k: int | None) -> EnvMode:
    kind, lo, hi = mode
    if kind != "arrivals" or k is None:
        return mode
    return (kind, k, k) if lo == hi else (kind, min(lo, k), k)


def _lp_mode(mode: EnvMode) -> lp.EnvironmentAnalysisMode:
    kind, lo, hi = mode
    if kind == "always":
        return lp.always_available()
    if kind == "bounded":
        return lp.bounded(hi)
    return lp.arrivals(lo, hi) if lo else lp.arrivals(hi)


def _describe(
    places: list[str], mode: EnvMode | None, turns: int | None, seeded: int, after: str
) -> str:
    """The run a claim covers, in words (``NetProof.scope``)."""
    parts: list[str] = []
    if turns == 1:
        parts.append("the first turn only")
    elif turns is not None:
        text = f"the first {turns} turns only, each input after the previous {after}"
        if after == "answer" and any(ends_turn(p) for p in places):
            # turn:next takes an answer: an aborted turn has none, so the model
            # puts no input after it (the runtime does, once the abort is taken).
            # With a release it takes the release, which an aborted turn may
            # have put down.
            text += " (no turn after an aborted one)"
        parts.append(text)
    elif seeded:
        parts.append(f"userIn: the {seeded} token(s) initial_marking seeds, no further turn")
    if places and mode is not None:
        kind, lo, hi = mode
        each = " each" if len(places) > 1 else ""
        if kind == "always":
            how = "always available"
        elif kind == "bounded":
            how = f"at most {hi} at a time{each}, refilled"
        elif lo == hi:
            how = f"exactly {hi} arrival(s){each}"
        elif lo == 0:
            how = f"at most {hi} arrival(s){each}"
        else:
            how = f"{lo} to {hi} arrivals{each}"
        text = f"{', '.join(places)}: {how}"
        if kind == "arrivals" and C.USER_IN.name in places:
            text += " (userIn in any order, not turn by turn)"
        parts.append(text)
    return "; ".join(parts) or "closed: the initial marking only, nothing arrives"


def _final_rest_scope(
    scope: str, claim: Claim, turns: int | None, mode: EnvMode | None, seeded: int, after: str
) -> str:
    if claim.kind not in _FINAL_REST_CLAIMS:
        return scope
    scope += "; at rest of the whole modeled run (does not prove rest is reached)"
    scope += "; no implicit turnAbort or turnFailed arrivals"
    if max(turns or 0, mode[2] if mode and mode[0] == "arrivals" else 0, seeded) > 1:
        scope += (
            "; earlier turn boundaries are not checked independently; leftover tokens can count"
        )
    if turns and turns > 1 and after == "answer":
        scope += "; turn:next moves earlier answers to turn:answered, outside eventOut"
    return scope


@dataclass(frozen=True)
class Names:
    """How a net with ``match:`` passes its names to libpetri's ν routes."""

    mints: tuple[str, ...]
    """The ``mint:`` transitions to declare as ``mint_transitions`` (as
    ``complete:T:run`` once :func:`turn_spec` splits ``T``): each writes a fresh
    name into every name-carrying place it marks."""
    carriers: tuple[str, ...]
    """Places a name flows through toward a join's key, from a mint's target, a key
    or a relay target (``carrier_places``)."""
    relays: tuple[str, ...]
    """``node:`` transitions whose run takes a name: a coloured consumer (it relays
    the name, under the NU-051 contract the notes state, or drains it) or a
    ``node:`` join (its relay targets are checked by NU-054). :func:`turn_spec`
    does not split them, since libpetri cannot follow a name through a split
    (VER-004)."""
    notes: tuple[str, ...] = ()
    declared: bool = True
    """``False`` when the net leaves the contract libpetri's ν route rests on (the
    notes say where): no name is passed to libpetri, so it cannot use that route."""


_Path = tuple[str, ...]
"""Where a token holds a name (``()``: the token is the name)."""


@dataclass(frozen=True)
class _Lost:
    """A token that reaches a key without the name its writer took: the cause, in
    words, for the place ``at`` it is put on."""

    at: str
    why: str


@dataclass(frozen=True, slots=True)
class _Writer:
    """What an original action output does with a name, before port fusion."""

    mint: _Path | None
    relay: _Path | None
    checked: tuple[tuple[str, _Path], ...]


@dataclass(frozen=True)
class _Flow:
    """What a transition does with names, under the root's place names."""

    kind: str
    keys: tuple[tuple[str, _Path], ...]
    writes: Mapping[str, Sequence[_Writer]]
    """Successful coloured outputs. Keep every source port when outputs fuse."""
    errors: frozenset[str]
    """The places a node's error branch marks (with a ``NodeError``)."""

    @property
    def minted(self) -> frozenset[str]:
        return frozenset(
            p for p, writers in self.writes.items() if any(w.mint is not None for w in writers)
        )

    def checks(self, output: str, source: str, path: _Path) -> bool:
        writers = self.writes.get(output, ())
        required = (source, path)
        return bool(writers) and all(required in w.checked for w in writers)


def _own_flow(plan: ActionPlan) -> _Flow:
    marks = dict.fromkeys(
        p.name
        for i, branch in enumerate(plan.branches)
        if i != plan.error
        for p in branch.places
        if not p.is_unit
    )
    mints, relays = dict(plan.mints), dict(plan.relays)
    checked: dict[str, list[tuple[str, _Path]]] = defaultdict(list)
    for p, q, path in plan.contract:
        checked[p].append((q, path))
    writes = {p: (_Writer(mints.get(p), relays.get(p), tuple(checked.get(p, ()))),) for p in marks}
    errors = (
        frozenset(p.name for p in plan.branches[plan.error].places)
        if plan.error is not None
        else frozenset()
    )
    return _Flow(plan.kind, plan.keys, writes, errors)


def _mounted_flow(flow: _Flow, places: Mapping[str, str]) -> _Flow:
    writes: dict[str, list[_Writer]] = defaultdict(list)
    for p, writers in flow.writes.items():
        writes[places[p]].extend(
            replace(w, checked=tuple((places[q], path) for q, path in w.checked))
            if w.checked
            else w
            for w in writers
        )
    return _Flow(
        flow.kind,
        tuple((places[p], path) for p, path in flow.keys),
        writes,
        frozenset(places[p] for p in flow.errors),
    )


def _flows(bp: Blueprint) -> dict[str, _Flow]:
    """Each blueprint transition's :class:`_Flow`, mounted ones included."""
    out = {t: _own_flow(plan) for t, plan in bp.plans.items()}
    for m in bp.mounts:
        if m.child is not None:
            out.update(
                (m.transition(t), _mounted_flow(f, m.places)) for t, f in _flows(m.child).items()
            )
    return out


def _outs(t: TransitionSpec) -> set[str]:
    """The coloured places ``t`` marks (a unit token holds no name)."""
    if t.output is None:
        return set()
    return {p.name for p in _out_places(t.output) if not p.is_unit}


def _field(path: _Path) -> str:
    return ".".join(path) or "self"


_Reach = dict[_Path | _Lost, str]
"""Where the names reaching a place sit, each with where it came from."""


def _carried(t: str, f: _Flow | None, o: str, got: _Reach) -> _Reach:
    """What plain transition ``t`` puts on ``o`` of the names ``got`` it took."""
    if f is None:
        return {_Lost(o, f"{t} marks {o} with a token no blueprint says holds the name"): ""}
    if f.kind == "emit":
        return {_Lost(o, f"{t}'s emit puts a new Event on {o}, which holds no name it took"): ""}
    out: _Reach = dict(got) if f.kind == "move" or o in f.writes else {}
    if f.kind == "node" and o in f.errors:
        why = (
            f"{t}'s error branch marks {o} with a NodeError, which holds the node's name, "
            "not the name its run took"
        )
        out[_Lost(o, why)] = ""
    return out


def names(bp: Blueprint) -> Names | None:
    """``bp``'s :class:`Names`, or ``None`` when no transition has a ``match:``.

    A name flows from a mint's target, or a join's key or relay target, through
    the transitions that take it (a join ends it, unless it relays; a mint's
    minted places get a fresh name, so none passes through them). A place it
    flows into is a carrier when a key can be reached from there. A ``node:``
    transition that takes a name is assumed to put it into every name-carrying
    place it marks, in the same field (the relay contract, NU-051): ``move``
    forwards its token, a node function must copy the field itself.

    Names are declared only while the net keeps the contract libpetri's ν route
    rests on (NU-050, NU-051): every token that reaches a key holds its name in
    the field the key reads (not another field, an emit's new Event, a node's
    NodeError, or the token of a transition no blueprint plans), and no
    ``mint:`` transition other than a join takes a name and mints into a place
    that carries one. Else :attr:`Names.declared` is ``False`` and the notes
    say why. A mint that marks a name-carrying place it does not mint into is
    left out of :attr:`Names.mints` (a note says so); the other names stay
    declared. A mint that takes a name and whose fresh names reach no key is
    no ν mint (libpetri reads it as a forward of what it takes), and a join's
    fresh name may not reach a key: a note says so, and the join is not
    declared. A transition with no ``mint:`` that starts the tokens a key is
    reached by (it takes no token another transition puts down) gets a note
    naming the ``mint:`` it lacks. When its outputs cannot take a mint (``check``'s
    rule), the note names the one transition after it that takes them all on toward
    the key and can, or else says only where a ``mint:`` goes.
    """
    g = _graph(bp)
    if g is None:
        return None
    notes = _relay_notes(g)
    mints, mint_notes, mint_breaks = _mint_check(g)
    notes += mint_notes
    outside = sorted(p for p in bp.env if p in g.coloured)
    notes += [_outside_note(p) for p in outside]
    notes += _missing_mint_notes(g, outside)
    broken = _name_breaks(g) + mint_breaks
    relays = _relays(bp, g)
    if broken:
        notes.extend(
            f"{b}: names are not declared, so libpetri cannot use its ν route" for b in broken
        )
        return Names((), (), relays, tuple(notes), declared=False)
    matched = {t.name for t in g.joins}
    contract = [r for r in relays if r not in matched]
    checked = [
        r
        for r in contract
        if r in bp.plans or all(g.flows[r].checks(o, p, path) for o, p, path in _entries(g, r))
    ]
    mounted = [r for r in contract if r not in checked]
    if checked:
        node = "node" if len(checked) == 1 else "nodes"
        notes.append(
            f"relay contract (NU-051) for {node} {', '.join(checked)}: a run puts the name it "
            "took into each place it marks that carries one, in the same field; checked at "
            "run time (a run that breaks it fails as the node's error: RelayContractError, "
            "or a NodeError on its error: branch)"
        )
    if mounted:
        node = "node" if len(mounted) == 1 else "nodes"
        notes.append(
            f"relay contract (NU-051) assumed, not checked at run time, for mounted {node} "
            f"{', '.join(mounted)}: a run puts the name it took into each place it marks that "
            "carries one, in the same field (the mounted net's own names do not cover it)"
        )
    return Names(tuple(mints), tuple(sorted(g.carriers)), relays, tuple(notes))


def relay_contract(bp: Blueprint) -> dict[str, tuple[tuple[str, str, _Path], ...]]:
    """Per root ``node:`` that takes a name and is no join, the relay contract its
    runs are checked against (:attr:`ActionPlan.contract`): each name-carrying
    place it marks, with each name-carrying input and the field path that input
    holds a name at. Empty unless the names are declared (:func:`names`): only
    then do the ν proofs assume the contract. A mounted child's nodes run its own
    plans, checked against the child's own contract; where that does not cover
    the parent's, the note under the verdict says it is assumed."""
    g = _graph(bp)
    if g is None or _name_breaks(g) or _mint_check(g)[2]:
        return {}
    matched = {t.name for t in g.joins}
    out: dict[str, tuple[tuple[str, str, _Path], ...]] = {}
    for t in _relays(bp, g):
        if t in matched or t not in bp.plans:
            continue
        out[t] = tuple(sorted(_entries(g, t)))
    return {t: entries for t, entries in out.items() if entries}


def _entries(g: _Graph, t: str) -> set[tuple[str, str, _Path]]:
    """``t``'s relay contract entries: (place it marks, input, field path)."""
    held = {
        (p, path)
        for p in g.ins[t] & g.coloured
        for path in g.reach.get(p, {})
        if isinstance(path, tuple)
    }
    return {(o, p, path) for o in g.passed[t] & g.coloured for p, path in held}


@dataclass(frozen=True)
class _Graph:
    """How names flow through a net with ``match:``: what :func:`names` checks."""

    spec: NetSpec
    flows: dict[str, _Flow]
    joins: list[TransitionSpec]
    minted: dict[str, frozenset[str]]
    """Transition -> the places it marks with a fresh name."""
    plain: list[TransitionSpec]
    """The transitions without ``match:``."""
    ins: dict[str, set[str]]
    """Transition -> its input places that carry a value (unit places left out)."""
    passed: dict[str, set[str]]
    """The places a plain transition marks that do not get a fresh name there."""
    leads: set[str]
    """The places a key can be reached from."""
    reach: dict[str, _Reach]
    carriers: set[str]
    coloured: set[str]
    """Every place that holds a name: keys, relay targets and carriers."""
    key_of: dict[str, str]
    """Key place -> the join that keys it."""


def _nearest_key(g: _Graph, o: str) -> tuple[str, str, _Path | None]:
    """The first key lead ``o`` reaches over plain transitions (breadth first),
    the join that keys it, and the path that join reads (``None`` if unknown)."""
    frontier, seen = [o], {o}
    while frontier:
        nxt: list[str] = []
        for q in frontier:
            if q in g.key_of:
                j = g.key_of[q]
                fj = g.flows.get(j)
                keys = fj.keys if fj is not None else ()
                return q, j, next((path for p, path in keys if p == q), None)
            for s in g.plain:
                if q in g.ins[s.name]:
                    nxt += sorted(g.passed[s.name] & g.leads - seen)
                    seen |= g.passed[s.name] & g.leads
        frontier = nxt
    raise AssertionError(f"lead {o} reaches no key")


def _graph(bp: Blueprint) -> _Graph | None:
    spec = bp.spec
    joins = [t for t in spec.transitions if t.match is not None]
    if not joins:
        return None
    flows = _flows(bp)
    key_of = {p.name: t.name for t in joins if t.match for p, _ in t.match.keys}
    keyed = set(key_of)
    relayed = {p.name for t in joins if t.match for p, _ in t.match.relay_to}
    minted = {t: ps for t, f in flows.items() if (ps := f.minted)}
    plain = [t for t in spec.transitions if t.match is None]
    ins = {
        t.name: {i.place.name for i in t.inputs if not i.place.is_unit} for t in spec.transitions
    }
    passed = {t.name: _outs(t) - minted.get(t.name, frozenset()) for t in plain}
    leads = _leads(keyed, plain, ins, passed)
    reach = _reach(flows, plain, ins, passed, leads)
    named = {p for p, r in reach.items() if r}
    carriers = (named & leads) - keyed - relayed
    return _Graph(
        spec=spec,
        flows=flows,
        joins=joins,
        minted=minted,
        plain=plain,
        ins=ins,
        passed=passed,
        leads=leads,
        reach=reach,
        carriers=carriers,
        coloured=keyed | relayed | carriers,
        key_of=key_of,
    )


def _leads(
    keyed: set[str],
    plain: list[TransitionSpec],
    ins: dict[str, set[str]],
    passed: dict[str, set[str]],
) -> set[str]:
    """The places a key can be reached from, over plain transitions."""
    leads = set(keyed)
    while True:
        more = {p for t in plain if passed[t.name] & leads for p in ins[t.name]} - leads
        if not more:
            return leads
        leads |= more


def _declared_paths(flows: Mapping[str, _Flow]) -> dict[str, _Reach]:
    reach: dict[str, _Reach] = {}
    for t, f in flows.items():
        for p, path in f.keys:
            reach.setdefault(p, {}).setdefault(path, f"as {t} keys it")
        for p, writers in f.writes.items():
            for w in writers:
                if w.mint is not None:
                    reach.setdefault(p, {}).setdefault(w.mint, f"minted by {t}")
                if w.relay is not None:
                    reach.setdefault(p, {}).setdefault(w.relay, f"relayed by {t}")
    return reach


def _reach(
    flows: dict[str, _Flow],
    plain: list[TransitionSpec],
    ins: dict[str, set[str]],
    passed: dict[str, set[str]],
    leads: set[str],
) -> dict[str, _Reach]:
    """Where the names reaching each place sit, from the mints, relays and keys on."""
    reach = _declared_paths(flows)
    changed = True
    while changed:
        changed = False
        for t in plain:
            got: _Reach = {}
            for i in ins[t.name]:
                got.update(reach.get(i, {}))
            if not got:
                continue
            for o in passed[t.name] & leads:
                have = reach.setdefault(o, {})
                for path, origin in _carried(t.name, flows.get(t.name), o, got).items():
                    if path not in have:
                        have[path] = origin
                        changed = True
    return reach


def _relays(bp: Blueprint, g: _Graph) -> tuple[str, ...]:
    """The ``node:`` transitions that take a name-carrying place (:attr:`Names.relays`)."""
    nodes = set(bp.node_transitions)
    return tuple(
        t.name for t in g.spec.transitions if t.name in nodes and g.ins[t.name] & g.coloured
    )


def _key_breaks(g: _Graph) -> list[str]:
    """Each key reached by a token that does not hold its name in the field it reads."""
    broken: list[str] = []
    for t in g.joins:
        f = g.flows.get(t.name)
        for q, key in f.keys if f is not None else ():
            for path, origin in g.reach.get(q, {}).items():
                if isinstance(path, _Lost):
                    onto = f", and that token reaches {q}" if path.at != q else ""
                    broken.append(f"{t.name} keys {q} by {_field(key)}, but {path.why}{onto}")
                elif path != key:
                    broken.append(
                        f"{t.name} keys {q} by {_field(key)}, but the name reaches it at "
                        f"{_field(path)} ({origin})"
                    )
    return broken


def _name_breaks(g: _Graph) -> list[str]:
    """Find projection conflicts and declarations that cover only some fused writers."""
    broken = _key_breaks(g)
    for t in g.spec.transitions:
        f = g.flows.get(t.name)
        if f is None:
            continue
        unnamed = f.errors | _timeout_places(t.output)
        for p in sorted(f.writes.keys() & g.coloured):
            writers = f.writes[p]
            first = writers[0]
            shape = (first.mint, first.relay)
            if len(writers) > 1 and any((w.mint, w.relay) != shape for w in writers):
                broken.append(
                    f"{t.name} writes {p} through fused outputs with different mint: or relay: "
                    "declarations"
                )
            elif shape != (None, None) and p in unnamed:
                broken.append(
                    f"{t.name} declares a name on {p}, but its error branch or timeout writes "
                    "it without one"
                )
    return broken


def _name_fields(g: _Graph, where: str) -> dict[str, _Path]:
    """One projection per coloured place, consistent with what each reader keys."""
    if broken := _name_breaks(g):
        raise BlueprintError(where, broken[0], "use the same field in match:, mint: and relay:")
    fields: dict[str, _Path] = {}
    for p in sorted(g.coloured):
        reached = g.reach.get(p, {})
        if len(reached) == 1 and isinstance(key := next(iter(reached)), tuple):
            fields[p] = key
            continue
        candidates = ", ".join(
            key.why if isinstance(key, _Lost) else f"{_field(key)} ({origin})"
            for key, origin in reached.items()
        )
        raise BlueprintError(
            where, f"{p!r} needs one unambiguous name field, found {candidates or 'none'}"
        )
    return fields


def _name_writer_error(
    g: _Graph,
    t: TransitionSpec,
    p: str,
    fields: Mapping[str, _Path],
    mints: set[str],
) -> str | None:
    f = g.flows.get(t.name)
    if f is None:
        return "no blueprint checks its name"
    if p in f.errors:
        return "its error branch writes a NodeError, not the correlation name"
    if p in _timeout_places(t.output):
        return "its timeout writes a token without the correlation name"
    key = fields[p]
    # _name_fields has checked that every successful writer has the same declaration.
    writer = f.writes[p][0]
    if t.match is not None:
        return None if writer.relay == key else f"the join must relay it by {_field(key)}"
    if writer.mint is not None:
        if t.name not in mints:
            return "its mint does not mint every coloured output or takes a name before minting"
        return None
    taken = g.ins[t.name] & g.coloured
    got: _Reach = {fields[q]: q for q in taken}
    carries = _carried(t.name, f, p, got)
    if set(carries) != {key}:
        return f"it does not mint or forward a name at {_field(key)}"
    if f.kind == "node" and not all(f.checks(p, q, key) for q in taken):
        return f"its node does not check that it forwards {_field(key)} into {p!r}"
    return None


def _checked_mints(g: _Graph, where: str) -> tuple[str, ...]:
    """Validate every writer, including on a relay target that leads to no key."""
    fields = _name_fields(g, where)
    mints, _, _ = _mint_check(g)
    declared = set(mints)
    for t in g.spec.transitions:
        for p in sorted(_out_names(t) & g.coloured):
            if problem := _name_writer_error(g, t, p, fields, declared):
                raise BlueprintError(
                    where,
                    f"unchecked name writer {t.name!r} on {p!r}: {problem}",
                    "use only writers with checked names, or route the output elsewhere",
                )
    return tuple(mints)


def _validate_alignment(bp: Blueprint) -> None:
    queries = [
        (i, c)
        for i, c in enumerate(bp.proof.claims)
        if isinstance(c, Claim) and c.kind in _ALIGNMENT_CLAIMS
    ]
    if not queries:
        return
    g = _graph(bp)
    for i, claim in queries:
        where = f"prove.claims[{i}].{claim.kind}"
        for j, p in enumerate(claim.places):
            if g is None or p not in g.coloured:
                raise BlueprintError(
                    f"{where}[{j}]",
                    f"{p!r} is not a coloured place of the ν fragment",
                    "name only match keys, relay targets or carriers that lead to a match key",
                )
    assert g is not None
    i, claim = queries[0]
    _checked_mints(g, f"prove.claims[{i}].{claim.kind}")


# What a broken name chain costs, in words true with or without budget_places: the
# notes here never say what a budget decides (_budget and _verify say that).
_NOT_BY_NAME = "libpetri cannot decide the claims by name"


def _relay_notes(g: _Graph) -> list[str]:
    """A note for each join output that leads to a key without a ``relay:``."""
    notes: list[str] = []
    for t in g.joins:
        own: set[str] = {p.name for p, _ in t.match.relay_to} if t.match else set()
        for o in sorted(_outs(t) & g.leads - own - g.minted.get(t.name, frozenset())):
            q, j, key = _nearest_key(g, o)
            field = _field(key) if key is not None else "<field>"
            where = f"which is {j}'s key" if q == o else f"which reaches {j}'s key {q}"
            notes.append(
                f"{t.name} puts its token on {o}, {where}, but does not relay the name it "
                f"joined there, so that name is not followed to the key and {_NOT_BY_NAME}; "
                f"add relay: {{{o}: {field}}} to {t.name}"
            )
    return notes


_MintKind = Literal["mint", "note", "broken", "skip"]


def _mint_check(g: _Graph) -> tuple[list[str], list[str], list[str]]:
    """The declared mints, the notes on the undeclared ones, and the broken contracts."""
    mints: list[str] = []
    notes: list[str] = []
    broken: list[str] = []
    for t in g.spec.transitions:
        if t.name not in g.minted:
            continue
        kind, text = _mint_verdict(g, t)
        match kind:
            case "mint":
                mints.append(t.name)
            case "note":
                notes.append(text)
            case "broken":
                broken.append(text)
            case "skip":
                pass
            case _:
                assert_never(kind)
    return mints, notes, broken


def _mint_verdict(g: _Graph, t: TransitionSpec) -> tuple[_MintKind, str]:
    """How the mint check reads ``t``: ``"mint"`` (libpetri may be told of it),
    ``"note"`` or ``"broken"`` with the text, or ``"skip"`` (no ν mint)."""
    minted = g.minted[t.name]
    own: set[str] = {p.name for p, _ in t.match.relay_to} if t.match else set()
    if t.match is not None and (remint := sorted(minted & g.coloured - own)):
        shown = ", ".join(remint)
        verb = "carries" if len(remint) == 1 else "carry"
        return (
            "note",
            f"{t.name} is a join and mints into {shown}, which {verb} a name a join keys: "
            "libpetri gives a join no mint role and reads that output as a re-mint "
            f"(NU-010, NU-054), so {_NOT_BY_NAME}; mint the new name in a plain "
            "transition after the join",
        )
    taken = sorted(g.ins[t.name] & g.coloured) if t.match is None else []
    if taken and not minted & g.coloured:
        # Its fresh names reach no key: libpetri reads it as a forward or drain
        # of what it takes, so it is no ν mint.
        return ("skip", "")
    if taken:
        return (
            "broken",
            f"{t.name} takes the name on {', '.join(taken)} and mints a fresh one, so "
            "libpetri reads it as a relay of the name it took (NU-051)",
        )
    f = g.flows[t.name]
    rest = _outs(t) & g.coloured - minted - own
    fixable = sorted(rest & f.writes.keys())
    fixed = sorted(rest - f.writes.keys())  # the error branch's NodeError, or a timeout's token
    if not (fixable or fixed):
        return ("mint", "")
    parts: list[str] = []
    if fixable:
        shown = ", ".join(fixable)
        verb = "carries" if len(fixable) == 1 else "carry"
        parts.append(f"{shown} {verb} a name it does not mint; add {shown} to its mint:")
    if fixed:
        shown = ", ".join(fixed)
        parts.append(
            f"its error branch or timeout marks {shown}, whose token holds no name it "
            f"mints (a NodeError holds the node's name), so no join may key {shown} "
            "and no name may flow into it"
        )
    return (
        "note",
        f"{t.name} is not declared to mint, so the names it starts are not told "
        f"apart and {_NOT_BY_NAME}: " + "; ".join(parts),
    )


def _outside_note(p: str) -> str:
    # A name from outside: libpetri refuses every claim it would decide by name
    # (VER-006), and a mint: on the transition that takes it would not change that.
    return (
        f"{p} is an env: place, and a join keys on the name its tokens carry: verify "
        "cannot assume a name from outside is fresh (VER-006), so libpetri decides no "
        "claim by name; mint the name in the net, and carry the outside value in "
        "another field"
    )


def _starts(g: _Graph, outside: list[str]) -> dict[str, set[str]]:
    """Each transition with no ``mint:`` that starts tokens a key is reached by
    (followed back from the key over plain transitions to one that takes no token
    another transition puts down), and the keys it reaches."""
    producers = {p for t in g.spec.transitions for p in _outs(t)}
    starts: dict[str, set[str]] = {}
    for q in sorted(g.key_of):
        frontier, seen = {q}, {q}
        while frontier:
            nxt: set[str] = set()
            for s in g.plain:
                if s.name in g.minted or not g.passed[s.name] & frontier:
                    continue
                if s.name in g.flows and not g.ins[s.name] & (producers | set(outside)):
                    starts.setdefault(s.name, set()).add(q)
                nxt |= g.ins[s.name] & g.leads - seen
            seen |= nxt
            frontier = nxt
    return starts


def _mint_line(g: _Graph, s: str) -> list[str] | None:
    """The ``mint:`` entries ``s`` needs, or ``None`` when one of its outputs
    toward a key cannot take a mint (``check``'s rule for a ``mint:``)."""
    paths: list[str] = []
    for o in sorted(g.passed[s] & g.leads):
        _, _, key = _nearest_key(g, o)
        if key is None:
            paths.append(f"{o}.<field>")
            continue
        place = g.spec.place_named(o)
        try:
            if place is not None:
                _field_path(s, place, _field(key), "mint target", mint=True)
        except BlueprintError:
            return None
        paths.append(o if key == () else f"{o}.{_field(key)}")
    return paths


def _missing_mint_fix(g: _Graph, start: str) -> str:
    """What to add for ``start``'s missing ``mint:``."""
    at, line, seen_at = start, _mint_line(g, start), {start}
    while line is None:
        # The tokens it starts cannot hold a name: the mint goes on the one
        # transition that takes all of them on toward the key.
        toward = g.passed[at] & g.leads
        onward = [
            s.name
            for s in g.plain
            if s.name in g.flows and s.name not in g.minted and s.name not in seen_at
            if toward <= g.ins[s.name] and g.passed[s.name] & g.leads
        ]
        if len(onward) != 1:
            break
        at = onward[0]
        seen_at.add(at)
        line = _mint_line(g, at)
    if line is None:
        return (
            "add mint: to the first transition that writes the name into a str place or a str field"
        )
    if at != start:
        return (
            f"{start}'s tokens cannot hold a name, so add mint: [{', '.join(line)}] "
            f"to {at}, which takes them on toward the keys"
        )
    return f"add mint: [{', '.join(line)}] to {start}"


def _missing_mint_notes(g: _Graph, outside: list[str]) -> list[str]:
    """A note for each transition that starts the tokens a key is reached by without a
    ``mint:``: its tokens hold no fresh name, and libpetri's reason names it with the
    nodes that only pass the name on."""
    return [
        f"{start} has no mint:, yet its tokens reach the join keys {', '.join(sorted(qs))}: "
        f"they hold no fresh name, so the joins cannot tell them apart and {_NOT_BY_NAME} "
        "(libpetri's reason may also name a node that only passes "
        f"the name on, which needs no mint:); {_missing_mint_fix(g, start)}"
        for start, qs in sorted(_starts(g, outside).items())
    ]


@dataclass(frozen=True)
class _Run:
    kwargs: dict[str, Any]
    scope: str
    notes: tuple[str, ...]
    turns: int | None
    """Turns in sequence (two or more run on :func:`turn_spec`), or ``None``."""
    session: bool = False
    """The claim runs on :func:`turn_spec`'s session: every turn, without end."""
    answers: bool = False
    """The claim asks each turn for its answer (:func:`turn_spec`, ``answers=True``)."""

    @property
    def model(self) -> str:
        """Which net the claim is checked on: ``session``, ``turns`` or ``net``, the
        last two with ``+answers`` when each turn must have its own."""
        if self.session:
            return "session"
        base = "turns" if self.turns is not None and self.turns > 1 else "net"
        return base + "+answers" if self.answers else base


def _untested(spec: NetSpec) -> list[Place[Any]]:
    """Places no transition consumes, reads or inhibits: nothing in the net sees them."""
    tested = {
        p.name
        for t in spec.transitions
        for p in (*(i.place for i in t.inputs), *t.reads, *t.inhibitors)
    }
    return [p for p in spec.places if p.name not in tested]


def _ordered_turn_places(bp: Blueprint) -> tuple[Place[Any], Place[Any]] | None:
    """Resolve the two places in the net; `env:` can name an unused catalog colour."""
    if C.USER_IN.name not in bp.env:
        return None
    user_in = bp.spec.place_named(C.USER_IN.name)
    event_out = bp.spec.place_named(C.EVENT_OUT.name)
    if user_in is None or event_out is None:
        return None
    return user_in, event_out


def _generator(bp: Blueprint) -> Callable[[str], str]:
    """Checks each name the turn model adds against the net's own."""
    used = set(bp.spec.transition_names)

    def generated(name: str) -> str:
        if name in used or bp.spec.has_place(name):
            raise BlueprintError(
                "prove",
                f"the ordered-turn model would add {name!r}, which the net already uses",
                "rename the conflicting place or transition in the blueprint",
                bp.source,
            )
        used.add(name)
        return name

    return generated


def _one_turn(bp: Blueprint) -> NetSpec:
    """The net with one turn on it, which must get its answer (:func:`_answer_steps`)."""
    ports = _ordered_turn_places(bp)
    assert ports is not None
    return bp.spec.with_transitions(*_answer_steps(bp, ports[1], _generator(bp)))


def turn_spec(bp: Blueprint, *, session: bool = False, answers: bool = False) -> NetSpec | None:
    """``bp``'s net as a session runs it turn after turn.

    ``session``: the turns never end. ``turn:next`` takes no ``turn:remaining``
    token and keeps no ``turn:answered``: it takes the answer off ``eventOut``,
    as the runtime's egress does, and clears every place no transition of the
    net consumes, reads or inhibits (:func:`_untested`). Those places change
    nothing a later turn does, so clearing them only keeps the reachable
    markings finite: a claim about one of them is then a claim about one turn,
    every turn. With a release, ``turn:next`` takes the release and clears
    ``eventOut`` too.

    Under ``session`` the in-flight split is the session's own: every transition
    whose output another tests with an inhibitor, reset or drain (libpetri's
    VER-004 criterion) is split into itself, which takes its inputs and marks
    ``inflight:T`` and ``turn:busy``, and ``complete:T``, which puts its output
    down. ``turn:next`` waits until ``turn:busy`` is empty, as the next input
    comes after the turn's work, and the claim is verified with
    ``assume_atomic_firing`` since nothing is left for libpetri to split. Left to
    libpetri, an action in flight when the next turn starts could stay in flight
    through every later turn, and the session would never be finite. Two firings
    of one transition may still be in flight together: ``turn:busy`` counts them
    and orders nothing.

    ``turn:next`` puts the next turn's input on ``userIn`` once an answer is on
    ``eventOut`` (it moves the answer to ``turn:answered``) and no node run is
    in flight: a turn's invocation lasts until its node runs have put their
    outputs down, and the next turn waits for it. To see the runs, each
    ``node:`` transition ``T`` is split in two: ``T`` consumes its inputs and
    marks ``inflight:T:run``, ``complete:T:run`` puts ``T``'s output down.

    The deposit has the shape of libpetri's own completion step (VER-004: named
    ``complete:<x>``, its one input ``inflight:<x>``), which the verifier never
    splits again. It is the run's completion already, and splitting it would
    add a step per node run and nothing else. ``T`` itself is split, since
    ``turn:next`` inhibits its output, so ``T`` takes its own
    ``turn:quiet:T`` token and its completion gives it back: ``turn:next``
    (which reads them all) cannot slip in between. One token per node keeps
    the runs of different nodes independent of each other, which the
    verifier's partial-order reduction (VER-024) needs; a shared token would
    make every node run depend on every other. Holding ``turn:quiet:T``
    orders two starts of ``T`` only, and their deposits are tested by
    ``turn:next`` alone, so no behaviour is lost.

    With a release place (``turn.release``, ADR 0010) ``turn:next`` takes the
    release instead and tests no node run: a turn's tail may still run when
    the next input comes, so nothing is split and no ``turn:quiet`` token is
    added (it would order a node's start in one turn against its start in the
    next, which the runtime allows).

    ``answers`` (``deadlock_free``): the model also takes answers off
    ``eventOut`` as the runtime does (:func:`_answer_steps`), and ``turn:next``
    then waits for the turn's ``turn:answered`` (or ``turn:released``) mark.

    A node whose run carries a ν name (:attr:`Names.relays`) is not split:
    libpetri cannot follow a name through a split (VER-004), so the verifier
    fires it as one step. A run with no in-flight state needs no wait, and the
    turn order is unchanged: a whole run is a split run whose completion comes
    right after its start, and ``turn:next`` tests none of a relay's outputs,
    so moving the completion up past the steps in between changes no marking
    those steps see, except where a transition tests one of the relay's
    outputs with an inhibitor, reset or drain. NU-051 rules that out for its
    coloured outputs only. For any other output, libpetri's own in-flight
    split (VER-004) would split the relay, and it refuses because the relay
    writes a coloured place. The proof is then Unknown, never a Proven that
    the whole model alone would give.

    ``None`` when the net has no ``userIn`` environment place or no ``eventOut``.
    """
    ports = _ordered_turn_places(bp)
    if ports is None:
        return None
    user_in, event_out = ports
    spec = bp.spec

    generated = _generator(bp)
    next_turn = generated(TURN_NEXT)
    counted = () if session else (one(Place(generated(TURNS_LEFT), VOID)),)
    steps = _answer_steps(bp, event_out, generated) if answers else ()
    waits = (Place(TURNS_WAITING, VOID),) if answers else ()
    if bp.release is not None:
        release = spec.place_named(bp.release)
        assert release is not None
        if answers:
            release, kept = Place(TURNS_RELEASED, VOID), (Place(TURNS_UNRELEASED, VOID), *waits)
        else:
            kept = () if session else (Place(generated(TURNS_RELEASED), VOID),)
        nxt = TransitionSpec(
            next_turn,
            (*counted, one(release)),
            _marks(user_in, *kept),
            resets=tuple(p for p in _untested(spec) if p.name != user_in.name) if session else (),
        )
        ts = [*spec.transitions, nxt, *steps]
        return NetSpec(spec.name, tuple(ts), spec.extra_places, spec.ports, spec.membership)
    if answers:
        answer, kept = Place(TURNS_ANSWERED, VOID), waits
    else:
        answer = event_out
        kept = () if session else (Place(generated(TURNS_ANSWERED), event_out.token_type),)
    nodes = set(split_nodes(bp))
    ts = list(steps)
    running: list[Place[Any]] = []
    quiets: list[Place[Any]] = []
    busy: Place[Any] | None = None
    drained = _drained(spec) if session else set()
    for t in spec.transitions:
        if t.name not in nodes and t.output is not None and _out_names(t) & drained:
            # The session's own in-flight split (VER-004's start and completion),
            # so that turn:next can wait for it: see the docstring.
            flight = Place(generated(f"inflight:{t.name}"), VOID)
            if busy is None:
                busy = Place(generated(TURNS_BUSY), VOID)
                running.append(busy)
            ts.append(replace(t, output=And((OutPlace(flight), OutPlace(busy)))))
            ts.append(
                TransitionSpec(generated(f"complete:{t.name}"), (one(flight), one(busy)), t.output)
            )
            continue
        if t.name not in nodes:
            ts.append(t)
            continue
        run = Place(generated(f"inflight:{t.name}:run"), VOID)
        quiet = Place(generated(quiet_place(t.name)), VOID)
        running.append(run)
        quiets.append(quiet)
        ts.append(
            replace(
                t,
                inputs=(*t.inputs, one(quiet)),
                output=And((OutPlace(run), OutPlace(quiet))),
            )
        )
        ts.append(TransitionSpec(generated(f"complete:{t.name}:run"), (one(run),), t.output))
    ts.append(
        TransitionSpec(
            next_turn,
            (*counted, one(answer)),
            _marks(user_in, *kept),
            reads=tuple(quiets),
            inhibitors=tuple(running),
            resets=tuple(p for p in _untested(spec) if p.name not in (user_in.name, event_out.name))
            if session
            else (),
        )
    )
    return NetSpec(spec.name, tuple(ts), spec.extra_places, spec.ports, spec.membership)


def _marks(*places: Place[Any]) -> Out:
    outs = tuple(OutPlace(p) for p in places)
    return outs[0] if len(outs) == 1 else And(outs)


def _answer_steps(
    bp: Blueprint, event_out: Place[Any], generated: Callable[[str], str]
) -> tuple[TransitionSpec, ...]:
    """What the runtime does with ``eventOut`` and release tokens (``NetScope``).

    A turn starts ``turn:waiting``. ``turn:answer`` takes one answer for it and
    marks ``turn:answered``; ``turn:drop:answer`` takes one that comes while no
    turn waits, which nobody gets. With a release place, ``turn:unreleased``,
    ``turn:release``, ``turn:released`` and ``turn:drop:release`` do the same for
    the release. A turn left without its own keeps its ``turn:waiting`` or
    ``turn:unreleased`` token at rest, and neither is ever a sink: no other
    turn's answer can stand in for it. No transition of the net may test
    ``eventOut`` or the release place, so taking their tokens changes nothing
    the net does.
    """
    waiting = Place(generated(TURNS_WAITING), VOID)
    answered = Place(generated(TURNS_ANSWERED), VOID)
    # One turn at a time: an answered turn is one that no longer waits. Turns that
    # overlap (a release) may be both, so there the test is that none waits.
    drop = TransitionSpec(
        generated(TURN_DROP_ANSWER),
        (one(event_out),),
        reads=() if bp.release is not None else (answered,),
        inhibitors=(waiting,) if bp.release is not None else (),
    )
    steps = (
        TransitionSpec(generated(TURN_ANSWER), (one(waiting), one(event_out)), OutPlace(answered)),
        drop,
    )
    if bp.release is None:
        return steps
    release = bp.spec.place_named(bp.release)
    assert release is not None
    unreleased = Place(generated(TURNS_UNRELEASED), VOID)
    released = Place(generated(TURNS_RELEASED), VOID)
    # The next input waits for the release, so one turn at most is unreleased.
    return (
        *steps,
        TransitionSpec(
            generated(TURN_RELEASE), (one(unreleased), one(release)), OutPlace(released)
        ),
        TransitionSpec(generated(TURN_DROP_RELEASE), (one(release),), reads=(released,)),
    )


def split_nodes(bp: Blueprint) -> tuple[str, ...]:
    """The ``node:`` transitions :func:`turn_spec` splits (all but the ν relays)."""
    nu = names(bp)
    relays: set[str] = set(nu.relays) if nu is not None else set()
    return tuple(t for t in bp.node_transitions if t not in relays)


def _nu_kwargs(
    bp: Blueprint, o: ProofOptions, ordered: bool, injecting: bool
) -> tuple[dict[str, Any], list[str]]:
    """The ν keywords for ``libpetri.verify`` (:func:`names`), and their notes.

    ``injecting``: the claim is a quiescence claim under an ``always`` or
    ``bounded`` environment, where a budget cannot decide it. Its note applies
    only when the names are declared; otherwise :func:`_budget` says why.
    """
    nu = names(bp)
    if nu is None:
        if o.budget_places:
            return {}, ["budget_places has no effect: no transition joins by name"]
        return {}, []
    kwargs: dict[str, Any] = {}
    notes = list(nu.notes)
    if nu.declared:
        split: set[str] = set(split_nodes(bp)) if ordered and bp.release is None else set()
        # A split node's deposit is its complete:T:run step: that step mints.
        kwargs["mint_transitions"] = [f"complete:{t}:run" if t in split else t for t in nu.mints]
        kwargs["fragment_mode"] = "extended"
        kwargs["carrier_places"] = list(nu.carriers)
    if o.budget_places and injecting and nu.declared:
        # libpetri would hand the claim its name-aware graph left unknown to the
        # name-coloured encoding, which does not model injection: the flat
        # encoding's reason would replace the graph's.
        notes.append(
            "budget_places is not passed for this claim: under an always or bounded "
            "environment libpetri's name-coloured encoding does not apply to quiescence "
            "claims (VER-006), so a budget cannot decide it: the "
            "name-aware graph decides it alone, or keeps its own reason"
        )
    elif o.budget_places:
        budget, budget_notes = _budget(bp, o.budget_places, nu)
        notes.extend(budget_notes)
        if budget:
            kwargs["budget_places"] = budget
    return kwargs, notes


def _budget(bp: Blueprint, places: tuple[str, ...], nu: Names) -> tuple[list[str], list[str]]:
    """The ``budget_places`` to pass, and their notes.

    libpetri reads a transition that takes a budget token as a mint when it puts
    down a place that carries a name and takes none (NU-040 with NU-010): what it
    writes there is read as a fresh name. One that takes a name is read as a join
    or a relay (NU-051) whatever the budget. So the budget is passed only when
    every consumer that puts a name down without taking one is a declared mint.
    A budget place no transition takes is still passed: it marks no mint, and it
    still changes how libpetri decides the claims (a child net that takes its
    names on ports is proven with it and not without).
    """
    if not nu.declared:
        return [], ["budget_places is not passed: the names are not declared (see the notes)"]
    spec = bp.spec
    joins = [t.match for t in spec.transitions if t.match is not None]
    coloured = {p.name for m in joins for p, _ in (*m.keys, *m.relay_to)} | set(nu.carriers)
    mints = set(nu.mints)
    ins = {t.name: {i.place.name for i in t.inputs} for t in spec.transitions}
    copying: list[str] = []
    untaken: list[str] = []
    for place in places:
        consumers = [t for t in spec.transitions if place in ins[t.name]]
        if not consumers:
            untaken.append(place)
            continue
        copying += [
            t.name
            for t in consumers
            if t.name not in mints and _outs(t) & coloured and not ins[t.name] & coloured
        ]
    if copying:
        return [], _copying(bp, copying)
    notes = [
        f"budget place {place} is taken by no transition in this net, so it marks "
        "no transition as a mint; it is still passed, and changes how libpetri "
        "decides the claims"
        for place in untaken
    ]
    return list(places), notes


def _copying(bp: Blueprint, copying: list[str]) -> list[str]:
    """The notes for budget consumers that put names down, take none and are not
    declared mints. One with a ``mint:`` was left out by its own note (an error
    branch or timeout that marks a place a join keys, which ``mint:`` cannot name),
    so adding to its ``mint:`` is no remedy for it."""
    head = (
        "budget_places is not passed: libpetri reads a transition that takes a budget "
        "token, and puts down names without taking one, as minting them (NU-040)"
    )
    declared = {t for t, f in _flows(bp).items() if f.minted}
    refused = sorted({t for t in copying if t in declared})
    plain = sorted({t for t in copying if t not in declared})
    notes = []
    if refused:
        rest = ", ".join(plain)
        then = f"; {rest} still keeps it out" if plain else ", then the budget is passed"
        notes.append(
            f"{head}, and {', '.join(refused)} has a mint: that verify does not declare "
            f"(see its note); fix what that note names{then}"
        )
    if plain:
        notes.append(
            f"{head}, but {', '.join(plain)} does not mint them; take the budget in the "
            "transition that mints, or add the names to its mint:"
        )
    return notes


def _session(bp: Blueprint, claim: Claim, o: ProofOptions, k: int | None) -> bool:
    """Whether ``claim`` runs on the session (:func:`turn_spec`, ``session=True``):
    a safety claim or ``deadlock_free`` under the default turn order, with no
    ``k`` (which asks for that many turns) and ``userIn`` left open, on a net
    that joins no tokens by name: a ν net keeps the bounded turns, since clearing
    what a turn leaves would make libpetri split a name join, which it cannot
    (VER-004), and without the clearing its names are unbounded."""
    return (
        SESSION_PROOFS
        and (claim.kind == "deadlock_free" or claim.kind not in _AT_REST_CLAIMS)
        and names(bp) is None
        and o.environment is None
        and k is None
        and C.USER_IN.name not in (o.initial_marking or {})
        and _ordered_turn_places(bp) is not None
    )


def _session_run(bp: Blueprint, claim: Claim, o: ProofOptions) -> _Run:
    """``claim`` over every turn of a session that never ends (:func:`turn_spec`).

    The first input is on ``userIn``; ``turn:next`` puts each later one down
    after the turn's answer. Every other ``env:`` place, and ``turnAbort`` for a
    safety claim, holds at most one token at a time and is refilled whenever
    empty (``bounded(1)``): tokens arrive at any moment, without end.
    ``deadlock_free`` leaves ``turnAbort`` out, as an abort could clear a turn
    that would otherwise hang.
    """
    deadlock = claim.kind == "deadlock_free"
    marking = bp.initial_counts()
    if o.initial_marking is not None:
        marking.update(o.initial_marking)
    marking[C.USER_IN.name] = marking.get(C.USER_IN.name, 0) + 1
    if bp.release is None:
        marking.update((quiet_place(t), 1) for t in split_nodes(bp))
    kwargs: dict[str, Any] = {"initial_marking": {p: n for p, n in marking.items() if n}}
    seeded = set(o.initial_marking or ())
    places = [p for p in bp.env if p != C.USER_IN.name and p not in seeded]
    # The net's turnAbort and each instance's own (runner.turn.abort_places), and
    # the turnFailed places the runner signals on a failure.
    aborts = [p.name for p in bp.spec.places if ends_turn(p.name)]
    if not deadlock:
        places += [a for a in aborts if a not in places and a not in seeded]
    mode: EnvMode | None = ("bounded", 1, 1) if places else None
    if mode is not None:
        kwargs["environment_places"] = places
        kwargs["environment_mode"] = _lp_mode(mode)
    if deadlock:
        sinks = list(o.sinks if o.sinks is not None else bp.rest)
        if bp.release is not None and bp.release not in sinks:
            sinks.append(bp.release)
        if bp.release is None:
            sinks += [quiet_place(t) for t in split_nodes(bp)]
        kwargs["sink_places"] = sinks
        if o.sinks_when is not None:
            kwargs["sink_places_when"] = {m: list(ps) for m, ps in o.sinks_when.items()}
    injecting = deadlock and mode is not None
    nu_kwargs, notes = _nu_kwargs(bp, o, True, injecting)
    kwargs.update(nu_kwargs)
    notes += _common(kwargs, o, bp)
    # turn_spec(session=True) holds every in-flight split itself.
    kwargs["assume_atomic_firing"] = True
    after = "answer" if bp.release is None else "release"
    scope = "every turn, each input after the previous " + after
    if places and mode is not None:
        scope += "; " + _describe(places, mode, None, 0, after)
    if deadlock and aborts:
        ended = sorted({"turnAbort" if is_abort_place(a) else "turnFailed" for a in aborts})
        scope += "; no " + " or ".join(ended)
    elif aborts and bp.release is None:
        scope += " (no turn after an aborted one)"
    return _Run(kwargs, scope, tuple(notes), None, session=True)


def _common(kwargs: dict[str, Any], o: ProofOptions, bp: Blueprint) -> list[str]:
    """The class limits and atomic-firing keywords every run takes, and their notes."""
    limits = {
        "nu_max_classes": o.nu_max_classes,
        "enumeration_max_classes": o.enumeration_max_classes,
    }
    kwargs.update((key, n) for key, n in limits.items() if n is not None)
    if o.assume_atomic_firing is not None:
        kwargs["assume_atomic_firing"] = o.assume_atomic_firing
    if not o.assume_atomic_firing:
        return []
    return [
        "assumes every firing is one step"
        + (", node runs included (assume_atomic_nodes)" if bp.asynchronous else "")
    ]


def _sink_options(
    kwargs: dict[str, Any], bp: Blueprint, claim: Claim, o: ProofOptions, turns: int | None
) -> None:
    if claim.kind == "terminates_at_sink":
        kwargs["sink_places"] = list(claim.places)
        return
    if claim.kind != "deadlock_free":
        return
    sinks = list(o.sinks if o.sinks is not None else bp.rest)
    if bp.release is not None and bp.release not in sinks:
        sinks.append(bp.release)  # Nothing in the net consumes the release place.
    when = {m: list(ps) for m, ps in (o.sinks_when or {}).items()}
    if turns is not None:
        # The model takes each turn's answer and release off their places
        # (_answer_steps): where the author names those, their marks stand for them.
        # turn:remaining, turn:waiting and turn:unreleased are never sinks.
        marks = {C.EVENT_OUT.name: TURNS_ANSWERED}
        if bp.release is not None:
            marks[bp.release] = TURNS_RELEASED
        sinks = [marks.get(p, p) for p in sinks]
        if turns > 1 and bp.release is None:
            sinks += [quiet_place(t) for t in split_nodes(bp)]
        when = {marks.get(m, m): [marks.get(p, p) for p in ps] for m, ps in when.items()}
    kwargs["sink_places"] = sinks
    if when:
        kwargs["sink_places_when"] = when


def _alignment_scope(claim: Claim) -> str:
    if claim.kind not in _ALIGNMENT_CLAIMS:
        return ""
    when = "at every reachable marking" if claim.kind == "name_aligned" else "at rest"
    return f"; {when}: at most one distinct name across the places (places may be empty)"


def _run(
    bp: Blueprint, claim: Claim | ContractClaim, k: int | None, *, session: bool = True
) -> _Run:
    """How ``claim`` is checked. ``session=False`` gives the bounded turns even where
    the claim would run on the session (:func:`_session`)."""
    if isinstance(claim, ContractClaim):
        raise TypeError("contract claims use the open-net model; use verify_blueprint with opt-in")
    o: ProofOptions = claim.options.over(bp.proof.options)
    if session and _session(bp, claim, o, k):
        return _session_run(bp, claim, o)
    quiescent = claim.kind in _AT_REST_CLAIMS
    marking = bp.initial_counts()
    if o.initial_marking is not None:
        marking.update(o.initial_marking)
    kwargs: dict[str, Any] = {"initial_marking": {p: n for p, n in marking.items() if n}}
    notes: list[str] = []
    seeded = set(o.initial_marking or ())
    mode: EnvMode | None
    turns: int | None = None
    answers = False
    if o.environment is not None:
        places = list(o.environment)
        mode = o.mode
    else:
        places = [p for p in bp.env if p not in seeded]
        default_turns = 2 if quiescent and claim.kind not in _FINAL_REST_CLAIMS else 1
        n = k if k is not None else default_turns
        mode = ("arrivals", n, n) if quiescent else ("arrivals", 0, n)
        if C.USER_IN.name in places and _ordered_turn_places(bp) is not None:
            # One turn needs no turn:next: the net with one userIn token.
            places.remove(C.USER_IN.name)
            turns = n
            m = kwargs["initial_marking"]
            m[C.USER_IN.name] = m.get(C.USER_IN.name, 0) + 1
            answers = claim.kind == "deadlock_free"
            if answers:
                m[TURNS_WAITING] = 1
                if bp.release is not None:
                    m[TURNS_UNRELEASED] = 1
            if n > 1:
                m[TURNS_LEFT] = n - 1
                if bp.release is None:
                    m.update((quiet_place(t), 1) for t in split_nodes(bp))
    if not quiescent:
        # The net's turnAbort and each mounted instance's own (runner.turn.abort_places):
        # the runner signals every one of them on an abort or a failure.
        # A failure also signals the turnFailed places (runner.turn.failure_scope).
        for p in bp.spec.places:
            if ends_turn(p.name) and p.name not in places and p.name not in seeded:
                places.append(p.name)
    if not places:
        mode = None
    if k is not None:
        if turns is None and (mode is None or mode[0] != "arrivals"):
            notes.append(f"k={k} has no effect: no environment place takes arrivals here")
        if C.USER_IN.name in seeded:
            notes.append(f"k={k} does not change userIn: initial_marking seeds it")
    if mode is not None:
        mode = _with_k(mode, k)
        kwargs["environment_places"] = places
        kwargs["environment_mode"] = _lp_mode(mode)
    ordered = turns is not None and turns > 1
    _sink_options(kwargs, bp, claim, o, turns)
    injecting = quiescent and mode is not None and mode[0] != "arrivals"
    nu_kwargs, nu_notes = _nu_kwargs(bp, o, ordered, injecting)
    kwargs.update(nu_kwargs)
    notes.extend(nu_notes)
    notes.extend(_common(kwargs, o, bp))
    seeded_inputs = kwargs["initial_marking"].get(C.USER_IN.name, 0) if turns is None else 0
    after = "answer" if bp.release is None else "release"
    scope = _describe(places, mode, turns, seeded_inputs, after)
    scope = _final_rest_scope(scope, claim, turns, mode, seeded_inputs, after)
    scope += _alignment_scope(claim)
    return _Run(kwargs, scope, tuple(notes), turns, answers=answers)


def claim_options(
    bp: Blueprint, claim: Claim | ContractClaim, k: int | None = None
) -> dict[str, Any]:
    """The keywords ``claim``'s ``libpetri.verify`` call gets, on :func:`claim_spec`."""
    return _run(bp, claim, k).kwargs


def claim_spec(bp: Blueprint, claim: Claim | ContractClaim, k: int | None = None) -> NetSpec:
    """The net ``claim`` is checked on: :func:`turn_spec` when its turns are
    ordered, with every ``delayed`` timing read as immediate (:func:`untimed`)."""
    return untimed(_spec_for(bp, _run(bp, claim, k).model))


def _spec_for(bp: Blueprint, model: str) -> NetSpec:
    if model == "net":
        return bp.spec
    if model == "net+answers":
        return _one_turn(bp)
    spec = turn_spec(bp, session=model == "session", answers=model == "turns+answers")
    assert spec is not None
    return spec


def untimed(spec: NetSpec) -> NetSpec:
    """``spec`` with ``delayed`` transitions immediate: the same claim, decided faster.

    The verdicts are about the untimed net either way (libpetri, VER-004), and
    a delay is only a lower bound, so the reachable markings are the same. As
    an immediate net the state space can be enumerated, where a timed one goes
    to Z3. A source transition (no input) keeps its delay; deadlines, windows
    and exact timings are kept for their reaping semantics.
    """
    ts = tuple(
        replace(t, timing=IMMEDIATE) if t.timing.kind == "delayed" and t.inputs else t
        for t in spec.transitions
    )
    return NetSpec(spec.name, ts, spec.extra_places, spec.ports, spec.membership)


def _built(spec: NetSpec) -> lp.BuiltNet:
    # Structure only: verify() never runs an action, but an unbound transition
    # with outputs would carry libpetri's passthrough(), which it rejects.
    return spec.build({t: _structural for t in spec.transition_names})


@dataclass(frozen=True, slots=True)
class _ContractBoundary:
    initial: dict[str, int]
    arrive: tuple[ContractArrival, ...]
    expect: tuple[ContractExpectation, ...]
    rest: tuple[str, ...]
    omitted: tuple[str, ...]


def _contract_arrivals(
    bp: Blueprint, ins: tuple[str, ...], initial: Mapping[str, int], where: str
) -> tuple[ContractArrival, ...]:
    consumed = {i.place.name for t in bp.spec.transitions for i in t.inputs}
    inferred = tuple(p for p in ins if p in consumed and not ends_turn(p))
    covered = set(inferred) | initial.keys()
    missing = [p for p in dict.fromkeys((*ins, *bp.env)) if p not in covered and not ends_turn(p)]
    if missing:
        raise BlueprintError(
            f"{where}.arrive",
            f"no inferred arrival or seed for external input(s) {missing}",
            "write arrive: groups for the input assumptions, or seed those places",
        )
    if not inferred:
        raise BlueprintError(
            f"{where}.arrive",
            "no consumed in-port from which to infer an arrival",
            "declare an in-port or write arrive: [] for no arrivals",
        )
    return tuple(((p,), 1, 1) for p in inferred)


def _contract_expectations(
    outs: tuple[str, ...], initial: Mapping[str, int], where: str
) -> tuple[ContractExpectation, ...]:
    if not outs:
        raise BlueprintError(
            f"{where}.expect",
            "no out-port from which to infer an expectation",
            "declare an out-port or write an explicit expect: mapping",
        )
    if seeded := [p for p in outs if p in initial]:
        raise BlueprintError(
            f"{where}.expect",
            f"cannot infer an output count on seeded out-port place(s) {seeded}",
            "write an explicit expect: count or remove the seed",
        )
    return (("exactly one output", outs, 1, 1),)


def _contract_boundary(bp: Blueprint, c: ContractClaim, where: str) -> _ContractBoundary:
    """Resolve assumptions without a verifier; the loader checks the same boundary."""
    ins = tuple(dict.fromkeys(p.place.name for p in bp.spec.ports if p.direction != "out"))
    outs = tuple(dict.fromkeys(p.place.name for p in bp.spec.ports if p.direction != "in"))
    if (c.arrive is None or c.expect is None) and (shared := set(ins).intersection(outs)):
        raise BlueprintError(
            where,
            f"place(s) {sorted(shared)} have both in and out port roles",
            "write both arrive: and expect: explicitly for inout or overlapping ports",
        )
    initial = bp.initial_counts()
    arrive = c.arrive if c.arrive is not None else _contract_arrivals(bp, ins, initial, where)
    expect = c.expect if c.expect is not None else _contract_expectations(outs, initial, where)
    arriving = {p for ps, _, _ in arrive for p in ps}
    ports = arriving.union(ins, outs)
    rest = tuple(p for p in bp.rest if p not in ports)
    omitted = tuple(p for p in dict.fromkeys((*ins, *bp.env)) if p not in arriving)
    return _ContractBoundary(initial, arrive, expect, rest, omitted)


def _native_contract(boundary: _ContractBoundary) -> lp.OpenNetContract:
    builder = lp.OpenNetContract.builder().initial_marking(boundary.initial)
    for ps, lo, hi in boundary.arrive:
        builder.arrive_between(lo, hi, *ps)
    for label, ps, lo, hi in boundary.expect:
        builder.expect_between(label, lo, math.inf if hi is None else hi, *ps)
    if boundary.rest:
        builder.rest(*boundary.rest)
    return builder.require_termination(True).build()


def _contract_mints(bp: Blueprint, where: str) -> tuple[str, ...]:
    g = _graph(bp)
    if g is None:
        return ()
    hint = "use ordinary name-aware prove: claims for this blueprint"
    if g.carriers:
        raise BlueprintError(
            where,
            f"open-net verification cannot declare ν carrier places {sorted(g.carriers)}",
            hint,
        )
    for t in g.spec.transitions:
        extended = t.match.relay_to if t.match is not None else g.ins[t.name] & g.coloured
        if extended:
            raise BlueprintError(
                where, f"open-net verification cannot model ν relay or drain {t.name!r}", hint
            )
    return tuple(t for t in _checked_mints(g, where) if g.minted[t] & g.coloured)


def _verify_contract(
    bp: Blueprint,
    net: lp.BuiltNet,
    c: ContractClaim,
    where: str,
    options: dict[str, Any],
    *,
    contract: lp.OpenNetContract | None = None,
    k: int | None = None,
) -> NetProof[lp.OpenNetResult]:
    if not lp.HAS_Z3:
        raise BlueprintError(
            where,
            "open-net verification requires the libpetri Z3 feature",
            "install a libpetri wheel built with Z3 support",
            bp.source,
        )
    if contract is not None and any(t.match is not None for t in bp.spec.transitions):
        raise BlueprintError(
            where,
            "a native contract on a match: blueprint may add unchecked environment joins",
            "use a YAML contract claim or verify_contract(bp) so name projections can be checked",
            bp.source,
        )
    mints = _contract_mints(bp, where) if contract is None else ()
    scope = "open-net contract on the raw net (no ordered turn driver)"
    if contract is None:
        boundary = _contract_boundary(bp, c, where)
        contract = _native_contract(boundary)
        if boundary.omitted:
            scope += "; no arrivals on " + ", ".join(boundary.omitted)
        scope += "; no implicit turnAbort or turnFailed arrivals"
    try:
        result = lp.verify_open_net(net, contract, mint_transitions=mints, **options)
    except lp.StructureError as err:
        hint = (
            "rename the conflicting place or transition in the blueprint"
            if str(err).startswith("VER-022: closing the net would add ")
            else None
        )
        raise BlueprintError(where, str(err), hint, bp.source) from err
    scope += "; " + "; ".join(part.strip() for part in contract.describe())
    notes = ("k has no effect: a contract states its own arrivals",) if k is not None else ()
    return NetProof(c.label, result, c.kind, scope, notes)


def verify_contract(
    bp: Blueprint, contract: lp.OpenNetContract | None = None, **options: Any
) -> NetProof[lp.OpenNetResult]:
    """Verify an isolated blueprint against a native open-net contract.

    ``None`` derives the default from seeds and ports, regardless of the YAML claims.
    An explicit contract supplies all its own assumptions, including the initial marking.
    It is not accepted on a blueprint with ``match:``: the binding does not expose its
    environment transitions, so their name projections cannot be checked.

    ``options`` are native :func:`libpetri.verify_open_net` options; mint declarations come
    from the blueprint's checked name writers, not from the caller.
    """
    if "mint_transitions" in options:
        raise TypeError("verify_contract derives mint_transitions from the blueprint")
    return _verify_contract(
        bp,
        _built(untimed(bp.spec)),
        ContractClaim("contract"),
        "contract",
        options,
        contract=contract,
    )


# The native verifier trusts these declarations; only the blueprint can check them.
_NAME_MODEL_OPTIONS = frozenset(
    {"mint_transitions", "fragment_mode", "carrier_places", "budget_places"}
)


def _plain_keywords(options: dict[str, Any]) -> dict[str, Any]:
    """Validate and forward the same names, independent of a str subclass's hash."""
    if all(type(key) is str for key in options):
        return options
    plain: dict[str, Any] = {}
    for key, value in options.items():
        name = str.__str__(key)
        if name in plain:
            raise TypeError(f"verifier option {name!r} passed more than once")
        plain[name] = value
    return plain


@overload
def verify_blueprint(
    bp: Blueprint,
    k: int | None = None,
    *,
    include_contracts: Literal[False] = False,
    **verify_options: Any,
) -> list[NetProof]: ...


@overload
def verify_blueprint(
    bp: Blueprint,
    k: int | None = None,
    *,
    include_contracts: Literal[True],
    **verify_options: Any,
) -> list[_BlueprintProof]: ...


@overload
def verify_blueprint(
    bp: Blueprint,
    k: int | None = None,
    *,
    include_contracts: bool,
    **verify_options: Any,
) -> list[NetProof] | list[_BlueprintProof]: ...


def verify_blueprint(
    bp: Blueprint,
    k: int | None = None,
    *,
    include_contracts: bool = False,
    **verify_options: Any,
) -> list[NetProof] | list[_BlueprintProof]:
    """Check each ``prove:`` claim in declaration order.

    ``verify_options`` go only to ordinary calls and are rejected if every claim is a contract.
    Contracts use their own assumptions and options and require ``include_contracts=True``;
    they are never silently skipped.
    Name-model inputs come only from the validated blueprint.
    """
    claims = bp.proof.claims
    if not include_contracts and any(isinstance(c, ContractClaim) for c in claims):
        raise ValueError("blueprint has contract claims; pass include_contracts=True")
    if k is not None and k < 1:
        raise ValueError(f"k must be at least 1, got {k}: with no input arriving every claim holds")
    if verify_options and claims and all(isinstance(c, ContractClaim) for c in claims):
        raise TypeError(
            "verifier options apply only to ordinary claims; use YAML contract settings "
            "or verify_contract()"
        )
    verify_options = _plain_keywords(verify_options)
    if owned := _NAME_MODEL_OPTIONS & verify_options.keys():
        raise TypeError(
            f"{', '.join(sorted(owned))} cannot be passed as verifier options: "
            "declare names with match:, mint: and relay:, and budgets with "
            "prove.options.budget_places"
        )
    nets: dict[str, lp.BuiltNet] = {}

    def net(model: str) -> lp.BuiltNet:
        # turn_spec keeps a split join's name on its start, where the join takes its tokens.
        if model not in nets:
            nets[model] = _built(untimed(_spec_for(bp, model)))
        return nets[model]

    proofs: list[_BlueprintProof] = []
    for i, c in enumerate(claims):
        if isinstance(c, ContractClaim):
            options = {
                key: v
                for key, v in (("max_classes", c.max_classes), ("smt", c.smt))
                if v is not None
            }
            proofs.append(
                _verify_contract(bp, net("net"), c, f"prove.claims[{i}].contract", options, k=k)
            )
            continue
        run = _run(bp, c, k)
        result, notes = _verify(net(run.model), c, run, verify_options)
        if run.session and not (result.is_proven() or result.is_violated()):
            notes = (*notes, *_bounded(bp, c, net, verify_options))
        proofs.append(NetProof(c.label, result, c.kind, run.scope, notes))
    return proofs


def _bounded(bp: Blueprint, c: Claim, net: Any, verify_options: dict[str, Any]) -> tuple[str, ...]:
    """The note for a session claim libpetri left unknown: the verdict over the
    bounded turns (``verify(k=...)``'s model), which says what holds so far."""
    run = _run(bp, c, None, session=False)
    result, _ = _verify(net(run.model), c, run, verify_options)
    verdict = "proven" if result.is_proven() else "violated" if result.is_violated() else "unknown"
    return (
        f"every turn is undecided; over {run.scope} the claim is {verdict}. A session "
        "that never ends stays finite when each turn clears what it leaves behind "
        "(a reset in the turn's first transition, a budget place)",
    )


# The blueprint's keywords a caller's verify option of the same name replaces.
_LIMITS = frozenset({"nu_max_classes", "enumeration_max_classes"})


def _verify(
    net: lp.BuiltNet, c: Claim, run: _Run, verify_options: dict[str, Any]
) -> tuple[lp.VerificationResult, tuple[str, ...]]:
    """``c``'s verdict, and its notes: one ``libpetri.verify`` call.

    libpetri's budgeted verdicts are sound (NU-050: a name-blind violated goes to
    its name-aware graph, a name-blind proven on a join that drains a key place is
    unknown, and since 8.3 a budgeted unknown tries the name-aware graph once), so
    the verdict stands as it comes.
    """
    # Only a class limit the caller sets (not None) gives way; None keeps the
    # blueprint's, as k=None keeps the claims' own. Any other keyword both set stays
    # a duplicate-keyword TypeError: the claim's scope describes the blueprint's own.
    caller = {key: v for key, v in verify_options.items() if not (key in _LIMITS and v is None)}
    if caller.get("priority_semantics") not in (None, "none", 0):
        raise TypeError(
            "priority_semantics is not supported: verify() reads delays as immediate "
            "(untimed), and conflict priority over that net could prune runs the net has"
        )
    if c.kind == "terminates_at_sink" and {"sink_places", "sink_places_when"} & caller.keys():
        raise TypeError("terminates_at_sink uses only the sink places named in the claim")
    yielded = _LIMITS & caller.keys()
    own = {key: v for key, v in run.kwargs.items() if key not in yielded}
    return lp.verify(net, _property(c), **own, **caller), run.notes
