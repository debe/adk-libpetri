"""Z3 proofs for a compiled workflow."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

import libpetri as lp

from .. import colours as C
from .compiler import CONFLICT, RESUME_IN, TURN_ACTIVE, CompiledWorkflow, TurnScope, turn_roles
from .turn_model import CLAIMS, _never, in_flight_split, proof_spec, verify_turns

Kind = Literal["safety", "turn", "deadlock", "route coverage"]


DEFAULT_K = 2
"""User inputs the proofs assume when ``k`` is ``None``: two, so that "one turn at
a time" is tested by a second input arriving while the first turn runs."""


@dataclass(frozen=True)
class WorkflowProof:
    """One claim's verdict, with :class:`~adk_libpetri.net.NetProof`'s surface.

    Read :attr:`proven`: ``unknown`` is not a proof.
    """

    label: str
    result: lp.VerificationResult
    kind: Kind = "safety"
    """``route coverage`` is a lint, not a safety claim: a violation means the
    net cannot rule out a route with no edge, which ADK treats as the end of
    that branch (ADK's own loop samples exit that way)."""
    scope: str = ""
    """What the proof assumed arrives from outside, e.g. ``userIn: at most 1
    arrival(s)``."""
    notes: tuple[str, ...] = ()
    """Additional assumptions the verdict rests on."""

    @property
    def proven(self) -> bool:
        return self.result.is_proven()

    @property
    def violated(self) -> bool:
        return self.result.is_violated()


def workflow_properties(cw: CompiledWorkflow) -> dict[str, lp.SmtProperty]:
    """The safety claims every compiled workflow should satisfy."""
    props: dict[str, lp.SmtProperty] = {
        "one turn at a time: place_bound(turnActive, 1)": lp.place_bound(TURN_ACTIVE.name, 1),
        "permit never doubles: place_bound(turnPermit, 1)": lp.place_bound(C.TURN_PERMIT.name, 1),
    }
    terminals = cw.terminal_nodes
    for n in terminals:
        props[f"{n} keeps one output: place_bound({n}/terminalOutput, 1)"] = lp.place_bound(
            cw.terminal_place(n).name, 1
        )
    if len(terminals) > 1:
        label = "at most one retained terminal output at ordinary finalization"
        props[f"{label}: unreachable(terminalConflict)"] = lp.unreachable([CONFLICT.name])
    for n in cw.node_names:
        props[f"{n} runs serially: place_bound({n}/idle, 1)"] = lp.place_bound(
            cw.idle_place(n).name, 1
        )
    return props


def route_coverage(cw: CompiledWorkflow) -> dict[str, lp.SmtProperty]:
    """The lint: no node ends its branch on a route with no edge."""
    unmatched = [p.name for p in cw.unmatched_places()]
    if not unmatched:
        return {}
    return {f"route coverage: unreachable({unmatched})": lp.unreachable(unmatched)}


def claim_count(cw: CompiledWorkflow) -> int:
    """How many proofs :func:`verify_workflow` returns for ``cw`` (with ``deadlock``)."""
    return len(workflow_properties(cw)) + len(route_coverage(cw)) + len(CLAIMS) + 3


def _options(cw: CompiledWorkflow, k: int, exact: bool, aborts: bool) -> dict[str, Any]:
    """``k`` user inputs and, for a net that can be interrupted, ``k`` resumes
    (exactly, or at most), and with ``aborts`` up to ``k`` aborts as well
    (ADK's stop, a client gone, a timeout), at any moment."""
    places = [C.USER_IN.name] + ([C.TURN_ABORT.name] if aborts else [])
    if cw.verification_spec.has_place(RESUME_IN):
        places.append(RESUME_IN.name)  # a resume is an invocation too: it can be aborted
    return {
        "initial_marking": cw.initial_counts(),
        "environment_places": places,
        "environment_mode": lp.arrivals(k, k) if exact else lp.arrivals(k),
    }


def verify_workflow(
    cw: CompiledWorkflow, k: int | None = None, *, deadlock: bool = True, **verify_options: Any
) -> list[WorkflowProof]:
    """One ``verify()`` per property; read ``proven`` (``unknown`` is not a proof).

    The safety claims and route coverage: under ``arrivals(k)`` user inputs
    (``None``: :data:`DEFAULT_K`, two), with up to ``k`` aborts arriving at any
    moment, on :attr:`CompiledWorkflow.verification_spec`, where each retry
    loop is folded into its run; they hold on the executed net.

    The turn claims (kind ``turn``) and deadlock freedom (kind ``deadlock``) on
    the turn model of the run net (:mod:`adk_libpetri.workflow.turn_model`):
    ``k`` inputs, each sent once the turn before it answered or its abort was
    taken, as the adapters send them. No turn starts with anything of an
    earlier one, no firing mixes two turns, an abort ends only its own turn,
    nothing of a running turn is dropped, no new work starts once the turn failed,
    was aborted or ended, and a turn ends once its work is done, by the end its
    outputs call for. Work waits for its prerequisites and the unfolded run
    respects the resource bounds. Each enabled firing must consume the graph's
    prerequisites and offer exactly its declared outcomes. On an unbounded
    fork, verification tracks whether a queue is empty rather than its length;
    a reported counterexample can therefore require checking the lengths.
    The join FIFO proof retains each predecessor's identity but allows
    queued arrivals from different predecessors to be processed in any order.
    An interruptible workflow also gets up to ``k`` resume batches.
    Each parked run is checked against a batch before the turn may wait
    again. A match can resume only its own node, including when several
    nodes have parked. With ``deadlock=True`` the last three checks are deadlock
    freedom with aborts only for cancelled runs, recovery under arbitrary aborts,
    and total end markers plus turn-ending aborts equal to inputs and resumes sent at
    quiescence. This does not assert termination.
    """
    k = DEFAULT_K if k is None else k
    if k < 1:
        raise ValueError(f"k is a number of user inputs, at least 1; got {k}")
    spec = cw.verification_spec
    roles = turn_roles(cw)
    options = {**verify_options, **_options(cw, k, False, True)}
    if roles.queues or roles.arrivals:
        split, _ = in_flight_split(spec, ())
        spec = proof_spec(split, roles.queues, roles.arrivals)
        net = spec.build({t.name: _never for t in spec.transitions})
        options["assume_atomic_firing"] = True  # already split before projection
    else:
        acts = cw.actions(_StructuralScope())
        net = spec.build({t: a for t, a in acts.items() if t in spec.transition_names})
    proofs: list[WorkflowProof] = []
    claims: tuple[tuple[Kind, dict[str, lp.SmtProperty]], ...] = (
        ("safety", workflow_properties(cw)),
        ("route coverage", route_coverage(cw)),
    )
    scope = _scope(cw, k, False, True)
    notes = (
        ("Unbounded queues track empty or nonempty; a dequeue may leave further work.",)
        if roles.queues
        else ()
    )
    if roles.heads:
        notes += ("Join arrivals retain their producer but may be processed out of FIFO order.",)
    for kind, props in claims:
        for label, prop in props.items():
            result = lp.verify(net, prop, **options)
            proofs.append(WorkflowProof(label, result, kind, scope, notes))
    turns = verify_turns(
        cw.spec, roles, cw.initial_counts(), turn_sinks(cw), k, deadlock=deadlock, **verify_options
    )
    resumes = f" and up to {k} resume batch(es)" if roles.resume else ""
    scope = f"{k} input(s){resumes}, each sent after the previous answer or taken abort"
    for label, result in turns.items():
        kind = "turn" if label in CLAIMS else "deadlock"
        proofs.append(WorkflowProof(label, result, kind, scope, notes))
    return proofs


def turn_sinks(cw: CompiledWorkflow) -> list[str]:
    """The places the turn proofs may leave tokens on at rest: the egress, the
    permit, ``wf/quiet``, each idle token, the concurrency permits and
    each back-edge budget, split between remaining and spent credits."""
    sinks = [
        C.EVENT_OUT.name,
        C.TURN_PERMIT.name,
        "wf/quiet",
        *(cw.idle_place(n).name for n in cw.node_names),
    ]
    if cw.max_concurrency:
        sinks.append("wf/concurrency")
    sinks += [f"wf/{kind}/{a}->{b}" for a, b in cw.budgets for kind in ("budget", "spent")]
    return sinks


def _scope(cw: CompiledWorkflow, k: int, exact: bool, aborts: bool) -> str:
    """What :func:`_options` lets arrive, in words."""
    how = "exactly" if exact else "at most"
    scope = f"{C.USER_IN.name}: {how} {k} arrival(s)"
    if aborts:
        scope += f"; {C.TURN_ABORT.name}: at most {k} arrival(s), at any moment"
    if cw.verification_spec.has_place(RESUME_IN):
        scope += f"; {RESUME_IN.name}: {how} {k} arrival(s)"
    return scope


class _StructuralScope(TurnScope):
    """Never consulted: verification encodes structure only."""
