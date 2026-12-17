"""The turn claims: each Proven through the public ``verify_workflow``, and
each Violated, through :func:`~adk_libpetri.workflow.turn_model.verify_turns`,
on a run net that lacks the mechanism it is there for (Java's
``TurnModelTest``)."""

from __future__ import annotations

from dataclasses import replace

import libpetri as lp
import pytest
from google.adk.workflow import FunctionNode, JoinNode, RetryConfig, Workflow

from adk_libpetri.workflow import compile_workflow, verify_workflow
from adk_libpetri.workflow.compiler import CompiledWorkflow, turn_roles
from adk_libpetri.workflow.proofs import turn_sinks
from adk_libpetri.workflow.turn_model import (
    CLAIMS,
    _verifier,
    outcomes,
    proof_spec,
    turn_model,
    verify_turns,
)
from support.smt_proofs import requires_z3

from . import samples

K = 2
DEADLOCK = (
    "deadlock free, aborted only for a cancelled run",
    "recovers from an abort",
    "one end or abort per input",
)


def _fn(name: str, **kw: object) -> FunctionNode:
    def body(node_input: object) -> str:
        return name

    return FunctionNode(func=body, name=name, **kw)  # type: ignore[arg-type]


def _retried() -> CompiledWorkflow:
    a = _fn("a", retry_config=RetryConfig(max_attempts=3, initial_delay=0.01, jitter=0.0))
    return compile_workflow(Workflow(name="wf", edges=[("START", a)]))


def _join_retried() -> CompiledWorkflow:
    a = _fn("a", retry_config=RetryConfig(max_attempts=3, initial_delay=0.01, jitter=0.0))
    s, j = _fn("s"), JoinNode(name="j")
    edges = [("START", (a, s)), (a, j), (s, j), (j, _fn("t"))]
    return compile_workflow(Workflow(name="wf", edges=edges))


@requires_z3
@pytest.mark.timeout(600)
def test_every_turn_claim_is_proven_through_the_public_verify() -> None:
    proofs = {p.label: p for p in verify_workflow(_join_retried(), k=K)}
    for claim in CLAIMS:
        assert proofs[claim].kind == "turn"
        assert proofs[claim].proven, (claim, proofs[claim].result.verdict)
    for claim in DEADLOCK:
        assert proofs[claim].kind == "deadlock"
        assert proofs[claim].proven, (claim, proofs[claim].result.verdict)


def _loop() -> CompiledWorkflow:
    return compile_workflow(samples.looping(), back_edge_budget={("counter", "counter"): 1})


# claim -> (shape, transition, arc kind or "transition", place)
CASES = {
    "a turn starts with nothing of an earlier one": (
        _retried,
        "Wf_Start",
        "inhibitor",
        "wf/a/trigger",
    ),
    "no firing takes tokens of two turns": (_join_retried, "Wf_Start", "inhibitor", "wf/j/from/s"),
    "an abort ends only its own turn": (_retried, "Wf_EndTurnOutput_a", "inhibitor", "turnAbort"),
    "nothing of a running turn is dropped": (
        _retried,
        "Wf_a_HandBack_Aborted",
        "read",
        "turnPermit",
    ),
    "no work once the turn failed, was aborted or ended": (
        _retried,
        "Wf_a_Run",
        "read",
        "wf/turnActive",
    ),
    "a turn ends once its work is done, by the end its outputs call for": (
        _join_retried,
        "Wf_EndTurnEmpty",
        "read",
        "wf/j/missing",
    ),
    "work waits for its prerequisites and a budget fails only when spent": (
        _loop,
        "Wf_Edge_counter_counter_Exhausted",
        "inhibitor",
        "wf/budget/counter->counter",
    ),
    "the run respects its permit, output and budget bounds": (
        _retried,
        "Wf_a_Run",
        "input",
        "wf/a/idle",
    ),
    "each firing consumes its prerequisites and delivers its complete outcome": (
        _retried,
        "Wf_EndTurnOutput_a",
        "input",
        "wf/a/terminalOutput",
    ),
    "deadlock free, aborted only for a cancelled run": (
        _retried,
        "Wf_a_HandBack_Aborted",
        "transition",
        "",
    ),
    "recovers from an abort": (_retried, "Wf_AbortTurn", "transition", ""),
    "one end or abort per input": (_retried, "Wf_AbortTurn", "transition", ""),
}


@requires_z3
@pytest.mark.timeout(600)
@pytest.mark.parametrize("claim", list(CASES))
def test_each_turn_claim_is_violated_by_a_net_that_lacks_its_mechanism(claim: str) -> None:
    make, name, kind, place = CASES[claim]
    cw = make()
    ts = []
    for t in cw.spec.transitions:
        if t.name != name:
            ts.append(t)
        elif kind == "input":
            ts.append(replace(t, inputs=tuple(i for i in t.inputs if i.place.name != place)))
        elif kind != "transition":
            field = {"read": "reads", "inhibitor": "inhibitors", "reset": "resets"}[kind]
            kept = tuple(p for p in getattr(t, field) if p.name != place)
            assert len(kept) < len(getattr(t, field)), (name, kind, place)
            ts.append(replace(t, **{field: kept}))
    mutant = replace(cw.spec, transitions=tuple(ts))
    assert mutant.transitions != cw.spec.transitions
    results = verify_turns(mutant, turn_roles(cw), cw.initial_counts(), turn_sinks(cw), K)
    assert results[claim].is_violated(), (claim, results[claim].verdict)


@requires_z3
def test_both_configured_credits_can_be_spent_before_exhaustion() -> None:
    cw = compile_workflow(samples.looping(), back_edge_budget={("counter", "counter"): 2})
    model = turn_model(
        cw.spec, turn_roles(cw), cw.initial_counts(), turn_sinks(cw), K, "free", False
    )
    check = _verifier(model, {})
    assert check(lp.place_bound("wf/spent/counter->counter", 1)).is_violated()
    assert check(lp.place_bound("wf/spent/counter->counter", 2)).is_proven()


@requires_z3
def test_a_parked_join_named_from_keeps_its_actual_missing_slot() -> None:
    wf = Workflow(name="wf", edges=[("START", _fn("ask"), JoinNode(name="from"))])
    cw = compile_workflow(wf, interruptible=["ask"])
    proofs = verify_workflow(cw, k=K)
    assert not {p.label: p.result.verdict for p in proofs if not p.proven}


@requires_z3
@pytest.mark.timeout(180)
def test_a_second_arrival_cannot_stand_in_for_a_different_predecessor() -> None:
    # Either send two activations to a or one to b. If the FIFO could
    # relabel an a token as b, the join and t could both claim the output.
    r, fork, x, a, b, t = map(_fn, ("r", "fork", "x", "a", "b", "t"))
    j = JoinNode(name="j")
    edges = [
        ("START", (r, t)),
        (r, {"left": fork, "right": b}),
        (fork, (a, x)),
        (x, a),
        (a, j),
        (b, j),
    ]
    cw = compile_workflow(Workflow(name="wf", edges=edges, max_concurrency=1))
    proofs = verify_workflow(cw, k=1)
    conflict = next(p for p in proofs if "terminalConflict" in p.label)
    assert conflict.proven, conflict.result.verdict
    model = turn_model(
        cw.spec, turn_roles(cw), cw.initial_counts(), turn_sinks(cw), 1, "free", False
    )
    assert _verifier(model, {})(lp.unreachable(["wf/terminalConflict@0"])).is_proven()


@requires_z3
def test_a_parked_request_cannot_resume_an_unready_join() -> None:
    # Only ask can park: j is waiting for b, which only j itself can start.
    a, ask, b, t = map(_fn, ("a", "ask", "b", "t"))
    j = JoinNode(name="j")
    wf = Workflow(name="wf", edges=[("START", (a, ask)), (a, j), (b, {"again": j}), (j, (b, t))])
    cw = compile_workflow(wf, interruptible=["ask", "j"], back_edge_budget={("j", "b"): 1})
    proofs = verify_workflow(cw, k=1)
    assert not {p.label: p.result.verdict for p in proofs if not p.proven}
    model = turn_model(
        cw.spec, turn_roles(cw), cw.initial_counts(), turn_sinks(cw), 1, "free", False
    )
    check = _verifier(model, {})
    assert check(lp.unreachable(["wf/ask/resume@0"])).is_violated()
    assert check(lp.unreachable(["wf/j/resume@0"])).is_proven()


@requires_z3
def test_a_join_rearms_its_slot_once_across_parks_and_retries() -> None:
    policy = RetryConfig(max_attempts=3, initial_delay=0.01, jitter=0.0)
    j = JoinNode(name="j", retry_config=policy)
    cw = compile_workflow(Workflow(name="wf", edges=[("START", _fn("a"), j)]), interruptible=["j"])
    model = turn_model(
        cw.spec, turn_roles(cw), cw.initial_counts(), turn_sinks(cw), K, "free", False
    )
    check = _verifier(model, {})
    assert check(lp.unreachable(["wf/j/again@0"])).is_violated()
    assert check(lp.unreachable(["wf/j/resume@0"])).is_violated()
    assert check(lp.place_bound("wf/j/missing@0", 1)).is_proven()


@requires_z3
def test_an_unbudgeted_fork_can_queue_arbitrarily_many_terminal_runs() -> None:
    a, t = _fn("a"), _fn("t")
    workflow = Workflow(name="wf", edges=[("START", a), (a, {"again": a}), (a, t)])
    cw = compile_workflow(workflow)
    model = turn_model(
        cw.spec, turn_roles(cw), cw.initial_counts(), turn_sinks(cw), K, "free", False
    )
    projected = proof_spec(model.spec, model.queues, model.arrivals)
    queue = "wf/t/trigger@0"
    assert {
        queue in branch
        for t in projected.transitions
        if t.name.endswith(":Wf_t_Run@0") and any(i.place.name == queue for i in t.inputs)
        for branch in outcomes(t.output)
    } == {False, True}
    results = verify_workflow(cw, k=K)
    assert all(p.proven for p in results), {
        p.label: p.result.verdict for p in results if not p.proven
    }
