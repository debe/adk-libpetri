"""The compiled topology has no mechanism the turn claims do not need.

On a set of probe shapes (Java's ``WorkflowTopologyProbeTest``'s, plus a
parked turn), each mutant of a run net that drops one transition, or one
input, output, XOR alternative, read, inhibitor or reset, is checked with the turn claims
(:func:`~adk_libpetri.workflow.turn_model.verify_turns`) including the
unfolded run's bounds. Each rule of the
compiler that put such an arc down (a mutant with its node names taken out) is
Violated on at least one shape. A mutant still Proven on a shape is an arc
that shape's other arcs imply; a rule Proven on every shape would be a
mechanism no claim needs, which the compiler must not emit. Each base net is
Proven first. ``PROBE_REPORT=<file>`` writes the table.
"""

from __future__ import annotations

import os
import re
import time
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from functools import cache, partial

import pytest
from google.adk.events.event import Event
from google.adk.events.request_input import RequestInput
from google.adk.workflow import START, FunctionNode, JoinNode, RetryConfig, Workflow

from adk_libpetri._spec import NetSpec, TransitionSpec, and_, xor
from adk_libpetri.workflow import compile_workflow
from adk_libpetri.workflow.compiler import CompiledWorkflow, turn_roles
from adk_libpetri.workflow.proofs import turn_sinks
from adk_libpetri.workflow.turn_model import CLAIMS, outcomes, verify_turns
from support.smt_proofs import requires_z3

K = 2


def _fn(name: str, **kw: object) -> FunctionNode:
    def body(node_input: object) -> str:
        return name

    return FunctionNode(func=body, name=name, **kw)  # type: ignore[arg-type]


def _routed(name: str) -> FunctionNode:
    def body(node_input: object) -> Event:
        return Event(output=name, route="x")

    return FunctionNode(func=body, name=name)


def _retried(name: str, attempts: int) -> FunctionNode:
    cfg = RetryConfig(max_attempts=attempts, initial_delay=0.01, jitter=0.0)
    return _fn(name, retry_config=cfg)


async def _ask(node_input: object):  # type: ignore[no-untyped-def]
    yield RequestInput(message="approve?")


def _shapes() -> dict[str, Callable[[], CompiledWorkflow]]:
    def join_retried() -> CompiledWorkflow:
        a, s, j = _retried("a", 3), _fn("s"), JoinNode(name="j")
        edges = [("START", (a, s)), (a, j), (s, j)]
        return compile_workflow(Workflow(name="wf", edges=edges))

    def fan_out() -> CompiledWorkflow:
        x = _fn("x")
        edges = [("START", (x, _retried("y", 3)))]
        return compile_workflow(Workflow(name="wf", edges=edges))

    def join_beside() -> CompiledWorkflow:
        a, b, j = _fn("a"), _fn("b"), JoinNode(name="j")
        edges = [("START", (a, b, _fn("c"))), (a, j), (b, j)]
        return compile_workflow(Workflow(name="wf", edges=edges, max_concurrency=1))

    def capped_pair() -> CompiledWorkflow:
        # A cancelled sibling can still hold a permit when the other run fails.
        edges = [("START", (_fn("a"), _fn("b")))]
        return compile_workflow(Workflow(name="wf", edges=edges, max_concurrency=2))

    def capped_retry() -> CompiledWorkflow:
        edges = [("START", (_retried("a", 3), _fn("b")))]
        return compile_workflow(Workflow(name="wf", edges=edges, max_concurrency=2))

    def retry_join() -> CompiledWorkflow:
        policy = RetryConfig(max_attempts=3, initial_delay=0.01, jitter=0.0)
        j = JoinNode(name="j", retry_config=policy)
        wf = Workflow(name="wf", edges=[("START", _fn("a"), j)])
        return compile_workflow(wf, interruptible=["j"])

    def budgeted_delivery() -> CompiledWorkflow:
        edges = [("START", _fn("a"), JoinNode(name="j"))]
        return compile_workflow(Workflow(name="wf", edges=edges), back_edge_budget={("a", "j"): 1})

    def budgeted_fifo() -> CompiledWorkflow:
        a, b, j = _fn("a"), _fn("b"), JoinNode(name="j")
        edges = [("START", a, b, j), (a, j)]
        return compile_workflow(
            Workflow(name="wf", edges=edges, max_concurrency=1), back_edge_budget={("b", "j"): 1}
        )

    def unbounded_fork() -> CompiledWorkflow:
        a = _routed("a")
        edges = [("START", a), (a, {"again": a}), (a, _fn("t"))]
        return compile_workflow(Workflow(name="wf", edges=edges))

    def arrival() -> CompiledWorkflow:
        edges = [("START", _fn("a"), JoinNode(name="j"))]
        return compile_workflow(Workflow(name="wf", edges=edges))

    def capped() -> CompiledWorkflow:
        x = _fn("x")
        edges = [("START", (x, _fn("y"))), (x, _fn("z"))]
        return compile_workflow(Workflow(name="wf", max_concurrency=1, edges=edges))

    def loop() -> CompiledWorkflow:
        a, b = _fn("a"), _routed("b")
        edges = [("START", a), (a, b), (b, {"again": a, "done": _fn("t")})]
        return compile_workflow(Workflow(name="wf", edges=edges), back_edge_budget={("b", "a"): 2})

    def join_on_cycle() -> CompiledWorkflow:
        a, b, j, r = _fn("a"), _fn("b"), JoinNode(name="j"), _routed("r")
        edges = [("START", (a, b)), (a, j), (b, j), (j, r), (r, {"again": a})]
        return compile_workflow(
            Workflow(name="wf", edges=edges, max_concurrency=1), back_edge_budget={("r", "a"): 1}
        )

    def routed_join() -> CompiledWorkflow:
        # START counts for the whole turn, but its budgeted traversal can
        # still be in flight when the other arrival reaches the join.
        r, j = _routed("r"), JoinNode(name="j")
        edges = [("START", (r, j)), (r, {"x": j})]
        return compile_workflow(
            Workflow(name="wf", edges=edges), back_edge_budget={(START.name, "j"): 1}
        )

    def twice() -> CompiledWorkflow:
        # The shared terminal can run twice, or park twice and resume twice.
        p = _fn("p")
        return compile_workflow(
            Workflow(name="wf", edges=[("START", _fn("a"), p), ("START", p)]),
            interruptible=["p"],
        )

    def repeat_join() -> CompiledWorkflow:
        # A second arrival must replace a slot even if the other predecessor
        # selects no edge: the join will never take the first set.
        a, s, j = _routed("a"), _routed("s"), JoinNode(name="j")
        edges = [("START", (a, s)), (a, j), (a, {"again": a}), (s, {"x": j})]
        return compile_workflow(Workflow(name="wf", edges=edges), back_edge_budget={("a", "a"): 1})

    def loop_beside() -> CompiledWorkflow:
        a = _routed("a")
        edges = [("START", (a, _fn("x"))), (a, {"again": a}), (a, _fn("t"))]
        return compile_workflow(Workflow(name="wf", edges=edges), back_edge_budget={("a", "a"): 1})

    def conflict_join() -> CompiledWorkflow:
        a, j = _fn("a"), JoinNode(name="j")
        edges = [("START", (_fn("x"), _fn("y"), a)), (a, j)]
        return compile_workflow(Workflow(name="wf", edges=edges, max_concurrency=1))

    def queued_conflict() -> CompiledWorkflow:
        # Two outputs can conflict while a third terminal has an arrival
        # in the shared FIFO, before it even reaches a predecessor's slot.
        a, b, j = _fn("a"), _fn("b"), JoinNode(name="j")
        edges = [("START", a, b), (a, j), (b, j), (b, (_fn("x"), _fn("y")))]
        return compile_workflow(Workflow(name="wf", edges=edges, max_concurrency=1))

    def resumed_retry() -> CompiledWorkflow:
        # First and resumed attempts must both be able to enter the loop.
        ask = FunctionNode(
            func=_ask,
            name="ask",
            rerun_on_resume=True,
            retry_config=RetryConfig(max_attempts=3, initial_delay=0.01, jitter=0.0),
        )
        return compile_workflow(Workflow(name="wf", edges=[("START", ask)]), interruptible=["ask"])

    def parked_beside() -> CompiledWorkflow:
        ask = FunctionNode(func=_ask, name="ask")
        edges = [("START", (ask, _fn("x")))]
        return compile_workflow(Workflow(name="wf", edges=edges), interruptible=["ask"])

    def parked_join() -> CompiledWorkflow:
        j, a = JoinNode(name="j"), _fn("a")
        edges = [("START", a, j)]
        return compile_workflow(Workflow(name="wf", edges=edges), interruptible=["a"])

    def parked_beside_join() -> CompiledWorkflow:
        # While a waits, b may fill the join's only slot.
        edges = [("START", _fn("a")), ("START", _fn("b"), JoinNode(name="j"))]
        return compile_workflow(
            Workflow(name="wf", edges=edges, max_concurrency=1), interruptible=["a"]
        )

    def parked_partial_join() -> CompiledWorkflow:
        # While a waits, b can deliver its arrival or leave both slots empty.
        j, a, b = JoinNode(name="j"), _fn("a"), _routed("b")
        edges = [("START", (a, b)), (a, j), (b, {"x": j})]
        return compile_workflow(
            Workflow(name="wf", edges=edges, max_concurrency=1), interruptible=["a"]
        )

    def parked_route() -> CompiledWorkflow:
        r = _routed("r")
        edges = [("START", (r, _fn("a"))), (r, {"again": r})]
        return compile_workflow(
            Workflow(name="wf", edges=edges), interruptible=["a"], back_edge_budget={("r", "r"): 1}
        )

    def parked_conflict() -> CompiledWorkflow:
        # After both asks, a resume of a can yield two terminal outputs
        # while b's original run still has an answer to process.
        a, b = _fn("a"), _fn("b")
        edges = [("START", (a, b)), (a, (b, _fn("c")))]
        return compile_workflow(
            Workflow(name="wf", edges=edges, max_concurrency=1), interruptible=["a", "b"]
        )

    def parked() -> CompiledWorkflow:
        ask = FunctionNode(func=_ask, name="ask")
        edges = [("START", ask)]
        return compile_workflow(Workflow(name="wf", edges=edges), interruptible=["ask"])

    return {
        "retried": lambda: compile_workflow(
            Workflow(name="wf", edges=[("START", _retried("a", 3))])
        ),
        # Start with small witnesses. Each new rule stays in the search
        # until some shape demonstrates that the rule is load-bearing.
        "fanOut": fan_out,
        "capped": capped,
        "cappedPair": capped_pair,
        "cappedRetry": capped_retry,
        "arrival": arrival,
        "budgetedDelivery": budgeted_delivery,
        "loop": loop,
        "routedJoin": routed_join,
        "joinRetried": join_retried,
        "joinOnCycle": join_on_cycle,
        "loopBeside": loop_beside,
        "repeatJoin": repeat_join,
        "joinBeside": join_beside,
        "conflictJoin": conflict_join,
        "budgetedFifo": budgeted_fifo,
        "unboundedFork": unbounded_fork,
        "queuedConflict": queued_conflict,
        "parked": parked,
        "resumedRetry": resumed_retry,
        "retryJoin": retry_join,
        "parkedBeside": parked_beside,
        "parkedRoute": parked_route,
        "twice": twice,
        "parkedJoin": parked_join,
        "parkedBesideJoin": parked_beside_join,
        "parkedPartialJoin": parked_partial_join,
        "parkedConflict": parked_conflict,
    }


_SEGMENT = re.compile(r"__START__|[^/_>@-]+")


def _rule(name: str, nodes: set[str]) -> str:
    """``name`` with every segment that names a node (or START) as ``N``."""

    def seg(m: re.Match[str]) -> str:
        s = m.group()
        if s in nodes or s == START.name:
            return "N"
        return "I" if s.isdigit() else s

    return _SEGMENT.sub(seg, name)


def _replaced(spec: NetSpec, name: str, t: TransitionSpec | None) -> NetSpec:
    ts = tuple(t if x.name == name else x for x in spec.transitions)
    return replace(spec, transitions=tuple(x for x in ts if x is not None))


def _mutants(spec: NetSpec, nodes: set[str]) -> Iterable[tuple[str, str, Callable[[], NetSpec]]]:
    """Build only the mutants still needed to witness a rule."""
    places = {p.name: p for p in spec.places}
    for t in spec.transitions:
        r = _rule(t.name, nodes)
        yield f"no {t.name}", f"no {r}", partial(_replaced, spec, t.name, None)
        for kind, field, verb in (
            ("input", "inputs", "takes"),
            ("read", "reads", "reads"),
            ("inhibitor", "inhibitors", "is inhibited by"),
            ("reset", "resets", "resets"),
        ):
            arcs = getattr(t, field)
            for i, arc in enumerate(arcs):
                p = arc.place if field == "inputs" else arc
                kept = arcs[:i] + arcs[i + 1 :]
                yield (
                    f"{t.name} without {kind} {p.name}",
                    f"{r} {verb} {_rule(p.name, nodes)}",
                    partial(_replaced, spec, t.name, replace(t, **{field: kept})),
                )
        if t.output is None:
            continue
        branches = list(outcomes(t.output))
        for branch in branches:
            choice = "+".join(sorted(_rule(q, nodes) for q in branch))
            # IO-011/012: no empty leg and no two alternatives with the
            # same effects. A singleton write is the alternative itself.
            writes: list[str | None] = [None] if len(branches) > 1 else []
            if len(branches) == 1 or len(branch) > 1:
                writes.extend(sorted(branch))
            for write in writes:
                remaining = [b for b in branches if b != branch]
                if write is not None:
                    reduced = branch - {write}
                    if reduced and reduced not in remaining:
                        remaining.append(reduced)
                    rule = f"{r} delivers {_rule(write, nodes)} in {choice}"
                    what = f"output {write} in {choice}"
                else:
                    rule = f"{r} offers {choice}"
                    what = f"alternative {choice}"
                legs = [and_(*(places[q] for q in sorted(b))) for b in remaining]
                changed = replace(t, output=xor(*legs) if legs else None)
                yield f"{t.name} without {what}", rule, partial(_replaced, spec, t.name, changed)


def _violation(cw: CompiledWorkflow, run: NetSpec) -> str | None:
    results = verify_turns(
        run, turn_roles(cw), cw.initial_counts(), turn_sinks(cw), K, until_broken=True
    )
    for label, result in results.items():
        if result.is_violated():
            return label
        assert result.is_proven(), (label, result.verdict, result.reason)
    return None


def _witness(
    cw: CompiledWorkflow, instances: list[tuple[str, Callable[[], NetSpec]]]
) -> tuple[int, str | None]:
    for count, (name, build) in enumerate(instances, 1):
        if violation := _violation(cw, build()):
            return count, f"{name}: {violation}"
    return len(instances), None


def _shard(rule: str) -> str:
    """Partition by generator rule, so a witness can come from any shape."""
    if any(verb in rule for verb in (" takes ", " offers ", " delivers ")):
        return "transfers"
    if rule.startswith("Wf_EndTurn"):
        return "ends"
    if rule.startswith(("Wf_Start", "Wf_Resume", "Wf_Drop", "Wf_Abort")):
        return "lifecycle"
    return "work"


@pytest.fixture(scope="module")
def proven_shape() -> Callable[[str], CompiledWorkflow]:
    shapes = _shapes()

    @cache
    def proven(shape: str) -> CompiledWorkflow:
        cw = shapes[shape]()
        assert (violation := _violation(cw, cw.spec)) is None, (shape, violation)
        return cw

    return proven


@pytest.fixture(scope="module")
def probe_report() -> Iterator[list[str]]:
    lines = [f"probe at k={K}"]
    yield lines
    if path := os.environ.get("PROBE_REPORT"):
        with open(path, "w") as f:
            f.write("\n".join(lines) + "\n")


@requires_z3
@pytest.mark.timeout(600)
@pytest.mark.parametrize("shard", ["transfers", "ends", "lifecycle", "work"])
def test_every_mechanism_of_the_compiled_topology_is_needed_by_a_claim(
    shard: str, proven_shape: Callable[[str], CompiledWorkflow], probe_report: list[str]
) -> None:
    # Try a rule's instances only until the first counterexample. No Unknown
    # is a witness, and every base net must pass all the claims.
    guards: dict[str, str] = {}
    rules: dict[str, list[str]] = {}
    lines = [f"shard {shard}"]
    with ThreadPoolExecutor(max_workers=min(4, os.cpu_count() or 1)) as pool:
        for shape in _shapes():
            started = time.monotonic()
            cw = proven_shape(shape)
            candidates: dict[str, list[tuple[str, Callable[[], NetSpec]]]] = {}
            for name, rule, mutant in _mutants(cw.spec, set(cw.node_names)):
                if rule not in guards and _shard(rule) == shard:
                    candidates.setdefault(rule, []).append((name, mutant))
            tried = 0
            tasks = {rule: pool.submit(_witness, cw, group) for rule, group in candidates.items()}
            for rule, task in tasks.items():
                count, witness = task.result()
                tried += count
                if witness:
                    guards[rule] = f"{shape} ({witness})"
                    rules.pop(rule, None)
                else:
                    rules.setdefault(rule, []).append(shape)
            lines.append(f"{shard}/{shape}: {tried} mutants, {time.monotonic() - started:.2f} s")
            print(lines[-1], flush=True)
    lines.extend(f"{rule}: {guards[rule]}" for rule in sorted(guards))
    lines.extend(f"{rule}: UNGUARDED {shapes}" for rule, shapes in sorted(rules.items()))
    probe_report.extend(lines)
    assert guards
    assert not rules, "\n".join(lines)


def test_the_claims_are_the_java_ones() -> None:
    assert list(CLAIMS) == [
        "each firing consumes its prerequisites and delivers its complete outcome",
        "a turn starts with nothing of an earlier one",
        "no firing takes tokens of two turns",
        "an abort ends only its own turn",
        "nothing of a running turn is dropped",
        "no work once the turn failed, was aborted or ended",
        "a turn ends once its work is done, by the end its outputs call for",
        "work waits for its prerequisites and a budget fails only when spent",
        "the run respects its permit, output and budget bounds",
    ]


@pytest.mark.parametrize("shape", sorted(_shapes()))
def test_every_transition_has_a_role(shape: str) -> None:
    cw = _shapes()[shape]()
    roles = turn_roles(cw)
    assert roles.work and roles.ends and roles.exits
