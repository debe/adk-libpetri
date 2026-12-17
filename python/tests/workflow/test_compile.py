"""WF-*: structure, report and proofs of compiled ADK workflows (no execution)."""

from __future__ import annotations

import pytest
from google.adk.workflow import FunctionNode, Workflow

from adk_libpetri._aio import OrchestratorLoop
from adk_libpetri.workflow import WorkflowTranslationError, compile_workflow, verify_workflow
from adk_libpetri.workflow.compiler import RESUME_IN, turn_roles
from adk_libpetri.workflow.turn_model import CLAIMS, verify_turns
from support.smt_proofs import requires_z3

from . import samples

DEADLOCK = (
    "deadlock free, aborted only for a cancelled run",
    "recovers from an abort",
    "one end or abort per input",
)


def _verdicts(cw, k=2, kinds=("safety", "turn", "deadlock")):  # type: ignore[no-untyped-def]
    return {p.label: p.result.verdict for p in verify_workflow(cw, k=k) if p.kind in kinds}


def test_every_node_gets_a_run_transition_and_a_seeded_idle() -> None:
    cw = compile_workflow(samples.linear())
    names = set(cw.spec.transition_names)
    assert {"Wf_Start", "Wf_upper_Run", "Wf_finish_Run", "Wf_EndTurnOutput_finish"} <= names
    assert cw.initial_marking()["wf/upper/idle"] == [None]


def test_routes_become_xor_branches_and_default_is_the_fallback() -> None:
    cw = compile_workflow(samples.router())
    plan = cw._plans["classify"]
    assert set(plan.route_to_branch) == {"bug"}
    assert plan.default_branch is not None
    assert not plan.unmatched


def test_join_consumes_one_token_per_predecessor() -> None:
    cw = compile_workflow(samples.fan_join())
    run = cw.spec.transition("Wf_join_Run")
    assert {i.place.name for i in run.inputs} >= {"wf/join/from/upper", "wf/join/from/lower"}


def test_retry_is_a_loop_in_the_net_with_timed_backoff() -> None:
    cw = compile_workflow(samples.retrying())
    names = sorted(t for t in cw.spec.transition_names if t.startswith("Wf_flaky_"))
    assert {"Wf_flaky_Run", "Wf_flaky_Retry", "Wf_flaky_Backoff1", "Wf_flaky_Backoff2"} <= set(
        names
    )
    assert cw.spec.transition("Wf_flaky_Backoff1").timing.earliest_ms == 10
    assert cw.spec.transition("Wf_flaky_Backoff2").timing.earliest_ms == 20
    # A retry holds the node: the retry transition takes no idle token.
    assert {i.place.name for i in cw.spec.transition("Wf_flaky_Retry").inputs} == {"wf/flaky/again"}


@requires_z3
@pytest.mark.timeout(300)
def test_folding_the_retry_loop_keeps_the_verdicts() -> None:
    """The proofs run on the folded net; on the executed net they agree."""
    import libpetri as lp

    from adk_libpetri.workflow import proofs as P

    cw = compile_workflow(samples.retrying())
    folded = {p.label: p.result.verdict for p in verify_workflow(cw, k=1)}
    acts = cw.actions(P._StructuralScope())
    net = cw.spec.build(acts)
    unfolded = {
        label: lp.verify(net, prop, **P._options(cw, 1, False, True)).verdict
        for label, prop in P.workflow_properties(cw).items()
    }
    # The turn and deadlock claims are of the run net itself; on the folded
    # net they come out the same.
    sinks = ["eventOut", "turnPermit", "wf/quiet", "wf/flaky/idle"]
    roles, marking = turn_roles(cw), cw.initial_counts()
    turns = verify_turns(cw.spec, roles, marking, sinks, 1)
    unfolded.update({label: r.verdict for label, r in turns.items()})
    on_folded = verify_turns(cw.verification_spec, turn_roles(cw, folded=True), marking, sinks, 1)
    assert {label: r.verdict for label, r in on_folded.items()} == {
        label: r.verdict for label, r in turns.items()
    }
    assert unfolded == folded
    assert set(folded.values()) == {"proven"}


@requires_z3
@pytest.mark.parametrize("inherited", [False, True], ids=["own", "inherited"])
def test_folding_keeps_the_verdicts_for_a_resumed_run_that_retries(inherited: bool) -> None:
    """``Wf_N_ResumeRun`` feeds the retry loop too; folded, the verdicts still agree."""
    import libpetri as lp
    from google.adk.agents import Context
    from google.adk.events.request_input import RequestInput
    from google.adk.workflow import START, RetryConfig, node

    from adk_libpetri.workflow import proofs as P

    policy = RetryConfig(max_attempts=3, initial_delay=0.01, jitter=0.0)

    def review(ctx: Context):  # type: ignore[no-untyped-def]
        if "approval" not in ctx.resume_inputs:
            yield RequestInput(interrupt_id="approval", message="approve?")
            return
        yield "ok"

    child = node(review, rerun_on_resume=True, retry_config=None if inherited else policy)
    wf = Workflow(name="w", edges=[(START, child)], retry_config=policy if inherited else None)
    cw = compile_workflow(wf, interruptible=["review"])
    assert {"Wf_review_ResumeRun", "Wf_review_Retry"} <= set(cw.spec.transition_names)
    folded = {p.label: p.result.verdict for p in verify_workflow(cw, k=1)}
    net = cw.spec.build(cw.actions(P._StructuralScope()))
    unfolded = {
        label: lp.verify(net, prop, **P._options(cw, 1, False, True)).verdict
        for label, prop in {**P.workflow_properties(cw), **P.route_coverage(cw)}.items()
    }
    sinks = P.turn_sinks(cw)
    roles, marking = turn_roles(cw), cw.initial_counts()
    turns = verify_turns(cw.spec, roles, marking, sinks, 1)
    unfolded.update({label: r.verdict for label, r in turns.items()})
    on_folded = verify_turns(cw.verification_spec, turn_roles(cw, folded=True), marking, sinks, 1)
    assert {label: r.verdict for label, r in on_folded.items()} == {
        label: r.verdict for label, r in turns.items()
    }
    assert unfolded == folded
    assert set(folded.values()) == {"proven"}


def test_terminal_nodes_keep_their_last_output_and_two_with_output_conflict() -> None:
    cw = compile_workflow(samples.fan_join())
    (end,) = cw.terminal_nodes
    run = cw.spec.transition(f"Wf_{end}_Run")
    assert [p.name for p in run.resets] == [f"wf/{end}/terminalOutput"]
    two = Workflow(
        name="two_ends",
        edges=[("START", samples.node(samples.upper)), ("START", samples.node(samples.lower))],
    )
    names = compile_workflow(two).spec.transition_names
    assert "Wf_EndTurnConflict_upper_lower" in names


def test_state_reads_are_found_beyond_function_parameters() -> None:
    from google.adk.agents.llm_agent import LlmAgent

    def via_ctx(ctx, node_input: str) -> str:  # type: ignore[no-untyped-def]
        ctx.state["seen"] = node_input  # a write: the legacy bridge, allowed
        return ctx.state.get("user_name", "")

    def via_input_binding(a: int, b: int) -> int:
        return a + b

    with pytest.raises(WorkflowTranslationError, match=r"ctx.state.get\('user_name'\)"):
        compile_workflow(Workflow(name="w", edges=[("START", FunctionNode(func=via_ctx))]))
    with pytest.raises(WorkflowTranslationError, match=r"instruction \{topic\}"):
        compile_workflow(
            Workflow(name="w", edges=[("START", LlmAgent(name="a", instruction="on {topic?}"))])
        )
    bound = FunctionNode(func=via_input_binding, parameter_binding="node_input")
    compile_workflow(Workflow(name="w", edges=[("START", bound)]))


def test_task_mode_agents_are_rejected() -> None:
    from google.adk.agents.llm_agent import LlmAgent

    wf = Workflow(name="w", edges=[("START", LlmAgent(name="a", mode="task"))])
    with pytest.raises(WorkflowTranslationError, match="mode='task'"):
        compile_workflow(wf)


def test_a_non_workflow_root_is_a_type_error() -> None:
    from google.adk.agents.llm_agent import LlmAgent

    with pytest.raises(TypeError, match=r"expects a google\.adk Workflow"):
        compile_workflow(LlmAgent(name="a"))  # type: ignore[arg-type]


def test_state_reading_function_nodes_are_rejected_by_default() -> None:
    def reads_state(user_name: str) -> str:
        return user_name

    wf = Workflow(name="stateful", edges=[("START", FunctionNode(func=reads_state, name="s"))])
    with pytest.raises(WorkflowTranslationError, match="commitment 2"):
        compile_workflow(wf)
    cw = compile_workflow(wf, state="legacy_read")
    assert any(f.subject == "s" for f in cw.report.of("approximated"))


def test_unbudgeted_cycles_are_reported() -> None:
    cw = compile_workflow(samples.looping())
    assert any("unbudgeted cycle" in f.message for f in cw.report.findings)
    budgeted = compile_workflow(samples.looping(), back_edge_budget={("counter", "counter"): 3})
    assert any("bounded by a back-edge budget" in f.message for f in budgeted.report.findings)
    assert "Wf_Edge_counter_counter_Exhausted" in budgeted.spec.transition_names


def test_unknown_interruptible_and_budget_names_are_rejected() -> None:
    with pytest.raises(WorkflowTranslationError):
        compile_workflow(samples.linear(), interruptible=["nope"])
    with pytest.raises(WorkflowTranslationError):
        compile_workflow(samples.linear(), back_edge_budget={("a", "b"): 1})


@requires_z3
@pytest.mark.parametrize(
    "make",
    [
        samples.linear,
        samples.router,
        samples.fan_join,
        samples.retrying,
        samples.concurrent,
    ],
)
def test_compiled_dags_prove_every_safety_claim_and_deadlock_freedom(make) -> None:  # type: ignore[no-untyped-def]
    verdicts = _verdicts(compile_workflow(make()))
    assert all(v == "proven" for v in verdicts.values()), verdicts


@requires_z3
def test_hitl_workflow_proves_safety() -> None:
    verdicts = _verdicts(compile_workflow(samples.hitl(), interruptible=["ask"]))
    assert all(v == "proven" for v in verdicts.values()), verdicts


@requires_z3
def test_budgeted_cycle_proves_safety_and_deadlock_freedom() -> None:
    cw = compile_workflow(samples.looping(), back_edge_budget={("counter", "counter"): 3})
    verdicts = _verdicts(cw)
    assert all(v == "proven" for v in verdicts.values()), verdicts


@requires_z3
def test_a_route_with_no_edge_is_a_reachable_unmatched_sink() -> None:
    """ADK logs a warning and ends the branch; the net names the place, and the
    verifier shows the workflow can reach it."""
    from google.adk.workflow import Workflow

    from .samples import handle_bug, handle_other, node

    c = node(samples.classify)
    wf = Workflow(
        name="no_default",
        edges=[("START", c), (c, {"bug": node(handle_bug), "feature": node(handle_other)})],
    )
    proofs = verify_workflow(compile_workflow(wf), k=2)
    assert [p.result.verdict for p in proofs if p.kind == "route coverage"] == ["violated"]
    assert all(p.proven for p in proofs if p.kind != "route coverage")


def _interruptible(cw) -> list[str]:  # type: ignore[no-untyped-def]
    return [f.subject for f in cw.report.findings if "compiled interruptible" in f.message]


def test_a_node_requiring_confirmation_is_compiled_interruptible() -> None:
    """ADK 2.12: ``FunctionNode(require_confirmation=...)`` asks before it runs."""
    from .samples import finish, node

    gate = node(samples.upper, name="gate", require_confirmation=True, rerun_on_resume=True)
    wf = Workflow(name="confirm", edges=[("START", gate, node(finish))])
    assert _interruptible(compile_workflow(wf)) == ["gate"]


def test_a_tool_node_requiring_confirmation_is_compiled_interruptible() -> None:
    from google.adk.tools import FunctionTool

    def lookup(user_id: str) -> str:
        return user_id

    wf = Workflow(
        name="tool_confirm",
        edges=[("START", FunctionTool(lookup, require_confirmation=True))],
    )
    assert _interruptible(compile_workflow(wf)) == ["lookup"]


def test_a_confirmation_predicates_state_parameters_are_state_reads() -> None:
    """ADK fills a predicate parameter that is not the node's own from ctx.state."""
    from .samples import node

    def big(text: str, limit: int) -> bool:
        return len(text) > limit

    gate = node(samples.upper, name="gate", require_confirmation=big, rerun_on_resume=True)
    with pytest.raises(WorkflowTranslationError, match="require_confirmation parameter limit"):
        compile_workflow(Workflow(name="pred", edges=[("START", gate)]))


def test_a_workflow_proof_has_the_net_proofs_surface() -> None:
    """``WorkflowProof`` reads as ``NetProof`` does: proven, violated, scope, notes."""
    from adk_libpetri.net import NetProof

    proofs = verify_workflow(compile_workflow(samples.linear()))
    for name in ("label", "result", "kind", "scope", "notes", "proven", "violated"):
        assert hasattr(proofs[0], name), name
        assert name in NetProof.__dataclass_fields__ or hasattr(NetProof, name), name
    by_kind = {p.kind: p for p in proofs}
    by_label = {p.label: p for p in proofs}
    with_aborts = "userIn: at most 2 arrival(s); turnAbort: at most 2 arrival(s), at any moment"
    turns = "2 input(s), each sent after the previous answer or taken abort"
    assert by_kind["safety"].scope == with_aborts
    for label in (*CLAIMS, *DEADLOCK):
        assert by_label[label].scope == turns
    assert by_kind["turn"].kind == "turn"
    assert by_kind["deadlock"].kind == "deadlock"
    assert by_kind["safety"].notes == by_kind["turn"].notes == by_kind["deadlock"].notes == ()


def test_resumes_are_covered_by_the_turn_and_deadlock_claims() -> None:
    cw = compile_workflow(samples.hitl(), interruptible=["ask"])
    proofs = verify_workflow(cw, k=2)
    assert {p.scope for p in proofs if p.kind == "safety"} == {
        "userIn: at most 2 arrival(s); turnAbort: at most 2 arrival(s), at any moment; "
        f"{RESUME_IN.name}: at most 2 arrival(s)"
    }
    turns = {p.label: p for p in proofs if p.kind in ("turn", "deadlock")}
    assert set(turns) == {*CLAIMS, *DEADLOCK}
    assert all(p.proven for p in turns.values())
    assert {p.scope for p in turns.values()} == {
        "2 input(s) and up to 2 resume batch(es), "
        "each sent after the previous answer or taken abort"
    }


def test_k_none_is_two_user_inputs_and_k_must_be_positive() -> None:
    cw = compile_workflow(samples.linear())
    scopes = [p.scope for p in verify_workflow(cw)]
    assert scopes == [p.scope for p in verify_workflow(cw, k=2)]
    assert "userIn: at most 2 arrival(s); turnAbort: at most 2 arrival(s), at any moment" in scopes
    assert "2 input(s), each sent after the previous answer or taken abort" in scopes
    with pytest.raises(ValueError, match="at least 1"):
        verify_workflow(cw, k=0)


def test_petri_workflow_verify_runs_verify_workflow(orchestrator: OrchestratorLoop) -> None:
    from adk_libpetri.workflow import PetriWorkflow

    node = PetriWorkflow.from_workflow(samples.linear(), orchestrator=orchestrator)
    assert [(p.label, p.result.verdict) for p in node.verify()] == [
        (p.label, p.result.verdict) for p in verify_workflow(node.compiled)
    ]


def test_places_that_differ_only_in_slash_and_underscore_compile() -> None:
    """wf/x/from/y_trigger and wf/x_from_y/trigger: each gets its own drop."""
    from google.adk.workflow import JoinNode

    def y_trigger(node_input: str) -> str:
        return "a"

    def z(node_input: str) -> str:
        return "b"

    def x_from_y(node_input: str) -> str:
        return "c"

    y, zz, other = FunctionNode(func=y_trigger), FunctionNode(func=z), FunctionNode(func=x_from_y)
    j = JoinNode(name="x")
    cw = compile_workflow(
        Workflow(name="w", edges=[("START", y), ("START", zz), (y, j), (zz, j), (j, other)])
    )
    drops = {
        t.inputs[0].place.name for t in cw.spec.transitions if t.name.startswith("Wf_DropStale_")
    }
    assert {"wf/x/from/y_trigger", "wf/x_from_y/trigger"} <= drops


def test_a_node_named_like_a_drop_keeps_its_own_run_action() -> None:
    """A node named DropStale_wf_x runs as Wf_DropStale_wf_x_Run: its action is
    the node's run, not the drop of a stale token."""
    from adk_libpetri.workflow.compiler import TurnScope

    def DropStale_wf_x(node_input: str) -> str:
        return node_input

    def finish(node_input: str) -> str:
        return node_input

    cw = compile_workflow(
        Workflow(
            name="w",
            edges=[
                (
                    "START",
                    FunctionNode(func=DropStale_wf_x, name="DropStale_wf_x"),
                    FunctionNode(func=finish, name="finish"),
                )
            ],
        )
    )
    acts = cw.actions(TurnScope())
    assert getattr(acts["Wf_DropStale_wf_x_Run"], "__name__", "") != "drop_stale"
    assert getattr(acts["Wf_DropStale_wf_failed"], "__name__", "") == "drop_stale"


def _join_on_a_cycle() -> Workflow:
    """START -> (a, b) -> j -> r; r routes again to a, or done to t."""
    from google.adk.events.event import Event
    from google.adk.workflow import JoinNode

    def a(node_input: object) -> str:
        return "a"

    def b(node_input: object) -> str:
        return "b"

    def r(node_input: object) -> Event:
        return Event(output="r", route="done")

    def t(node_input: object) -> str:
        return "t"

    na, nb, nr = FunctionNode(func=a), FunctionNode(func=b), FunctionNode(func=r)
    j = JoinNode(name="j")
    return Workflow(
        name="wf",
        edges=[
            ("START", na),
            ("START", nb),
            (na, j),
            (nb, j),
            (j, nr),
            (nr, {"again": na, "done": FunctionNode(func=t)}),
        ],
    )


@requires_z3
def test_the_abort_waits_for_the_bookkeeping_in_flight() -> None:
    """Wf_AbortTurn reads wf/quiet, as every turn end does. Without the read a
    Wf_Edge_r_a in flight at the abort puts a's trigger down after the next
    Wf_Start, in the next turn, which then holds two triggers for a."""
    from dataclasses import replace

    import libpetri as lp

    from adk_libpetri.workflow import proofs
    from adk_libpetri.workflow.compiler import QUIET

    cw = compile_workflow(_join_on_a_cycle(), back_edge_budget={("r", "a"): 2})
    abort = next(t for t in cw.verification_spec.transitions if t.name == "Wf_AbortTurn")
    assert QUIET in abort.reads

    def bound(spec):  # type: ignore[no-untyped-def]
        acts = cw.actions(proofs._StructuralScope())
        net = spec.build({t: a for t, a in acts.items() if t in spec.transition_names})
        options = proofs._options(cw, 2, False, True)
        return lp.verify(net, lp.place_bound("wf/a/trigger", 1), **options)

    assert bound(cw.verification_spec).verdict == "proven"
    spec = cw.verification_spec
    unread = replace(
        spec,
        transitions=tuple(
            replace(t, reads=tuple(p for p in t.reads if p != QUIET))
            if t.name == "Wf_AbortTurn"
            else t
            for t in spec.transitions
        ),
    )
    assert bound(unread).verdict == "violated"
