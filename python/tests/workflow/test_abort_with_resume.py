"""An abort that comes with a resume ends the resumed turn before any node runs.

An unsolicited resume waits for every node's idle token: a run of the
aborted turn before it may still hold one (here its cancelled run, handed back
by ``Wf_n_HandBack_Aborted``). An abort with no turn active waits for its
turn's input (``Wf_DropAbort`` is inhibited by ``wf/resumeIn``), so it ends the
resumed turn right after ``Wf_ResumeEmpty``, discarding its answers. Had
``Wf_DropAbort`` taken the abort, the resume would run with nobody waiting,
and its end would answer the session's next invocation.
"""

from __future__ import annotations

import libpetri as lp
from google.adk.workflow import FunctionNode, JoinNode, Workflow

from adk_libpetri import colours as C
from adk_libpetri._aio import OrchestratorLoop
from adk_libpetri.workflow.compiler import QUIET, RESUME_IN, TurnScope, compile_workflow
from adk_libpetri.workflow.tokens import Resumed


def _node(node_input: object) -> str:
    return "x"


async def test_an_abort_with_a_resume_ends_the_resumed_turn_before_any_node_runs(
    orchestrator: OrchestratorLoop,
) -> None:
    cw = compile_workflow(
        Workflow(name="w", edges=[("START", FunctionNode(func=_node, name="n"))]),
        interruptible=["n"],
    )
    net = cw.spec.build(cw.actions(TurnScope(), "w"))
    initial = {name: list(tokens) for name, tokens in cw.initial_marking().items()}
    initial["wf/n/idle"] = []
    initial["wf/n/cancelled"] = [None]  # the aborted turn's run of n, cancelled
    initial[RESUME_IN.name] = [Resumed("iid", "yes")]
    initial[C.TURN_ABORT.name] = [None]
    initial[C.TURN_PERMIT.name] = [None]  # the aborted turn gave it back

    # On the tests' orchestrator loop: libpetri runs executors on one loop.
    marking = await orchestrator.run(lp.run_async(net, initial=initial))

    left = {p: marking.count(p) for p in marking.places() if marking.count(p)}
    assert left == {C.TURN_PERMIT.name: 1, QUIET.name: 1, "wf/n/idle": 1}


async def test_an_unsolicited_resume_with_a_join_answers_once_and_leaves_no_arrivals(
    orchestrator: OrchestratorLoop,
) -> None:
    child = FunctionNode(func=_node, name="n")
    cw = compile_workflow(
        Workflow(name="w", edges=[("START", child, JoinNode(name="j"))]), interruptible=["n"]
    )
    scope = TurnScope()
    net = cw.spec.build(cw.actions(scope, "w"))
    initial = cw.initial_marking()
    initial[C.TURN_PERMIT.name] = [None]
    initial[RESUME_IN.name] = [Resumed("not-parked", "yes")]
    marking = await orchestrator.run(lp.run_async(net, initial=initial))
    assert scope.result is not None and scope.result.kind == "empty"
    assert {p: marking.count(p) for p in marking.places() if marking.count(p)} == {
        **cw.initial_counts(),
        C.EVENT_OUT.name: 1,
    }
