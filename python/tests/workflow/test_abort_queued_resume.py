"""An aborted resume is withdrawn like an aborted input (``Wf_AbortQueuedResume``).

A resume waits for every node's idle token, like a new turn: a run of the
aborted turn before it may still hold one. If its invocation is aborted
meanwhile, its answers go with the abort. Otherwise ``Wf_DropAbort`` took the
abort, the resume ran later with nobody waiting, and its end answered the
session's next invocation.
"""

from __future__ import annotations

import libpetri as lp
from google.adk.workflow import FunctionNode, Workflow

from adk_libpetri import colours as C
from adk_libpetri._aio import OrchestratorLoop
from adk_libpetri.workflow.compiler import RESUME_IN, TurnScope, compile_workflow
from adk_libpetri.workflow.tokens import Resumed


def _node(node_input: object) -> str:
    return "x"


async def test_an_aborted_resume_waiting_for_an_idle_node_is_withdrawn(
    orchestrator: OrchestratorLoop,
) -> None:
    cw = compile_workflow(
        Workflow(name="w", edges=[("START", FunctionNode(func=_node, name="n"))]),
        interruptible=["n"],
    )
    net = cw.spec.build(cw.actions(TurnScope(), "w"))
    initial = {name: list(tokens) for name, tokens in cw.initial_marking().items()}
    initial["wf/n/idle"] = []  # the aborted turn's run of n has not returned yet
    initial[RESUME_IN.name] = [Resumed("iid", "yes")]
    initial[C.TURN_ABORT.name] = [None]
    initial[C.TURN_PERMIT.name] = [None]  # the aborted turn gave it back

    # On the tests' orchestrator loop: libpetri runs executors on one loop.
    marking = await orchestrator.run(lp.run_async(net, initial=initial))

    assert marking.count(RESUME_IN.name) == 0
    assert marking.count(C.TURN_ABORT.name) == 0
    assert marking.count(C.TURN_PERMIT.name) == 1
