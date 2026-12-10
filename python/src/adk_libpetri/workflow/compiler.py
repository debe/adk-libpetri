"""``from_workflow``: compile an ADK 2 graph ``Workflow`` into a libpetri net.

The compiler reads ``workflow.graph`` (after ADK's own validation) and emits a
:class:`~adk_libpetri.NetSpec`, per-session action bindings and a
:class:`~adk_libpetri.workflow.report.TranslationReport`. Each ADK node stays
an ADK node: its transition runs it through ADK's own node runner on the
invocation's loop, so session appends, plugins, tracing and event paths are
native. What moves into the net is the *scheduling*: triggers, routes, joins,
retries, concurrency, interrupts and the turn itself, which is what Z3 can
then prove things about.

Translation (``N`` a node, places named ``wf/N/...``):

* **node** -- ``wf/N/trigger`` (FIFO of inputs) and a seeded ``wf/N/idle``,
  which reproduces ADK's per-node serialization. ``Wf_N_Run`` consumes both.
* **edges** -- unrouted targets are in every branch; each route label is one
  XOR branch; ``DEFAULT_ROUTE`` is the branch for no specific match; a node
  with routed edges and no match lands on ``wf/N/unmatched``, making ADK's
  silent branch end a place a proof can name.
* **JoinNode** -- one ``wf/J/from/P`` place per predecessor; ``Wf_J_Run``
  consumes the arrivals together (consume semantics, ADK's since 2.13). It
  reads, and so keeps, the arrivals ADK keeps since 2.14: START's, which ADK
  counts as arrived for the whole run, and, for a join on a cycle, that of a
  predecessor the join cannot reach (a setup step before the loop), which the
  loop never runs again. A predecessor's repeat arrival replaces its earlier
  one (``Wf_J_Latest_P``), as ADK keeps the latest output, and a join still
  missing a predecessor when the run ends does not hold the turn open.
* **terminal output** -- one ``wf/N/terminalOutput`` per terminal node, holding
  its last output as ADK's ``node_outputs`` does. The node runs with
  ``use_as_output``, so its own event is the workflow's output event. Two
  terminal nodes with output end the turn on ``wf/terminalConflict`` (ADK's
  "multiple terminal outputs" error), which a proof can show unreachable.
* **parallel worker** -- one transition, retry policy included: ADK retries
  each failed item in place, and never the worker for an item's failure (ADK
  2.14), so the net compiles no retry loop for it. A nested ``Workflow``, a
  nested net node (``PetriWorkflow``, ``PetriNet``) and an agent that can
  transfer also keep their policy with ADK (reported ``opaque``): ADK
  retries a nested workflow's static children in place, a net node's own
  raised errors, and each transfer hop under that agent's own policy.
* **retry_config** -- a node's own policy, or for a static child without one
  the workflow's (ADK's effective graph), becomes a retry loop on any node
  not kept with ADK above: a failed attempt ``i`` lands on
  ``wf/N/retryI``, whose timed ``Wf_N_BackoffI`` (ADK's delay for attempt
  ``i``, without its random jitter) moves it to ``wf/N/again``, where
  ``Wf_N_Retry`` runs the next attempt. The node stays busy through the
  backoff, as under ADK's retry loop. One retry transition, not one per
  attempt, keeps the proofs flat in the number of attempts. Every attempt is
  the same ADK run (same node path) and sees its ``ctx.attempt_count``;
  whether to retry is ADK's
  own ``_should_retry_node``. A resumed run retries the same way: its
  attempts count from 1 again and each gets the same answers, as ADK's node
  runner does on a resume. When a dynamic child's error propagates out of
  the node, the retry first rewinds the node's dynamic-child run counters,
  as ADK does, so finished children are replayed.
* **timeout** -- left on the node: ADK's node runner enforces it per attempt.
* **max_concurrency** -- a seeded ``wf/concurrency`` permit place.
* **RequestInput** (opt-in per node: ``interruptible``) -- the run parks on
  ``wf/parked``; the next turn's function response arrives on ``wf/resumeIn``
  and a ν-join on the interrupt id resumes the node (``Wf_N_ResumeRun``, which
  retries like ``Wf_N_Run``).
* **conditional cycles** -- kept; ``back_edge_budget={(a, b): K}`` routes the
  edge through a budget place with the reask-budget motif (ADR 0007), which
  makes termination provable.
* **turn** -- ``Wf_Start`` takes the input + ``TURN_PERMIT`` (a new workflow
  run: run ids restart at ``@1``, as ADK allocates them per run); the turn
  ends (``Wf_EndTurn*``, priority -100) once every node is idle and no work is
  queued, returning the permit. The end transition records the turn's result
  on the :class:`TurnScope` (output, pending interrupts or failure) and emits
  a marker event; :class:`~adk_libpetri.workflow.PetriWorkflow` hands the
  result to ADK the way ``Workflow`` does, and adds no event of its own.
"""

from __future__ import annotations

import ast
import asyncio
import concurrent.futures as cf
import inspect
import itertools
import textwrap
import threading
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from typing import Any, Literal

from google.adk.agents import BaseAgent
from google.adk.events.event import Event
from google.adk.workflow import DEFAULT_ROUTE, Workflow
from google.adk.workflow._base_node import START, BaseNode

from .. import colours as C
from .._aio import on_future
from .._net_node import NetNodeBase
from .._spec import (
    Action,
    Ctx,
    Match,
    NetSpec,
    Out,
    Place,
    Port,
    TransitionSpec,
    and_,
    at_least,
    delayed,
    exactly,
    one,
    out,
    xor,
)
from ..runner.turn_gate import TurnGate
from .report import (
    AmbiguousRouteError,
    LoopBudgetExhausted,
    NotInterruptibleError,
    TranslationReport,
    WorkflowTranslationError,
)
from .tokens import NodeOutput, Parked, Resumed, ResumeTrigger, Retry, WfToken, WorkflowFailure

MultiRoute = Literal["reject", "first"]
StateMode = Literal["reject", "legacy_read"]

INPUT: Place[Any] = Place(C.USER_IN.name, object)
"""The turn's input: the user's message for a root workflow, or whatever
``node_input`` a parent passes (a tool's arguments, a predecessor's output),
unchanged, as ``Workflow`` passes it to START's successors."""
TURN_ACTIVE: Place[None] = Place("wf/turnActive")
CONFLICT: Place[None] = Place("wf/terminalConflict")
FAILED: Place[WorkflowFailure] = Place("wf/failed", WorkflowFailure)
PARKED: Place[Parked] = Place("wf/parked", Parked)
PARKING: Place[Parked] = Place("wf/parking", Parked)
"""A node run's interrupt, parked by ``Wf_Park`` while its turn is active; one
that lands after its turn was aborted is dropped (``Wf_DropStale_wf_parking``)."""
RESUME_IN: Place[Resumed] = Place("wf/resumeIn", Resumed)
RESUMED: Place[Resumed] = Place("wf/resumed", Resumed)
CONCURRENCY: Place[None] = Place("wf/concurrency")
QUIET: Place[None] = Place("wf/quiet")
"""Held by every bookkeeping transition (budgeted edge, resume match) while it
fires, and read by every turn end. Without it, such a transition in flight
holds its token in no place, and the turn could end mid-step (a
counterexample the verifier found without assuming atomic firing)."""


def _idle(n: str) -> Place[None]:
    return Place(f"wf/{n}/idle")


def _trigger(n: str) -> Place[WfToken]:
    return Place(f"wf/{n}/trigger", WfToken)


def _from(n: str, p: str) -> Place[WfToken]:
    return Place(f"wf/{n}/from/{p}", WfToken)


def _terminal(n: str) -> Place[NodeOutput]:
    return Place(f"wf/{n}/terminalOutput", NodeOutput)


def _again(n: str) -> Place[Retry]:
    """A retry whose backoff is over: the node's next attempt, any attempt."""
    return Place(f"wf/{n}/again", Retry)


def _retry(n: str, i: int) -> Place[Retry]:
    """Attempt ``i`` failed; its backoff (ADK's delay for attempt ``i``) runs."""
    return Place(f"wf/{n}/retry{i}", Retry)


def _unmatched(n: str) -> Place[WfToken]:
    return Place(f"wf/{n}/unmatched", WfToken)


def _resume(n: str) -> Place[ResumeTrigger]:
    return Place(f"wf/{n}/resume", ResumeTrigger)


def _edge(a: str, b: str) -> Place[WfToken]:
    return Place(f"wf/edge/{a}->{b}", WfToken)


def _budget(a: str, b: str) -> Place[None]:
    return Place(f"wf/budget/{a}->{b}")


@dataclass(frozen=True)
class TurnResult:
    """How a turn ended, as ``Workflow._finalize`` would leave its context."""

    kind: Literal["output", "waiting", "empty", "failed"]
    output: Any = None
    interrupt_ids: frozenset[str] = frozenset()
    failure: WorkflowFailure | None = None


@dataclass
class TurnScope:
    """The ADK invocation a session's compiled net serves right now.

    Set by the workflow agent before each turn's inject. Node actions read it
    to run ADK nodes inside that invocation, on its loop, and the turn's end
    leaves its :class:`TurnResult` here. Not net state: it is the address of
    the caller, like the reply-to of a message.
    """

    ctx: Any = None
    loop: asyncio.AbstractEventLoop | None = None
    result: TurnResult | None = None
    run_ids: dict[str, Any] = field(default_factory=dict)
    """Per-node run counters of the current workflow run (ADK's
    ``_LoopState.run_counters``): reset when a turn starts a new run, kept
    across a resume."""
    gate: TurnGate = field(default_factory=TurnGate, repr=False)
    """Admits one invocation at a time: the next one binds once this one's turn
    has ended (``PetriWorkflow``)."""
    live: int = 0
    """The turn the net is running (``Wf_Start``/``Wf_Resume`` set it, an abort
    clears it). A node run started under another turn ends without output."""
    _turn_count: int = field(default=0, repr=False)
    _runs: set[cf.Future[Any]] = field(default_factory=set, repr=False)
    _runs_lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    _aborted: bool = field(default=False, repr=False)

    def next_run_id(self, node: str) -> str:
        counter = self.run_ids.get(node)
        if counter is None:
            counter = self.run_ids[node] = itertools.count(1)
        return str(next(counter))

    def start_turn(self) -> int:
        """The net starts (or resumes) a turn: number it, so its node runs know it."""
        self._turn_count += 1
        self.live = self._turn_count
        with self._runs_lock:
            self._aborted = False
        return self.live

    def run(self, coro: Any) -> cf.Future[Any]:
        """Run a node's coroutine on the invocation's loop, cancellable by an abort."""
        if self.loop is None:
            coro.close()
            raise RuntimeError("compiled workflow node ran outside a turn")
        fut = asyncio.run_coroutine_threadsafe(coro, self.loop)
        with self._runs_lock:
            aborted = self._aborted
            if not aborted:
                self._runs.add(fut)
        if aborted:
            # Started by the aborted turn's tokens after the abort (a cancelled
            # run's error branch, the next step of a chain): cancelled at once,
            # as abort() cancelled the runs it found.
            fut.cancel()
            return fut
        fut.add_done_callback(self._forget)
        return fut

    def _forget(self, fut: cf.Future[Any]) -> None:
        with self._runs_lock:
            self._runs.discard(fut)

    @property
    def aborted(self) -> bool:
        """:meth:`abort` was called: a node run of this turn puts down no output."""
        with self._runs_lock:
            return self._aborted

    def abort(self) -> None:
        """The turn is aborted: no node run of it may output, and each is cancelled
        (ADK cancels the aborted invocation's tasks, so a run waiting on it would
        wait forever)."""
        self.live = 0
        with self._runs_lock:
            self._aborted = True
            runs = list(self._runs)
        for fut in runs:
            fut.cancel()


@dataclass(frozen=True)
class _Branch:
    """One XOR outcome of a node: where its output goes."""

    key: str
    dests: tuple[str, ...]  # target node names; "" = terminal output


@dataclass
class _NodePlan:
    name: str
    node: BaseNode
    is_join: bool
    preds: list[str]
    interruptible: bool
    kept: tuple[str, ...] = ()
    """Join only: the predecessors whose arrival a firing reads instead of
    consuming (:func:`_kept_arrivals`)."""
    attempts: int = 1
    backoff_ms: list[int] = field(default_factory=list)
    """Per retry, the delay of its backoff."""
    route_to_branch: dict[Any, int] = field(default_factory=dict)
    default_branch: int | None = None
    branches: list[_Branch] = field(default_factory=list)
    unmatched: bool = False
    terminal: bool = False
    wait_for_output: bool = False
    folded_retries: bool = False
    """Verification net only: the retry loop folded into the run (see
    :attr:`CompiledWorkflow.verification_spec`)."""


@dataclass
class CompiledWorkflow:
    """What :func:`compile_workflow` returns: the net, its report and its proof net."""

    workflow: Workflow
    spec: NetSpec
    report: TranslationReport
    verification_spec: NetSpec
    """The net the proofs run on: :attr:`spec` with every retry loop folded
    into its node's run, which gains a branch that only hands the node back
    (a retry dropped after an abort, or cancelled by another node's failure).

    Sound for the proofs: a retry token maps to the run still in flight, and
    the retry loop never strands a token (a pending retry's backoff or retry
    is always enabled, or else its cancel or drop is), so every marking of
    :attr:`spec` maps to one of this net with the same transitions enabled
    outside the loop. Safety and deadlock freedom proved here hold on the
    executed net. It keeps the proofs as cheap as for a node without retries."""
    max_concurrency: int | None
    budgets: dict[tuple[str, str], int]
    _plans: dict[str, _NodePlan] = field(init=False, repr=False)
    _multi_route: MultiRoute = field(init=False, repr=False)
    _state: StateMode = field(init=False, repr=False)

    def _recompiled(self, workflow: Workflow) -> CompiledWorkflow:
        """``workflow`` (a copy of :attr:`workflow`, say with another
        ``retry_config``) compiled with the options this one was compiled with."""
        return compile_workflow(
            workflow,
            interruptible=self.interruptible_nodes,
            back_edge_budget=self.budgets,
            multi_route=self._multi_route,
            state=self._state,
        )

    @property
    def name(self) -> str:
        return self.workflow.name

    @property
    def node_names(self) -> list[str]:
        return list(self._plans)

    def run_nodes(self) -> dict[str, BaseNode]:
        """``Wf_N_Run`` -> the ADK node N it runs."""
        return {f"Wf_{n}_Run": p.node for n, p in self._plans.items()}

    @property
    def terminal_nodes(self) -> list[str]:
        return [n for n, p in self._plans.items() if p.terminal]

    @property
    def interruptible_nodes(self) -> list[str]:
        return [n for n, p in self._plans.items() if p.interruptible]

    def idle_place(self, node: str) -> Place[None]:
        return _idle(node)

    def terminal_place(self, node: str) -> Place[NodeOutput]:
        return _terminal(node)

    def unmatched_places(self) -> list[Place[WfToken]]:
        return [_unmatched(n) for n, p in self._plans.items() if p.unmatched]

    def initial_marking(self) -> dict[str, list[Any]]:
        """What a runner must seed besides ``TURN_PERMIT``: idles and concurrency permits."""
        m: dict[str, list[Any]] = {_idle(n).name: [None] for n in self._plans}
        m[QUIET.name] = [None]
        if self.max_concurrency:
            m[CONCURRENCY.name] = [None] * self.max_concurrency
        return m

    def initial_counts(self) -> dict[str, int]:
        """:meth:`initial_marking` as counts, plus the permit, for the verifier."""
        counts = {p: len(ts) for p, ts in self.initial_marking().items()}
        counts[C.TURN_PERMIT.name] = 1
        return counts

    def actions(self, scope: TurnScope, author: str | None = None) -> dict[str, Action]:
        """Per-session bindings: every node transition runs in ``scope``'s invocation."""
        return _actions(self, scope, author or self.name)


def compile_workflow(
    workflow: Workflow,
    *,
    interruptible: Iterable[str] = (),
    back_edge_budget: Mapping[tuple[str, str], int] | None = None,
    multi_route: MultiRoute = "reject",
    state: StateMode = "reject",
) -> CompiledWorkflow:
    """Compile ``workflow``. Raises :class:`WorkflowTranslationError` for what
    cannot be compiled faithfully; everything approximated is in the report.

    Nodes that interrupt by construction (a ``FunctionNode`` with
    ``auth_config``, an agent with a tool that requires confirmation) are
    compiled interruptible without being named in ``interruptible``.
    """
    if not isinstance(workflow, Workflow):
        raise TypeError(
            f"compile_workflow expects a google.adk Workflow, got {type(workflow).__name__}; "
            "an agent root runs on ADK (or PetriAgent) directly"
        )
    graph = workflow.graph
    report = TranslationReport(workflow.name)
    if graph is None:
        raise ValueError(f"workflow {workflow.name!r} has no graph")
    budgets = dict(back_edge_budget or {})
    hitl = set(interruptible)

    nodes = [n for n in graph.nodes if n is not START and n.name != START.name]
    names = {n.name for n in nodes}
    out_edges: dict[str, list[Any]] = {START.name: []} | {n: [] for n in names}
    preds: dict[str, list[str]] = {n: [] for n in names}
    for e in graph.edges:
        out_edges[e.from_node.name].append(e)
        preds[e.to_node.name].append(e.from_node.name)
    succ = {n: [e.to_node.name for e in es] for n, es in out_edges.items()}
    for a, b in budgets:
        if not any(e.from_node.name == a and e.to_node.name == b for e in graph.edges):
            report.add("rejected", f"{a}->{b}", "back_edge_budget names no edge of the graph")
    for n in hitl - names:
        report.add("rejected", n, "interruptible names no node of the graph")
    for node in nodes:
        reason = _static_interrupt(node)
        if reason and node.name not in hitl:
            hitl.add(node.name)
            report.add("exact", node.name, f"{reason}: compiled interruptible")
    if workflow.max_concurrency is not None and workflow.max_concurrency > 0:
        report.add("exact", "max_concurrency", f"seeded permit place of {workflow.max_concurrency}")

    plans: dict[str, _NodePlan] = {}
    for node in nodes:
        plans[node.name] = _plan_node(
            node, out_edges[node.name], preds[node.name], succ, hitl, report
        )
        _check_node(node, state, report)
    _check_cycles(graph.edges, budgets, report)
    if report.rejected:
        raise WorkflowTranslationError(report)

    terminals = [n for n, p in plans.items() if p.terminal]
    if len(terminals) > 1:
        report.add(
            "exact",
            "terminal output",
            f"{len(terminals)} terminal nodes {terminals}: two with output in one run end the "
            "turn with ADK's WorkflowConfigurationError (wf/terminalConflict)",
        )
    if (
        any(len(b.dests) > 1 for p in plans.values() for b in p.branches)
        or len(out_edges[START.name]) > 1
    ):
        report.add(
            "approximated",
            "fan-out order",
            "sibling branches run concurrently and complete in scheduling order; ADK starts "
            "them in edge order on one loop. Run ids of a shared successor follow completion "
            "order (max_concurrency=1 makes it deterministic)",
        )
    report.add(
        "approximated",
        "branches",
        "ADK branch scoping is passed through per trigger; isolation scopes are ADK's own. "
        "A terminal node's output event is the exception: ADK publishes a delegated output on "
        "the claimer's branch and exempts only a Workflow parent, so a terminal run on a "
        "fan-out lane publishes on this node's branch where Workflow keeps the lane's",
    )
    report.add(
        "approximated",
        "event replay",
        "resume uses the net's marking, not ADK event replay; in a resumable app the node "
        "emits none of Workflow's agent_state checkpoints or end_of_agent marker",
    )

    spec = _build_spec(
        workflow.name, plans, out_edges[START.name], budgets, workflow.max_concurrency
    )
    folded = {
        n: replace(p, attempts=1, backoff_ms=[], folded_retries=p.attempts > 1)
        for n, p in plans.items()
    }
    verification_spec = _build_spec(
        workflow.name, folded, out_edges[START.name], budgets, workflow.max_concurrency
    )
    for (a, b), k in budgets.items():
        report.add("exact", f"{a}->{b}", f"back edge bounded by a budget of {k} per workflow run")
    compiled = CompiledWorkflow(
        workflow=workflow,
        spec=spec,
        report=report,
        verification_spec=verification_spec,
        max_concurrency=workflow.max_concurrency if workflow.max_concurrency else None,
        budgets=budgets,
    )
    compiled._plans = plans
    compiled._multi_route = multi_route
    compiled._state = state
    return compiled


def _attempts(rc: Any) -> int:
    return max(1, rc.max_attempts if rc.max_attempts is not None else 5)


def _retry_plan(node: BaseNode, report: TranslationReport) -> tuple[int, list[int]]:
    """ADK's attempts and backoff (``_get_retry_delay`` without the random draw)."""
    rc = node.retry_config
    if _delegates_item_retry(node):
        _item_retries(node, report)
        return 1, []
    if rc is None:
        return 1, []
    reason = _adk_retry_boundary(node)
    if reason is not None:
        report.add("opaque", node.name, reason)
        return 1, []
    attempts = _attempts(rc)
    initial = rc.initial_delay if rc.initial_delay is not None else 1.0
    factor = rc.backoff_factor if rc.backoff_factor is not None else 2.0
    cap = rc.max_delay if rc.max_delay is not None else 60.0
    jitter = rc.jitter if rc.jitter is not None else 1.0
    delays: list[int] = []
    for failed in range(1, attempts):
        d = initial * factor ** (failed - 1)
        if jitter > 0.0:
            d = min(d, cap / (1.0 + jitter))  # ADK's cap before jittering
        delays.append(max(1, round(min(d, cap) * 1000)))
    report.add(
        "exact",
        node.name,
        f"retry loop of {attempts} attempts in one run, backoff {delays} ms",
    )
    if jitter > 0.0:
        # A firing window [d(1-j), d(1+j)] would be the honest TPN reading, but
        # libpetri force-disables a window transition that misses its latest
        # bound, and a backoff must never expire.
        report.add(
            "approximated",
            node.name,
            f"retry jitter {jitter} dropped: each backoff waits ADK's undrawn delay",
        )
    return attempts, delays


def _adk_retry_boundary(node: BaseNode) -> str | None:
    if isinstance(node, Workflow):
        return "retry_config left on the nested Workflow: ADK retries its static children in place"
    if isinstance(node, NetNodeBase):
        # Its NodeRunner distinguishes raised errors from a child's returned context error.
        return "retry_config left on the nested net: ADK does not retry propagated child errors"
    if isinstance(node, BaseAgent) and (node.sub_agents or node.parent_agent is not None):
        # ADK may return the context of a later hop, not the agent the net scheduled.
        return "retry_config left on the transfer-capable agent: ADK applies each hop's own policy"
    return None


def _delegates_item_retry(node: BaseNode) -> bool:
    """A parallel worker, whose items apply their own retry policy (ADK 2.14).

    ADK's node runner never retries such a node for an item's failure, which
    would cancel the items still running and give the failed one a fresh
    budget. Its retries stay with ADK, inside the node's transition: the net
    could not tell an item's failure from the node's own, and a ``Node`` with
    ``parallel_worker=True`` rebuilds its item node, policy included, from its
    own ``retry_config`` on every copy (ADK's scheduler copies each dynamic
    node), so that policy cannot be taken off the node without the items
    losing theirs.
    """
    from google.adk.workflow.utils._retry_utils import _delegates_item_retry

    return _delegates_item_retry(node)


def _item_retries(node: BaseNode, report: TranslationReport) -> None:
    from google.adk.workflow import Node
    from google.adk.workflow._parallel_worker import _ParallelWorker

    worker = node._inner_node if isinstance(node, Node) else node
    item = worker._node if isinstance(worker, _ParallelWorker) else None
    retries: list[str] = []
    if item is not None and item.retry_config is not None:
        retries.append(f"each failed item in place ({_attempts(item.retry_config)} attempts)")
    if node.retry_config is not None:
        retries.append(
            f"the node for a failure of its own ({_attempts(node.retry_config)} attempts), "
            "never for an item's"
        )
    if retries:
        report.add(
            "opaque",
            node.name,
            f"retry_config left on the parallel worker: ADK retries {' and '.join(retries)}, "
            "inside this transition",
        )


def _with_attempt(node: BaseNode, attempt: int) -> BaseNode:
    """A copy of ``node`` that runs as attempt ``attempt`` of its run.

    ADK's dynamic node runner always starts a run at attempt 1; the net owns
    the retry, so the copy sets the attempt on its context before the node's
    own body runs (``ctx.attempt_count``, as under ADK's own retry loop).
    Nested workflows, net nodes, transfer-capable agents and parallel workers
    keep their policies with ADK. Clearing a ``Workflow`` or worker's policy
    would clear it on inheriting static children or on the item node, too.
    """
    from google.adk.utils.context_utils import Aclosing

    if (
        node.retry_config is None
        or _adk_retry_boundary(node) is not None
        or _delegates_item_retry(node)
    ):
        copy = node.model_copy()
    else:
        copy = node.model_copy(update={"retry_config": None})
    if attempt == 1:
        return copy
    body = copy._run_impl

    async def run_impl(*, ctx: Any, node_input: Any) -> Any:
        ctx._attempt_count = attempt
        async with Aclosing(body(ctx=ctx, node_input=node_input)) as agen:
            async for item in agen:
                yield item

    object.__setattr__(copy, "_run_impl", run_impl)
    return copy


def _should_retry(node: BaseNode, err: BaseException, attempt: int) -> bool:
    from google.adk.workflow._node_state import NodeState
    from google.adk.workflow.utils._retry_utils import _should_retry_node

    return _should_retry_node(err, node.retry_config, NodeState(attempt_count=attempt))


def _routes_of(edge: Any) -> list[Any]:
    r = edge.route
    return list(r) if isinstance(r, list) else [r]


def _descendants(n: str, succ: Mapping[str, list[str]]) -> set[str]:
    """The nodes reachable from ``n`` through one or more edges, routed or not
    (ADK's ``Workflow._descendants``)."""
    reached: set[str] = set()
    frontier = [n]
    while frontier:
        for m in succ.get(frontier.pop(), []):
            if m not in reached:
                reached.add(m)
                frontier.append(m)
    return reached


def _kept_arrivals(join: str, preds: list[str], succ: Mapping[str, list[str]]) -> tuple[str, ...]:
    """The predecessors whose arrival a firing of ``join`` keeps
    (``Workflow._buffer_barrier_trigger``, ADK 2.14).

    START never runs, and ADK counts it as arrived for the whole run. A join on
    a cycle also keeps the arrival of a predecessor it cannot reach: the loop
    does not run that predecessor again. A join whose only predecessor is
    START keeps nothing: ADK buffers its trigger once, at the start of the run,
    and a read arc alone would fire it forever.
    """
    reach = _descendants(join, succ)
    kept = [q for q in preds if q == START.name or (join in reach and q not in reach)]
    return () if len(kept) == len(preds) else tuple(kept)


def _plan_node(
    node: BaseNode,
    edges: list[Any],
    preds: list[str],
    succ: Mapping[str, list[str]],
    hitl: set[str],
    report: TranslationReport,
) -> _NodePlan:
    attempts, backoff = _retry_plan(node, report)
    if node.timeout is not None:
        report.add(
            "exact",
            node.name,
            f"timeout {node.timeout}s kept on the node: ADK's node runner enforces it",
        )
    is_join = bool(node._requires_all_predecessors)
    plan = _NodePlan(
        name=node.name,
        node=node,
        is_join=is_join,
        preds=preds,
        interruptible=node.name in hitl,
        kept=_kept_arrivals(node.name, preds, succ) if is_join else (),
        attempts=attempts,
        backoff_ms=backoff,
        wait_for_output=bool(node.wait_for_output),
    )
    if plan.is_join:
        kept = f" except {list(plan.kept)}, whose arrival it keeps;" if plan.kept else ","
        report.add(
            "exact",
            node.name,
            f"join over {preds} (consume semantics{kept} latest arrival per predecessor); its "
            "input dict is in edge order, where ADK's follows set iteration",
        )
    if plan.wait_for_output and not plan.is_join:
        report.add(
            "approximated",
            node.name,
            "wait_for_output: a run without output triggers nothing within the turn; ADK "
            "also keeps the node WAITING into the next turn, the net does not",
        )
    if not edges:
        plan.terminal = True
        plan.branches = [_Branch("terminal", ("",))]
        return plan

    unrouted = tuple(e.to_node.name for e in edges if e.route is None)
    routed = [e for e in edges if e.route is not None and e.route != DEFAULT_ROUTE]
    default = tuple(e.to_node.name for e in edges if e.route == DEFAULT_ROUTE)
    by_dests: dict[tuple[str, ...], int] = {}

    def branch(key: str, dests: tuple[str, ...]) -> int:
        if dests not in by_dests:
            by_dests[dests] = len(plan.branches)
            plan.branches.append(_Branch(key, dests))
        return by_dests[dests]

    if not routed and not default:
        branch("always", unrouted)
        plan.default_branch = 0
        return plan
    labels: list[Any] = []
    for e in routed:
        for r in _routes_of(e):
            if r not in labels:
                labels.append(r)
    for label in labels:
        dests = unrouted + tuple(e.to_node.name for e in routed if label in _routes_of(e))
        plan.route_to_branch[label] = branch(f"route={label!r}", dests)
    fallback = unrouted + default
    if fallback:
        plan.default_branch = branch("default", fallback)
    else:
        plan.unmatched = True
        report.add(
            "exact",
            node.name,
            f"a route other than {labels} ends the branch (ADK logs a warning); the net "
            f"marks wf/{node.name}/unmatched, which 'route coverage' names",
        )
    return plan


# ----------------------------------------------------------------------------
#  Static checks: session-state reads (commitment 2) and interrupt sources
# ----------------------------------------------------------------------------


def _static_interrupt(node: BaseNode) -> str | None:
    """Why ``node`` interrupts by construction, if it does."""
    from google.adk.agents.llm_agent import LlmAgent
    from google.adk.workflow import FunctionNode
    from google.adk.workflow._tool_node import _get_tool_auth_config, _ToolNode

    inner = _unwrap(node)
    if isinstance(inner, FunctionNode) and inner.require_confirmation:
        return "requires confirmation (require_confirmation)"
    if isinstance(inner, FunctionNode) and inner.auth_config is not None:
        return "requests credentials (auth_config)"
    if isinstance(inner, _ToolNode):
        if getattr(inner.tool, "_require_confirmation", False):
            return "tool requires confirmation"
        if _get_tool_auth_config(inner.tool) is not None:
            return "tool requests credentials"
    if isinstance(inner, LlmAgent):
        confirming = [
            getattr(t, "name", type(t).__name__)
            for t in inner.tools
            if getattr(t, "_require_confirmation", False)
        ]
        if confirming:
            return f"tools {confirming} require confirmation"
    return None


def _confirmation_state_reads(node: Any) -> list[str]:
    """The session-state keys a ``require_confirmation`` predicate may read: ADK
    fills a predicate parameter that is not one of the node's own arguments,
    its context or ``node_input`` from ``ctx.state`` by name
    (``FunctionNode._check_require_confirmation``)."""
    from google.adk.utils.context_utils import find_context_parameter

    pred = node.require_confirmation
    try:
        params = inspect.signature(pred).parameters
    except (TypeError, ValueError):
        return []  # ADK passes such a predicate the node's arguments only
    ctx_name = find_context_parameter(pred) or ("ctx" if "ctx" in params else "tool_context")
    own = set(node._sig.parameters)
    return [
        f"require_confirmation parameter {name}"
        for name, p in params.items()
        if name not in own | {ctx_name, "node_input"}
        and p.kind not in (p.VAR_POSITIONAL, p.VAR_KEYWORD)
    ]


def _unwrap(node: BaseNode) -> BaseNode:
    from google.adk.workflow._parallel_worker import _ParallelWorker

    while isinstance(node, _ParallelWorker):
        node = node._node
    return node


def _check_node(
    node: BaseNode, state: StateMode, report: TranslationReport, prefix: str = ""
) -> None:
    from google.adk.agents.llm_agent import LlmAgent
    from google.adk.workflow import FunctionNode
    from google.adk.workflow._parallel_worker import _ParallelWorker

    subject = prefix + node.name
    if isinstance(node, _ParallelWorker):
        report.add(
            "opaque",
            subject,
            "parallel worker: the per-item fan-out runs inside one transition, by ADK",
        )
        node = _unwrap(node)
    reads: list[str] = []
    if isinstance(node, Workflow):
        report.add("opaque", subject, "nested Workflow: runs as one node, ADK-scheduled inside")
        for child in node.graph.nodes if node.graph else ():
            if child is not START and child.name != START.name:
                _check_node(child, state, report, f"{subject}/")
        return
    if isinstance(node, FunctionNode):
        ctx_name = node._context_param_name
        sig = node._sig
        if node.parameter_binding == "state":
            reads += [f"parameter {p}" for p in sig.parameters if p not in (ctx_name, "node_input")]
        if callable(node.require_confirmation):
            reads += _confirmation_state_reads(node)
        if ctx_name in sig.parameters:
            found = _ctx_state_reads(node, ctx_name)
            if found is None:
                report.add(
                    "approximated",
                    subject,
                    f"takes {ctx_name} but its source is unavailable: it may read ctx.state",
                )
            else:
                reads += found
            report.add(
                "opaque",
                subject,
                f"takes {ctx_name}: children it runs via ctx.run_node are ADK-scheduled inside "
                "this transition, and the proofs do not see them",
            )
        report.add("exact", subject, "FunctionNode, run by ADK's node runner")
    elif isinstance(node, LlmAgent):
        if node.mode in ("task", "chat"):
            report.add(
                "rejected",
                subject,
                f"mode={str(node.mode)!r} agent: it waits for the user across turns inside one "
                "workflow run, which the net does not model; run it as a PetriAgent or use "
                "mode='single_turn'",
            )
        reads += [f"instruction {{{v}}}" for v in _template_vars(node)]
        report.add("opaque", subject, "LlmAgent, run by ADK's node runner as one transition")
    else:
        report.add("opaque", subject, f"{type(node).__name__}, run by ADK's node runner")
    if reads:
        if state == "reject":
            report.add(
                "rejected",
                subject,
                f"reads session state ({', '.join(reads)}) (commitment 2: the marking is the "
                "state); pass state='legacy_read' to accept",
            )
        else:
            report.add("approximated", subject, f"reads legacy session state ({', '.join(reads)})")


def _template_vars(agent: Any) -> list[str]:
    """Session-state keys an agent's string instructions read (ADK's templating)."""
    from google.adk.flows.llm_flows.prompt._instructions_utils import (
        _TEMPLATE_VAR_PATTERN,
        _is_valid_state_name,
    )

    found: list[str] = []
    for text in (agent.instruction, getattr(agent, "global_instruction", None)):
        if not isinstance(text, str):
            continue
        for m in _TEMPLATE_VAR_PATTERN.finditer(text):
            name = m.group().lstrip("{").rstrip("}").strip().removesuffix("?")
            if name.startswith("artifact.") or not _is_valid_state_name(name):
                continue
            if name not in found:
                found.append(name)
    return found


_STATE_WRITES = frozenset({"update", "__setitem__", "__delitem__"})


def _ctx_state_reads(node: Any, ctx_name: str) -> list[str] | None:
    """``ctx.state`` reads in a FunctionNode's body; ``None`` if its source is unavailable.

    Writes (``ctx.state[k] = v``, ``ctx.state.update(...)``) are the legacy
    write bridge and stay allowed; any other use of ``ctx.state`` counts as
    a read.
    """
    func = node._unwrapped_func or node._func
    if func is None:
        return None
    try:
        tree = ast.parse(textwrap.dedent(inspect.getsource(func)))
    except (OSError, TypeError, SyntaxError):
        return None
    parents: dict[ast.AST, ast.AST] = {}
    for parent in ast.walk(tree):
        for child in ast.iter_child_nodes(parent):
            parents[child] = parent
    reads: list[str] = []
    for n in ast.walk(tree):
        if not (
            isinstance(n, ast.Attribute)
            and n.attr == "state"
            and isinstance(n.value, ast.Name)
            and n.value.id == ctx_name
        ):
            continue
        up = parents.get(n)
        if isinstance(up, ast.Subscript) and isinstance(up.ctx, ast.Store | ast.Del):
            continue
        if isinstance(up, ast.Attribute) and up.attr in _STATE_WRITES:
            continue
        what = f"{ctx_name}.state"
        if isinstance(up, ast.Subscript) and isinstance(up.slice, ast.Constant):
            what += f"[{up.slice.value!r}]"
        elif isinstance(up, ast.Attribute) and isinstance(parents.get(up), ast.Call):
            call = parents[up]
            assert isinstance(call, ast.Call)
            key = call.args[0] if call.args else None
            arg = f"{key.value!r}" if isinstance(key, ast.Constant) else ""
            what += f".{up.attr}({arg})"
        if what not in reads:
            reads.append(what)
    return reads


def _check_cycles(
    edges: list[Any], budgets: Mapping[tuple[str, str], int], report: TranslationReport
) -> None:
    succ: dict[str, list[str]] = {}
    for e in edges:
        succ.setdefault(e.from_node.name, []).append(e.to_node.name)
    budgeted = set(budgets)
    seen: set[str] = set()
    stack: list[str] = []
    on_stack: set[str] = set()
    cycles: list[list[str]] = []

    def dfs(n: str) -> None:
        seen.add(n)
        stack.append(n)
        on_stack.add(n)
        for m in succ.get(n, []):
            if m in on_stack:
                cycles.append([*stack[stack.index(m) :], m])
            elif m not in seen:
                dfs(m)
        stack.pop()
        on_stack.discard(n)

    for n in list(succ):
        if n not in seen:
            dfs(n)
    for cyc in cycles:
        edges_of = set(itertools.pairwise(cyc))
        if edges_of & budgeted:
            report.add("exact", "->".join(cyc), "cycle bounded by a back-edge budget")
        else:
            report.add(
                "approximated",
                "->".join(cyc),
                "unbudgeted cycle: deadlock freedom and safety are provable, termination is not; "
                "pass back_edge_budget",
            )


# ----------------------------------------------------------------------------
#  Net construction
# ----------------------------------------------------------------------------


def _dest_place(
    target: str, source: str, plans: dict[str, _NodePlan], budgets: Mapping[Any, int]
) -> Place[WfToken]:
    if (source, target) in budgets:
        return _edge(source, target)
    if plans[target].is_join:
        return _from(target, source)
    return _trigger(target)


def _retry_chain(n: str, p: _NodePlan) -> list[Place[Retry]]:
    if p.attempts == 1:
        return []
    return [_retry(n, i) for i in range(1, p.attempts)] + [_again(n)]


def _work_places(plans: dict[str, _NodePlan], budgets: Mapping[Any, int]) -> list[Place[Any]]:
    ps: list[Place[Any]] = []
    for n, p in plans.items():
        if p.is_join:
            ps += [_from(n, q) for q in p.preds]
        else:
            ps.append(_trigger(n))
        ps += _retry_chain(n, p)
        if p.interruptible:
            ps.append(_resume(n))
    ps += [_edge(a, b) for a, b in budgets]
    return list({q.name: q for q in ps}.values())


def _build_spec(
    name: str,
    plans: dict[str, _NodePlan],
    start_edges: list[Any],
    budgets: Mapping[tuple[str, str], int],
    max_conc: int | None,
) -> NetSpec:
    conc = bool(max_conc and max_conc > 0)
    start_dests = [e.to_node.name for e in start_edges]
    ts: list[TransitionSpec] = []
    budget_places = [_budget(a, b) for a, b in budgets]
    interruptible = [n for n, p in plans.items() if p.interruptible]
    terminals = [_terminal(n) for n, p in plans.items() if p.terminal]
    conflict = len(terminals) > 1

    # -- turn start ----------------------------------------------------------
    # A turn starts only with every node idle: a run left over from an aborted
    # turn hands its idle back (without output) before the next turn begins.
    idles = tuple(_idle(n) for n in plans)
    start_outs: list[Any] = [TURN_ACTIVE]
    start_outs += [_dest_place(d, START.name, plans, budgets) for d in start_dests]
    start_outs += budget_places
    ts.append(
        TransitionSpec(
            "Wf_Start",
            (one(INPUT), one(C.TURN_PERMIT)),
            and_(*start_outs),
            reads=idles,
            resets=(PARKED, *budget_places, *((CONFLICT,) if conflict else ())),
        )
    )
    if interruptible:
        ts.append(
            TransitionSpec(
                "Wf_Resume",
                (at_least(1, RESUME_IN), one(C.TURN_PERMIT)),
                and_(TURN_ACTIVE, RESUMED),
                reads=idles,
            )
        )
        resume_outs = [_resume(n) for n in interruptible]
        ts.append(
            TransitionSpec(
                "Wf_ResumeMatch",
                (one(PARKED), one(RESUMED), one(QUIET)),
                xor(*(and_(r, QUIET) for r in resume_outs)),
                match=Match(
                    ((PARKED, lambda t: t.interrupt_id), (RESUMED, lambda t: t.interrupt_id))
                ),
            )
        )
        ts.append(
            TransitionSpec(
                "Wf_DropResume",
                (one(RESUMED),),
                None,
                inhibitors=(PARKED,),
                priority=-50,
            )
        )

    # -- nodes -----------------------------------------------------------------
    for n, p in plans.items():
        common_in = [one(_idle(n))] + ([one(CONCURRENCY)] if conc else [])
        give_back: list[Place[Any]] = [_idle(n)] + ([CONCURRENCY] if conc else [])
        # A terminal run replaces the node's earlier output (ADK: node_outputs[n]).
        own = (_terminal(n),) if p.terminal else ()
        if p.is_join:
            ins = [one(_from(n, q)) for q in p.preds if q not in p.kept]
        else:
            ins = [one(_trigger(n))]
        first_retry = [_retry(n, 1)] if p.attempts > 1 else []
        ts.append(
            TransitionSpec(
                f"Wf_{n}_Run",
                (*ins, *common_in),
                _node_output(n, p, plans, budgets, give_back, first_retry),
                reads=tuple(_from(n, q) for q in p.kept),
                inhibitors=(FAILED,),
                resets=own,
            )
        )
        if p.attempts > 1:
            # A retry keeps the node busy through its backoff, as ADK's retry
            # loop does: the retry token holds the idle token (and the
            # concurrency permit) the first run took.
            later = [_retry(n, i) for i in range(2, p.attempts)]
            ts.append(
                TransitionSpec(
                    f"Wf_{n}_Retry",
                    (one(_again(n)),),
                    _node_output(n, p, plans, budgets, give_back, later),
                    inhibitors=(FAILED,),
                    resets=own,
                )
            )
            for i in range(1, p.attempts):
                ts.append(
                    TransitionSpec(
                        f"Wf_{n}_Backoff{i}",
                        (one(_retry(n, i)), one(QUIET)),
                        and_(_again(n), QUIET),
                        inhibitors=(FAILED,),
                        timing=delayed(p.backoff_ms[i - 1]),
                    )
                )
        for q in _retry_chain(n, p):
            stage = q.name.rsplit("/", 1)[1]
            # A retry that will not run hands the node back: after an abort
            # (no turn is active), or once another node failed the run (ADK
            # cancels the pending tasks then).
            for why, read in (("DropRetry", C.TURN_PERMIT), ("CancelRetry", FAILED)):
                ts.append(
                    TransitionSpec(
                        f"Wf_{n}_{why}_{stage}",
                        (one(q),),
                        and_(*give_back),
                        reads=(read,),
                        priority=30,
                    )
                )
        if p.interruptible:
            ts.append(
                TransitionSpec(
                    f"Wf_{n}_ResumeRun",
                    (one(_resume(n)), *common_in),
                    _node_output(n, p, plans, budgets, give_back, first_retry),
                    inhibitors=(FAILED,),
                    resets=own,
                )
            )

    # -- budgeted back edges -------------------------------------------------
    for a, b in budgets:
        target = _from(b, a) if plans[b].is_join else _trigger(b)
        ts.append(
            TransitionSpec(
                f"Wf_Edge_{a}_{b}",
                (one(_edge(a, b)), one(_budget(a, b)), one(QUIET)),
                and_(target, QUIET),
                priority=10,
            )
        )
        ts.append(
            TransitionSpec(
                f"Wf_Edge_{a}_{b}_Exhausted",
                (one(_edge(a, b)), one(QUIET)),
                and_(FAILED, QUIET),
                inhibitors=(_budget(a, b),),
                priority=-10,
            )
        )

    # -- join arrivals -------------------------------------------------------------
    # ADK keeps a join's arrivals as a set with each predecessor's latest
    # output, consumed when the join fires (except a kept one, which the join
    # reads): a second arrival from the same predecessor replaces the first.
    arrivals = tuple(_from(n, q) for n, p in plans.items() if p.is_join for q in p.preds)
    for q in arrivals:
        join, pred = q.name.split("/")[1], q.name.rsplit("/", 1)[1]
        ts.append(
            TransitionSpec(
                f"Wf_{join}_Latest_{pred}",
                (exactly(2, q), one(QUIET)),
                and_(q, QUIET),
                priority=40,
            )
        )

    # -- turn end ----------------------------------------------------------------
    work = _work_places(plans, budgets)
    # Attempt and retry tokens stand for a node that is still busy (they hold
    # its idle token), so no turn end may reset them: that would lose the
    # idle. They drain through Wf_N_DropRetry once no turn is active. Nor do
    # the turn ends inhibit on them: each end reads every idle token, which
    # is absent while a retry is pending (the P-invariant the verifier finds).
    in_retry = {q.name for n, p in plans.items() for q in _retry_chain(n, p)}
    clearable = tuple(q for q in work if q.name not in in_retry)
    # A join still missing a predecessor does not hold the turn open: ADK ends
    # the run with its arrivals unconsumed and drops them with the run's
    # state. A parked turn keeps them for its resume.
    pending = tuple(q for q in clearable if q in arrivals)
    clearable = tuple(q for q in clearable if q not in arrivals)
    unmatched = tuple(_unmatched(n) for n, p in plans.items() if p.unmatched)
    ends = (C.EVENT_OUT, C.TURN_PERMIT)
    no_park = (PARKED, PARKING) if interruptible else ()
    parking = (PARKING,) if interruptible else ()
    if interruptible:
        ts.append(
            TransitionSpec(
                "Wf_Park",
                (one(PARKING),),
                out(PARKED),
                reads=(TURN_ACTIVE,),
            )
        )
        ts.append(
            TransitionSpec(
                "Wf_EndTurnWaiting",
                (one(TURN_ACTIVE),),
                and_(*ends),
                reads=(PARKED, QUIET, *idles),
                inhibitors=(*clearable, FAILED, PARKING),
                resets=(*terminals, *unmatched),
                priority=-100,
            )
        )
    for t in terminals:
        others = tuple(o for o in terminals if o is not t)
        ts.append(
            TransitionSpec(
                f"Wf_EndTurnOutput_{t.name.split('/')[1]}",
                (one(TURN_ACTIVE), one(t)),
                and_(*ends),
                reads=(QUIET, *idles),
                inhibitors=(*clearable, FAILED, *no_park),
                resets=(*others, *unmatched, *budget_places, *pending),
                priority=-100,
            )
        )
    if conflict:
        for t1, t2 in itertools.combinations(terminals, 2):
            ts.append(
                TransitionSpec(
                    f"Wf_EndTurnConflict_{t1.name.split('/')[1]}_{t2.name.split('/')[1]}",
                    (one(TURN_ACTIVE), one(t1), one(t2)),
                    and_(*ends, CONFLICT),
                    reads=(QUIET, *idles),
                    inhibitors=(*clearable, FAILED, *no_park),
                    resets=(*terminals, *unmatched, *budget_places, *pending),
                    priority=-95,
                )
            )
    ts.append(
        TransitionSpec(
            "Wf_EndTurnEmpty",
            (one(TURN_ACTIVE),),
            and_(*ends),
            reads=(QUIET, *idles),
            inhibitors=(*clearable, FAILED, *terminals, *no_park),
            resets=(*unmatched, *budget_places, *pending),
            priority=-100,
        )
    )
    ts.append(
        TransitionSpec(
            "Wf_EndTurnFailed",
            (one(TURN_ACTIVE), at_least(1, FAILED)),
            and_(*ends),
            reads=(QUIET, *idles),
            resets=(*clearable, *pending, *terminals, *unmatched, *budget_places, PARKED, *parking),
            priority=-90,
        )
    )
    ts.append(
        TransitionSpec(
            "Wf_AbortTurn",
            (one(C.TURN_ABORT), one(TURN_ACTIVE)),
            out(C.TURN_PERMIT),
            resets=(
                *clearable,
                *pending,
                *terminals,
                *unmatched,
                *budget_places,
                PARKED,
                *parking,
                FAILED,
            ),
            priority=30,
        )
    )
    # A node run still in flight when its turn was aborted may complete with
    # output after the abort's resets. Its tokens drain while no turn is active
    # (the permit is home), and no turn starts or resumes until they have: they
    # never reach the next turn.
    stale = (*clearable, *terminals, *unmatched, FAILED, *parking)
    taken = {t.name for t in ts}
    for q in (*stale, *pending):
        # '/' reads as an instance prefix, so it becomes '_'; two places that
        # differ only there (wf/x/from/y_t, wf/x_from_y/t) get a numbered name.
        name = base = f"Wf_DropStale_{q.name.replace('/', '_')}"
        n = 1
        while name in taken:
            n += 1
            name = f"{base}_{n}"
        taken.add(name)
        ts.append(
            TransitionSpec(
                name,
                (at_least(1, q),),
                None,
                reads=(C.TURN_PERMIT,),
                # A parked turn keeps its join arrivals for its resume.
                inhibitors=(PARKED,) if q in pending else (),
                priority=30,
            )
        )
    for i, t in enumerate(ts):
        if t.name == "Wf_Start":
            # A new run drops a parked run's arrivals, as it drops the parked run.
            ts[i] = replace(t, inhibitors=stale, resets=(*t.resets, *pending))
        elif t.name == "Wf_Resume":
            ts[i] = replace(t, inhibitors=stale)
    # An invocation aborted before its turn could start (no turn in flight:
    # an aborted turn's run still holds a node's idle, or its input landed in
    # the abort's pass): its input goes, so no turn starts that nobody waits
    # for. The adapters signal a turn's abort only once every earlier abort
    # was taken, so the abort is that input's own.
    ts.append(
        TransitionSpec(
            "Wf_AbortQueued",
            (one(C.TURN_ABORT), one(INPUT)),
            None,
            inhibitors=(TURN_ACTIVE,),
            priority=31,
        )
    )
    if interruptible:
        ts.append(
            TransitionSpec(
                "Wf_AbortQueuedResume",
                (one(C.TURN_ABORT), at_least(1, RESUME_IN)),
                None,
                inhibitors=(TURN_ACTIVE,),
                priority=31,
            )
        )
    ts.append(
        TransitionSpec(
            "Wf_DropAbort",
            (one(C.TURN_ABORT),),
            None,
            reads=(C.TURN_PERMIT,),
            priority=30,
        )
    )
    extra = [C.TURN_PERMIT, TURN_ACTIVE, *terminals, FAILED, QUIET, *idles]
    if conflict:
        extra.append(CONFLICT)
    if conc:
        extra.append(CONCURRENCY)
    ports = [
        Port("userIn", "in", INPUT),
        Port("turnAbort", "in", C.TURN_ABORT),
        Port("eventOut", "out", C.EVENT_OUT),
    ]
    if interruptible:
        ports.append(Port("resumeIn", "in", RESUME_IN))
    return NetSpec(f"Workflow_{name}", tuple(ts), tuple(extra), tuple(ports))


def _node_output(
    n: str,
    p: _NodePlan,
    plans: dict[str, _NodePlan],
    budgets: Mapping[Any, int],
    give_back: list[Place[Any]],
    retries: list[Place[Retry]] = (),  # type: ignore[assignment]
) -> Out:
    branches: list[Out] = []
    for b in p.branches:
        if b.dests == ("",):
            branches.append(and_(*give_back, _terminal(n)))
            branches.append(and_(*give_back))  # terminal run without output
        elif not b.dests:
            branches.append(and_(*give_back))
        else:
            branches.append(and_(*give_back, *(_dest_place(d, n, plans, budgets) for d in b.dests)))
    if p.unmatched:
        branches.append(and_(*give_back, _unmatched(n)))
    if p.wait_for_output and not p.terminal:
        branches.append(and_(*give_back))
    if p.interruptible:
        branches.append(and_(*give_back, PARKING))
    for retry in retries:
        branches.append(out(retry))  # the node stays busy: idle is not given back
    # A dropped or cancelled retry, or a run whose turn was aborted: the node is
    # handed back with no output.
    branches.append(and_(*give_back))
    branches.append(and_(*give_back, FAILED))
    unique: dict[str, Out] = {}
    for br in branches:
        unique.setdefault(repr(br), br)
    return xor(*unique.values())


# ----------------------------------------------------------------------------
#  Actions
# ----------------------------------------------------------------------------


@dataclass
class _Outcome:
    output: Any = None
    route: Any = None
    interrupts: tuple[str, ...] = ()
    error: BaseException | None = None
    error_node_path: str = ""
    branch: str | None = None
    retry: bool = False
    """The error is to be retried by the net."""


def _dynamic_state(ctx: Any) -> Any:
    """The invocation's dynamic-node state (ADK's run counters), if any."""
    from google.adk.workflow._dynamic_node_scheduler import DynamicNodeScheduler

    scheduler = ctx._workflow_scheduler
    return scheduler._state if isinstance(scheduler, DynamicNodeScheduler) else None


def _error_code(err: BaseException) -> str:
    status = getattr(err, "status", None)
    return status if isinstance(status, str) else type(err).__name__


async def _run_node(
    scope: TurnScope,
    node: BaseNode,
    token: WfToken,
    run_id: str,
    use_as_output: bool,
    resume_inputs: dict[str, Any] | None = None,
    retry_if: Callable[[BaseException], bool] | None = None,
) -> _Outcome:
    """Run ``node`` once, as ADK's node runner runs one attempt.

    With ``retry_if``, an attempt that fails with an error it accepts is
    retried by the net. When the error came from one of the node's dynamic
    children (``ctx.run_node``), the children's run counters go back to where
    this attempt began, as ADK's ``NodeRunner`` does for a
    ``DynamicNodeFailError``: the next attempt replays the children this one
    completed and runs the failed one again under the same path. An error the
    node raised itself keeps the counters, as in ADK, so the next attempt runs
    its children anew. This runs on the invocation's loop, which owns them.
    """
    ctx = scope.ctx
    if ctx is None:
        raise RuntimeError("compiled workflow node ran outside a turn (no TurnScope)")
    if use_as_output:
        # ADK allows one delegate per non-Workflow parent; a terminal node can
        # run several times in one run, and its last output is the one kept.
        ctx._output_delegated = False
    path = f"{ctx.node_path}/{node.name}@{run_id}"
    state = _dynamic_state(ctx) if retry_if is not None else None
    snapshot = state.snapshot_counters(path) if state is not None else None
    outcome = await _run_attempt(ctx, node, token, run_id, use_as_output, resume_inputs, path)
    if retry_if is not None and outcome.error is not None and retry_if(outcome.error):
        # The node runner reports a dynamic child's failure under the child's path.
        if state is not None and snapshot is not None and outcome.error_node_path != path:
            state.reset_for_retry(path, snapshot)
        outcome = replace(outcome, retry=True)
    return outcome


async def _run_attempt(
    ctx: Any,
    node: BaseNode,
    token: WfToken,
    run_id: str,
    use_as_output: bool,
    resume_inputs: dict[str, Any] | None,
    path: str,
) -> _Outcome:
    try:
        child = await ctx._run_node_internal(
            node,
            node_input=token.input,
            use_as_output=use_as_output,
            return_ctx=True,
            run_id=run_id,
            use_sub_branch=token.use_sub_branch,
            override_branch=token.branch,
            resume_inputs=resume_inputs,
            skip_run_id_validation=True,
        )
    except Exception as err:
        return _Outcome(error=err, error_node_path=path)
    return _Outcome(
        output=child.output,
        route=child.route,
        interrupts=tuple(sorted(child.interrupt_ids)),
        error=child.error,
        error_node_path=child.error_node_path,
        branch=child._invocation_context.branch,
    )


def _actions(cw: CompiledWorkflow, scope: TurnScope, author: str) -> dict[str, Action]:
    plans = cw._plans
    budgets = cw.budgets
    conc = bool(cw.max_concurrency)
    acts: dict[str, Action] = {}
    start_edges = [e for e in cw.workflow.graph.edges if e.from_node.name == START.name]  # type: ignore[union-attr]
    start_dests = [e.to_node.name for e in start_edges]

    def start(ctx: Ctx) -> None:
        ctx.input(C.TURN_PERMIT)
        content = ctx.input(INPUT)
        ctx.signal(TURN_ACTIVE)
        scope.start_turn()
        scope.run_ids.clear()  # a new workflow run: ADK's run ids restart at @1
        sub = len(start_dests) > 1
        for d in start_dests:
            ctx.output(_dest_place(d, START.name, plans, budgets), WfToken(content, None, sub))
        for (a, b), k in budgets.items():
            ctx.output_many(_budget(a, b), [None] * k)

    acts["Wf_Start"] = start

    if any(p.interruptible for p in plans.values()):

        def resume(ctx: Ctx) -> None:
            ctx.input(C.TURN_PERMIT)
            ctx.signal(TURN_ACTIVE)
            scope.start_turn()
            ctx.output_many(RESUMED, ctx.inputs(RESUME_IN))

        def resume_match(ctx: Ctx) -> None:
            ctx.input(QUIET)
            ctx.signal(QUIET)
            parked = ctx.input(PARKED)
            answer = ctx.input(RESUMED)
            ctx.output(_resume(parked.node), ResumeTrigger(parked, answer.response))

        def park(ctx: Ctx) -> None:
            ctx.output(PARKED, ctx.input(PARKING))

        acts["Wf_Resume"] = resume
        acts["Wf_ResumeMatch"] = resume_match
        acts["Wf_Park"] = park

        def drop_resume(ctx: Ctx) -> None:
            ctx.input(RESUMED)

        acts["Wf_DropResume"] = drop_resume

    for n, p in plans.items():

        def make_run(
            n: str = n, p: _NodePlan = p, again: bool = False, resume: bool = False
        ) -> Action:
            # One node copy per attempt number, each reporting its ctx.attempt_count.
            execs = {a: _with_attempt(p.node, a) for a in range(1, p.attempts + 1)}

            async def run(ctx: Ctx) -> None:
                resume_inputs = None
                run_id: str | None = None
                attempt = 1
                if again:
                    r = ctx.input(_again(n))
                    token, run_id = r.trigger, r.run_id  # the same ADK run, one attempt on
                    attempt = r.attempt + 1
                    resume_inputs = r.resume_inputs  # a resumed run retries with its answers
                elif resume:
                    rt = ctx.input(_resume(n))
                    token = rt.parked.trigger
                    run_id = rt.parked.run_id  # ADK resumes the interrupted run
                    resume_inputs = {rt.parked.interrupt_id: rt.response}
                elif p.is_join:
                    token = WfToken(
                        {
                            q: (ctx.read if q in p.kept else ctx.input)(_from(n, q)).input
                            for q in p.preds
                        }
                    )
                else:
                    token = ctx.input(_trigger(n))
                if not again:
                    ctx.input(_idle(n))
                    if conc:
                        ctx.input(CONCURRENCY)

                def give_back() -> None:
                    ctx.signal(_idle(n))
                    if conc:
                        ctx.signal(CONCURRENCY)

                if run_id is None:
                    run_id = scope.next_run_id(n)
                turn = scope.live
                if not turn:
                    give_back()  # fired as its turn was aborted: nothing to run for
                    return
                if resume and not p.node.rerun_on_resume:
                    outcome = _Outcome(output=next(iter(resume_inputs.values())))  # type: ignore[union-attr]
                else:
                    retry_if = (
                        (lambda err, a=attempt: _should_retry(p.node, err, a))
                        if attempt < p.attempts
                        else None
                    )
                    run = scope.run(
                        _run_node(
                            scope,
                            execs[attempt],
                            token,
                            run_id,
                            p.terminal,
                            resume_inputs,
                            retry_if,
                        )
                    )
                    try:
                        outcome = await on_future(run)
                    except (asyncio.CancelledError, cf.CancelledError):
                        give_back()  # its turn was aborted: the node is idle again
                        return
                if turn != scope.live:
                    give_back()  # its turn was aborted meanwhile: no output
                    return
                if outcome.retry:
                    ctx.output(_retry(n, attempt), Retry(token, run_id, attempt, resume_inputs))
                    return
                give_back()
                _route_outcome(ctx, n, p, plans, budgets, token, run_id, outcome, cw._multi_route)

            return run

        acts[f"Wf_{n}_Run"] = make_run()
        if p.attempts > 1:
            acts[f"Wf_{n}_Retry"] = make_run(again=True)
        for i in range(1, p.attempts):

            def backoff(ctx: Ctx, n: str = n, i: int = i) -> None:
                ctx.input(QUIET)
                ctx.signal(QUIET)
                ctx.output(_again(n), ctx.input(_retry(n, i)))

            acts[f"Wf_{n}_Backoff{i}"] = backoff
        for q in _retry_chain(n, p):

            def drop(ctx: Ctx, q: Place[Retry] = q, n: str = n) -> None:
                ctx.input(q)
                ctx.signal(_idle(n))
                if conc:
                    ctx.signal(CONCURRENCY)

            stage = q.name.rsplit("/", 1)[1]
            acts[f"Wf_{n}_DropRetry_{stage}"] = drop
            acts[f"Wf_{n}_CancelRetry_{stage}"] = drop
        if p.interruptible:
            acts[f"Wf_{n}_ResumeRun"] = make_run(resume=True)

    for a, b in budgets:
        target = _from(b, a) if plans[b].is_join else _trigger(b)

        def edge(ctx: Ctx, a: str = a, b: str = b, target: Place[WfToken] = target) -> None:
            ctx.input(QUIET)
            ctx.signal(QUIET)
            ctx.input(_budget(a, b))
            ctx.output(target, ctx.input(_edge(a, b)))

        def exhausted(ctx: Ctx, a: str = a, b: str = b) -> None:
            ctx.input(QUIET)
            ctx.signal(QUIET)
            ctx.input(_edge(a, b))
            msg = f"back edge {a}->{b} exhausted its budget of {budgets[(a, b)]}"
            ctx.output(
                FAILED,
                WorkflowFailure(a, "LoopBudgetExhausted", msg, error=LoopBudgetExhausted(msg)),
            )

        acts[f"Wf_Edge_{a}_{b}"] = edge
        acts[f"Wf_Edge_{a}_{b}_Exhausted"] = exhausted

    for n, p in plans.items():
        if not p.is_join:
            continue
        for q in p.preds:
            arrival = _from(n, q)

            def latest(ctx: Ctx, place: Place[WfToken] = arrival) -> None:
                ctx.input(QUIET)
                ctx.signal(QUIET)
                ctx.output(place, ctx.inputs(place)[-1])  # tokens arrive in FIFO order

            acts[f"Wf_{n}_Latest_{q}"] = latest

    def finish(ctx: Ctx, result: TurnResult, **event: Any) -> None:
        """Record the turn's result, then emit the marker event that ends it."""
        ctx.input(TURN_ACTIVE)
        scope.result = result
        ctx.output(C.EVENT_OUT, Event(author=author, **event))
        ctx.signal(C.TURN_PERMIT)

    def end_waiting(ctx: Ctx) -> None:
        ids = frozenset(pk.interrupt_id for pk in ctx.reads(PARKED))
        finish(ctx, TurnResult("waiting", interrupt_ids=ids), long_running_tool_ids=set(ids))

    def end_output(t: Place[NodeOutput]) -> Action:
        def act(ctx: Ctx) -> None:
            value = ctx.input(t).output
            finish(ctx, TurnResult("output", output=value), output=value)

        return act

    def end_conflict(t1: Place[NodeOutput], t2: Place[NodeOutput]) -> Action:
        def act(ctx: Ctx) -> None:
            ctx.input(t1)
            ctx.input(t2)
            ctx.signal(CONFLICT)
            from google.adk.workflow._errors import WorkflowConfigurationError

            msg = (
                f"Workflow {cw.name}: multiple terminal nodes produced output. "
                "A workflow must have at most one terminal output."
            )
            failure = WorkflowFailure(
                cw.name, "WorkflowConfigurationError", msg, error=WorkflowConfigurationError(msg)
            )
            finish(
                ctx,
                TurnResult("failed", failure=failure),
                error_code=failure.error_code,
                error_message=msg,
            )

        return act

    def end_empty(ctx: Ctx) -> None:
        finish(ctx, TurnResult("empty"))

    def end_failed(ctx: Ctx) -> None:
        f = ctx.inputs(FAILED)[0]
        finish(
            ctx,
            TurnResult("failed", failure=f),
            error_code=f.error_code,
            error_message=f"node {f.node!r} failed: {f.message}",
        )

    def abort(ctx: Ctx) -> None:
        ctx.input(C.TURN_ABORT)
        ctx.input(TURN_ACTIVE)
        scope.abort()
        ctx.signal(C.TURN_PERMIT)

    def abort_queued(ctx: Ctx) -> None:
        ctx.input(C.TURN_ABORT)
        ctx.input(INPUT)

    def abort_queued_resume(ctx: Ctx) -> None:
        ctx.input(C.TURN_ABORT)
        ctx.inputs(RESUME_IN)  # one invocation's answers: the gate admits one at a time

    if any(p.interruptible for p in plans.values()):
        acts["Wf_EndTurnWaiting"] = end_waiting
    terminals = [_terminal(n) for n, p in plans.items() if p.terminal]
    for t in terminals:
        acts[f"Wf_EndTurnOutput_{t.name.split('/')[1]}"] = end_output(t)
    if len(terminals) > 1:
        for t1, t2 in itertools.combinations(terminals, 2):
            acts[f"Wf_EndTurnConflict_{t1.name.split('/')[1]}_{t2.name.split('/')[1]}"] = (
                end_conflict(t1, t2)
            )
    acts["Wf_EndTurnEmpty"] = end_empty
    acts["Wf_EndTurnFailed"] = end_failed
    acts["Wf_AbortTurn"] = abort
    acts["Wf_AbortQueued"] = abort_queued
    if any(p.interruptible for p in plans.values()):
        acts["Wf_AbortQueuedResume"] = abort_queued_resume

    def drop_abort(ctx: Ctx) -> None:
        ctx.input(C.TURN_ABORT)

    acts["Wf_DropAbort"] = drop_abort

    for t in cw.spec.transitions:
        # By shape, not by name alone: a node named DropStale_x has its own
        # Wf_DropStale_x_Run, which puts tokens down.
        if (
            t.name.startswith("Wf_DropStale_")
            and t.output is None
            and len(t.inputs) == 1
            and tuple(p.name for p in t.reads) == (C.TURN_PERMIT.name,)
        ):

            def drop_stale(ctx: Ctx, place: Place[Any] = t.inputs[0].place) -> None:
                ctx.inputs(place)  # left over from an aborted turn

            acts[t.name] = drop_stale
    cw.spec.check_bindings(acts)
    return acts


def _route_outcome(
    ctx: Ctx,
    n: str,
    p: _NodePlan,
    plans: dict[str, _NodePlan],
    budgets: Mapping[Any, int],
    token: WfToken,
    run_id: str,
    outcome: _Outcome,
    multi_route: MultiRoute,
) -> None:
    if outcome.error is not None:
        # ADK's node runner has recorded its error event; retries are spent.
        err = outcome.error
        ctx.output(
            FAILED,
            WorkflowFailure(
                n, _error_code(err), str(err), err, outcome.error_node_path, from_node=True
            ),
        )
        return
    if outcome.interrupts:
        if not p.interruptible:
            msg = f"node {n!r} requested input but was not compiled as interruptible"
            ctx.output(
                FAILED,
                WorkflowFailure(n, "NotInterruptibleError", msg, NotInterruptibleError(msg)),
            )
            return
        for iid in outcome.interrupts:
            ctx.output(PARKING, Parked(n, iid, token, run_id))
        return
    if p.terminal:
        if outcome.output is not None:
            ctx.output(_terminal(n), NodeOutput(n, outcome.output))
        return
    if p.wait_for_output and outcome.output is None and outcome.route is None:
        return
    route = outcome.route
    index: int | None
    if isinstance(route, list):
        hits = [p.route_to_branch[r] for r in route if r in p.route_to_branch]
        if len(set(hits)) > 1 and multi_route == "reject":
            msg = (
                f"node {n!r} emitted routes {route!r} matching several branches; "
                "compile with multi_route='first' to take the first"
            )
            ctx.output(
                FAILED, WorkflowFailure(n, "AmbiguousRouteError", msg, AmbiguousRouteError(msg))
            )
            return
        index = hits[0] if hits else p.default_branch
    elif route is not None and route in p.route_to_branch:
        index = p.route_to_branch[route]
    else:
        index = p.default_branch
    if index is None:
        ctx.output(_unmatched(n), WfToken(outcome.output, outcome.branch))
        return
    dests = p.branches[index].dests
    sub = len(dests) > 1
    for d in dests:
        ctx.output(_dest_place(d, n, plans, budgets), WfToken(outcome.output, outcome.branch, sub))


__all__ = [
    "CONCURRENCY",
    "CONFLICT",
    "FAILED",
    "INPUT",
    "PARKED",
    "PARKING",
    "QUIET",
    "RESUMED",
    "RESUME_IN",
    "TURN_ACTIVE",
    "CompiledWorkflow",
    "TurnResult",
    "TurnScope",
    "compile_workflow",
]
