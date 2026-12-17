"""``PetriWorkflow``: a compiled ADK workflow served as an ADK node.

Drop-in for ``Runner(node=workflow)``::

    node = PetriWorkflow.from_workflow(workflow, orchestrator=OrchestratorLoop.shared())
    runner = InMemoryRunner(node=node, app_name="app")

It is a ``BaseNode``, not a ``BaseAgent``, on purpose: ADK runs a
``BaseAgent`` root on its legacy path, which has no node ``Context`` to run
child nodes with. As a node it also nests inside another ``Workflow``.

Each session gets one long-lived net (one turn at a time under its permit).
Every compiled node transition runs its ADK node inside the current turn's
invocation, so the node's events reach the session as under ADK's own
``Workflow``. The net adds the scheduling, and its turn end leaves the result
where ``Workflow`` would: the terminal output on the node's context (the
terminal node's own event already carries it), the pending interrupt ids, or
the failure. A failing ADK node fails this node as it fails a ``Workflow``;
a failure of the net itself (a spent back-edge budget, two terminal outputs)
is raised as a typed :class:`~adk_libpetri.workflow.report.WorkflowRunError`.

It also loads from ADK's own YAML agent config, so ``adk web`` and ``adk run``
serve the compiled net::

    # root_agent.yaml
    agent_class: adk_libpetri.workflow.PetriWorkflow
    name: root_agent
    state: legacy_read                 # compile options, as for compile_workflow
    back_edge_budget: [[route_headline, generate_headline, 3]]
    edges:                             # exactly a Workflow's edges
      - [START, .agent.process_input, generate_headline.yaml]
      - [generate_headline, {unrelated: generate_headline.yaml}]

ADK's loader resolves the edges (code references, nested YAML files, route
maps) as it does for ``agent_class: Workflow``; the node then compiles itself
on :meth:`OrchestratorLoop.shared`. A ``WorkflowTranslationError`` fails the
load.

A turn that answers pending ``adk_request_input`` interrupts (ADK passes the
answers as ``ctx.resume_inputs``) is a *resume*: they go to the net's
``wf/resumeIn`` place instead of ``USER_IN``.
"""

from __future__ import annotations

import hashlib
from collections.abc import AsyncGenerator, Iterable, Iterator, Mapping
from typing import Any, Self

from google.adk.workflow import START, BaseNode, Workflow
from google.adk.workflow._dynamic_node_scheduler import DynamicNodeScheduler, DynamicNodeState
from google.adk.workflow._graph import EdgeItem
from libpetri import EventStoreProtocol
from pydantic import Field, PrivateAttr

from .._aio import OrchestratorLoop
from .._net_node import NetNodeBase
from ..bridge import NodeEventStore
from ..runner.checkpoint_store import Checkpoint
from ..runner.petri_runner import Builder, PetriRunner
from ..runner.session_registry import SessionExecutorRegistry
from .compiler import (
    INPUT,
    PARKED,
    RESUME_IN,
    CompiledWorkflow,
    MultiRoute,
    StateMode,
    TurnScope,
    compile_workflow,
)
from .proofs import WorkflowProof, verify_workflow
from .report import NotInterruptibleError
from .tokens import Resumed


class PetriWorkflow(NetNodeBase):
    rerun_on_resume: bool = True

    # Set from YAML (or by keyword): the Workflow to compile, and how.
    edges: list[EdgeItem] = Field(default_factory=list)
    """A ``Workflow``'s edges; ADK's config loader resolves them by this type."""
    max_concurrency: int | None = None
    interruptible: list[str] = Field(default_factory=list)
    back_edge_budget: list[tuple[str, str, int]] = Field(default_factory=list)
    """``[from, to, budget]`` per budgeted back edge (ADR 0007)."""
    state: StateMode = "reject"
    multi_route: MultiRoute = "reject"
    graph: Any = None
    """The compiled net as a :class:`~adk_libpetri.net.graph.NetGraph` (derived,
    not set from YAML); ADK's dev UI draws a node's ``graph`` field."""

    _compiled: CompiledWorkflow = PrivateAttr()

    @classmethod
    def from_workflow(
        cls,
        workflow: Workflow,
        *,
        orchestrator: OrchestratorLoop,
        registry: SessionExecutorRegistry | None = None,
        event_store: NodeEventStore | None = None,
        interruptible: Iterable[str] = (),
        back_edge_budget: Mapping[tuple[str, str], int] | None = None,
        multi_route: MultiRoute = "reject",
        state: StateMode = "reject",
    ) -> PetriWorkflow:
        """Compile ``workflow`` and wrap it; raises ``WorkflowTranslationError``."""
        compiled = compile_workflow(
            workflow,
            interruptible=interruptible,
            back_edge_budget=back_edge_budget,
            multi_route=multi_route,
            state=state,
        )
        return cls.from_compiled(
            compiled, orchestrator=orchestrator, registry=registry, event_store=event_store
        )

    @classmethod
    def from_compiled(
        cls,
        compiled: CompiledWorkflow,
        *,
        orchestrator: OrchestratorLoop,
        registry: SessionExecutorRegistry | None = None,
        event_store: NodeEventStore | None = None,
    ) -> PetriWorkflow:
        """Wrap a compiled workflow and serve it (see :meth:`serve_on`)."""
        wf = compiled.workflow
        # The schemas let it serve where the Workflow would: as an agent's
        # tool (NodeTool needs input_schema), or under a parent's validation.
        node = cls(
            name=compiled.name,
            description=wf.description,
            # The workflow's own policy, as a Workflow node shows it: a parent
            # workflow's policy then does not replace it (ADK 2.16).
            retry_config=wf.retry_config,
            input_schema=wf.input_schema,
            output_schema=wf.output_schema,
        )
        node._compiled = compiled
        node.graph = _graph(compiled)
        return node.serve_on(orchestrator, registry, event_store)

    def model_copy(self, *, update: Mapping[str, Any] | None = None, deep: bool = False) -> Self:
        """Copies the node; a copy with another ``retry_config`` compiles its net anew.

        ADK 2.16 hands a parent ``Workflow``'s policy to a child without one by
        copying it with ``update={"retry_config": ...}`` (``node(wf,
        retry_config=...)`` does the same). As for a nested ``Workflow``, the
        static children without a policy of their own then inherit it: the copy
        compiles ``Workflow.model_copy`` of the source with the new policy. A
        caller's registry stays the copy's, its runners kept apart by
        :meth:`session_scope`; a node's private registry, closed when that node
        is collected, is not shared: the copy gets one of its own.
        """
        copied = super().model_copy(update=update, deep=deep)
        compiled = getattr(self, "_compiled", None)
        if (
            update
            and "retry_config" in update
            and compiled is not None
            and update["retry_config"] != compiled.workflow.retry_config
        ):
            source = compiled.workflow.model_copy(update={"retry_config": update["retry_config"]})
            copied._compiled = compiled._recompiled(source)
            copied.graph = _graph(copied._compiled)
            if copied._finalizer is not None:
                copied._finalizer = None
                copied._use_registry(None)
        return copied

    def session_scope(self) -> str:
        """As a net node's, plus a digest of the workflow's ``retry_config``, if any.

        The policy can change what the net runs without changing the net: a
        nested ``Workflow`` takes it and retries in place. Two nodes of one name
        and net but different policies must not share a runner.
        """
        scope = super().session_scope()
        policy = self._compiled.workflow.retry_config
        if policy is None:
            return scope
        digest = hashlib.sha256(policy.model_dump_json().encode()).hexdigest()
        return f"{scope}+retry#{digest[:12]}"

    def _net_spec(self) -> Any:
        compiled = getattr(self, "_compiled", None)
        return compiled.spec if compiled is not None else None

    def _static_nodes(self) -> Iterator[BaseNode]:
        compiled = getattr(self, "_compiled", None)
        graph = compiled.workflow.graph if compiled is not None else None
        if graph is not None:
            yield from (n for n in graph.nodes if n.name != START.name)

    def _unrestorable(self, marking: Checkpoint) -> str | None:
        # ADK's per-node run counters of a parked run live in the turn scope,
        # not the marking: a resume from a checkpoint would replay diverging ids.
        if marking.get(PARKED.name):
            return (
                "its workflow run is parked on RequestInput, whose ADK run ids are not in the net"
            )
        return None

    def _initial_counts(self) -> dict[str, int]:
        return {p: n for p, n in self._compiled.initial_counts().items() if n}

    def model_post_init(self, context: Any, /) -> None:
        super().model_post_init(context)
        if not self.edges:
            return  # built by from_compiled
        workflow = Workflow(
            name=self.name,
            description=self.description,
            edges=self.edges,
            max_concurrency=self.max_concurrency,
            retry_config=self.retry_config,
            input_schema=self.input_schema,
            output_schema=self.output_schema,
        )
        self._compiled = compile_workflow(
            workflow,
            interruptible=self.interruptible,
            back_edge_budget={(a, b): k for a, b, k in self.back_edge_budget},
            multi_route=self.multi_route,
            state=self.state,
        )
        # Served on the shared loop, taken on first use (``orchestrator``).
        self.graph = _graph(self._compiled)

    @classmethod
    def from_config(
        cls,
        config_path: str,
        *,
        orchestrator: OrchestratorLoop | None = None,
        registry: SessionExecutorRegistry | None = None,
        event_store: NodeEventStore | None = None,
        **compile_options: Any,
    ) -> PetriWorkflow:
        """Load an ADK YAML agent config and serve it compiled.

        ``agent_class: Workflow`` is compiled with ``compile_options``;
        ``agent_class: adk_libpetri.workflow.PetriWorkflow`` carries its own
        options in the YAML. ``orchestrator`` defaults to the shared loop.
        """
        from google.adk.agents.config_agent_utils import from_config

        node = from_config(config_path)
        if isinstance(node, PetriWorkflow):
            if compile_options:
                raise TypeError("a PetriWorkflow YAML sets its compile options itself")
            return node.serve_on(orchestrator, registry, event_store)
        if not isinstance(node, Workflow):
            raise TypeError(
                f"{config_path} defines a {type(node).__name__}, not a Workflow; "
                "an agent root runs on ADK (or PetriAgent) directly"
            )
        return cls.from_workflow(
            node,
            orchestrator=orchestrator or OrchestratorLoop.shared(),
            registry=registry,
            event_store=event_store,
            **compile_options,
        )

    @property
    def compiled(self) -> CompiledWorkflow:
        return self._compiled

    def verify(self, k: int | None = None, **verify_options: Any) -> list[WorkflowProof]:
        """:func:`~adk_libpetri.workflow.verify_workflow` on the compiled net.

        ``k`` is the number of user inputs the proofs assume; ``None`` is two.
        """
        return verify_workflow(self._compiled, k, **verify_options)

    def _runner_builder(self, scope: TurnScope, event_store: EventStoreProtocol | None) -> Builder:
        compiled = self._compiled
        builder = (
            PetriRunner.builder(compiled.spec, compiled.actions(scope))
            .environment_place(INPUT)
            .initial_marking(compiled.initial_marking())
        )
        if compiled.spec.has_place(RESUME_IN):
            builder.environment_place(RESUME_IN)
        if event_store is not None:
            builder.event_store(event_store)
        return builder

    async def _run_impl(self, *, ctx: Any, node_input: Any) -> AsyncGenerator[Any, None]:
        # As Workflow._run_impl does, the nodes' dynamic children (ctx.run_node)
        # run under a replaying scheduler: a retry rewinds its run counters, and
        # the next attempt replays the children the failed one completed. A
        # parent Workflow's is used as it is; with none (a workflow run as an
        # agent's tool), this turn installs its own.
        own = ctx._workflow_scheduler is None
        if own:
            ctx._workflow_scheduler = DynamicNodeScheduler(state=DynamicNodeState())
        try:
            async with self._open_turn(ctx) as (runner, scope):
                await self._serve(ctx, node_input, runner, scope)
        finally:
            if own:
                ctx._workflow_scheduler = None
        return
        yield  # an async generator, as BaseNode._run_impl must be

    async def _serve(
        self, ctx: Any, node_input: Any, runner: PetriRunner, scope: TurnScope
    ) -> None:
        """One turn of the session's net, inside this invocation."""
        ic = ctx.get_invocation_context()

        resume_inputs = ctx.resume_inputs
        if resume_inputs:
            if not compiled_resumes(self._compiled):
                raise NotInterruptibleError(
                    f"workflow {self.name!r} got answers to interrupts "
                    f"{sorted(resume_inputs)}, but no node was compiled interruptible"
                )
            answers = [Resumed(iid, resp) for iid, resp in resume_inputs.items()]

            def inject() -> bool:
                return runner.inject_many(RESUME_IN, answers)

        else:
            # As Workflow seeds START's successors: node_input unchanged (a
            # parent's output, a tool's arguments), else the user's message.
            start = node_input if node_input is not None else ic.user_content
            if start is None:
                return

            def inject() -> bool:
                return runner.inject(INPUT, start)

        scope.result = None
        async for _ in self._turn(ctx, runner, inject, strict_abort=True):
            pass  # the net's marker event; its result is on the scope
        result = scope.result
        if result is None:
            return  # aborted
        self._settle(ctx, result)


def compiled_resumes(compiled: CompiledWorkflow) -> bool:
    return compiled.spec.has_place(RESUME_IN)


def _graph(compiled: CompiledWorkflow) -> Any:
    """The compiled net's graph, each ``Wf_N_Run`` beside the node N it runs."""
    from dataclasses import replace

    from ..net.graph import net_graph

    seeds = {p: n for p, n in compiled.initial_counts().items() if n}
    env = tuple(p.name for p in (INPUT, RESUME_IN) if compiled.spec.has_place(p))
    g = net_graph(compiled.spec, seeds=seeds, env=env)
    runs = {t: n for t, n in compiled.run_nodes().items() if t in compiled.spec.transition_names}
    return replace(g, adk_nodes=runs)
