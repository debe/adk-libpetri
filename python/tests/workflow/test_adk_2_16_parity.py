"""ADK 2.16 static-child retry ownership, run natively and compiled."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
from google.adk.agents import BaseAgent, Context
from google.adk.agents.config_agent_utils import from_config
from google.adk.agents.invocation_context import InvocationContext
from google.adk.events import Event, EventActions
from google.adk.events.request_input import RequestInput
from google.adk.runners import InMemoryRunner
from google.adk.workflow import START, BaseNode, JoinNode, RetryConfig, Workflow, node

from adk_libpetri import OrchestratorLoop
from adk_libpetri.runner import SessionExecutorRegistry
from adk_libpetri.workflow import LoopBudgetExhausted, PetriWorkflow

from . import samples
from .adk_samples._harness import function_response, msg, run, run_both

RETRY = RetryConfig(max_attempts=3, initial_delay=0.01, jitter=0.0)


def _workflow(*edges: tuple, nested: bool) -> Workflow:
    if nested:
        edges = ((START, Workflow(name="inner", edges=list(edges))),)
    return Workflow(name="root", edges=list(edges), retry_config=RETRY)


def _flaky_path(nested: bool) -> str:
    return "root@1/inner@1/flaky@1" if nested else "root@1/flaky@1"


@pytest.mark.parametrize("nested", [False, True], ids=["flat", "nested"])
async def test_an_inheriting_child_retries_while_its_sibling_runs(
    orchestrator: OrchestratorLoop, nested: bool
) -> None:
    attempts: list[list[tuple[int, str]]] = []
    siblings: list[list[str]] = []

    def make() -> Workflow:
        entered = asyncio.Event()
        retried = asyncio.Event()
        tried: list[tuple[int, str]] = []
        ran: list[str] = []
        attempts.append(tried)
        siblings.append(ran)

        async def flaky(ctx: Context) -> str:
            tried.append((ctx.attempt_count, ctx.node_path))
            await asyncio.wait_for(entered.wait(), timeout=5)
            if ctx.attempt_count == 1:
                raise ValueError("transient failure")
            if ctx.attempt_count == 2:
                retried.set()
            return "ok"

        async def sibling() -> str:
            ran.append("entered")
            entered.set()
            await asyncio.wait_for(retried.wait(), timeout=5)
            ran.append("completed")
            return "ready"

        join = JoinNode(name="join")
        return _workflow((START, flaky, join), (START, sibling, join), nested=nested)

    native, petri, _ = await run_both(make, ["go"], orchestrator)
    assert native.final_output == petri.final_output == {"flaky": "ok", "sibling": "ready"}
    path = _flaky_path(nested)
    assert attempts == [[(1, path), (2, path)]] * 2
    assert siblings == [["entered", "completed"]] * 2
    for result in (native, petri):
        assert [(e.error_code, e.node_info.path) for e in result.events if e.error_code] == [
            ("ValueError", path)
        ]


@pytest.mark.parametrize("nested", [False, True], ids=["flat", "nested"])
@pytest.mark.parametrize(
    ("exceptions", "counts"),
    [(None, [1, 2]), ([TypeError], [1])],
    ids=["exhausted", "exception-not-matched"],
)
async def test_a_child_override_does_not_fall_back_to_the_workflow_policy(
    orchestrator: OrchestratorLoop,
    nested: bool,
    exceptions: list[type[BaseException]] | None,
    counts: list[int],
) -> None:
    def make(attempts: list[tuple[int, str]]) -> Workflow:
        @node(
            retry_config=RetryConfig(
                max_attempts=2, initial_delay=0.01, jitter=0.0, exceptions=exceptions
            )
        )
        def flaky(ctx: Context) -> str:
            attempts.append((ctx.attempt_count, ctx.node_path))
            raise ValueError("permanent failure")

        return _workflow((START, flaky), nested=nested)

    native: list[tuple[int, str]] = []
    petri: list[tuple[int, str]] = []
    with pytest.raises(ValueError, match=r"^permanent failure$"):
        await run(make(native), ["go"])
    with pytest.raises(ValueError, match=r"^permanent failure$"):
        await run(PetriWorkflow.from_workflow(make(petri), orchestrator=orchestrator), ["go"])
    assert native == petri == [(attempt, _flaky_path(nested)) for attempt in counts]


RETRY_TWICE = RetryConfig(max_attempts=2, initial_delay=0.01, jitter=0.0)


@pytest.mark.parametrize("inner_form", ["native", "edges", "from_workflow"])
@pytest.mark.parametrize(
    ("inner_policy", "outer_policy", "attempts"),
    [(RETRY, None, (1, 2, 3)), (None, RETRY, (1, 2, 3)), (RETRY_TWICE, RETRY, (1, 2))],
    ids=["authored", "inherited", "own-kept"],
)
async def test_a_nested_workflows_children_retry_like_a_native_nested_workflow(
    orchestrator: OrchestratorLoop,
    inner_form: str,
    inner_policy: RetryConfig | None,
    outer_policy: RetryConfig | None,
    attempts: tuple[int, ...],
) -> None:
    """A nested ``PetriWorkflow`` takes a parent's policy as a nested ``Workflow`` does
    (ADK 2.16 copies it with the policy), keeps its own, and is not restarted."""

    def make(calls: list[tuple[str, int]]) -> Workflow:
        def prepare(ctx: Context) -> str:
            calls.append((ctx.node_path, ctx.attempt_count))
            return "saved"

        def fail(ctx: Context) -> str:
            calls.append((ctx.node_path, ctx.attempt_count))
            raise ValueError("permanent failure")

        inner: BaseNode
        if inner_form == "edges":
            inner = PetriWorkflow(
                name="inner", edges=[(START, prepare, fail)], retry_config=inner_policy
            ).serve_on(orchestrator)
        else:
            inner = Workflow(
                name="inner", edges=[(START, prepare, fail)], retry_config=inner_policy
            )
            if inner_form == "from_workflow":
                inner = PetriWorkflow.from_workflow(inner, orchestrator=orchestrator)
        return Workflow(name="root", edges=[(START, inner)], retry_config=outer_policy)

    expected = [
        ("root@1/inner@1/prepare@1", 1),
        *(("root@1/inner@1/fail@1", attempt) for attempt in attempts),
    ]
    for compiled in (False, True):
        calls: list[tuple[str, int]] = []
        root: BaseNode = make(calls)
        if compiled:
            root = PetriWorkflow.from_workflow(root, orchestrator=orchestrator)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match=r"^permanent failure$"):
            await run(root, ["go"])
        assert calls == expected, (inner_form, compiled)


@pytest.mark.parametrize("inner_form", ["native", "edges"])
async def test_node_with_a_retry_config_reaches_a_wrapped_workflows_children(
    orchestrator: OrchestratorLoop, inner_form: str
) -> None:
    """``node(workflow, retry_config=...)``, ADK's way to set a workflow's policy."""
    calls: list[int] = []

    def flaky(ctx: Context) -> str:
        calls.append(ctx.attempt_count)
        if ctx.attempt_count == 1:
            raise ValueError("transient failure")
        return "ok"

    inner: BaseNode = (
        Workflow(name="inner", edges=[(START, flaky)])
        if inner_form == "native"
        else PetriWorkflow(name="inner", edges=[(START, flaky)]).serve_on(orchestrator)
    )
    result = await run(node(inner, retry_config=RETRY), ["go"])
    assert result.final_output == "ok"
    assert calls == [1, 2]


@pytest.mark.parametrize("form", ["inherited", "authored-edges", "authored-from_workflow"])
@pytest.mark.parametrize("own_registry", [True, False], ids=["private", "caller"])
@pytest.mark.parametrize("policy_first", [False, True], ids=["plain-first", "policy-first"])
async def test_one_net_under_two_policies_runs_each_under_its_own(
    orchestrator: OrchestratorLoop, form: str, own_registry: bool, policy_first: bool
) -> None:
    """One nested net run with a policy and without, in one session: the policy
    handed down by a parent, or two nodes of one name, one with its own. Only a
    nested ``Workflow`` takes the policy, so the nets have one structure: their
    runners must still be apart."""

    async def outcome(compiled: bool, registry: SessionExecutorRegistry | None) -> Any:
        calls: list[str] = []

        def flaky(ctx: Context) -> str:
            calls.append(f"{ctx.node_path}#{ctx.attempt_count}")
            if len(calls) == 2:  # the first call under the second parent fails
                raise ValueError("transient failure")
            return "ok"

        def inner(policy: RetryConfig | None) -> BaseNode:
            edges: list[Any] = [(START, Workflow(name="sub", edges=[(START, flaky)]))]
            if not compiled:
                return Workflow(name="inner", edges=edges, retry_config=policy)
            if form == "authored-from_workflow":
                wf = Workflow(name="inner", edges=edges, retry_config=policy)
                return PetriWorkflow.from_workflow(wf, orchestrator=orchestrator, registry=registry)
            return PetriWorkflow(name="inner", edges=edges, retry_config=policy).serve_on(
                orchestrator, registry=registry
            )

        if form == "inherited":
            shared = inner(None)
            plain = Workflow(name="plain", edges=[(START, shared)])
            policy = Workflow(name="policy", edges=[(START, shared)], retry_config=RETRY)
        else:
            plain = Workflow(name="plain", edges=[(START, inner(None))])
            policy = Workflow(name="policy", edges=[(START, inner(RETRY))])
        first, second = (policy, plain) if policy_first else (plain, policy)
        root = Workflow(name="root", edges=[(START, first, second)])
        try:
            result: Any = (await run(root, ["go"])).final_output
        except ValueError as err:
            result = str(err)
        return result, calls

    mine = None if own_registry else SessionExecutorRegistry.strong_owned()
    try:
        native = await outcome(False, None)
        assert native[0] == ("transient failure" if policy_first else "ok")
        assert await outcome(True, mine) == native
    finally:
        if mine is not None:
            mine.close_all()


@pytest.mark.parametrize("own_registry", [True, False], ids=["private", "caller"])
async def test_a_copy_with_a_new_policy_serves_its_own_net(
    orchestrator: OrchestratorLoop, own_registry: bool
) -> None:
    def flaky(ctx: Context) -> str:
        return "ok"

    mine = SessionExecutorRegistry.strong_owned()
    try:
        inner = PetriWorkflow(name="inner", edges=[(START, flaky)]).serve_on(
            orchestrator, registry=None if own_registry else mine
        )
        same = inner.model_copy()
        copied = inner.model_copy(update={"retry_config": RETRY})
        assert same.compiled is inner.compiled and same.registry is inner.registry
        assert copied.compiled is not inner.compiled
        assert inner.compiled._plans["flaky"].attempts == 1
        assert copied.compiled._plans["flaky"].attempts == 3
        assert same.session_scope() == inner.session_scope()
        assert "+retry#" in copied.session_scope()
        assert "+retry#" not in inner.session_scope()
        assert copied.session_scope() != inner.session_scope()
        # A node's private registry closes with it, so the copy gets its own;
        # a caller's registry keeps the copy's runners, under its own scope.
        assert (copied.registry is not inner.registry) is own_registry

        # Nested under a policy, the copy ADK runs keeps a caller's runners.
        outer = Workflow(name="root", edges=[(START, inner)], retry_config=RETRY)
        result = await run(outer, ["go"])
        assert result.final_output == "ok"
        assert (len(mine) == 1) is not own_registry
    finally:
        mine.close_all()


async def _errors_before_failure(
    root: BaseNode, error: type[Exception], match: str
) -> list[tuple[str | None, str]]:
    runner = InMemoryRunner(node=root, app_name="app")
    session = await runner.session_service.create_session(app_name="app", user_id="u")
    events = runner.run_async(user_id="u", session_id=session.id, new_message=msg("go"))
    errors: list[tuple[str | None, str]] = []
    with pytest.raises(error, match=match):
        async for event in events:
            if event.error_code:
                errors.append((event.node_info.path, event.error_code))
    return errors


@pytest.mark.parametrize("compiled", [False, True], ids=["native", "compiled"])
async def test_a_nested_net_can_retry_its_own_raised_error(
    orchestrator: OrchestratorLoop, compiled: bool
) -> None:
    inner = PetriWorkflow.from_workflow(
        samples.looping(), orchestrator=orchestrator, back_edge_budget={("counter", "counter"): 1}
    )
    native = _workflow((START, inner), nested=False)
    root = PetriWorkflow.from_workflow(native, orchestrator=orchestrator) if compiled else native
    errors = await _errors_before_failure(root, LoopBudgetExhausted, "counter->counter")
    assert errors == [("root@1/looping@1", "LoopBudgetExhausted")] * 3


@pytest.mark.parametrize("compiled", [False, True], ids=["native", "compiled"])
async def test_a_transfer_target_does_not_inherit_the_source_agents_retry_policy(
    orchestrator: OrchestratorLoop, compiled: bool
) -> None:
    attempted = False

    class Source(BaseAgent):
        async def _run_async_impl(self, ctx: InvocationContext) -> AsyncGenerator[Event, None]:
            nonlocal attempted
            if not attempted:
                attempted = True
                raise RuntimeError("transient source failure")
            yield Event(author=self.name, actions=EventActions(transfer_to_agent="target"))

    class Target(BaseAgent):
        async def _run_async_impl(self, ctx: InvocationContext) -> AsyncGenerator[Event, None]:
            yield Event(author=self.name)
            raise ValueError("permanent target failure")

    source = Source(name="source", sub_agents=[Target(name="target")])
    native = _workflow((START, source), nested=False)
    root = PetriWorkflow.from_workflow(native, orchestrator=orchestrator) if compiled else native
    errors = await _errors_before_failure(root, ValueError, "permanent target failure")
    assert errors == [
        ("root@1/source@1", "RuntimeError"),
        ("root@1/source@1/target@1", "ValueError"),
    ]


async def test_a_worker_inherits_the_policy_for_each_item(orchestrator: OrchestratorLoop) -> None:
    calls: list[dict[int, int]] = []

    def make() -> Workflow:
        tries: dict[int, int] = {}
        calls.append(tries)

        def items() -> list[int]:
            return [1, 2]

        @node(parallel_worker=True)
        def work(node_input: int) -> int:
            tries[node_input] = tries.get(node_input, 0) + 1
            if node_input == 2 and tries[node_input] == 1:
                raise ValueError("flaky item 2")
            return node_input * 10

        return _workflow((START, items, work), nested=False)

    native, petri, _ = await run_both(make, ["go"], orchestrator)
    assert native.final_output == petri.final_output == [10, 20]
    assert calls == [{1: 1, 2: 2}] * 2


async def test_both_yaml_forms_apply_the_authored_workflow_policy(
    orchestrator: OrchestratorLoop, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    package = tmp_path / "adk_216_retry_yaml"
    package.mkdir()
    (package / "__init__.py").touch()
    (package / "agent.py").write_text(
        "from google.adk.agents import Context\n\n"
        "def flaky(ctx: Context) -> int:\n"
        "    if ctx.attempt_count == 1:\n"
        "        raise ValueError('transient failure')\n"
        "    return ctx.attempt_count\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    native = package / "native.yaml"
    petri = package / "petri.yaml"
    body = (
        "name: root\n"
        "retry_config: {max_attempts: 3, initial_delay: 0.01, jitter: 0.0}\n"
        "edges:\n"
        "  - [START, .agent.flaky]\n"
    )
    native.write_text(f"agent_class: Workflow\n{body}")
    petri.write_text(f"agent_class: adk_libpetri.workflow.PetriWorkflow\n{body}")

    for workflow in (
        from_config(str(native)),
        PetriWorkflow.from_config(str(native), orchestrator=orchestrator),
        PetriWorkflow.from_config(str(petri), orchestrator=orchestrator),
    ):
        result = await run(workflow, ["go"])
        assert result.final_output == 2
        assert [e.error_code for e in result.events if e.error_code] == ["ValueError"]


async def test_a_resumed_child_retries_under_the_inherited_policy(
    orchestrator: OrchestratorLoop,
) -> None:
    """The omp round-3 blocker: the policy sits on the workflow, not the node."""

    def make(attempts: list[tuple[str, int, str]]) -> Workflow:
        @node(rerun_on_resume=True)
        def review(ctx: Context) -> Any:
            if "approval" not in ctx.resume_inputs:
                yield RequestInput(interrupt_id="approval", message="approve?")
                return
            response = ctx.resume_inputs["approval"]
            attempts.append((ctx.node_path, ctx.attempt_count, response))
            if ctx.attempt_count == 1:
                raise ValueError("transient resume failure")
            yield f"recovered: {response}"

        return _workflow((START, review), nested=False)

    def approve(events: list[Any]) -> Any:
        for event in reversed(events):
            for call in event.get_function_calls():
                if call.name == "adk_request_input":
                    return function_response(call.id, call.name, {"result": "approve"})
        raise AssertionError("interrupt missing")

    for compiled in (False, True):
        attempts: list[tuple[str, int, str]] = []
        wf = make(attempts)
        root: Any = (
            PetriWorkflow.from_workflow(wf, orchestrator=orchestrator, interruptible=["review"])
            if compiled
            else wf
        )
        result = await run(root, ["go", approve])
        assert result.final_output == "recovered: approve", compiled
        assert attempts == [("root@1/review@1", attempt, "approve") for attempt in (1, 2)]
