"""Every private google-adk symbol the port relies on, in one place.

ADK may rename or drop a private name in any release. The port reads these
names directly, never through ``getattr(..., default)``, so a rename fails
loudly; this test fails first, on the bump, naming the seam. It is the
authoritative list behind ADR 0006's "private, pinned by the range".
"""

from __future__ import annotations

import importlib
import inspect

import pytest
from google.adk.agents.context import Context
from google.adk.agents.invocation_context import InvocationContext
from google.adk.cli.utils._nested_agent_loader import NestedAgentLoader
from google.adk.tools.function_tool import FunctionTool
from google.adk.workflow import BaseNode, FunctionNode, Node
from google.adk.workflow._dynamic_node_scheduler import DynamicNodeScheduler, DynamicNodeState
from google.adk.workflow._parallel_worker import _ParallelWorker

# (module, name): private modules or names imported by src/adk_libpetri.
IMPORTED = [
    ("google.adk.workflow._graph", "EdgeItem"),  # net/node.py, workflow/agent.py
    ("google.adk.workflow._base_node", "START"),  # compiler.py, net/node.py
    ("google.adk.workflow._base_node", "BaseNode"),
    ("google.adk.workflow._errors", "WorkflowConfigurationError"),  # compiler.py
    ("google.adk.workflow._node_state", "NodeState"),  # compiler.py, retries
    ("google.adk.workflow.utils._retry_utils", "_should_retry_node"),
    ("google.adk.workflow.utils._retry_utils", "_delegates_item_retry"),  # parallel workers
    ("google.adk.workflow._tool_node", "_ToolNode"),  # compiler.py, interrupts
    ("google.adk.workflow._tool_node", "_get_tool_auth_config"),
    ("google.adk.workflow._parallel_worker", "_ParallelWorker"),  # compiler.py
    # compiler.py: a retry rewinds the dynamic children's run counters;
    # workflow/agent.py: a turn without a scheduler installs one
    ("google.adk.workflow._dynamic_node_scheduler", "DynamicNodeScheduler"),
    ("google.adk.workflow._dynamic_node_scheduler", "DynamicNodeState"),
    ("google.adk.flows.llm_flows.prompt._instructions_utils", "_TEMPLATE_VAR_PATTERN"),
    ("google.adk.flows.llm_flows.prompt._instructions_utils", "_is_valid_state_name"),
    ("google.adk.cli.utils._nested_agent_loader", "NestedAgentLoader"),  # web/loader.py
]


@pytest.mark.parametrize(("module", "name"), IMPORTED, ids=lambda v: str(v))
def test_imported_private_symbol_exists(module: str, name: str) -> None:
    assert hasattr(importlib.import_module(module), name), f"{module}.{name} is gone"


# (class, attribute): private members the port reads or overrides.
MEMBERS = [
    (InvocationContext, "_abort_signal"),  # run_turn's abort (_net_node.py, petri_agent.py)
    (Context, "_run_node_internal"),  # compiled node runs, PetriNet node: transitions
    (BaseNode, "_requires_all_predecessors"),  # compiler.py: JoinNode
    (BaseNode, "_iter_static_children"),  # NetNodeBase override: Runner.close() toolsets
    (BaseNode, "_run_impl"),  # compiler.py: retry attempts
    (DynamicNodeState, "snapshot_counters"),  # compiler.py: retry rewind
    (DynamicNodeState, "reset_for_retry"),
    (NestedAgentLoader, "_perform_load"),  # web/loader.py override: traces
    (NestedAgentLoader, "_is_valid_agent_dir"),
]


@pytest.mark.parametrize(("cls", "name"), MEMBERS, ids=lambda v: getattr(v, "__name__", v))
def test_private_member_exists(cls: type, name: str) -> None:
    assert hasattr(cls, name), f"{cls.__name__}.{name} is gone"


def test_run_node_internal_takes_the_arguments_the_port_passes() -> None:
    params = inspect.signature(Context._run_node_internal).parameters
    for p in (
        "node_input",
        "use_as_output",
        "return_ctx",
        "run_id",
        "use_sub_branch",
        "override_branch",
        "resume_inputs",
        "skip_run_id_validation",
    ):
        assert p in params, f"Context._run_node_internal lost {p}"


def test_a_scheduler_is_built_from_a_fresh_state() -> None:
    """``PetriWorkflow`` installs one as ``Workflow._run_impl`` does, when its
    context has none (run as an agent's tool)."""
    scheduler = DynamicNodeScheduler(state=DynamicNodeState())
    assert isinstance(scheduler._state, DynamicNodeState)


def test_the_retry_rewind_takes_a_parent_path_and_a_snapshot() -> None:
    assert list(inspect.signature(DynamicNodeState.snapshot_counters).parameters) == [
        "self",
        "parent_path",
    ]
    assert list(inspect.signature(DynamicNodeState.reset_for_retry).parameters) == [
        "self",
        "parent_path",
        "snapshot",
    ]


def test_should_retry_node_takes_error_config_and_state() -> None:
    from google.adk.workflow.utils._retry_utils import _should_retry_node

    assert len(inspect.signature(_should_retry_node).parameters) == 3


# Private attributes set per instance (in __init__ or as PrivateAttr), which
# the port writes on a node Context or reads on a FunctionNode / FunctionTool.
INSTANCE_ATTRIBUTES = [
    (Context, "_error"),  # _net_node.py: a failed turn
    (Context, "_error_node_path"),
    (Context, "_output_delegated"),  # _net_node.py, compiler.py, net/node.py
    (Context, "_interrupt_ids"),  # _net_node.py: a parked turn
    (Context, "_attempt_count"),  # compiler.py: retry attempts
    (FunctionNode, "_sig"),  # compiler.py: state reads
    (FunctionNode, "_context_param_name"),
    (FunctionNode, "_func"),
    (FunctionNode, "_unwrapped_func"),
    (FunctionTool, "_require_confirmation"),  # compiler.py: interrupts
    (Node, "_inner_node"),  # compiler.py: a parallel-worker Node's item retries
    (_ParallelWorker, "_node"),  # compiler.py: a parallel worker's item node
    (Context, "_invocation_context"),  # compiler.py: a child run's branch
    (Context, "_workflow_scheduler"),  # compiler.py: the retry rewind's counters
    (DynamicNodeScheduler, "_state"),
    (NestedAgentLoader, "_is_single_agent"),  # web/loader.py: list_agents
]


@pytest.mark.parametrize(
    ("cls", "name"), INSTANCE_ATTRIBUTES, ids=lambda v: getattr(v, "__name__", v)
)
def test_private_instance_attribute_is_still_set(cls: type, name: str) -> None:
    private = getattr(cls, "__private_attributes__", {})
    assert name in private or f"self.{name}" in inspect.getsource(cls), (
        f"{cls.__name__} no longer sets {name}"
    )


def test_the_loader_frames_net_node_reads_are_still_there() -> None:
    """``net/node.py``'s ``_loader_paths`` reads the YAML file a node is built
    from off ADK's loader frames: ``from_config``'s local ``abs_path``, and
    ``self.abs_path`` in the mapper's ``_build``, ``_resolve_node_like`` and
    ``map``. Renamed, a blueprint's relative refs resolve against the wrong
    directory."""
    loader = importlib.import_module("google.adk.agents.config_agent_utils")
    assert "abs_path" in loader.from_config.__code__.co_varnames
    mappers = [
        cls
        for _, cls in inspect.getmembers(loader, inspect.isclass)
        if cls.__module__ == loader.__name__
        and "self.abs_path" in inspect.getsource(cls)
        and all(hasattr(cls, m) for m in ("_build", "_resolve_node_like", "map"))
    ]
    assert mappers, "no loader class with abs_path and _build/_resolve_node_like/map"
