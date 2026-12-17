"""google-adk 2.13 scheduling changes, run natively and compiled.

- A terminal run with no output clears the node's output (``_workflow.py``,
  ``node_outputs`` is popped); the net's reset arc on ``wf/N/terminalOutput``
  does the same.
- A ``JoinNode`` consumes its arrivals per firing (#7498): in a loop it waits
  for every predecessor's next run instead of firing on a stale one. ADK 2.14
  keeps the arrivals a loop cannot repeat (``test_adk_2_14_parity``).
"""

from __future__ import annotations

from typing import Any

from google.adk import Event
from google.adk.workflow import JoinNode, Workflow

from adk_libpetri import OrchestratorLoop
from adk_libpetri.workflow import PetriWorkflow

from .adk_samples._harness import Run, run, run_both


def rows(r: Run) -> list[tuple[Any, ...]]:
    return [
        (e.author, e.node_info.path if e.node_info else None, e.output, e.error_code)
        for e in r.events
    ]


def inner_cleared() -> Workflow:
    """``finish`` runs twice; the second run has no output."""

    def first(node_input: Any) -> str:
        return "kept"

    def second(node_input: Any) -> str:
        return "cleared"

    def finish(node_input: str) -> str | None:
        return "out" if node_input == "kept" else None

    return Workflow(name="inner", edges=[("START", (first, second), finish)], max_concurrency=1)


def show(node_input: Any) -> str:
    return f"inner gave {node_input!r}"


async def test_a_terminal_run_without_output_clears_it(orchestrator) -> None:  # type: ignore[no-untyped-def]
    native = await run(Workflow(name="root", edges=[("START", inner_cleared(), show)]), ["go"])
    inner = PetriWorkflow.from_workflow(inner_cleared(), orchestrator=orchestrator)
    petri = await run(Workflow(name="root", edges=[("START", inner, show)]), ["go"])
    assert native.final_output == petri.final_output == "inner gave None"
    assert rows(petri) == rows(native)


def join_in_loop() -> Workflow:
    """``again`` loops back to ``a`` until its third run; ``b`` ends a longer
    chain, so ``again`` reaches the join twice before ``b`` does."""
    seen: list[int] = []

    def a(node_input: Any) -> int:
        seen.append(len(seen) + 1)
        return seen[-1]

    def again(node_input: int) -> Any:
        yield Event(output=node_input, route="again" if node_input < 3 else "done")

    def c(node_input: Any) -> str:
        return "c"

    def d(node_input: str) -> str:
        return "d"

    def e(node_input: str) -> str:
        return "e"

    def b(node_input: str) -> str:
        return "b"

    def joined(node_input: dict[str, Any]) -> dict[str, Any]:
        return node_input

    j = JoinNode(name="j")
    return Workflow(
        name="root",
        edges=[
            ("START", (a, c)),
            (a, again),
            (again, {"again": a}),
            (c, d, e, b),
            ((again, b), j),
            (j, joined),
        ],
        max_concurrency=1,
    )


def complete_sets(r: Run, left: str, right: str) -> list[dict[str, Any]]:
    """With one node slot and one output per predecessor, their output order is completion order."""
    complete: list[dict[str, Any]] = []
    pending: dict[str, Any] = {}
    for _, path, output, _ in rows(r):
        name = (path or "").rpartition("/")[2].partition("@")[0]
        if name in (left, right):
            pending[name] = output
            if len(pending) == 2:
                complete.append(pending)
                pending = {}
    return complete


def join_outputs(r: Run) -> list[tuple[str, Any]]:
    return [
        (path, output) for _, path, output, _ in rows(r) if (path or "").startswith("root@1/j@")
    ]


async def test_a_join_takes_the_latest_arrivals_when_the_set_completes(
    orchestrator: OrchestratorLoop,
) -> None:
    native, petri, _ = await run_both(
        join_in_loop, ["go"], orchestrator, back_edge_budget={("again", "a"): 3}
    )
    # The sibling order may differ, so use each run's own completions, not the
    # predecessor outputs at the point when j eventually gets to run.
    for r in (native, petri):
        [expected] = complete_sets(r, "again", "b")
        assert join_outputs(r) == [("root@1/j@1", expected)]
        assert not [e.error_code for e in r.events if e.error_code]
    assert join_outputs(native) == [("root@1/j@1", {"again": 2, "b": "b"})]
    assert {p for _, p, *_ in rows(petri)} == {p for _, p, *_ in rows(native)}


def join_with_queued_repeats() -> Workflow:
    """Each b completes a set, but also queues the next a ahead of that join."""
    count = 0

    def a(node_input: Any) -> Event:
        nonlocal count
        count += 1
        return Event(output=count, route={1: "repeat", 2: "send", 3: "send", 4: "done"}[count])

    def b(node_input: int) -> str:
        return f"b after {node_input}"

    def joined(node_input: dict[str, Any]) -> dict[str, Any]:
        return node_input

    j = JoinNode(name="j")
    return Workflow(
        name="root",
        edges=[
            ("START", a),
            (a, {"repeat": a, "send": b}),
            (b, a),  # native FIFO and the net's join bookkeeping both give a the slot first
            ((a, b), j),
            (j, joined),
        ],
        max_concurrency=1,
    )


async def test_a_completed_join_set_survives_a_later_arrival(
    orchestrator: OrchestratorLoop,
) -> None:
    native, petri, _ = await run_both(
        join_with_queued_repeats,
        ["go"],
        orchestrator,
        back_edge_budget={("a", "a"): 1, ("a", "b"): 2},
    )
    sets = [{"a": 2, "b": "b after 2"}, {"a": 3, "b": "b after 3"}]
    for r in (native, petri):
        paths = [p for _, p, *_ in rows(r)]
        assert paths.index("root@1/b@1") < paths.index("root@1/a@3") < paths.index("root@1/j@1")
        assert complete_sets(r, "a", "b") == sets
        assert join_outputs(r) == [("root@1/j@1", sets[0]), ("root@1/j@2", sets[1])]
        assert r.final_output == sets[-1]
        assert not [e.error_code for e in r.events if e.error_code]
