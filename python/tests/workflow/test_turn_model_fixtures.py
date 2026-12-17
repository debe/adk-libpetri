"""The turn model derivation matches Java's, arc for arc.

Java writes the run net, the roles and the three turn models of each of its
probe shapes to ``spec/fixtures/turn-models/<shape>.txt`` (``SpecFixturesTest``).
This test reads each run net back, derives the turn models with this port's
:mod:`adk_libpetri.workflow.turn_model` (its own in-flight split included) and
renders them in the same text: any drift between the two derivations fails.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from adk_libpetri._spec import (
    And,
    Forward,
    In,
    NetSpec,
    OutPlace,
    Timeout,
    TransitionSpec,
    Xor,
    place,
)
from adk_libpetri._spec import Out as OutSpec
from adk_libpetri.workflow.compiler import turn_roles
from adk_libpetri.workflow.proofs import turn_sinks
from adk_libpetri.workflow.turn_model import (
    ACCOUNT,
    PAUSED,
    Flow,
    Model,
    Roles,
    proof_spec,
    turn_model,
)

from .test_topology_probe import K, _shapes

FIXTURES = Path(__file__).resolve().parents[3] / "spec" / "fixtures" / "turn-models"
SHAPES = sorted(p.stem for p in FIXTURES.glob("*.txt"))


def _parse_out(text: str) -> OutSpec:
    pos = 0

    def expr() -> OutSpec:
        nonlocal pos
        for head in ("and(", "xor(", "timeout(", "forward("):
            if text.startswith(head, pos):
                pos += len(head)
                if head == "timeout(":
                    end = text.index(",", pos)
                    ms = int(text[pos:end])
                    pos = end + 1
                    child = expr()
                    pos += 1  # ')'
                    return Timeout(ms, child)
                if head == "forward(":
                    end = text.index(")", pos)
                    a, b = text[pos:end].split(",")
                    pos = end + 1
                    return Forward(place(a), place(b))
                kids = [expr()]
                while text[pos] == ",":
                    pos += 1
                    kids.append(expr())
                pos += 1  # ')'
                return And(tuple(kids)) if head == "and(" else Xor(tuple(kids))
        end = pos
        while end < len(text) and text[end] not in ",)":
            end += 1
        name = text[pos:end]
        pos = end
        return OutPlace(place(name))

    return expr()


def _render_out(o: OutSpec) -> str:
    match o:
        case OutPlace(p):
            return p.name
        case And(cs):
            return _render_out(cs[0]) if len(cs) == 1 else f"and({','.join(map(_render_out, cs))})"
        case Xor(cs):
            return _render_out(cs[0]) if len(cs) == 1 else f"xor({','.join(map(_render_out, cs))})"
        case Timeout(ms, c):
            return f"timeout({ms},{_render_out(c)})"
        case Forward(a, b):
            return f"forward({a.name},{b.name})"


def _parse(text: str) -> tuple[NetSpec, Roles, dict[str, int], list[str], str]:
    lines = [ln for ln in text.splitlines() if not ln.startswith("#")]
    name = lines[0].split(" ", 1)[1]
    places: list[str] = []
    ts: list[TransitionSpec] = []
    roles: dict[str, list[str]] = {}
    marking: dict[str, int] = {}
    sinks: list[str] = []
    current: dict[str, object] | None = None
    i = 1

    def flush() -> None:
        if current is not None:
            ts.append(
                TransitionSpec(
                    str(current["name"]),
                    tuple(current["inputs"]),  # type: ignore[arg-type]
                    current["output"],  # type: ignore[arg-type]
                    reads=tuple(current["reads"]),  # type: ignore[arg-type]
                    inhibitors=tuple(current["inhibitors"]),  # type: ignore[arg-type]
                    resets=tuple(current["resets"]),  # type: ignore[arg-type]
                    priority=int(current["priority"]),  # type: ignore[call-overload]
                )
            )

    while i < len(lines) and not lines[i].startswith("model "):
        ln = lines[i]
        i += 1
        if ln.startswith("place "):
            places.append(ln[6:])
        elif ln.startswith("transition "):
            flush()
            current = {
                "name": ln[11:],
                "inputs": [],
                "output": None,
                "reads": [],
                "inhibitors": [],
                "resets": [],
                "priority": 0,
            }
        elif ln.startswith("  ") and current is not None and not ln.startswith("  work "):
            kind, rest = ln.strip().split(" ", 1)
            if kind == "priority":
                current["priority"] = int(rest)
            elif kind == "in":
                k, n, p = rest.split(" ", 2)
                current["inputs"].append(In(k, place(p), int(n)))  # type: ignore[attr-defined, arg-type]
            elif kind == "read":
                current["reads"].append(place(rest))  # type: ignore[attr-defined]
            elif kind == "inhibitor":
                current["inhibitors"].append(place(rest))  # type: ignore[attr-defined]
            elif kind == "reset":
                current["resets"].append(place(rest))  # type: ignore[attr-defined]
            elif kind == "out":
                current["output"] = _parse_out(rest)
        elif ln == "roles":
            flush()
            current = None
            while i < len(lines) and lines[i].startswith("  "):
                kind, value = lines[i].strip().split(" ", 1)
                roles.setdefault(kind, []).append(value)
                i += 1
        elif ln.startswith("marking "):
            p, n = ln[8:].rsplit(" ", 1)
            marking[p] = int(n)
        elif ln.startswith("sink "):
            sinks.append(ln[5:])
    spec = NetSpec(name, tuple(ts), tuple(place(p) for p in places))
    joins: dict[str, tuple[str, ...]] = {}
    for entry in roles.get("join", []):
        transition, slot = entry.split(" ", 1)
        joins[transition] = (*joins.get(transition, ()), slot)

    def names(s: str) -> frozenset[str]:
        return frozenset() if s == "-" else frozenset(s.split(","))

    flows = {}
    for entry in roles["flow"]:
        transition, inputs, *branches = entry.split()
        flows[transition] = Flow(names(inputs), frozenset(map(names, branches)))
    r = Roles(
        work=frozenset(roles.get("work", [])),
        ends=frozenset(roles.get("end", [])),
        exits=frozenset(roles.get("exit", [])),
        spanning=frozenset(roles.get("spanning", [])),
        outputs=frozenset(roles.get("output", [])),
        start=roles["start"][0],
        abort_turn=roles["abort"][0],
        joins=joins,
        exhaustion=dict(entry.split(" ", 1) for entry in roles.get("exhaustion", [])),
        refunds=dict(entry.split(" ", 1) for entry in roles.get("refund", [])),
        flows=flows,
        queues=frozenset(roles.get("queue", [])),
        dispatch=tuple(roles.get("dispatch", [])),
    )
    return spec, r, marking, sinks, "\n".join(lines[i:])


def _arcs(t: TransitionSpec) -> list[str]:
    lines = [f"in {i.kind} {i.count} {i.place.name}" for i in t.inputs]
    lines += [f"read {p.name}" for p in t.reads]
    lines += [f"inhibitor {p.name}" for p in t.inhibitors]
    lines += [f"reset {p.name}" for p in t.resets]
    lines.sort()
    if t.output is not None:
        lines.append(f"out {_render_out(t.output)}")
    return lines


def _model_text(m: Model) -> str:
    out = [f"  marking {p} {n}" for p, n in sorted(m.marking.items())]
    out += [f"  sink {p}" for p in sorted(m.sinks)]
    checked = proof_spec(m.spec, m.queues, m.arrivals)
    out += [f"  place {p.name}" for p in sorted(checked.places, key=lambda p: p.name)]
    for t in sorted(checked.transitions, key=lambda t: t.name):
        out.append(f"  transition {t.name}")
        out += [f"    {a}" for a in _arcs(t)]
    return "\n".join(out)


@pytest.mark.parametrize("shape", sorted(_shapes()))
def test_each_epoch_projects_to_the_compiled_run_net(shape: str) -> None:
    """Check Python's own graphs too, including the resume and latest-arrival arcs."""
    cw = _shapes()[shape]()
    roles = turn_roles(cw)
    m = turn_model(cw.spec, roles, cw.initial_counts(), turn_sinks(cw), K, "free", True)
    assert set(m.origins.values()) == {(t.name, e) for t in cw.spec.transitions for e in (0, 1)}
    places = {p.name for p in cw.spec.places}
    for copy, (name, epoch) in m.origins.items():
        t, original = m.copy.transition(copy), cw.spec.transition(name)

        def scoped(p: str, e: int = epoch) -> str:
            return p if p in roles.spanning else f"{p}@{e}"

        assert [(i.kind, i.count, i.place.name) for i in t.inputs] == [
            (i.kind, i.count, scoped(i.place.name)) for i in original.inputs
        ]
        assert [p.name for p in t.reads] == [scoped(p.name) for p in original.reads]
        for field in ("inhibitors", "resets"):
            assert [p.name for p in getattr(t, field)] == [
                scoped(p.name, e)
                for p in getattr(original, field)
                for e in ((0,) if p.name in roles.spanning else (0, 1))
            ]
        output = t.output
        if name == roles.abort_turn or name in roles.ends:
            assert isinstance(output, And)
            *extra, output = output.children
            expected = [ACCOUNT] if name == roles.abort_turn else [f"c/ended@{epoch}"]
            if name == roles.waiting:
                expected.append(PAUSED)
            assert list(map(_render_out, extra)) == expected
        if original.output is None:
            assert output is None
        else:
            assert output is not None
            expected_out = re.sub(
                r"[^(),]+",
                lambda tok: scoped(tok[0]) if tok[0] in places else tok[0],
                _render_out(original.output),
            )
            assert _render_out(output) == expected_out


def test_there_are_fixtures() -> None:
    assert SHAPES, f"no turn-model fixtures in {FIXTURES}"


@pytest.mark.parametrize("shape", SHAPES)
def test_the_turn_models_derive_as_in_java(shape: str) -> None:
    spec, roles, marking, sinks, models = _parse((FIXTURES / f"{shape}.txt").read_text())
    k = int(models.splitlines()[0].rsplit("=", 1)[1])
    text: list[str] = []
    for name in ("watched", "free", "bound"):
        m = turn_model(
            spec,
            roles,
            marking,
            sinks,
            k,
            "bound" if name == "bound" else "free",
            name == "watched",
        )
        text.append(f"model {name} k={k}")
        text.append(_model_text(m))
    assert "\n".join(text) == models.rstrip("\n")
