"""``parse_blueprint``: every arc and timing form, the action plans, and every error.

Pure parsing, no ADK loader: the mapping is what a YAML file's keys hold.
Each error names the key path an author (or an agent) has to fix.
"""

from __future__ import annotations

from typing import Any

import pytest
from google.adk.events.event import Event
from google.adk.workflow import FunctionNode
from google.genai import types

from adk_libpetri import colours as C
from adk_libpetri._spec import (
    IMMEDIATE,
    VOID,
    And,
    OutPlace,
    Place,
    Port,
    Timeout,
    TransitionSpec,
    Xor,
    all_tokens,
    and_,
    at_least,
    deadline,
    delayed,
    exact,
    exactly,
    one,
    out,
    window,
)
from adk_libpetri.net import BlueprintError, NodeError, parse_blueprint


def _f(node_input: Any) -> Any:
    return node_input


NODES = {"f": FunctionNode(name="f", func=_f), "g": FunctionNode(name="g", func=_f)}


def bp(data: dict[str, Any], **kw: Any) -> Any:
    return parse_blueprint("n", data, nodes=NODES, **kw)


A, B, X, Y = (Place(n) for n in ("a", "b", "x", "y"))


def _unit(*names: str) -> dict[str, Any]:
    return {n: {} for n in names}


S = Place("s", str)


# ----------------------------------------------------------------------------
#  Arcs, timings, places
# ----------------------------------------------------------------------------


def test_every_input_arc_form_and_the_other_arcs() -> None:
    b = bp(
        {
            "places": {
                **_unit("a", "b", "x", "y", "r", "i", "z"),
                "s": {"type": "str"},
                "n": {"type": "int"},
            },
            "transitions": {
                "T_Arcs": {
                    "in": [
                        "a",
                        {"place": "s", "count": 3},
                        {"place": "n", "at_least": 2},
                        {"place": "b", "all": True},
                        {"place": "x", "count": 1},
                    ],
                    "read": ["r"],
                    "inhibit": "i",
                    "reset": ["z"],
                    "priority": -7,
                    "out": "y",
                    "node": "f",
                },
            },
        }
    )
    n = Place("n", int)
    assert b.spec.transition("T_Arcs") == TransitionSpec(
        "T_Arcs",
        (one(A), exactly(3, S), at_least(2, n), all_tokens(B), one(X)),
        out(Y),
        reads=(Place("r"),),
        inhibitors=(Place("i"),),
        resets=(Place("z"),),
        priority=-7,
    )


def test_every_output_form() -> None:
    b = bp(
        {
            "places": _unit("a", "b", "x", "y"),
            "transitions": {
                "T_And": {"in": ["a"], "out": {"and": ["x", {"timeout": 50, "child": "y"}]}},
                "T_Xor": {"in": ["a"], "out": {"xor": ["x", "y"]}, "node": "f"},
                "T_Routes": {
                    "in": ["b"],
                    "out": {"xor": {"left": "x", "right": {"and": ["x", "y"]}, "default": "y"}},
                    "node": "g",
                },
                "T_Late": {"in": ["b"], "out": {"xor": ["x", {"timeout": 100, "child": "y"}]}},
                "T_Timeout": {"in": ["a"], "out": {"timeout": 10, "child": {"and": ["x", "y"]}}},
            },
        }
    )
    t = b.spec.transition
    assert t("T_And").output == And((OutPlace(X), Timeout(50, OutPlace(Y))))
    assert t("T_Xor").output == Xor((OutPlace(X), OutPlace(Y)))
    assert t("T_Routes").output == Xor((OutPlace(X), And((OutPlace(X), OutPlace(Y))), OutPlace(Y)))
    assert t("T_Late").output == Xor((OutPlace(X), Timeout(100, OutPlace(Y))))
    assert t("T_Timeout").output == Timeout(10, and_(X, Y))

    # A plain xor's branches are routed by place name; labels are routes.
    xor_plan = b.plans["T_Xor"]
    assert xor_plan.routes == {"x": 0, "y": 1}
    routes = b.plans["T_Routes"]
    assert routes.routes == {"left": 0, "right": 1}
    assert routes.default == 2
    assert [br.places for br in routes.branches] == [(X,), (X, Y), (Y,)]
    # The timeout branch is the executor's: a move takes the other one.
    late = b.plans["T_Late"]
    assert late.kind == "move"
    assert [br.places for br in late.branches] == [(X,)]
    # A top-level timeout is transparent to the action.
    assert b.plans["T_Timeout"].branches[0].places == (X, Y)


@pytest.mark.parametrize(
    ("timing", "expected"),
    [
        (None, IMMEDIATE),
        ("immediate", IMMEDIATE),
        ({"delayed": 5}, delayed(5)),
        ({"deadline": 9}, deadline(9)),
        ({"exact": 3}, exact(3)),
        ({"window": [1, 4]}, window(1, 4)),
    ],
)
def test_every_timing_form(timing: Any, expected: Any) -> None:
    decl: dict[str, Any] = {"in": ["a"], "out": "x"}
    if timing is not None:
        decl["timing"] = timing
    b = bp({"places": _unit("a", "x"), "transitions": {"T_Tick": decl}})
    assert b.spec.transition("T_Tick").timing == expected


def test_place_types_seeds_and_the_implicit_catalog() -> None:
    b = bp(
        {
            "places": {
                "permit": {"seed": 2},
                "notes": {"type": "str", "seed": ["a", "b"]},
                "content": {"type": "google.genai.types.Content"},
                "alias": {"type": "Content"},
                "err": {"type": "NodeError"},
                "turnPermit": {},
            },
            "transitions": {
                "T_Go": {"in": ["userIn", "permit"], "out": "eventOut", "action": "emit"},
                "T_Keep": {"in": ["notes", "content", "alias", "err"], "node": "f"},
            },
        }
    )
    spec = b.spec
    assert spec.place_named("userIn") == C.USER_IN
    assert spec.place_named("eventOut") == C.EVENT_OUT
    assert spec.place_named("content") == Place("content", types.Content)
    assert spec.place_named("alias") == Place("alias", types.Content)
    assert spec.place_named("err") == Place("err", NodeError)
    assert spec.place_named("permit") == Place("permit", VOID)
    assert b.seeds["permit"] == (None, None)
    assert b.seeds["notes"] == ("a", "b")
    assert b.seeds["turnPermit"] == (None,)  # seeded as PetriRunner seeds it
    assert b.env == ("userIn",)
    assert spec.ports == (Port("userIn", "in", C.USER_IN), Port("eventOut", "out", C.EVENT_OUT))


def test_ports_and_env() -> None:
    b = bp(
        {
            "places": {"q": {"type": "str"}, "r": {"type": "str"}, "tick": {}},
            "env": ["tick"],
            "ports": {"question": {"place": "q", "direction": "in"}, "r": {"direction": "out"}},
            "transitions": {"T_Go": {"in": ["q", "tick"], "out": "r"}},
        }
    )
    assert b.spec.ports == (
        Port("question", "in", Place("q", str)),
        Port("r", "out", Place("r", str)),
    )
    assert b.env == ("tick",)


def test_action_plans() -> None:
    b = bp(
        {
            "places": {
                "s": {"type": "str"},
                "t": {"type": "str"},
                "e": {"type": "Event"},
                **_unit("a", "x"),
            },
            "transitions": {
                "T_Move": {"in": ["s", "a"], "out": {"and": ["t", "x"]}},
                "T_Emit": {"in": ["t"], "out": "e", "action": "emit"},
                "T_Node": {
                    "in": ["e"],
                    "read": ["s"],
                    "out": {"xor": {"ok": "x", "error": "a"}},
                    "node": "f",
                },
            },
        }
    )
    move, emit, node = (b.plans[t] for t in ("T_Move", "T_Emit", "T_Node"))
    assert (move.kind, emit.kind, node.kind) == ("move", "emit", "node")
    assert node.node is NODES["f"]
    assert node.error == 1
    assert node.reads == (Place("s", str),)
    assert emit.branches[0].places == (Place("e", Event),)


# ----------------------------------------------------------------------------
#  Errors: each names its key path
# ----------------------------------------------------------------------------

P = {"places": {**_unit("a", "b", "x", "y"), "s": {"type": "str"}, "t": {"type": "str"}}}


def _t(decl: dict[str, Any], **extra: Any) -> dict[str, Any]:
    return {**P, "transitions": {"T_A": decl}, **extra}


def _n(decl: dict[str, Any], **places: Any) -> dict[str, Any]:
    """:func:`_t` with a third str place, two typed ones (``NodeError``: str fields)
    and ``places``."""
    typed = {"u": {"type": "str"}, "e": {"type": "NodeError"}, "o": {"type": "NodeError"}}
    return {"places": {**P["places"], **typed, **places}, "transitions": {"T_A": decl}}


SELVES = {"in": ["s", "t"], "match": {"s": "self", "t": "self"}}
ORDER = {"w": {"type": "bp_nu_join.names.Order"}}
TYPED = {"w": {"type": "bp_nu_join.names.Typed"}, "w2": {"type": "bp_nu_join.names.Typed"}}
HELD = {"w": {"type": "bp_nu_join.names.Held"}, "w2": {"type": "bp_nu_join.names.Held"}}
SEEDED = {"w": {"type": "bp_nu_join.names.Seeded"}, "w2": {"type": "bp_nu_join.names.Seeded"}}


ERRORS: list[tuple[str, dict[str, Any], str, str]] = [
    ("unknown top key", {"transition": {}}, "transition", "did you mean 'transitions'"),
    ("no transitions", {"places": {}}, "transitions", "at least one transition"),
    ("unknown place", _t({"in": ["nope"]}), "transitions.T_A.in[0]", "unknown place 'nope'"),
    ("unknown key", _t({"in": ["a"], "outt": "x"}), "transitions.T_A.outt", "did you mean 'out'"),
    (
        "xor, no node",
        _t({"in": ["a"], "out": {"xor": ["x", "y"]}}),
        "transitions.T_A.out",
        "nothing chooses",
    ),
    (
        "nested xor",
        _t({"in": ["a"], "out": {"and": ["x", {"xor": ["a", "b"]}]}, "node": "f"}),
        "transitions.T_A.out.and[1]",
        "a nested xor",
    ),
    (
        "one-branch xor",
        _t({"in": ["a"], "out": {"xor": ["x"]}}),
        "transitions.T_A.out.xor",
        "two branches",
    ),
    (
        "unlabelled branch",
        _t({"in": ["a"], "out": {"xor": ["x", {"and": ["x", "y"]}]}, "node": "f"}),
        "transitions.T_A.out",
        "no route label",
    ),
    (
        "move of two values",
        _t({"in": ["s", "t"], "out": "s"}),
        "transitions.T_A.in",
        "forwards one",
    ),
    ("move of nothing", _t({"in": ["a"], "out": "s"}), "transitions.T_A.in", "forwards one"),
    (
        "move of a list",
        _t({"in": [{"place": "s", "count": 2}], "out": "t"}),
        "transitions.T_A.in",
        "forwards one",
    ),
    (
        "move across types",
        _t({"in": ["s"], "out": "eventOut"}),
        "transitions.T_A.out",
        "takes Event",
    ),
    (
        "emit into str",
        _t({"in": ["s"], "out": "t", "action": "emit"}),
        "transitions.T_A.out",
        "takes str",
    ),
    (
        "error branch type",
        _t({"in": ["s"], "out": {"xor": {"ok": "x", "error": "t"}}, "node": "f"}),
        "transitions.T_A.out.xor.error",
        "NodeError",
    ),
    (
        "xor under timeout",
        _t({"in": ["a"], "out": {"timeout": 5, "child": {"xor": ["x", "y"]}}}),
        "transitions.T_A.out.child",
        "cannot be an xor",
    ),
    (
        "unknown out form",
        _t({"in": ["a"], "out": {"or": ["x"]}}),
        "transitions.T_A.out.or",
        "unknown output form",
    ),
    (
        "window",
        _t({"in": ["a"], "timing": {"window": [5, 1]}}),
        "transitions.T_A.timing.window",
        "before",
    ),
    (
        "timing key",
        _t({"in": ["a"], "timing": {"later": 5}}),
        "transitions.T_A.timing.later",
        "unknown key",
    ),
    ("action", _t({"in": ["a"], "action": "jump"}), "transitions.T_A.action", "unknown action"),
    (
        "node and action",
        _t({"in": ["a"], "node": "f", "action": "emit"}),
        "transitions.T_A",
        "at most one",
    ),
    ("unknown node", _t({"in": ["a"], "node": "h"}), "transitions.T_A.node", "unknown node 'h'"),
    ("no input", _t({"out": "x"}), "transitions.T_A.in", "always enabled"),
    (
        "two arc forms",
        _t({"in": [{"place": "s", "count": 2, "all": True}]}),
        "transitions.T_A.in[0]",
        "one of count",
    ),
    ("count 0", _t({"in": [{"place": "s", "count": 0}]}), "transitions.T_A.in[0].count", ">= 1"),
    ("priority", _t({"in": ["a"], "priority": "high"}), "transitions.T_A.priority", "integer"),
    ("seed", {"places": {"s": {"type": "str", "seed": 2}}}, "places.s.seed", "coloured"),
    ("slash", {"places": {"a/b": {}}}, "places.a/b", "contains '/'"),
    ("type", {"places": {"p": {"type": "Nope"}}}, "places.p.type", "unknown type 'Nope'"),
    ("leading dot", {"places": {"p": {"type": ".agent.T"}}}, "places.p.type", "fully qualified"),
    ("import", {"places": {"p": {"type": "no_such_module.T"}}}, "places.p.type", "cannot import"),
    ("place key", {"places": {"p": {"kind": "str"}}}, "places.p.kind", "unknown key"),
    ("env", _t({"in": ["a"]}, env=["nope"]), "env[0]", "unknown place"),
    (
        "port place",
        _t({"in": ["a"]}, ports={"p": {"place": "q", "direction": "in"}}),
        "ports.p.place",
        "no transition uses",
    ),
    (
        "port direction",
        _t({"in": ["a"]}, ports={"a": {"direction": "both"}}),
        "ports.a.direction",
        "in, out or inout",
    ),
    (
        "claim place",
        _t({"in": ["a"]}, prove={"claims": [{"place_bound": {"place": "q", "bound": 1}}]}),
        "prove.claims[0].place_bound.place",
        "unknown place 'q'",
    ),
    (
        "claim kind",
        _t({"in": ["a"]}, prove={"claims": [{"bounded": {"place": "a"}}]}),
        "prove.claims[0].bounded",
        "unknown claim key",
    ),
    (
        "claim string",
        _t({"in": ["a"]}, prove={"claims": ["deadlock_freedom"]}),
        "prove.claims[0]",
        "a claim is",
    ),
    (
        "mutual exclusion",
        _t({"in": ["a"]}, prove={"claims": [{"mutual_exclusion": ["a"]}]}),
        "prove.claims[0].mutual_exclusion",
        "two places",
    ),
    (
        "budget_places, unknown place",
        _t({"in": ["a"]}, prove={"options": {"budget_places": ["nope"]}}),
        "prove.options.budget_places[0]",
        "unknown place 'nope'",
    ),
    (
        "budget_places, not a list",
        _t({"in": ["a"]}, prove={"options": {"budget_places": "a"}}),
        "prove.options.budget_places",
        "one or more places",
    ),
    (
        "budget_places, empty",
        _t({"in": ["a"]}, prove={"options": {"budget_places": []}}),
        "prove.options.budget_places",
        "one or more places",
    ),
    (
        "budget_places, twice",
        _t({"in": ["a"]}, prove={"options": {"budget_places": ["a", "a"]}}),
        "prove.options.budget_places",
        "listed twice",
    ),
    (
        "nu_max_classes, zero",
        _t({"in": ["a"]}, prove={"options": {"nu_max_classes": 0}}),
        "prove.options.nu_max_classes",
        "expected an integer >= 1",
    ),
    (
        "enumeration_max_classes, not an integer",
        _t(
            {"in": ["a"]},
            prove={
                "claims": [
                    {
                        "place_bound": {"place": "a", "bound": 1},
                        "options": {"enumeration_max_classes": "1M"},
                    }
                ]
            },
        ),
        "prove.claims[0].options.enumeration_max_classes",
        "expected an integer",
    ),
    (
        "budget_places, not a name",
        _t({"in": ["a"]}, prove={"options": {"budget_places": [1]}}),
        "prove.options.budget_places[0]",
        "unknown place 1",
    ),
    (
        "joined_or_dead_lettered, a list",
        _t({"in": ["a"]}, prove={"claims": [{"joined_or_dead_lettered": ["a"]}]}),
        "prove.claims[0].joined_or_dead_lettered",
        "names one place",
    ),
    (
        "joined_or_dead_lettered, unknown place",
        _t({"in": ["a"]}, prove={"claims": [{"joined_or_dead_lettered": "nope"}]}),
        "prove.claims[0].joined_or_dead_lettered",
        "unknown place 'nope'",
    ),
    (
        "modes differ",
        _t(
            {"in": ["a"]},
            prove={
                "options": {"environment": {"a": {"arrivals": 1}, "b": "always"}},
                "claims": ["deadlock_free"],
            },
        ),
        "prove.options.environment",
        "one mode",
    ),
    (
        "env mode",
        _t({"in": ["a"]}, prove={"options": {"environment": {"a": {"arrive": 1}}}}),
        "prove.options.environment.a.arrive",
        "unknown key",
    ),
    (
        "marking",
        _t({"in": ["a"]}, prove={"options": {"initial_marking": {"a": -1}}}),
        "prove.options.initial_marking.a",
        ">= 0",
    ),
    ("on_load", _t({"in": ["a"]}, prove={"on_load": True}), "prove.on_load", "none are listed"),
    (
        "subnet kind",
        _t({"in": ["a"]}, subnets={"x": {"bind": {}}}),
        "subnets.x",
        "either net:",
    ),
    (
        "subnet net",
        _t({"in": ["a"]}, subnets={"x": {"net": "f"}}),
        "subnets.x.net",
        "not a PetriNet",
    ),
    (
        "stock kind",
        _t({"in": ["a"]}, subnets={"x": {"stock": "llm_agnet"}}),
        "subnets.x.stock",
        "did you mean 'llm_agent'",
    ),
    (
        "stock from",
        _t({"in": ["a"]}, subnets={"x": {"stock": "llm_agent", "bind": {}}}),
        "subnets.x",
        "add from:",
    ),
    (
        "stock not an agent",
        _t({"in": ["a"]}, subnets={"x": {"stock": "llm_step", "from": "f"}}),
        "subnets.x.from",
        "not an LlmAgent",
    ),
    (
        "input and read arc on one place",
        _t({"in": ["a"], "read": ["a"], "out": "x"}),
        "transitions.T_A",
        "(EXEC-012)",
    ),
    (
        "ambiguous xor",
        _t({"in": ["a"], "out": {"xor": ["x", {"timeout": 50, "child": "x"}]}, "node": "f"}),
        "transitions.T_A",
        "(IO-012)",
    ),
    # -- names: match, relay, mint
    (
        "match of one place",
        _n({"in": ["s", "t"], "match": {"s": "self"}}),
        "transitions.T_A.match",
        "at least two input places",
    ),
    (
        "match on a read",
        _n({"in": ["s"], "read": ["t"], "match": {"s": "self", "t": "self"}}),
        "transitions.T_A.match.t",
        "make it an in: arc",
    ),
    (
        "match on no arc",
        _n({"in": ["s", "t"], "match": {"s": "self", "u": "self"}}),
        "transitions.T_A.match.u",
        "not an input place",
    ),
    (
        "match on a unit place",
        _n({"in": ["s", "a"], "match": {"s": "self", "a": "self"}}),
        "transitions.T_A.match.a",
        "unit place",
    ),
    (
        "self on a typed place",
        _n({"in": ["s", "e"], "match": {"s": "self", "e": "self"}}),
        "transitions.T_A.match.e",
        "its token itself is no name",
    ),
    (
        "match field typo",
        _n({"in": ["s", "e"], "match": {"s": "self", "e": "nod"}}),
        "transitions.T_A.match.e",
        "no field 'nod'",
    ),
    (
        "match field of a str",
        _n({"in": ["s", "e"], "match": {"s": "len", "e": "node"}}),
        "transitions.T_A.match.s",
        "has no fields",
    ),
    (
        "relay without match",
        _n({"in": ["s"], "out": "t", "relay": {"t": "self"}}),
        "transitions.T_A.relay",
        "has no match",
    ),
    (
        "relay to no output",
        _n({"in": ["s", "t"], "match": {"s": "self", "t": "self"}, "relay": {"u": "self"}}),
        "transitions.T_A.relay.u",
        "not an output place",
    ),
    (
        "mint into an input",
        _n({"in": ["s"], "out": "t", "mint": ["s"]}),
        "transitions.T_A.mint[0]",
        "not an output place",
    ),
    (
        "mint into a unit place",
        _n({"in": ["s"], "out": {"and": ["t", "x"]}, "mint": ["x"]}),
        "transitions.T_A.mint[0]",
        "unit place",
    ),
    (
        "mint into a timeout child",
        _n(
            {
                "in": ["s"],
                "out": {"xor": ["t", {"timeout": 50, "child": "u"}]},
                "node": "f",
                "mint": ["u"],
            }
        ),
        "transitions.T_A.mint[0]",
        "only the transition's timeout marks",
    ),
    (
        "mint twice",
        _n({"in": ["s"], "out": "t", "mint": ["t", "t"]}),
        "transitions.T_A.mint[1]",
        "minted into twice",
    ),
    (
        "mint as a mapping",
        _n({"in": ["s"], "out": "t", "mint": {"t": "self"}}),
        "transitions.T_A.mint",
        "mint lists the output places",
    ),
    (
        "match value not a path",
        _n({"in": ["s", "t"], "match": {"s": "self", "t": 5}}),
        "transitions.T_A.match.t",
        "expected a field path or 'self', got 5",
    ),
    (
        "match on a non-str field",
        _n({"in": ["s", "w"], "match": {"s": "self", "w": "job.n"}}, **ORDER),
        "transitions.T_A.match.w",
        "field 'job.n' of Order is int, not str",
    ),
    (
        "match through an unresolved annotation",
        _n(
            {"in": ["s", "w"], "match": {"s": "self", "w": "amount"}},
            w={"type": "bp_nu_join.names.Priced"},
        ),
        "transitions.T_A.match.w",
        "'Decimal | None', which does not resolve",
    ),
    (
        "empty relay",
        _n({**SELVES, "out": "u", "relay": {}}),
        "transitions.T_A.relay",
        "a relay maps output places",
    ),
    (
        "relay and mint on one place",
        _n({**SELVES, "out": "u", "relay": {"u": "self"}, "mint": ["u"]}),
        "transitions.T_A.mint[0]",
        "'u' is a relay target",
    ),
    (
        "relay to a timeout child",
        _n(
            {
                **SELVES,
                "out": {"xor": ["a", {"timeout": 50, "child": "u"}]},
                "node": "f",
                "relay": {"u": "self"},
            }
        ),
        "transitions.T_A.relay.u",
        "the transition's timeout marks 'u'",
    ),
    (
        "relay to the error branch",
        _n(
            {
                "in": ["e", "s"],
                "match": {"e": "node", "s": "self"},
                "out": {"xor": {"default": "u", "error": "o"}},
                "node": "f",
                "relay": {"o": "node"},
            }
        ),
        "transitions.T_A.relay.o",
        "the error branch marks 'o' with a NodeError",
    ),
    (
        "mint into an init=False field",
        _n({"in": ["w"], "out": "w2", "mint": ["w2.stamp"]}, **TYPED),
        "transitions.T_A.mint[0]",
        "field 'stamp' of Typed is init=False",
    ),
    (
        "mint beside an InitVar with no default",
        _n({"in": ["w"], "out": "w2", "mint": ["w2.turn"]}, **SEEDED),
        "transitions.T_A.mint[0]",
        "Seeded takes InitVar 'seed' with no default",
    ),
    (
        "mint through an Optional field",
        _n({"in": ["w"], "out": "w2", "mint": ["w2.job.id"]}, **HELD),
        "transitions.T_A.mint[0]",
        "w2.job is bp_nu_join.names.Job | None: a mint cannot write into a None",
    ),
    (
        "mint into the error branch",
        _n(
            {
                "in": ["s"],
                "out": {"xor": {"default": "u", "error": "o"}},
                "node": "f",
                "mint": ["u", "o.node"],
            }
        ),
        "transitions.T_A.mint[1]",
        "the error branch marks 'o' with a NodeError",
    ),
    (
        "mint into a StrEnum field",
        _n({"in": ["w"], "out": "w2", "mint": ["w2.lane"]}, **TYPED),
        "transitions.T_A.mint[0]",
        "fresh_name(), which is no Lane",
    ),
    (
        "mint into a str subclass place",
        _n({"in": ["a"], "out": "z", "mint": ["z"]}, z={"type": "bp_nu_join.names.Sid"}),
        "transitions.T_A.mint[0]",
        "place 'z' takes Sid: a mint writes the plain str",
    ),
    (
        "mint with a trailing dot",
        _n({"in": ["s"], "out": "t", "mint": ["t."]}),
        "transitions.T_A.mint[0]",
        "expected place or place.field, got 't.'",
    ),
    (
        "mint into place.self",
        _n({"in": ["s"], "out": "t", "mint": ["t.self"]}),
        "transitions.T_A.mint[0]",
        "write mint: [t]",
    ),
    (
        "move relays another field",
        _n(
            {
                "in": ["e", "s"],
                "match": {"e": "node", "s": "self"},
                "out": "o",
                "relay": {"o": "error_code"},
            }
        ),
        "transitions.T_A.relay.o",
        "holds the joined name at node, not at error_code",
    ),
    (
        "emit relays a new Event",
        _n(
            {
                "in": ["e", "s"],
                "match": {"e": "node", "s": "self"},
                "out": "eventOut",
                "relay": {"eventOut": "author"},
                "action": "emit",
            }
        ),
        "transitions.T_A.relay.eventOut",
        "emit puts a new Event",
    ),
]


@pytest.mark.parametrize(
    ("data", "path", "message"), [e[1:] for e in ERRORS], ids=[e[0] for e in ERRORS]
)
def test_errors_name_their_key_path(data: dict[str, Any], path: str, message: str) -> None:
    with pytest.raises(BlueprintError) as info:
        bp(data)
    err = info.value
    assert err.path == path, str(err)
    assert message in str(err), str(err)


def test_an_error_names_its_file() -> None:
    with pytest.raises(BlueprintError, match=r"^net\.yaml: transitions\.T_A\.in\[0\]: unknown"):
        parse_blueprint("n", _t({"in": ["nope"]}), source="net.yaml")


def test_a_hint_says_how_to_fix_it() -> None:
    with pytest.raises(BlueprintError) as info:
        bp(_t({"in": ["a"], "out": {"xor": ["x", "y"]}}))
    assert info.value.hint is not None
    assert "name a node" in info.value.hint


def test_blueprint_version_1_is_the_default_and_the_only_version() -> None:
    from adk_libpetri.net import BLUEPRINT_VERSION

    assert BLUEPRINT_VERSION == 1
    data = _t({"in": ["a"], "out": "x"})
    assert bp(data).spec == bp({**data, "blueprint_version": 1}).spec
    for wrong in (2, 0, "1", True):
        with pytest.raises(BlueprintError) as info:
            bp({**data, "blueprint_version": wrong})
        assert info.value.path == "blueprint_version"
        assert "reads blueprint_version 1" in str(info.value)


def test_a_petri_net_node_reads_its_blueprint_version() -> None:
    from adk_libpetri.net import PetriNet

    data = _t({"in": ["a"], "out": "x"})
    assert PetriNet(name="n", **data).blueprint_version == 1
    with pytest.raises(BlueprintError, match=r"blueprint_version: unsupported"):
        PetriNet(name="n", blueprint_version=2, **data)


def test_an_unlabelled_joined_or_dead_lettered_claim_is_named_after_its_place() -> None:
    from adk_libpetri.net.blueprint import Claim

    data = _t({"in": ["a"]}, prove={"claims": [{"joined_or_dead_lettered": "s"}]})
    assert bp(data).proof.claims == (
        Claim("joined_or_dead_lettered", "joined_or_dead_lettered(s)", ("s",), 0),
    )
