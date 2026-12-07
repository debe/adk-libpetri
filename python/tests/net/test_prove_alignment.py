"""Sink completion and ν alignment distinguish safety from final-rest predicates."""

from __future__ import annotations

from typing import Any

import pytest
from google.adk.workflow import FunctionNode

from adk_libpetri.net import BlueprintError, NodeError, PetriNet, parse_blueprint, verify_blueprint
from adk_libpetri.net import proofs as proof_model
from adk_libpetri.net.counterexample import steps, violation
from adk_libpetri.net.report import _claim
from support.smt_proofs import requires_z3


def test_complete_drain_is_deadlock_free_but_does_not_reach_a_sink() -> None:
    bp = parse_blueprint(
        "n",
        {
            "places": {"work": {"seed": 1}, "sink": {}},
            "transitions": {"Drain": {"in": ["work"]}},
            "prove": {"claims": ["deadlock_free", {"terminates_at_sink": ["sink"]}]},
        },
    )
    deadlock, sink = verify_blueprint(bp)
    assert deadlock.proven, deadlock.result.report
    assert sink.violated, sink.result.report
    replay = _claim("n", sink, bp.proof.claims[1])
    rest = steps(replay)[-1]
    assert rest.transition == "Drain" and rest.marking == {}
    assert not rest.bad
    assert violation(replay, rest) == "at rest without a token on any sink: sink"


def test_sink_lists_do_not_inherit_deadlock_sinks_or_earlier_answers() -> None:
    data: dict[str, Any] = {
        "places": {"sink": {}},
        "transitions": {"Finish": {"in": ["userIn"], "out": "eventOut", "action": "emit"}},
        "prove": {
            "options": {"sinks": ["eventOut"], "sinks_when": {"eventOut": ["sink"]}},
            "claims": ["deadlock_free", {"terminates_at_sink": ["sink"]}],
        },
    }
    bp = parse_blueprint("n", data)
    deadlock, sink = verify_blueprint(bp, k=2)
    assert deadlock.proven, deadlock.result.report
    assert sink.violated, sink.result.report
    assert sink.result.counterexample_trace is not None
    assert sink.result.counterexample_trace[-1].get("turn:answered") == 1
    assert "earlier turn boundaries are not checked independently" in sink.scope


@pytest.mark.parametrize("option", ["sink_places", "sink_places_when"])
def test_a_caller_cannot_override_the_sink_claims_own_places(option: str) -> None:
    bp = parse_blueprint(
        "n",
        {
            "places": {"work": {"seed": 1}, "sink": {}},
            "transitions": {"Park": {"in": ["work"], "out": "sink"}},
            "prove": {"claims": [{"terminates_at_sink": ["sink"]}]},
        },
    )
    with pytest.raises(TypeError, match="only the sink places named in the claim"):
        verify_blueprint(bp, **{option: []})


def test_sink_and_count_default_to_the_first_success_turn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(proof_model, "SESSION_PROOFS", True)
    bp = parse_blueprint(
        "n",
        {
            "places": {"sink": {}, "result": {}, "turnAbort": {}, "turnFailed": {}},
            "transitions": {
                "Finish": {
                    "in": ["userIn"],
                    "out": {"and": ["eventOut", "sink", "result"]},
                    "action": "emit",
                },
                "Abort": {"in": ["turnAbort"], "reset": ["userIn"]},
                "Fail": {"in": ["turnFailed"], "reset": ["userIn"]},
            },
            "prove": {
                "claims": [
                    {"terminates_at_sink": ["sink"]},
                    {"quiescent_count": {"places": ["result"], "min": 1, "max": 1}},
                ]
            },
        },
    )
    for p in verify_blueprint(bp):
        assert p.proven, p.result.report
        assert p.scope.startswith("the first turn only; at rest of the whole modeled run")
    sink, count = verify_blueprint(bp, k=2)
    assert sink.proven and count.violated, [sink.result.report, count.result.report]
    assert count.result.counterexample_trace is not None
    rest = count.result.counterexample_trace[-1]
    assert (rest["sink"], rest["result"]) == (2, 2)


def _fork_join(*, crossed: bool = False, places: tuple[str, ...] = ("a", "b")) -> dict[str, Any]:
    ab, cd = (("a", "d"), ("c", "b")) if crossed else (("a", "b"), ("c", "d"))
    return {
        "places": {
            "start": {"seed": 1},
            "other": {"seed": 1},
            **{p: {"type": "str"} for p in "abcd"},
            "payload": {"type": "str"},
        },
        "transitions": {
            "MintFirst": {"in": ["start"], "out": {"and": list(ab)}, "mint": list(ab)},
            "MintSecond": {"in": ["other"], "out": {"and": list(cd)}, "mint": list(cd)},
            "JoinFirst": {"in": ["a", "b"], "match": {"a": "self", "b": "self"}, "out": "payload"},
            "JoinSecond": {"in": ["c", "d"], "match": {"c": "self", "d": "self"}},
        },
        "prove": {
            "claims": [{"name_aligned": list(places)}, {"quiescent_name_aligned": list(places)}]
        },
    }


def test_sibling_names_align_in_every_marking() -> None:
    safety, rest = verify_blueprint(parse_blueprint("n", _fork_join()))
    for p in (safety, rest):
        assert p.proven and p.result.route == "nu-scg", p.result.report
        assert "at most one distinct name across the places (places may be empty)" in p.scope
    assert "at every reachable marking" in safety.scope
    assert "at rest of the whole modeled run" in rest.scope


def test_crossed_mints_strand_two_distinct_names_at_rest() -> None:
    safety, rest = verify_blueprint(parse_blueprint("n", _fork_join(crossed=True)))
    for p in (safety, rest):
        assert p.violated and p.result.route == "nu-scg", p.result.report
        assert set(p.result.counterexample_transitions or ()) == {"MintFirst", "MintSecond"}
        assert p.result.counterexample_trace is not None
        marking = p.result.counterexample_trace[-1]
        assert marking["a"] == marking["b"] == 1
    assert rest.result.counterexample_trace is not None
    final = rest.result.counterexample_trace[-1]
    assert final["c"] == final["d"] == 1


def test_transient_mismatch_is_not_a_mismatch_at_rest() -> None:
    safety, rest = verify_blueprint(parse_blueprint("n", _fork_join(places=("a", "c"))))
    assert safety.violated and safety.result.route == "nu-scg", safety.result.report
    assert set(safety.result.counterexample_transitions or ()) == {"MintFirst", "MintSecond"}
    assert rest.proven and rest.result.route == "nu-scg", rest.result.report


def test_route_b_refusal_does_not_become_a_count_only_proof() -> None:
    data = _fork_join()
    data["transitions"]["JoinSecond"]["inhibit"] = ["a"]
    for p in verify_blueprint(parse_blueprint("n", data)):
        assert p.result.verdict == "unknown", p.result.report
        assert p.result.reason and "a" in p.result.reason


def test_typed_payloads_outside_the_fragment_are_not_names() -> None:
    with pytest.raises(BlueprintError, match=r"payload.*not a coloured place") as err:
        parse_blueprint("n", _fork_join(places=("payload",)))
    assert err.value.path == "prove.claims[0].name_aligned[0]"


def _unused(_: object) -> NodeError:
    raise AssertionError("structural proof must not run an ADK node")


def _relay() -> dict[str, Any]:
    return {
        "places": {
            "start": {"seed": 1},
            "trigger": {"seed": 1},
            "ok": {},
            "a": {"type": "NodeError"},
            "b": {"type": "str"},
            "tail": {"type": "NodeError"},
        },
        "transitions": {
            "Mint": {
                "in": ["start"],
                "out": {"and": ["a", "b"]},
                "mint": ["a.node", "b"],
                "node": "node",
            },
            "Join": {
                "in": ["a", "b"],
                "match": {"a": "node", "b": "self"},
                "out": "tail",
                "relay": {"tail": "node"},
            },
            "DrainTrigger": {"in": ["trigger"]},
        },
        "prove": {"claims": [{"name_aligned": ["tail"]}]},
    }


def _nodes() -> dict[str, FunctionNode]:
    return {"node": FunctionNode(name="node", func=_unused)}


def test_alignment_checks_the_projected_field_not_just_the_type() -> None:
    data = _relay()
    data["transitions"]["Join"]["match"]["a"] = "error_code"
    data["transitions"]["Join"].pop("relay")
    data["transitions"]["Join"].pop("out")
    data["prove"] = {"claims": [{"name_aligned": ["a", "b"]}]}
    with pytest.raises(
        BlueprintError, match="keys a by error_code, but the name reaches it at node"
    ) as err:
        parse_blueprint("n", data, nodes=_nodes())
    assert err.value.path == "prove.claims[0].name_aligned"


class _OptionSpelling(str):
    def __hash__(self) -> int:
        return ~super().__hash__()

    def __str__(self) -> str:
        return "timeout_ms"


def test_a_solver_option_uses_the_literal_keyword_spelling() -> None:
    bp = parse_blueprint("n", _fork_join())
    limit = _OptionSpelling("nu_max_classes")
    assert all(p.proven for p in verify_blueprint(bp))
    assert all(p.result.verdict == "unknown" for p in verify_blueprint(bp, **{limit: 1}))
    with pytest.raises(TypeError, match=r"nu_max_classes.*more than once"):
        verify_blueprint(bp, nu_max_classes=1000, **{limit: 1})


@requires_z3
@pytest.mark.parametrize("key", [str, _OptionSpelling])
@pytest.mark.parametrize(
    ("option", "value"),
    [
        ("mint_transitions", ["Mint"]),
        ("budget_places", ["start"]),
        ("fragment_mode", "extended"),
        ("carrier_places", ["a", "b"]),
    ],
)
def test_a_caller_cannot_restore_rejected_name_assumptions(
    option: str, value: Any, key: type[str]
) -> None:
    data = _relay()
    data["transitions"]["Mint"]["mint"] = ["a.error_code", "b"]
    join = data["transitions"]["Join"]
    join.pop("relay")
    join["out"] = "ok"
    data["prove"]["claims"] = [
        {"quiescent_count": {"places": ["ok"], "min": 1, "max": 1}},
        {"terminates_at_sink": ["ok"]},
    ]
    bp = parse_blueprint("n", data, nodes=_nodes())
    for proof in verify_blueprint(bp):
        assert proof.result.verdict == "unknown", proof.result.report
        assert any(
            "keys a by node, but the name reaches it at error_code" in n for n in proof.notes
        )
    with pytest.raises(TypeError, match=option):
        verify_blueprint(bp, **{key(option): value})


def test_unchecked_error_writer_on_a_relay_target_that_leads_to_no_key() -> None:
    data = _relay()
    [good] = verify_blueprint(parse_blueprint("n", data, nodes=_nodes()))
    assert good.proven and good.result.route == "nu-scg", good.result.report
    data["transitions"]["Spill"] = {
        "in": ["trigger"],
        "node": "node",
        "out": {"xor": {"default": "ok", "error": "tail"}},
    }
    with pytest.raises(BlueprintError, match=r"Spill.*tail.*error branch") as err:
        parse_blueprint("n", data, nodes=_nodes())
    assert err.value.path == "prove.claims[0].name_aligned"


@requires_z3
@pytest.mark.parametrize("bad_mint", ["bad.node", "bad.error_code", None])
def test_mounted_xor_must_mint_the_checked_field_on_every_fused_output(
    bad_mint: str | None,
) -> None:
    error = {"type": "NodeError"}
    child = PetriNet(
        name="child",
        nodes=[list(_nodes().values())],
        places={
            "req": {"type": "Content"},
            "bad": error,
            "good": error,
            "r": {"type": "str"},
            "marker": {},
        },
        ports={
            "req": {"direction": "in"},
            **{p: {"direction": "out"} for p in ("bad", "good", "r")},
        },
        transitions={
            "Fork": {
                "in": ["req"],
                "node": "node",
                "out": {
                    "xor": {
                        "bad": {"and": ["bad", "r", "marker"]},
                        "default": {"and": ["good", "r"]},
                    }
                },
                "mint": [*([bad_mint] if bad_mint else []), "good.node", "r"],
            },
            "Drain": {"in": ["marker"]},
        },
    )
    data = {
        "subnets": {
            "mounted": {
                "net": "child",
                "bind": {
                    "req": "userIn",
                    "bad": "left",
                    "good": "left",
                    "r": "right",
                },
            }
        },
        "transitions": {
            "Finish": {
                "in": ["left", "right"],
                "match": {"left": "node", "right": "self"},
                "node": "node",
                "out": "eventOut",
            }
        },
    }
    nodes = {**_nodes(), "child": child}
    alignment = {"name_aligned": ["left", "right"]}
    count = {"quiescent_count": {"places": ["eventOut"], "min": 1, "max": 1}}
    sink = {"terminates_at_sink": ["eventOut"]}
    contract = {"contract": "default"}
    if bad_mint == "bad.node":
        bp = parse_blueprint(
            "root", {**data, "prove": {"claims": [alignment, count, sink, contract]}}, nodes=nodes
        )
        assert all(p.proven for p in verify_blueprint(bp, include_contracts=True))
        return

    message = "reaches it at error_code" if bad_mint else "fused outputs with different mint:"
    with pytest.raises(BlueprintError, match=message) as err:
        parse_blueprint("root", {**data, "prove": {"claims": [alignment]}}, nodes=nodes)
    assert err.value.path == "prove.claims[0].name_aligned"
    bp = parse_blueprint("root", {**data, "prove": {"claims": [count, sink]}}, nodes=nodes)
    for p in verify_blueprint(bp):
        assert not p.proven, p.result.report
        assert any(message in note for note in p.notes)
    bp = parse_blueprint("root", {**data, "prove": {"claims": [contract]}}, nodes=nodes)
    with pytest.raises(BlueprintError, match=message) as err:
        verify_blueprint(bp, include_contracts=True)
    assert err.value.path == "prove.claims[0].contract"


def test_a_mounted_relay_must_check_every_fused_output() -> None:
    child = PetriNet(
        name="child",
        nodes=[list(_nodes().values())],
        places={
            "start": {"seed": 1},
            "hop": {"type": "NodeError"},
            "tag": {"type": "str"},
            "checked": {"type": "NodeError"},
            "unchecked": {"type": "NodeError"},
            "marker": {},
        },
        ports={p: {"direction": "out"} for p in ("checked", "unchecked")},
        transitions={
            "Mint": {
                "in": ["start"],
                "node": "node",
                "out": {"and": ["hop", "tag"]},
                "mint": ["hop.node", "tag"],
            },
            "Forward": {
                "in": ["hop"],
                "node": "node",
                "out": {
                    "xor": {
                        "default": "checked",
                        "other": {"and": ["unchecked", "marker"]},
                    }
                },
            },
            "Join": {"in": ["checked", "tag"], "match": {"checked": "node", "tag": "self"}},
            "Drain": {"in": ["marker"]},
        },
    )
    data = {
        "subnets": {"mounted": {"net": "child", "bind": {"checked": "reply", "unchecked": "reply"}}}
    }
    with pytest.raises(BlueprintError, match=r"mounted/Forward.*reply.*node does not check") as err:
        parse_blueprint(
            "root",
            {**data, "prove": {"claims": [{"name_aligned": ["reply"]}]}},
            nodes={"child": child},
        )
    assert err.value.path == "prove.claims[0].name_aligned"
