"""Contracts verify the raw net with exactly their own arrivals, seeds and guarantees."""

from __future__ import annotations

from typing import Any

import libpetri as lp
import pytest
from google.adk.workflow import FunctionNode

from adk_libpetri.net import (
    BlueprintError,
    PetriNet,
    parse_blueprint,
    verify_blueprint,
    verify_contract,
)
from adk_libpetri.net.proofs import _built, claim_options, claim_spec, untimed
from support.smt_proofs import requires_z3

requires_open_net = pytest.mark.skipif(not lp.HAS_Z3, reason="libpetri Z3 feature required")


def _port(direction: str, place: str) -> dict[str, str]:
    return {"direction": direction, "place": place}


def _net(contract: object = "default") -> dict[str, Any]:
    return {
        "places": {"request": {}, "answer": {}, "alternative": {}, "work": {}},
        "ports": {"input": _port("in", "request"), "output": _port("out", "answer")},
        "transitions": {"Finish": {"in": ["request"], "out": "answer"}},
        "prove": {"claims": [{"contract": contract}]},
    }


@requires_open_net
def test_mixed_proofs_require_opt_in_and_keep_native_results_and_scopes() -> None:
    data = _net()
    data["prove"]["claims"].insert(0, {"place_bound": {"place": "answer", "bound": 1}})
    data["prove"]["options"] = {"initial_marking": {"request": 1}}
    node = PetriNet(name="n", **data)
    # The missing opt-in is refused before even an invalid ordinary verifier option is used.
    with pytest.raises(ValueError, match="include_contracts=True"):
        node.verify(not_a_verifier_option=True)
    ordinary, contract = node.verify(k=3, include_contracts=True, total_budget_ms=2_000)
    assert isinstance(ordinary.result, lp.VerificationResult) and ordinary.proven
    assert isinstance(contract.result, lp.OpenNetResult) and contract.proven
    assert ordinary.kind == "place_bound" and contract.kind == "contract"
    assert contract.result.route == "enumeration" and contract.result.graph_complete
    assert "exactly 1 onto {request}" in contract.scope
    assert "no ordered turn driver" in contract.scope
    assert not any(p.startswith("turn:") for p in contract.result.closed_marking)
    assert any("k has no effect" in note for note in contract.notes)
    for ordinary_model in (claim_spec, claim_options):
        with pytest.raises(TypeError, match="open-net model"):
            ordinary_model(node.blueprint, node.blueprint.proof.claims[1])


def test_contract_only_proofs_reject_ordinary_python_options() -> None:
    node = PetriNet(name="n", **_net())
    with pytest.raises(TypeError, match=r"ordinary claims.*verify_contract\(\)"):
        node.verify(include_contracts=True, total_budget_ms=2_000)
    with pytest.raises(TypeError, match=r"ordinary claims.*verify_contract\(\)"):
        verify_blueprint(node.blueprint, include_contracts=True, max_classes=0, smt=False)


@requires_open_net
@pytest.mark.parametrize(
    ("outputs", "found"), [("work", 0), ({"and": ["answer", "alternative", "work"]}, 2)]
)
def test_a_contract_finds_wrong_total_output_and_stranded_work(outputs: object, found: int) -> None:
    data = _net()
    data["ports"]["other"] = _port("out", "alternative")
    data["transitions"]["Finish"]["out"] = outputs
    result = verify_contract(parse_blueprint("n", data)).result
    assert result.is_violated() and result.route == "enumeration", result.report
    clause, stranded = result.violations
    assert clause.kind == "clause" and f"found {found}" in clause.detail
    assert stranded.kind == "stranded" and stranded.subject == "work"
    assert stranded.confirmed and stranded.markings[-1]["work"] == 1


@requires_open_net
def test_default_uses_blueprint_seeds_and_deduplicates_input_and_output_aliases() -> None:
    data = _net()
    data["places"]["turnPermit"] = {}
    data["ports"].update(requestAlias=_port("in", "request"), answerAlias=_port("out", "answer"))
    data["transitions"]["Finish"] = {
        "in": ["request", "turnPermit"],
        "out": {"and": ["answer", "turnPermit"]},
    }
    bp = parse_blueprint("n", data)
    native = (
        lp.OpenNetContract.builder()
        .initial_marking({"turnPermit": 1})
        .arrive(1, "request")
        .expect("exactly one output", 1, "answer")
        .rest("turnPermit")
        .build()
    )
    default = verify_contract(bp)
    direct = lp.verify_open_net(_built(untimed(bp.spec)), native)
    assert default.proven and direct.is_proven(), default.result.report
    assert default.result.verdict == direct.verdict
    assert default.result.class_count == direct.class_count
    assert default.result.closed_marking == direct.closed_marking
    assert default.scope.count("onto {request}") == 1
    assert "across {answer}" in default.scope and "Rest: turnPermit" in default.scope

    # A native contract without the blueprint's seed leaves this same net stranded.
    without_seed = (
        lp.OpenNetContract.builder().arrive(1, "request").expect("output", 1, "answer").build()
    )
    supplied = verify_contract(bp, without_seed, max_classes=20).result
    direct = lp.verify_open_net(_built(untimed(bp.spec)), without_seed, max_classes=20)
    assert supplied.is_violated() and direct.is_violated(), supplied.report
    assert supplied.closed_marking == direct.closed_marking
    assert "turnPermit" not in supplied.closed_marking
    assert [(v.kind, v.subject) for v in supplied.violations] == [
        (v.kind, v.subject) for v in direct.violations
    ]


@requires_open_net
def test_native_adapter_ignores_authored_contract_claims() -> None:
    data = _net({"expect": {"wrong": {"places": ["answer"], "min": 0, "max": 0}}})
    bp = parse_blueprint("n", data)
    assert verify_contract(bp).proven
    [authored] = verify_blueprint(bp, include_contracts=True)
    assert authored.violated


@pytest.mark.parametrize("arc", ["read", "inhibit"])
@pytest.mark.parametrize("declared", ["port", "env"])
def test_unseeded_external_dependency_needs_an_explicit_arrival(arc: str, declared: str) -> None:
    data = _net()
    data["places"]["permit"] = {}
    data["transitions"]["Finish"][arc] = ["permit"]
    if declared == "port":
        data["ports"]["permission"] = _port("in", "permit")
    else:
        data["env"] = ["permit"]
    with pytest.raises(BlueprintError, match=r"no inferred arrival or seed.*permit") as err:
        parse_blueprint("n", data)
    assert err.value.path == "prove.claims[0].contract.arrive"
    data["places"]["permit"] = {"seed": 1}
    parse_blueprint("n", data)  # a seeded external place is modeled, not left to the environment


@pytest.mark.parametrize(
    ("variant", "path", "message"),
    [
        ("in", ".arrive", "no consumed in-port"),
        ("out", ".expect", "no out-port"),
        ("seeded", ".expect", "seeded out-port"),
        ("inout", "", "both in and out port roles"),
        ("overlap", "", "both in and out port roles"),
    ],
)
def test_inference_refuses_absent_or_ambiguous_sides(variant: str, path: str, message: str) -> None:
    data = _net()
    if variant == "in":
        del data["ports"]["input"]
    elif variant == "out":
        del data["ports"]["output"]
    elif variant == "seeded":
        data["places"]["answer"] = {"seed": 1}
    elif variant == "inout":
        data["ports"]["input"]["direction"] = "inout"
    else:
        data["ports"]["output"] = _port("out", "request")
    with pytest.raises(BlueprintError, match=message) as err:
        parse_blueprint("n", data)
    assert err.value.path == "prove.claims[0].contract" + path


@requires_open_net
@pytest.mark.parametrize("signal", ["turnAbort", "turnFailed"])
def test_a_runner_end_signal_is_not_inferred_to_clear_stranding(signal: str) -> None:
    data = _net()
    data["places"][signal] = {}
    data["ports"]["end"] = _port("in", signal)
    data["transitions"] = {
        "Produce": {"in": ["request"], "out": {"and": ["answer", "work"]}},
        "AbortCleanup": {"in": [signal, "work"]},
    }
    [default] = verify_blueprint(parse_blueprint("n", data), include_contracts=True)
    assert default.violated and isinstance(default.result, lp.OpenNetResult), default.result.report
    assert [(v.kind, v.subject) for v in default.result.violations] == [("stranded", "work")]
    assert f"no arrivals on {signal}" in default.scope
    data["prove"]["claims"] = [
        {"contract": {"arrive": [{"places": [p], "min": 1, "max": 1} for p in ("request", signal)]}}
    ]
    [explicit] = verify_blueprint(parse_blueprint("n", data), include_contracts=True)
    assert explicit.proven, explicit.result.report
    assert f"onto {{{signal}}}" in explicit.scope


@requires_open_net
def test_each_arrival_group_chooses_one_place_and_explicit_sides_replace_defaults() -> None:
    data = _net(
        {
            "arrive": [{"places": ["request", "backup"], "min": 1, "max": 1}],
            "expect": {"answer": {"places": ["answer", "alternative"], "min": 1, "max": "inf"}},
        }
    )
    data["places"]["backup"] = {}
    data["ports"]["mixed"] = _port("inout", "backup")
    data["transitions"]["Recover"] = {"in": ["backup"], "out": "alternative"}
    [grouped] = verify_blueprint(parse_blueprint("n", data), include_contracts=True)
    assert grouped.proven, grouped.result.report
    assert "onto {request, backup}" in grouped.scope
    del data["transitions"]["Recover"]
    [missing] = verify_blueprint(parse_blueprint("n", data), include_contracts=True)
    assert missing.violated and isinstance(missing.result, lp.OpenNetResult), missing.result.report
    assert any(v.subject == "backup" for v in missing.result.violations)

    data["prove"]["claims"] = [{"contract": {"arrive": [], "expect": {}}}]
    [closed] = verify_blueprint(parse_blueprint("n", data), include_contracts=True)
    assert closed.proven and "Arrivals: none" in closed.scope
    assert "no count clauses" in closed.scope
    assert "no arrivals on request, backup" in closed.scope


@requires_open_net
@pytest.mark.parametrize(
    ("max_classes", "reason"), [(0, "was skipped"), (1, "did not close within 1")]
)
def test_incomplete_graph_without_smt_stays_unknown(max_classes: int, reason: str) -> None:
    [proof] = verify_blueprint(
        parse_blueprint("n", _net({"max_classes": max_classes, "smt": False})),
        include_contracts=True,
    )
    result = proof.result
    assert isinstance(result, lp.OpenNetResult) and result.verdict == "unknown"
    assert not result.graph_complete and result.route == "enumeration"
    assert result.reason and reason in result.reason and "SMT route is disabled" in result.reason


@requires_open_net
@requires_z3
def test_incomplete_graph_can_hand_off_to_smt() -> None:
    proof = verify_contract(parse_blueprint("n", _net()), max_classes=1)
    assert proof.proven and proof.result.route == "smt", proof.result.report
    assert not proof.result.graph_complete


@requires_open_net
def test_on_load_needs_a_proven_contract() -> None:
    data = _net()
    data["prove"]["on_load"] = True
    node = PetriNet(name="n", **data)
    assert node.verify(include_contracts=True)[0].proven
    data["prove"]["claims"] = [{"contract": {"max_classes": 0, "smt": False}}]
    with pytest.raises(BlueprintError, match=r"claims not proven: .*unknown"):
        PetriNet(name="n", **data)
    data["prove"]["claims"] = [{"contract": "default"}]
    data["transitions"]["Finish"].pop("out")
    with pytest.raises(BlueprintError, match=r"claims not proven: .*violated"):
        PetriNet(name="n", **data)


def test_missing_native_feature_does_not_prevent_parsing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(lp, "HAS_Z3", False)
    bp = parse_blueprint("n", _net())
    with pytest.raises(BlueprintError, match="requires the libpetri Z3 feature") as err:
        verify_blueprint(bp, include_contracts=True)
    assert err.value.path == "prove.claims[0].contract"


def _name_net() -> dict[str, Any]:
    data = _net()
    data["places"].update(a={"type": "str"}, b={"type": "str"})
    data["transitions"] = {
        "Fork": {"in": ["request"], "out": {"and": ["a", "b"]}, "mint": ["a", "b"]},
        "Finish": {"in": ["a", "b"], "match": {"a": "self", "b": "self"}, "out": "answer"},
    }
    return data


@requires_open_net
@requires_z3
def test_two_fresh_mints_do_not_satisfy_a_join_in_a_contract() -> None:
    data = _name_net()
    good = verify_contract(parse_blueprint("n", data))
    assert good.proven and good.result.route == "smt", good.result.report
    data["places"]["request2"] = {}
    data["ports"]["input2"] = _port("in", "request2")
    data["transitions"]["Fork"] = {"in": ["request"], "out": "a", "mint": ["a"]}
    data["transitions"]["Other"] = {"in": ["request2"], "out": "b", "mint": ["b"]}
    broken = verify_contract(parse_blueprint("n", data))
    assert broken.violated and broken.result.route == "smt", broken.result.report
    assert any(v.kind == "clause" for v in broken.result.violations)


@requires_open_net
def test_a_native_contract_cannot_add_an_unchecked_join_to_a_match_blueprint() -> None:
    data = _name_net()
    data["places"]["gate"] = {}
    data["transitions"]["Finish"]["in"].append("gate")  # only the environment join could fire
    bp = parse_blueprint("n", data)
    a, b, answer = (lp.Place(p) for p in ("a", "b", "answer"))
    external = (
        lp.Transition("external_answer")
        .input(lp.one(a))
        .input(lp.one(b))
        .output(lp.out(answer))
        .match_spec(lp.match_spec([(a, lambda _: "not the minted name"), (b, lambda value: value)]))
        .action(lambda ctx: ctx.output("answer", None))
        .build()
    )
    supplied = (
        lp.OpenNetContract.builder()
        .arrive(1, "request")
        .expect("answer", 1, "answer")
        .environment(external)
        .build()
    )
    with pytest.raises(BlueprintError, match="unchecked environment joins") as err:
        verify_contract(bp, supplied)
    assert err.value.path == "contract"
    assert err.value.hint and "YAML contract claim" in err.value.hint


@requires_open_net
def test_contract_refuses_unsupported_carriers_and_unchecked_writers() -> None:
    data = _name_net()
    data["places"]["hop"] = {"type": "str"}
    data["transitions"]["Fork"].update(out={"and": ["hop", "b"]}, mint=["hop", "b"])
    data["transitions"]["Forward"] = {"in": ["hop"], "out": "a"}
    with pytest.raises(BlueprintError, match=r"carrier places.*hop"):
        verify_contract(parse_blueprint("n", data))

    broken = _name_net()
    broken["transitions"]["WriteUnkeyed"] = {"in": ["request"], "node": "unkeyed", "out": "b"}
    nodes = {"unkeyed": FunctionNode(name="unkeyed", func=lambda: "not-minted")}
    bp = parse_blueprint("n", broken, nodes=nodes)
    with pytest.raises(BlueprintError, match=r"unchecked name writer 'WriteUnkeyed' on 'b'"):
        verify_contract(bp)
