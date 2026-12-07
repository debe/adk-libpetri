"""``schema.json``: every sample blueprint validates, broken ones do not, it tracks the loader."""

from __future__ import annotations

import json
from importlib import resources
from pathlib import Path
from typing import Any

import pytest
import yaml
from jsonschema import Draft202012Validator

from adk_libpetri.net import BlueprintError, parse_blueprint
from adk_libpetri.net import blueprint as B
from adk_libpetri.net.node import _DERIVED, PetriNet

from .conftest import BLUEPRINTS

SCHEMA: dict[str, Any] = json.loads(
    resources.files("adk_libpetri.net").joinpath("schema.json").read_text(encoding="utf-8")
)
VALIDATOR = Draft202012Validator(SCHEMA)
TESTS = Path(__file__).parents[1]
PATTERN_YAML = TESTS / "demos" / "patterns" / "yaml"


def _samples() -> list[Path]:
    paths = sorted(BLUEPRINTS.rglob("*.yaml")) + sorted(PATTERN_YAML.rglob("*.yaml"))
    return [
        p
        for p in paths
        if (yaml.safe_load(p.read_text()) or {}).get("agent_class") == "adk_libpetri.net.PetriNet"
    ]


SAMPLES = _samples()


def errors(data: Any) -> list[str]:
    return [
        f"{'/'.join(map(str, e.absolute_path))}: {e.message}" for e in VALIDATOR.iter_errors(data)
    ]


def test_the_schema_is_a_valid_draft_2020_12_schema() -> None:
    Draft202012Validator.check_schema(SCHEMA)


def test_there_are_samples() -> None:
    assert len(SAMPLES) >= 10


@pytest.mark.parametrize("path", SAMPLES, ids=lambda p: str(p.relative_to(TESTS)))
def test_every_sample_blueprint_validates(path: Path) -> None:
    assert not errors(yaml.safe_load(path.read_text())), errors(yaml.safe_load(path.read_text()))


MINIMAL = {
    "agent_class": "adk_libpetri.net.PetriNet",
    "name": "n",
    "transitions": {"N_Emit": {"in": ["userIn"], "out": "eventOut", "action": "emit"}},
}


def broken(**changes: Any) -> dict[str, Any]:
    data = json.loads(json.dumps(MINIMAL))
    for path, value in changes.items():
        *parents, last = path.split("__")
        d = data
        for k in parents:
            d = d.setdefault(k, {})
        d[last] = value
    return data


def test_the_minimal_net_validates() -> None:
    assert not errors(MINIMAL)


TWO = {"userIn": "self", "eventOut": "self"}
"""A match the schema accepts: it cannot tell inputs from outputs."""

BROKEN = [
    pytest.param(broken(transitons={}), id="unknown top-level key"),
    pytest.param(broken(args={}), id="args"),
    pytest.param(broken(agent_class="LlmAgent"), id="other agent_class"),
    pytest.param(broken(nodes=["x.yaml"]), id="bare string node ref"),
    pytest.param(broken(nodes=[{"agent_class": "LlmAgent", "name": "x"}]), id="bare inline node"),
    pytest.param(broken(transitions__N_Emit__inn=["userIn"]), id="unknown transition key"),
    pytest.param(broken(blueprint_version=2), id="unknown blueprint version"),
    pytest.param(broken(transitions__N_Emit__node="x"), id="node and action"),
    pytest.param(broken(transitions__N_Emit__action="shout"), id="unknown action"),
    pytest.param(
        broken(transitions__N_Emit__in=[{"place": "userIn", "count": 2, "all": True}]),
        id="two arc forms",
    ),
    pytest.param(broken(transitions__N_Emit__out={"xor": ["eventOut"]}), id="one-branch xor"),
    pytest.param(
        broken(transitions__N_Emit__out={"and": ["a"], "xor": ["b", "c"]}), id="and plus xor"
    ),
    pytest.param(
        broken(transitions__N_Emit__out={"timeout": 5, "child": {"xor": ["a", "b"]}}),
        id="xor under timeout",
    ),
    pytest.param(broken(transitions__N_Emit__timing={"delay": 5}), id="unknown timing"),
    pytest.param(broken(transitions__N_Emit__priority="high"), id="priority not int"),
    pytest.param(broken(transitions__N_Emit__match={"userIn": "self"}), id="match of one place"),
    pytest.param(broken(transitions__N_Emit__relay={"eventOut": "self"}), id="relay, no match"),
    pytest.param(broken(transitions__N_Emit__mint=[]), id="empty mint"),
    pytest.param(
        broken(transitions__N_Emit__match=TWO, transitions__N_Emit__relay={}), id="empty relay"
    ),
    pytest.param(
        broken(transitions__N_Emit__match={**TWO, "userIn": 5}), id="match value not a path"
    ),
    pytest.param(broken(transitions__N_Emit__mint=[5]), id="mint item not a string"),
    pytest.param(broken(places={"a/b": {}}), id="slash in place name"),
    pytest.param(broken(places={"args": {}}), id="place named args"),
    pytest.param(
        broken(transitions__N_Emit__out={"xor": {"args": "eventOut", "b": "eventOut"}}),
        id="route label args",
    ),
    pytest.param(broken(places={"p": {"type": "str", "seeds": 1}}), id="unknown place key"),
    pytest.param(broken(ports={"userIn": {"place": "userIn"}}), id="port without direction"),
    pytest.param(broken(subnets={"s": {"net": "a", "stock": "router"}}), id="subnet net and stock"),
    pytest.param(broken(subnets={"s": {"net": "a", "from": "b"}}), id="from on a net subnet"),
    pytest.param(broken(subnets={"s": {"stock": "planner"}}), id="unknown stock"),
    pytest.param(broken(prove={"claims": ["deadlock-free"]}), id="misspelt claim"),
    pytest.param(
        broken(prove={"claims": [{"place_bound": {"place": "p"}}]}), id="place_bound no bound"
    ),
    pytest.param(broken(prove={"claims": [{"mutual_exclusion": ["p"]}]}), id="mutex of one place"),
    pytest.param(
        broken(prove={"claims": [{"joined_or_dead_lettered": ["p"]}]}), id="jodl of a list"
    ),
    pytest.param(
        broken(prove={"claims": [{"deadlock_free": None, "place_bound": {}}]}),
        id="two claim kinds",
    ),
    pytest.param(
        broken(prove={"options": {"environment": {"userIn": {"arrival": 1}}}}),
        id="unknown environment mode",
    ),
    pytest.param(
        broken(prove={"options": {"environment": {"userIn": {"arrivals": 0}}}}),
        id="no arrivals",
    ),
    pytest.param(
        broken(prove={"options": {"environment": {"userIn": {"arrivals": [0, 0]}}}}),
        id="no arrivals in a range",
    ),
    pytest.param(broken(prove={"options": {"sink": ["eventOut"]}}), id="unknown option"),
    pytest.param(broken(prove={"options": {"budget_places": []}}), id="empty budget_places"),
    pytest.param(
        broken(prove={"options": {"budget_places": ["eventOut", "eventOut"]}}),
        id="budget place twice",
    ),
    pytest.param(broken(prove={"options": {"nu_max_classes": 0}}), id="class limit zero"),
    pytest.param(
        broken(prove={"options": {"enumeration_max_classes": True}}), id="class limit a bool"
    ),
    pytest.param(broken(prove={"onload": True}), id="unknown prove key"),
]
"""Rejected by the schema; every one past the first five is also a loader error."""


@pytest.mark.parametrize("data", BROKEN)
def test_a_broken_blueprint_does_not_validate(data: dict[str, Any]) -> None:
    assert errors(data)


@pytest.mark.parametrize("data", BROKEN[5:])
def test_the_loader_rejects_what_the_schema_rejects(data: dict[str, Any]) -> None:
    body = {k: v for k, v in data.items() if k not in ("agent_class", "name")}
    with pytest.raises(BlueprintError):
        parse_blueprint("n", body)


STR = {"type": "str"}
ACCEPTED = [
    pytest.param(
        {
            "in": ["s", "t"],
            "match": {"s": "self", "t": "self"},
            "out": "u",
            "relay": {"u": "self"},
        },
        id="relay",
    ),
    pytest.param({"in": ["s"], "out": "u", "mint": "u"}, id="mint as one string"),
]
"""Transition forms no sample blueprint uses: the schema and the loader both accept them."""


@pytest.mark.parametrize("decl", ACCEPTED)
def test_the_schema_and_the_loader_accept_each_name_form(decl: dict[str, Any]) -> None:
    body = {"places": {"s": STR, "t": STR, "u": STR}, "transitions": {"T_A": decl}}
    assert not errors({**MINIMAL, **body}), errors({**MINIMAL, **body})
    parse_blueprint("n", body)


def test_the_schema_and_the_loader_accept_budget_places() -> None:
    # No sample blueprint uses budget_places, so its accepted form is checked here.
    data = {**MINIMAL, "prove": {"options": {"budget_places": ["eventOut"]}}}
    assert not errors(data), errors(data)
    body = {k: v for k, v in data.items() if k not in ("agent_class", "name")}
    assert parse_blueprint("n", body).proof.options.budget_places == ("eventOut",)


def test_the_schema_and_the_loader_accept_class_limits() -> None:
    limits = {"nu_max_classes": 1_000_000, "enumeration_max_classes": 3_000_000}
    data = {**MINIMAL, "prove": {"options": limits}}
    assert not errors(data), errors(data)
    body = {k: v for k, v in data.items() if k not in ("agent_class", "name")}
    options = parse_blueprint("n", body).proof.options
    assert (options.nu_max_classes, options.enumeration_max_classes) == (1_000_000, 3_000_000)


@pytest.mark.parametrize(
    ("changes", "key", "message", "schema_rejects"),
    [
        ({"places": "eventOut"}, ".places", "list of distinct places", True),
        ({"places": []}, ".places", "nonempty list", True),
        ({"places": ["eventOut", "eventOut"]}, ".places[1]", "duplicate place", True),
        ({"places": ["eventOu"]}, ".places[0]", "unknown place", False),
        ({"min": True}, ".min", "expected an integer", True),
        ({"min": 1.0}, ".min", "expected an integer", False),
        ({"min": -1}, ".min", "integer >= 0", True),
        ({"min": 2**63}, ".min", "integer <=", True),
        ({"max": 2**63}, ".max", "integer <=", True),
        ({"max": "infinity"}, ".max", "expected an integer", True),
        ({"max": float("inf")}, ".max", r"not \.inf", True),
        ({"min": 2}, ".max", "max must be at least min", False),
        ({"min": 0, "max": "inf"}, "", "does not constrain", False),
        ({"waived_by": ["halt"]}, ".waived_by[0]", "unknown place", False),
        ({"waived_by": ["userIn", "userIn"]}, ".waived_by[1]", "duplicate place", True),
    ],
    ids=[
        "bare",
        "empty",
        "duplicate",
        "unknown",
        "bool",
        "float",
        "negative",
        "min-abi",
        "max-abi",
        "bad-inf",
        "yaml-float-inf",
        "reversed",
        "trivial",
        "unknown-waiver",
        "duplicate-waiver",
    ],
)
def test_quiescent_count_bounds_and_places(
    changes: dict[str, Any], key: str, message: str, schema_rejects: bool
) -> None:
    count = {"places": ["eventOut"], "min": 1, "max": 1, **changes}
    data = {**MINIMAL, "prove": {"claims": [{"quiescent_count": count}]}}
    assert bool(errors(data)) == schema_rejects
    body = {k: v for k, v in data.items() if k not in ("agent_class", "name")}
    with pytest.raises(BlueprintError, match=message) as exc:
        parse_blueprint("n", body)
    assert exc.value.path == "prove.claims[0].quiescent_count" + key


def test_quiescent_count_requires_all_three_fields() -> None:
    data = {**MINIMAL, "prove": {"claims": [{"quiescent_count": {}}]}}
    assert errors(data)
    body = {k: v for k, v in data.items() if k not in ("agent_class", "name")}
    with pytest.raises(BlueprintError, match="write quiescent_count") as exc:
        parse_blueprint("n", body)
    assert exc.value.path == "prove.claims[0].quiescent_count"


def test_quiescent_count_accepts_inf_and_the_abi_limit() -> None:
    count = {"places": ["eventOut"], "min": 2**63 - 1, "max": "inf", "waived_by": []}
    data = {**MINIMAL, "prove": {"claims": [{"quiescent_count": count}]}}
    assert not errors(data)
    body = {k: v for k, v in data.items() if k not in ("agent_class", "name")}
    [claim] = parse_blueprint("n", body).proof.claims
    assert isinstance(claim, B.Claim)
    assert claim.count_range == (2**63 - 1, None)
    count["max"] = 2**63 - 1
    assert not errors(data)
    [claim] = parse_blueprint("n", body).proof.claims
    assert isinstance(claim, B.Claim)
    assert claim.count_range == (2**63 - 1, 2**63 - 1)


@pytest.mark.parametrize("kind", ["terminates_at_sink", "name_aligned", "quiescent_name_aligned"])
@pytest.mark.parametrize("places", [[], "eventOut", ["eventOut", "eventOut"]])
def test_sink_and_alignment_need_nonempty_distinct_lists(kind: str, places: object) -> None:
    data = {**MINIMAL, "prove": {"claims": [{kind: places}]}}
    assert errors(data)
    body = {k: v for k, v in data.items() if k not in ("agent_class", "name")}
    with pytest.raises(BlueprintError) as err:
        parse_blueprint("n", body)
    assert err.value.path.startswith(f"prove.claims[0].{kind}")


@pytest.mark.parametrize("options", [{"sinks": []}, {"sinks_when": {}}])
def test_sink_claim_rejects_its_own_deadlock_options(options: dict[str, object]) -> None:
    claim = {"terminates_at_sink": ["eventOut"], "options": options}
    data = {**MINIMAL, "prove": {"claims": [claim]}}
    assert errors(data)
    body = {k: v for k, v in data.items() if k not in ("agent_class", "name")}
    with pytest.raises(BlueprintError, match="uses only the places named in the claim") as err:
        parse_blueprint("n", body)
    assert err.value.path == "prove.claims[0].options"


def test_the_schema_names_every_key_the_loader_accepts() -> None:
    props = SCHEMA["properties"]
    defs = SCHEMA["$defs"]
    # A derived field (graph) is one the loader rejects.
    assert (set(PetriNet.model_fields) - set(_DERIVED)) | {"agent_class"} == set(props)
    assert set(B.TOP_KEYS) <= set(props)
    assert set(B._TRANSITION_KEYS) == set(defs["transition"]["properties"])
    assert set(B._OPTION_KEYS) == set(defs["proofOptions"]["properties"])
    assert set(B._STOCK) == set(defs["subnet"]["properties"]["stock"]["enum"])
    kinds = {next(iter(c["required"])) for c in defs["claim"]["oneOf"] if "required" in c}
    assert kinds == set(B._CLAIMS)
    type_doc = defs["placeDecl"]["oneOf"][1]["properties"]["type"]["description"]
    assert all(alias in type_doc for alias in B.TYPE_ALIASES)
    places_doc = props["places"]["description"]
    assert all(name in places_doc for name in B.CATALOG)


def _body(data: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in data.items() if k not in ("agent_class", "name")}


ARRIVE = {"places": ["userIn"], "min": 0, "max": 1}
EXPECT = {"places": ["eventOut"], "min": 1, "max": 1}


@pytest.mark.parametrize(
    ("contract", "arrive", "expect", "max_classes", "smt"),
    [
        ("default", None, None, None, None),
        ({}, None, None, None, None),
        ({"arrive": [], "expect": {}}, (), (), None, None),
        ({"arrive": [ARRIVE]}, ((("userIn",), 0, 1),), None, None, None),
        (
            {
                "arrive": [{"places": ["userIn", "eventOut"], "min": 1, "max": 2}],
                "expect": {"answer": {**EXPECT, "max": "inf"}, "left": {**EXPECT, "min": 0}},
                "max_classes": 0,
                "smt": False,
            },
            ((("userIn", "eventOut"), 1, 2),),
            (("answer", ("eventOut",), 1, None), ("left", ("eventOut",), 0, 1)),
            0,
            False,
        ),
    ],
    ids=["default", "empty-mapping", "explicitly-none", "arrive-only", "full"],
)
def test_contract_claim_shapes(
    contract: Any,
    arrive: Any,
    expect: Any,
    max_classes: int | None,
    smt: bool | None,
) -> None:
    data = {**MINIMAL, "prove": {"claims": ["deadlock_free", {"contract": contract}]}}
    assert not errors(data), errors(data)
    plan = parse_blueprint("n", _body(data)).proof
    claim = plan.claims[1]
    assert claim == B.ContractClaim("contract", arrive, expect, max_classes, smt)
    assert claim.kind == "contract"


@pytest.mark.parametrize(
    ("contract", "key", "message", "schema_rejects"),
    [
        (None, "", "default or a mapping", True),
        ("defaults", "", "default or a mapping", True),
        ({"rest": ["eventOut"]}, ".rest", "unknown key", True),
        ({"terminal": {}}, ".terminal", "unknown key", True),
        ({"options": {}}, ".options", "unknown key", True),
        ({"arrive": {}}, ".arrive", "list of", True),
        ({"arrive": [{"places": ["userIn"], "min": 0}]}, ".arrive[0]", "write an arrival", True),
        ({"arrive": [{**ARRIVE, "max": "inf"}]}, ".arrive[0].max", "finite", True),
        ({"arrive": [{**ARRIVE, "max": float("inf")}]}, ".arrive[0].max", "finite", True),
        ({"arrive": [{**ARRIVE, "max": 0}]}, ".arrive[0].max", "at least 1", True),
        ({"arrive": [{**ARRIVE, "min": 2}]}, ".arrive[0].max", "at least min", False),
        ({"arrive": [{**ARRIVE, "min": True}]}, ".arrive[0].min", "expected an integer", True),
        ({"arrive": [{**ARRIVE, "max": 1.0}]}, ".arrive[0].max", "expected an integer", False),
        ({"arrive": [{**ARRIVE, "max": 2**63}]}, ".arrive[0].max", "integer <=", True),
        ({"arrive": [{**ARRIVE, "places": []}]}, ".arrive[0].places", "nonempty list", True),
        (
            {"arrive": [{**ARRIVE, "places": ["userIn", "userIn"]}]},
            ".arrive[0].places[1]",
            "duplicate place",
            True,
        ),
        ({"arrive": [{**ARRIVE, "places": ["usrIn"]}]}, ".arrive[0].places[0]", "unknown", False),
        ({"expect": []}, ".expect", "maps labels", True),
        ({"expect": {"": EXPECT}}, ".expect.", "non-empty string", True),
        ({"expect": {1: EXPECT}}, ".expect.1", "non-empty string", False),
        ({"expect": {"a": {"places": ["eventOut"]}}}, ".expect.a", "write an expectation", True),
        ({"expect": {"a": {**EXPECT, "min": 2}}}, ".expect.a.max", "at least min", False),
        ({"expect": {"a": {**EXPECT, "max": float("inf")}}}, ".expect.a.max", r"not \.inf", True),
        ({"expect": {"a": {**EXPECT, "excused": []}}}, ".expect.a.excused", "unknown key", True),
        ({"max_classes": -1}, ".max_classes", "integer >= 0", True),
        ({"max_classes": True}, ".max_classes", "expected an integer", True),
        ({"smt": "yes"}, ".smt", "true or false", True),
        ({"smt": 1}, ".smt", "true or false", True),
    ],
)
def test_contract_claim_rejections(
    contract: Any, key: str, message: str, schema_rejects: bool
) -> None:
    data = {**MINIMAL, "prove": {"claims": [{"contract": contract}]}}
    assert bool(errors(data)) == schema_rejects
    with pytest.raises(BlueprintError, match=message) as exc:
        parse_blueprint("n", _body(data))
    assert exc.value.path == "prove.claims[0].contract" + key


@pytest.mark.parametrize("options", [{}, {"assume_atomic_firing": True}])
def test_a_contract_claim_takes_no_options_even_empty(options: dict[str, Any]) -> None:
    data = {**MINIMAL, "prove": {"claims": [{"contract": "default", "options": options}]}}
    assert errors(data)
    with pytest.raises(BlueprintError, match="takes no options") as exc:
        parse_blueprint("n", _body(data))
    assert exc.value.path == "prove.claims[0].options"


def test_shared_options_need_an_ordinary_claim() -> None:
    prove: dict[str, Any] = {"options": {"assume_atomic_firing": True}}
    data = {**MINIMAL, "prove": {**prove, "claims": [{"contract": "default"}]}}
    assert not errors(data)  # the shared-option rule is enforced by the loader
    with pytest.raises(BlueprintError, match="every claim here is a contract") as exc:
        parse_blueprint("n", _body(data))
    assert exc.value.path == "prove.options"
    data["prove"]["options"] = {}
    parse_blueprint("n", _body(data))
    data["prove"] = {**prove, "claims": [{"contract": "default"}, "deadlock_free"]}
    assert parse_blueprint("n", _body(data)).proof.options.assume_atomic_firing is True


def test_ordinary_option_checks_still_apply_in_mixed_claims() -> None:
    # The shared marking closes userIn: an ordinary claim's run would be vacuous, so it is a
    # load error at that claim; the contract owns its own initial marking and is not checked.
    closed = {"initial_marking": {"userIn": 0}}
    claims: list[Any] = [{"contract": "default"}, "deadlock_free"]
    data = {**MINIMAL, "prove": {"options": closed, "claims": claims}}
    with pytest.raises(BlueprintError, match="closes the environment place") as exc:
        parse_blueprint("n", _body(data))
    assert exc.value.path == "prove.options.initial_marking"
    own = [{"contract": "default"}, {"deadlock_free": None, "options": closed}]
    data["prove"] = {"claims": own}
    with pytest.raises(BlueprintError, match="closes the environment place") as exc:
        parse_blueprint("n", _body(data))
    assert exc.value.path == "prove.claims[1].options.initial_marking"
