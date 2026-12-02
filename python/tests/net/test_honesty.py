"""The guards that keep a ``prove:`` verdict honest, and verdicts known by hand.

Each net here is small enough to check by hand, and each claim is asserted both
ways: the net that holds it is proven, a one-line change makes it violated.
"""

from __future__ import annotations

import copy
from typing import Any

import pytest

from adk_libpetri.net import BlueprintError, parse_blueprint
from adk_libpetri.net.proofs import verify_blueprint
from support.smt_proofs import requires_z3


def net(claims: list[Any], options: dict[str, Any] | None = None, **places: Any) -> Any:
    """``Start`` answers each turn and marks ``x``, a place nothing takes."""
    data: dict[str, Any] = {
        "places": {"x": {}, **places},
        "transitions": {
            "Start": {"in": ["userIn"], "out": {"and": ["eventOut", "x"]}, "action": "emit"}
        },
        "prove": {"claims": claims, **({"options": options} if options else {})},
    }
    return parse_blueprint("n", data)


def verdicts(bp: Any, k: int | None = None) -> list[str]:
    return [p.result.verdict for p in verify_blueprint(bp, k)]


# -- vacuity -------------------------------------------------------------------


@pytest.mark.parametrize("arrivals", [0, [0, 0]])
def test_an_environment_where_nothing_arrives_is_a_load_error(arrivals: Any) -> None:
    options = {"environment": {"userIn": {"arrivals": arrivals}}}
    with pytest.raises(BlueprintError) as err:
        net(["deadlock_free"], options)
    assert "prove.options.environment.userIn.arrivals" in err.value.path


def test_an_environment_place_closed_with_no_token_is_a_load_error() -> None:
    with pytest.raises(BlueprintError) as err:
        net(["deadlock_free"], {"initial_marking": {"userIn": 0}})
    assert err.value.path == "prove.options.initial_marking"
    assert "vacuously" in str(err.value)
    assert "seed userIn with at least 1" in (err.value.hint or "")


def test_k_below_one_is_refused() -> None:
    with pytest.raises(ValueError, match="k must be at least 1"):
        verify_blueprint(net(["deadlock_free"]), 0)


@pytest.mark.parametrize("semantics", ["conflict", 1])
def test_conflict_priority_is_refused(semantics: str | int) -> None:
    with pytest.raises(TypeError, match="priority_semantics"):
        verify_blueprint(net(["deadlock_free"]), priority_semantics=semantics)


@requires_z3
@pytest.mark.parametrize("semantics", ["none", 0])
def test_the_default_priority_semantics_verifies(semantics: str | int) -> None:
    bp = net(["deadlock_free"])
    [p] = verify_blueprint(bp, priority_semantics=semantics)
    assert [p.result.verdict] == verdicts(bp), p.result


# -- verdicts known by hand ------------------------------------------------------


@requires_z3
def test_a_safety_claim_proven_for_one_turn_is_violated_over_two() -> None:
    # x gains a token every turn and nothing takes it.
    bp = net([{"place_bound": {"place": "x", "bound": 1}}])
    assert verdicts(bp) == ["proven"]
    assert verdicts(bp, 2) == ["violated"]
    [p] = verify_blueprint(bp)
    assert p.scope == "the first turn only", p.scope


@requires_z3
def test_an_initial_marking_can_break_a_bound() -> None:
    claim = {"place_bound": {"place": "x", "bound": 1}}
    assert verdicts(net([claim])) == ["proven"]
    assert verdicts(net([claim], {"initial_marking": {"x": 1}})) == ["violated"]


@requires_z3
def test_mutual_exclusion_both_ways() -> None:
    # Start marks a and b together; a handover keeps them apart.
    claim = {"mutual_exclusion": ["a", "b"]}
    data = {
        "places": {"a": {}, "b": {}},
        "transitions": {
            "Start": {"in": ["userIn"], "out": {"and": ["eventOut", "a", "b"]}, "action": "emit"},
        },
        "prove": {"claims": [claim]},
    }
    assert verdicts(parse_blueprint("n", data)) == ["violated"]
    apart = copy.deepcopy(data)
    apart["transitions"] = {
        "Start": {"in": ["userIn"], "out": {"and": ["eventOut", "a"]}, "action": "emit"},
        "Hand": {"in": ["a"], "out": "b"},
    }
    assert verdicts(parse_blueprint("n", apart)) == ["proven"]


@requires_z3
def test_sinks_when_excuses_a_token_only_once_its_marker_is_marked() -> None:
    # idle rests once won is marked: deadlock_free needs sinks_when to excuse it.
    data = {
        "places": {"won": {}, "idle": {}},
        "transitions": {
            "Start": {
                "in": ["userIn"],
                "out": {"and": ["eventOut", "won", "idle"]},
                "reset": ["won", "idle"],
                "action": "emit",
            },
        },
        "prove": {"options": {"sinks": ["eventOut", "won"]}, "claims": ["deadlock_free"]},
    }
    assert verdicts(parse_blueprint("n", data)) == ["violated"]
    data["prove"]["options"]["sinks_when"] = {"won": ["idle"]}
    assert verdicts(parse_blueprint("n", data)) == ["proven"]


@requires_z3
def test_a_claims_own_options_change_its_verdict() -> None:
    # x rests after each turn: with the shared sinks deadlock_free fails, with the
    # claim's own sinks (x among them) it holds.
    bp = net(
        [
            {"label": "shared", "deadlock_free": None},
            {"label": "own", "deadlock_free": None, "options": {"sinks": ["eventOut", "x"]}},
        ],
        {"sinks": ["eventOut"]},
    )
    assert verdicts(bp) == ["violated", "proven"]
