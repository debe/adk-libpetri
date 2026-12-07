"""Counts at rest cover a whole success run, not each turn boundary or every state."""

from __future__ import annotations

import io
import json
from pathlib import Path

import pytest
import yaml

from adk_libpetri.cli import main
from adk_libpetri.net import parse_blueprint, verify_blueprint
from adk_libpetri.net import proofs as proof_model
from adk_libpetri.net.counterexample import steps, violation
from adk_libpetri.net.report import verify_file
from support.smt_proofs import requires_z3

NET = """\
agent_class: adk_libpetri.net.PetriNet
name: accounting
places: {result: {}, "env:result": {}, alternate: {}, halt: {}, turnAbort: {}, turnFailed: {}}
transitions:
  Account_Finish: {in: [userIn], out: {and: [eventOut, result]}, action: emit}
  Account_Abort: {in: [turnAbort], reset: [userIn]}
  Account_Fail: {in: [turnFailed], reset: [userIn]}
prove:
  claims:
    - quiescent_count: {places: [result, alternate, "env:result"], min: 1, max: 1}
      label: one result
    - place_bound: {place: eventOut, bound: 1}
"""


def _write(
    path: Path, *, outputs: tuple[str, ...] = ("result",), release: bool = False, **bounds: object
) -> Path:
    data = yaml.safe_load(NET)
    if release:
        data["places"]["released"] = {}
        data["turn"] = {"release": "released"}
        outputs += ("released",)
    data["transitions"]["Account_Finish"]["out"] = {"and": ["eventOut", *outputs]}
    data["prove"]["claims"][0]["quiescent_count"].update(bounds)
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


@pytest.mark.parametrize("release", [False, True], ids=["answer-gated", "release-gated"])
def test_count_proves_one_result_but_is_cumulative_over_two_turns(
    tmp_path: Path, release: bool
) -> None:
    path = _write(tmp_path / "accounting.yaml", release=release)
    one, _ = verify_file(str(path)).claims
    assert one.verdict == "proven", one
    assert one.scope.startswith("the first turn only; at rest of the whole modeled run")
    assert "does not prove rest is reached" in one.scope

    two, _ = verify_file(str(path), k=2).claims
    assert two.verdict == "violated", two
    rest = steps(two)[-1]
    assert rest.marking["result"] == 2
    if release:
        assert rest.marking["eventOut"] == 2 and "turn:answered" not in rest.marking
        assert "turn:next moves earlier answers" not in two.scope
    else:
        assert rest.marking["eventOut"] == rest.marking["turn:answered"] == 1
        assert "turn:next moves earlier answers to turn:answered, outside eventOut" in two.scope
    assert "earlier turn boundaries are not checked independently" in two.scope
    assert "leftover tokens can count" in two.scope


@pytest.mark.parametrize(
    ("outputs", "count"), [((), 0), (("result", "alternate"), 2), (("env:result", "alternate"), 2)]
)
def test_count_witness_replays_the_offending_rest_marking(
    tmp_path: Path, outputs: tuple[str, ...], count: int
) -> None:
    path = _write(tmp_path / "accounting.yaml", outputs=outputs)
    claim, _ = verify_file(str(path)).claims
    assert claim.verdict == "violated", claim
    assert claim.fires == ("Account_Finish",)
    initial, rest = steps(claim)
    assert initial.marking == {"userIn": 1}
    assert rest.marking == {"eventOut": 1, **dict.fromkeys(outputs, 1)}
    assert rest.bad == frozenset(outputs)  # missing results are not highlighted as tokens
    assert f"at rest: {count} token(s)" in violation(claim, rest)
    assert "expected 1..1" in violation(claim, rest)


@pytest.mark.parametrize(
    ("outputs", "bounds", "verdict"),
    [
        (("halt",), {"waived_by": ["halt"]}, "proven"),
        ((), {"waived_by": ["halt"]}, "violated"),
        (("result", "alternate", "halt"), {"waived_by": ["halt"]}, "violated"),
        (("result", "alternate"), {"max": "inf"}, "proven"),
        ((), {"max": "inf"}, "violated"),
    ],
)
def test_a_waiver_only_excuses_a_shortfall_and_inf_only_removes_the_upper_bound(
    tmp_path: Path, outputs: tuple[str, ...], bounds: dict[str, object], verdict: str
) -> None:
    path = _write(tmp_path / "accounting.yaml", outputs=outputs, **bounds)
    claim, _ = verify_file(str(path)).claims
    assert claim.verdict == verdict, claim
    if "halt" in outputs and verdict == "violated":
        assert steps(claim)[-1].marking["halt"] == 1


def test_count_does_not_take_the_dormant_safety_session_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(proof_model, "SESSION_PROOFS", True)
    data = yaml.safe_load(NET)
    bp = parse_blueprint(data.pop("name"), {k: v for k, v in data.items() if k != "agent_class"})
    one, _ = verify_blueprint(bp)
    assert one.proven, one.result.report
    assert one.scope.startswith("the first turn only")


@requires_z3
@pytest.mark.parametrize("mode", ["always", {"bounded": 1}])
def test_vacuity_note_survives_cli_and_json(tmp_path: Path, mode: object) -> None:
    data = yaml.safe_load(NET)
    data["prove"]["options"] = {"environment": {"userIn": mode}}
    data["prove"]["claims"].pop()  # the independent safety claim is not the one under test
    path = tmp_path / "accounting.yaml"
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    out = io.StringIO()
    assert main(["verify", str(path)], out=out) == 0
    assert "PROVEN" in out.getvalue() and "vacuously true" in out.getvalue()
    [claim] = verify_file(str(path)).to_dict()["claims"]
    assert claim["verdict"] == "proven" and "vacuously true" in claim["report"]


def test_format_one_only_adds_count_keys_to_the_count_claim(tmp_path: Path) -> None:
    path = _write(tmp_path / "accounting.yaml", max="inf", waived_by=["halt"])
    out = io.StringIO()
    assert main(["verify", str(path), "--json"], out=out) == 0
    data = json.loads(out.getvalue())
    assert data["format"] == 1
    count, bound = data["claims"]
    assert count["count_range"] == [1, None] and count["waived_by"] == ["halt"]
    assert "Infinity" not in out.getvalue()
    assert bound["bound"] == 1
    assert set(bound) == {
        "net",
        "label",
        "kind",
        "verdict",
        "scope",
        "notes",
        "fires",
        "markings",
        "report",
        "reason",
        "places",
        "bound",
    }
    assert set(count) - set(bound) == {"count_range", "waived_by"}
