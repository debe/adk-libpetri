"""NET-*: a blueprint file both ports have gives one net and one set of verdicts.

Java's ``SpecFixturesTest`` writes ``spec/fixtures/blueprints`` from its own
file; this suite loads Python's and checks it against the same fixture.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from adk_libpetri.net import PetriNet
from adk_libpetri.net.proofs import turn_spec
from support.smt_proofs import requires_z3

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "spec" / "fixtures" / "blueprints"
BLUEPRINTS = {
    "race": ROOT / "python/tests/demos/patterns/yaml/yaml_race/root_agent.yaml",
}


@pytest.fixture
def race(monkeypatch: pytest.MonkeyPatch) -> PetriNet:
    # ADK imports `.agent.fn` as `yaml_race.agent.fn` from the folder that holds the package.
    monkeypatch.syspath_prepend(str(BLUEPRINTS["race"].parents[1]))
    return PetriNet.from_config(str(BLUEPRINTS["race"]))


def _fixture(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))


def test_every_fixture_has_a_python_blueprint() -> None:
    assert {p.stem for p in FIXTURES.glob("*.json")} == set(BLUEPRINTS)


def test_the_race_file_gives_the_java_files_net(race: PetriNet) -> None:
    net = race.spec.fingerprint()
    # Java's nets have no ports yet: no blueprint mounts another there.
    del net["ports"]
    assert net == _fixture("race")["net"]


def test_the_race_nets_turn_by_turn_form_is_javas(race: PetriNet) -> None:
    spec = turn_spec(race.blueprint, answers=True)
    assert spec is not None
    net = spec.fingerprint()
    del net["ports"]
    assert net == _fixture("race")["turns"]


@requires_z3
def test_the_race_files_claims_have_the_java_files_verdicts(race: PetriNet) -> None:
    verdicts = [
        {
            "label": p.label,
            "verdict": "proven" if p.proven else "violated" if p.violated else "unknown",
        }
        for p in race.verify()
    ]
    assert verdicts == _fixture("race")["claims"]
