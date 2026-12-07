"""NET-011: blueprint proofs send the same SMT-LIB as independent native models."""

from __future__ import annotations

from pathlib import Path

import libpetri as lp
import pytest
from google.adk.agents.config_agent_utils import from_config

from adk_libpetri.net import PetriNet
from adk_libpetri.net.report import verify_file
from support.smt_proofs import requires_z3

pytestmark = requires_z3


def _assert_same_scripts(adk: Path, native: Path) -> set[str]:
    def scripts(directory: Path) -> list[Path]:
        # The process-wide dump counter can grow past its zero padding.
        paths = sorted(directory.glob("*.smt2"), key=lambda path: int(path.stem.partition("-")[0]))
        assert paths, f"No SMT-LIB scripts in {directory}"
        return paths

    adk_paths = scripts(adk)
    native_paths = scripts(native)
    adk_phases = [path.stem.partition("-")[2] for path in adk_paths]
    native_phases = [path.stem.partition("-")[2] for path in native_paths]
    assert adk_phases == native_phases, f"SMT-LIB phases differ: {adk} vs {native}"
    for phase, adk_path, native_path in zip(adk_phases, adk_paths, native_paths, strict=True):
        assert adk_path.read_bytes() == native_path.read_bytes(), (
            f"SMT-LIB differs: {phase} ({adk_path} vs {native_path})"
        )
    return set(adk_phases)


def test_ordered_count_smt_matches_native(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "ordered.yaml"
    path.write_text(
        """\
agent_class: adk_libpetri.net.PetriNet
name: ordered_count_parity
places: {result: {}}
env: [userIn]
transitions:
  Finish: {in: [userIn], out: {and: [eventOut, result]}, action: emit}
prove:
  claims:
    - quiescent_count: {places: [result], min: 2, max: 2}
""",
        encoding="utf-8",
    )
    node = from_config(str(path))
    assert isinstance(node, PetriNet)
    solver_options = {
        "enumeration_max_classes": 0,
        "linear_bound": False,
        "state_equation_phase": False,
        "firing_bound": False,
        "witness_depth": 0,
        "certificate_check": True,
        "timeout_ms": 2_000,
    }
    adk_dump = tmp_path / "adk"
    with monkeypatch.context() as env:
        env.setenv("LIBPETRI_SMT_DUMP", str(adk_dump))
        [proof] = node.verify(k=2, **solver_options)
    assert proof.proven and proof.result.route == "smt", proof.result.report

    user_in = lp.Place("userIn")
    event_out = lp.Place("eventOut")
    result = lp.Place("result")
    remaining = lp.Place("turn:remaining")
    answered = lp.Place("turn:answered")
    # The next turn takes the old answer off eventOut, but both results remain.
    net = (
        lp.Net("ordered_count_parity")
        .transition(
            lp.Transition("Finish")
            .input(lp.one(user_in))
            .output(lp.and_(event_out, result))
            .action(lp.fork)
            .build()
        )
        .transition(
            lp.Transition("turn:next")
            .input(lp.one(remaining))
            .input(lp.one(event_out))
            .output(lp.and_(user_in, answered))
            .action(lp.fork)
            .build()
        )
        .build()
    )
    native_dump = tmp_path / "native"
    with monkeypatch.context() as env:
        env.setenv("LIBPETRI_SMT_DUMP", str(native_dump))
        native = lp.verify(
            net,
            lp.quiescent_count(["result"], min=2, max=2),
            initial_marking={"userIn": 1, "turn:remaining": 1},
            **solver_options,
        )
    assert native.is_proven() and native.route == "smt", native.report

    phases = _assert_same_scripts(adk_dump, native_dump)
    assert {"horn", "certificate"} <= phases, phases


def test_blueprint_contract_smt_matches_native(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "contract.yaml"
    path.write_text(
        """\
agent_class: adk_libpetri.net.PetriNet
name: contract_parity
places: {request: {}, answer: {}, turnPermit: {}}
ports:
  input: {direction: in, place: request}
  output: {direction: out, place: answer}
transitions:
  Finish: {in: [request, turnPermit], out: {and: [answer, turnPermit]}}
prove:
  claims:
    - contract: {max_classes: 0}
""",
        encoding="utf-8",
    )
    adk_dump = tmp_path / "adk"
    with monkeypatch.context() as env:
        env.setenv("LIBPETRI_SMT_DUMP", str(adk_dump))
        adk = verify_file(str(path))
    assert adk.error is None, adk.error
    [claim] = adk.claims
    assert claim.kind == "contract" and claim.verdict == "proven", claim.report
    assert claim.contract is not None and claim.contract.route == "smt", claim.report

    request = lp.Place("request")
    answer = lp.Place("answer")
    permit = lp.Place("turnPermit")
    net = (
        lp.Net("contract_parity")
        .transition(
            lp.Transition("Finish")
            .input(lp.one(request))
            .input(lp.one(permit))
            .output(lp.and_(answer, permit))
            .action(lp.fork)
            .build()
        )
        .build()
    )
    contract = (
        lp.OpenNetContract.builder()
        .initial_marking({"turnPermit": 1})
        .arrive(1, "request")
        .expect("exactly one output", 1, "answer")
        .rest("turnPermit")
        .require_termination(True)
        .build()
    )
    native_dump = tmp_path / "native"
    with monkeypatch.context() as env:
        env.setenv("LIBPETRI_SMT_DUMP", str(native_dump))
        native = lp.verify_open_net(net, contract, max_classes=0)
    assert native.is_proven() and native.route == "smt", native.report

    phases = _assert_same_scripts(adk_dump, native_dump)
    assert "ranking" in phases and len(phases) > 1, phases
