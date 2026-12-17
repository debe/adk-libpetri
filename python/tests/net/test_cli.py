"""``adk-libpetri check`` and ``verify``: what an authoring agent sees, and the exit codes."""

from __future__ import annotations

import io
import json
import re
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from adk_libpetri.cli import main
from support.smt_proofs import requires_z3

from .conftest import BLUEPRINTS

CLI = BLUEPRINTS / "cli_recursive"
RACE = BLUEPRINTS / "bp_race"


def run(*argv: str) -> tuple[int, str]:
    out = io.StringIO()
    code = main(list(argv), out=out)
    return code, out.getvalue()


# -- check ----------------------------------------------------------------------


def test_check_prints_one_ok_line_for_a_good_file() -> None:
    code, out = run("check", str(RACE / "race.yaml"))
    assert code == 0
    assert out == (
        f"OK {RACE / 'race.yaml'}: PetriNet 'speculative_race': 9 places, 7 transitions, "
        "0 subnets, 4 claims\n"
    )


def test_check_loads_children_and_counts_subnets() -> None:
    code, out = run("check", str(CLI / "parent.yaml"))
    assert code == 0, out
    assert "1 subnets, 2 claims" in out


def test_check_prints_the_blueprint_error_with_its_key_path_and_hint() -> None:
    code, out = run("check", str(CLI / "typo.yaml"))
    assert code == 1
    assert out.count("\n") == 1, out
    assert out.startswith("ERROR ")
    assert "typo.yaml: transitions.Typo_Emit.out.and[1]: unknown place 'wonn'" in out
    assert "Fix: did you mean 'won'?" in out


def test_check_reports_a_ref_cycle() -> None:
    code, out = run("check", str(BLUEPRINTS / "bp_cycle" / "a.yaml"))
    assert code == 1
    assert "nodes: ref cycle: a.yaml -> b.yaml -> a.yaml" in out


def test_check_rejects_a_file_that_is_not_a_petri_net() -> None:
    code, out = run("check", str(BLUEPRINTS / "bp_llm" / "helper.yaml"))
    assert code == 1
    assert "defines a LlmAgent, not a PetriNet" in out


def test_check_refuses_a_bound_turn_failed_in_yaml(tmp_path: Path) -> None:
    """The refusal reaches a YAML author through ``check``, with its path."""
    import shutil

    shutil.copy(BLUEPRINTS / "bp_llm" / "helper.yaml", tmp_path / "helper.yaml")
    (tmp_path / "root.yaml").write_text(
        "agent_class: adk_libpetri.net.PetriNet\n"
        "name: failbind\n"
        "nodes:\n  - [helper.yaml]\n"
        "places:\n  agentFailed: {}\n"
        "subnets:\n  assistant:\n    stock: llm_agent\n    from: helper\n"
        "    bind: {userIn: userIn, eventOut: eventOut, turnFailed: agentFailed}\n"
    )
    code, out = run("check", str(tmp_path / "root.yaml"))
    assert code == 1
    assert "subnets.assistant.bind" in out and "signalled by the runner" in out, out


def test_check_reports_a_missing_file(tmp_path: Path) -> None:
    code, out = run("check", str(tmp_path / "nope.yaml"))
    assert code == 1
    assert "no such file" in out


def test_check_puts_the_agents_dir_on_sys_path_as_adk_web_does(tmp_path: Path) -> None:
    pkg = tmp_path / "cli_sys_path_pkg"
    pkg.mkdir()
    (pkg / "__init__.py").write_text("")
    (pkg / "agent.py").write_text("def shout(node_input=None):\n    return 'HI'\n")
    (pkg / "root_agent.yaml").write_text(
        "agent_class: adk_libpetri.net.PetriNet\n"
        "name: shouter\n"
        "nodes: [[.agent.shout]]\n"
        "places: {loud: {type: str}}\n"
        "transitions:\n"
        "  S_Shout: {in: [userIn], out: loud, node: shout}\n"
        "  S_Emit: {in: [loud], out: eventOut, action: emit}\n"
    )
    assert str(tmp_path) not in sys.path
    code, out = run("check", str(pkg / "root_agent.yaml"))
    assert code == 0, out
    assert str(tmp_path) not in sys.path


# -- verify ---------------------------------------------------------------------


@requires_z3
def test_verify_prints_a_line_per_claim_and_exits_0_when_all_are_proven() -> None:
    code, out = run("verify", str(RACE / "race.yaml"))
    assert code == 0, out
    lines = out.splitlines()
    assert lines[0].startswith("verify speculative_race (")
    one = "  under: userIn: the 1 token(s) initial_marking seeds, no further turn"
    assert lines[1:] == [
        "PROVEN   one commit per turn  [place_bound]",
        one,
        "PROVEN   place_bound(eventOut, 1)  [place_bound]",
        one,
        "PROVEN   deadlock_free  [deadlock_free]",
        one,
        "PROVEN   permit never stacks  [place_bound]",
        "  under: userIn: exactly 2 arrival(s) (userIn in any order, not turn by turn)",
        "  note: assumes every firing is one step, node runs included (assume_atomic_nodes)",
        "4 proven, 0 violated, 0 unknown",
    ]


@requires_z3
def test_verify_exits_1_and_prints_the_counterexample_of_a_violated_claim() -> None:
    code, out = run("verify", str(RACE / "race_inhibitor.yaml"))
    assert code == 1
    assert "VIOLATED place_bound(raceWon, 1)  [place_bound]" in out
    assert (
        "  fires: Race_CommitA -> Race_CommitB -> complete:Race_CommitA -> complete:Race_CommitB"
        in out
    )
    assert "  markings:\n    0: {branchADone: 1, branchBDone: 1}" in out
    assert "4: {eventOut: 2, raceWon: 2}" in out
    assert "  report:" in out
    assert out.rstrip().endswith("0 proven, 1 violated, 0 unknown")


@requires_z3
def test_verify_k_changes_the_number_of_user_inputs() -> None:
    code, out = run("verify", str(CLI / "parent.yaml"))
    assert code == 0, out
    assert "under: the first turn only" in out
    code, out = run("verify", str(CLI / "parent.yaml"), "--k", "2")
    # Two turns, each input after the previous answer: still one answer a turn.
    assert code == 0, out
    assert "PROVEN   place_bound(eventOut, 1)" in out
    assert "under: the first 2 turns only, each input after the previous answer" in out


def test_verify_reports_a_load_error_like_check() -> None:
    code, out = run("verify", str(CLI / "typo.yaml"))
    assert code == 1
    assert out.startswith("ERROR ") and "unknown place 'wonn'" in out


def test_verify_can_show_a_claim_that_failed_the_load_gate(tmp_path: Path) -> None:
    path = tmp_path / "park.yaml"
    text = (
        "agent_class: adk_libpetri.net.PetriNet\nname: park\n"
        "places: {work: {seed: 1}, parked: {}}\n"
        "transitions: {Park: {in: [work], out: parked}}\n"
        "prove: {on_load: true, claims: [{label: never park work, unreachable: [parked]}]}\n"
    )
    path.write_text(text)
    code, out = run("verify", str(path))
    assert code == 1 and "claims not proven" in out
    assert "set prove.on_load: false temporarily" in out
    path.write_text(text.replace("on_load: true", "on_load: false"))
    code, out = run("verify", str(path))
    assert code == 1 and "VIOLATED never park work  [unreachable]" in out
    assert "fires: Park" in out and "1: {parked: 1}" in out


@pytest.mark.parametrize("mounted", [True, False])
def test_the_load_gate_names_a_failed_inline_claim(tmp_path: Path, mounted: bool) -> None:
    from adk_libpetri.net.report import load_net

    path = tmp_path / "parent.yaml"
    text = (
        "agent_class: adk_libpetri.net.PetriNet\nname: enclosing\n"
        "nodes:\n"
        "  - - agent_class: adk_libpetri.net.PetriNet\n"
        "      name: inline_child\n"
        "      places: {question: {}, answer: {}}\n"
        "      ports: {question: {direction: in}, answer: {direction: out}}\n"
        "      transitions: {Finish: {in: [question], out: answer}}\n"
        "      prove: {on_load: true, options: {initial_marking: {question: 1}},\n"
        "              claims: [{label: no answer, unreachable: [answer]}]}\n"
        "transitions: {Reply: {in: [userIn], out: eventOut, action: emit}}\n"
    )
    if mounted:
        text += "subnets: {steps: {net: inline_child, bind: {question: q, answer: a}}}\n"
    path.write_text(text)
    code, out = run("verify", str(path))
    assert code == 1 and "claims not proven" in out
    assert "set prove.on_load: false temporarily for 'inline_child'" in out
    path.write_text(text.replace("on_load: true", "on_load: false"))
    if mounted:
        assert "--recursive for a mounted inline net" in out
        code, out = run("verify", "--recursive", str(path))
        assert code == 1 and "VIOLATED no answer  [unreachable]" in out
        assert "fires: Finish" in out
    else:
        assert "call verify(include_contracts=True) on that node" in out
        [child] = load_net(str(path)).nodes[0]
        [proof] = child.verify(include_contracts=True)
        assert proof.violated and proof.result.counterexample_transitions == ["Finish"]


def test_verify_without_claims_says_so() -> None:
    code, out = run("verify", str(BLUEPRINTS / "bp_basic" / "triage.yaml"))
    assert code == 0
    assert "  no claims under prove:" in out
    assert "0 proven, 0 violated, 0 unknown" in out


@requires_z3
def test_verify_recursive_also_proves_each_mounted_child_alone() -> None:
    code, out = run("verify", str(CLI / "parent.yaml"))
    assert code == 0, out
    assert "child one winner" not in out
    code, out = run("verify", str(CLI / "parent.yaml"), "--recursive")
    assert code == 0, out
    assert "verify child_race (" in out
    assert "PROVEN   child one winner  [place_bound]" in out
    assert "3 proven, 0 violated, 0 unknown" in out


@requires_z3
def test_verify_recursive_fails_on_a_childs_own_violated_claim() -> None:
    code, out = run("verify", str(CLI / "parent_bad.yaml"))
    assert code == 0, out
    code, out = run("verify", str(CLI / "parent_bad.yaml"), "--recursive")
    assert code == 1
    assert "verify child_bad_race (" in out
    assert "VIOLATED child one winner  [place_bound]" in out
    assert "  fires: " in out


@requires_z3
def test_verify_recursive_verifies_a_child_mounted_twice_once() -> None:
    code, out = run("verify", str(BLUEPRINTS / "bp_compose" / "twice.yaml"), "--recursive")
    assert code == 0, out
    assert out.count("verify two_way_race (") == 1


def test_bad_usage_exits_2(capsys: pytest.CaptureFixture[str]) -> None:
    for argv in ([], ["verify"], ["verify", "x.yaml", "--k", "0"], ["prove", "x.yaml"]):
        with pytest.raises(SystemExit) as exc:
            main(argv)
        assert exc.value.code == 2
    capsys.readouterr()


# -- packaged files and the console script ------------------------------------------


def test_guide_and_schema_print_the_packaged_files() -> None:
    code, out = run("guide")
    assert code == 0 and out.startswith("# Authoring net blueprints")
    code, out = run("schema")
    assert code == 0
    assert json.loads(out)["title"] == "adk-libpetri net blueprint"


def test_guide_prints_one_section_by_its_heading() -> None:
    code, out = run("guide", "Quorum")
    assert code == 0 and out.startswith("### Quorum: answer at exactly k of n")
    assert "## " not in out.split("\n", 1)[1].replace("### ", "")  # no other section
    code, out = run("guide", "`prove:`")
    assert code == 0 and out.startswith("## `prove:`")


def test_guide_names_the_sections_when_none_matches() -> None:
    code, out = run("guide", "no such heading")
    assert code == 1
    assert out.startswith("ERROR no section matching 'no such heading'; sections:")
    assert "  the loop\n" in out and "  reading a counterexample\n" in out


def test_skill_prints_an_agent_skill_with_valid_frontmatter() -> None:
    """Agent Skills format (agentskills.io): YAML frontmatter with ``name`` and
    ``description``; ``name`` is 1-64 lower-case letters, digits and single hyphens."""
    import yaml

    code, out = run("skill")
    assert code == 0
    assert out.startswith("---\n")
    head, body = out[4:].split("\n---\n", 1)
    meta = yaml.safe_load(head)
    assert set(meta) <= {"name", "description", "license", "compatibility", "metadata"}
    name = meta["name"]
    assert re.fullmatch(r"[a-z0-9]+(-[a-z0-9]+)*", name) and len(name) <= 64
    assert 0 < len(meta["description"]) <= 1024
    assert len(meta.get("compatibility", "")) <= 500
    # The loop it teaches runs on the CLI, and it points at the guide, not a copy of it.
    for cmd in (
        "adk-libpetri check",
        "adk-libpetri verify",
        "adk-libpetri guide",
        "adk-libpetri schema",
    ):
        assert cmd in body, cmd
    for section in re.findall(r'adk-libpetri guide "([^"]+)"', body):
        assert run("guide", section)[0] == 0, section
    motifs = body.split("Start from the closest motif:", 1)[1].split("Each is", 1)[0]
    for section in re.findall(r'"([^"]+)"', motifs):
        assert run("guide", section)[0] == 0, section
    assert "\u2014" not in out  # no em-dashes


def test_pyproject_declares_the_console_script_and_ships_the_package_data() -> None:
    pyproject = tomllib.loads((Path(__file__).parents[2] / "pyproject.toml").read_text())
    assert pyproject["project"]["scripts"]["adk-libpetri"] == "adk_libpetri.cli:main"
    artifacts = pyproject["tool"]["hatch"]["build"]["targets"]["wheel"]["artifacts"]
    assert "src/adk_libpetri/net/schema.json" in artifacts
    assert "src/adk_libpetri/net/AUTHORING.md" in artifacts
    assert "src/adk_libpetri/net/SKILL.md" in artifacts


def test_the_module_runs_as_a_program() -> None:
    ok = subprocess.run(
        [sys.executable, "-m", "adk_libpetri.cli", "check", str(RACE / "race.yaml")],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert ok.returncode == 0, ok.stdout + ok.stderr
    assert ok.stdout.startswith("OK ")
    bad = subprocess.run(
        [sys.executable, "-m", "adk_libpetri.cli", "check", str(CLI / "typo.yaml")],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert bad.returncode == 1
    assert "unknown place 'wonn'" in bad.stdout


def test_the_program_rejects_a_net_libpetri_does_not_build(tmp_path: Path) -> None:
    f = tmp_path / "read_in.yaml"
    f.write_text(
        "agent_class: adk_libpetri.net.PetriNet\n"
        "name: read_in\n"
        "places:\n"
        "  userIn: {type: str}\n"
        "  a: {type: str}\n"
        "transitions:\n"
        "  T_In: {in: [userIn], out: a}\n"
        "  T_Out: {in: [a], read: [a], out: eventOut, action: emit}\n"
    )
    bad = subprocess.run(
        [sys.executable, "-m", "adk_libpetri.cli", "check", str(f)],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert bad.returncode == 1, bad.stdout + bad.stderr
    assert "transitions.T_Out:" in bad.stdout
    assert "(EXEC-012)" in bad.stdout


# -- --json -----------------------------------------------------------------------


def test_check_json_names_the_key_and_the_fix() -> None:
    code, out = run("check", "--json", str(CLI / "typo.yaml"))
    assert code == 1
    report = json.loads(out)
    assert report["ok"] is False
    assert report["key_path"].startswith("transitions.Typo_Emit")
    good_code, good = run("check", "--json", str(RACE / "race.yaml"))
    assert good_code == 0
    assert json.loads(good)["net"]["name"] == "speculative_race"


@requires_z3
def test_verify_json_matches_the_text_verdicts() -> None:
    path = str(CLI / "parent_bad.yaml")
    text_code, text = run("verify", "--recursive", path)
    json_code, out = run("verify", "--recursive", "--json", path)
    assert json_code == text_code
    report = json.loads(out)
    assert f"{report['proven']} proven, {report['violated']} violated" in text
    for claim in report["claims"]:
        assert f"{claim['verdict'].upper():<9}{claim['label']}" in text
        if claim["verdict"] == "violated":
            assert "  fires: " + " -> ".join(claim["fires"]) in text


def test_every_json_payload_carries_its_format() -> None:
    for argv in (
        ("check", "--json", str(RACE / "race.yaml")),
        ("check", "--json", str(CLI / "typo.yaml")),
        ("verify", "--json", str(CLI / "typo.yaml")),
    ):
        _, out = run(*argv)
        assert json.loads(out)["format"] == 1, argv


# -- --version and PetriWorkflow files ----------------------------------------------


def test_version_names_adk_libpetri_google_adk_and_libpetri() -> None:
    from importlib.metadata import version

    import adk_libpetri

    code, out = run("--version")
    assert code == 0
    assert out.splitlines() == [
        f"adk-libpetri {adk_libpetri.__version__}",
        f"google-adk {version('google-adk')}",
        f"libpetri {version('libpetri')}",
    ]


WORKFLOW = Path(__file__).parents[1] / "workflow" / "adk_samples" / "loop_config"


def test_check_compiles_a_petri_workflow_yaml() -> None:
    path = WORKFLOW / "petri_root_agent.yaml"
    code, out = run("check", str(path))
    assert code == 0, out
    assert out.startswith(f"OK {path}: PetriWorkflow 'root_agent': ")
    report = json.loads(run("check", "--json", str(path))[1])
    assert report["net"]["kind"] == "PetriWorkflow"


@requires_z3
def test_verify_runs_a_petri_workflows_claims() -> None:
    from adk_libpetri.net.report import load_net_node

    path = str(WORKFLOW / "petri_root_agent.yaml")
    code, text = run("verify", path)
    # The loop sample exits through a route with no edge: the route-coverage lint.
    assert code == 1
    assert "VIOLATED route coverage: " in text
    report = json.loads(run("verify", "--json", "--k", "2", path)[1])
    assert report["nets"] == ["root_agent"]
    checked = json.loads(run("check", "--json", path)[1])
    assert checked["net"]["claims"] == len(report["claims"])
    assert f"{len(report['claims']) - 1} proven, 1 violated, 0 unknown" in text
    assert {c["kind"] for c in report["claims"]} == {"safety", "turn", "deadlock", "route coverage"}
    assert [c["label"] for c in report["claims"]] == [
        p.label for p in load_net_node(path).verify(2)
    ]
    assert {c["scope"] for c in report["claims"]} >= {
        "userIn: at most 2 arrival(s); turnAbort: at most 2 arrival(s), at any moment",
        "2 input(s), each sent after the previous answer or taken abort",
    }


# -- open-net contracts ---------------------------------------------------------------

_CONTENT = "{type: google.genai.types.Content}"
_ORDINARY_KEYS = {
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


def _contract_files(tmp_path: Path) -> Path:
    """A race whose two commits both answer (its contract is violated), with
    ordinary claims around the contract, and a parent that mounts it."""
    (tmp_path / "child.yaml").write_text(
        "agent_class: adk_libpetri.net.PetriNet\n"
        "name: contract_child\n"
        "places:\n"
        + "".join(f"  {p}: {_CONTENT}\n" for p in ("question", "answer", "qa", "qb", "a", "b"))
        + "  won: {}\n"
        "ports:\n  question: {direction: in}\n  answer: {direction: out}\n"
        "transitions:\n"
        "  Race_Start: {in: [question], out: {and: [qa, qb]}, reset: [won]}\n"
        "  Race_RunA: {in: [qa], out: a}\n"
        "  Race_RunB: {in: [qb], out: b}\n"
        "  Race_CommitA: {in: [a], out: {and: [answer, won]}, inhibit: [won]}\n"
        "  Race_CommitB: {in: [b], out: {and: [answer, won]}, inhibit: [won]}\n"
        "prove:\n"
        "  options:\n    environment: {question: {arrivals: 1}}\n"
        "  claims:\n"
        "    - label: at most two answers\n"
        "      place_bound: {place: answer, bound: 2}\n"
        "    - label: one answer\n"
        "      contract: default\n"
        "    - label: won stays small\n"
        "      place_bound: {place: won, bound: 2}\n"
    )
    (tmp_path / "parent.yaml").write_text(
        "agent_class: adk_libpetri.net.PetriNet\n"
        "name: contract_parent\n"
        "nodes:\n  - [child.yaml]\n"
        f"places:\n  q: {_CONTENT}\n"
        "subnets:\n  race: {net: contract_child, bind: {question: q, answer: r}}\n"
        "transitions:\n"
        "  Parent_Read: {in: [userIn], out: q}\n"
        "  Parent_Emit: {in: [r], out: eventOut, action: emit}\n"
        "prove:\n  claims:\n    - place_bound: {place: eventOut, bound: 2}\n"
    )
    return tmp_path


@requires_z3
def test_verify_json_keeps_declaration_order_and_every_native_contract_violation(
    tmp_path: Path,
) -> None:
    from adk_libpetri.net.report import load_net

    path = _contract_files(tmp_path) / "child.yaml"
    code, out = run("verify", "--json", str(path))
    assert code == 1
    report = json.loads(out)
    claims = report["claims"]
    assert [(c["label"], c["kind"], c["verdict"]) for c in claims] == [
        ("at most two answers", "place_bound", "proven"),
        ("one answer", "contract", "violated"),
        ("won stays small", "place_bound", "proven"),
    ]
    assert (report["proven"], report["violated"], report["unknown"]) == (2, 1, 0)
    # Format-1 keys on ordinary claims, unchanged; the evidence key only on a contract.
    assert set(claims[0]) == set(claims[2]) == _ORDINARY_KEYS
    contract = claims[1]
    assert set(contract) == _ORDINARY_KEYS | {"contract"}
    # Every violation as libpetri reports it, in its order, compared with a native call.
    native = load_net(str(path)).verify(include_contracts=True)[1].result
    evidence = contract["contract"]
    assert (evidence["route"], evidence["graph_complete"]) == (native.route, native.graph_complete)
    assert contract["report"] == native.report
    assert [
        (v["kind"], v["subject"], v["detail"], v["transitions"], v["cycle_start"], v["confirmed"])
        for v in evidence["violations"]
    ] == [
        (v.kind, v.subject, v.detail, list(v.transitions), v.cycle_start, v.confirmed)
        for v in native.violations
    ]
    assert [v["markings"] for v in evidence["violations"]] == [
        [dict(sorted(m.items())) for m in v.markings] for v in native.violations
    ]
    assert [
        [[s["step"], s["transition"], s["environment"], s["changes"]] for s in v["port_trace"]]
        for v in evidence["violations"]
    ] == [
        [[s.step, s.transition, s.environment, [list(c) for c in s.changes]] for s in v.port_trace]
        for v in native.violations
    ]
    assert {"clause"} <= {v["kind"] for v in evidence["violations"]}
    # The generic sequence is the first confirmed, ordered witness's, never a mix.
    witness = evidence["violations"][evidence["witness"]]
    assert witness["confirmed"] and len(witness["markings"]) == len(witness["transitions"]) + 1
    assert contract["fires"] == witness["transitions"]
    assert contract["markings"] == witness["markings"]


@requires_z3
def test_verify_text_matches_the_json_of_a_contract(tmp_path: Path) -> None:
    path = str(_contract_files(tmp_path) / "child.yaml")
    text_code, text = run("verify", path)
    json_code, out = run("verify", "--json", path)
    assert text_code == json_code == 1
    report = json.loads(out)
    assert text.rstrip().endswith("2 proven, 1 violated, 0 unknown")
    lines = [ln for ln in text.splitlines() if ln[:1] not in (" ", "")]
    assert lines[1:4] == [
        f"{c['verdict'].upper():<9}{c['label']}  [{c['kind']}]" for c in report["claims"]
    ]
    contract = report["claims"][1]
    w = contract["contract"]["witness"]
    v = contract["contract"]["violations"][w]
    n = len(contract["contract"]["violations"])
    assert f"  witness: [{v['subject']}] {v['kind']}, violation {w + 1} of {n}\n" in text
    assert "  fires: " + " -> ".join(contract["fires"]) + "\n" in text
    assert _indent_lines(contract["report"]) in text


def _indent_lines(report: str) -> str:
    return "\n".join("    " + ln if ln else ln for ln in report.rstrip().splitlines())


@requires_z3
def test_a_contract_lasso_is_replayed_as_a_cycle_not_as_a_rest(tmp_path: Path) -> None:
    from adk_libpetri.net.counterexample import step_lines, steps
    from adk_libpetri.net.report import verify_file

    path = tmp_path / "loop.yaml"
    path.write_text(
        "agent_class: adk_libpetri.net.PetriNet\n"
        "name: looper\n"
        "places:\n"
        + "".join(f"  {p}: {_CONTENT}\n" for p in ("question", "answer", "a", "b"))
        + "ports:\n  question: {direction: in}\n  answer: {direction: out}\n"
        "transitions:\n"
        "  L_Start: {in: [question], out: a}\n"
        "  L_Ping: {in: [a], out: b}\n"
        "  L_Pong: {in: [b], out: a}\n"
        "  L_Done: {in: [a], out: answer}\n"
        "prove:\n  claims:\n    - contract: default\n"
    )
    (claim,) = verify_file(str(path)).claims
    assert claim.verdict == "violated" and claim.contract is not None
    w = claim.contract.witnessed
    assert w is not None and w.kind == "termination" and w.confirmed
    assert w.cycle_start == 2
    assert claim.fires == ("env:arrive[0]:question", "L_Start", "L_Ping", "L_Pong")
    assert claim.markings[w.cycle_start] == claim.markings[-1] == {"a": 1}
    lines = step_lines(claim)
    assert lines[-1].endswith(
        f"<- [termination] termination: {w.detail}; the firings after step 2 repeat forever"
    )
    assert "at rest" not in lines[-1]
    assert not steps(claim)[-1].bad  # a lasso has no rest marking to blame
    code, text = run("verify", str(path))
    assert code == 1
    assert "  witness: [termination] termination, violation 1 of 1\n" in text


@requires_z3
@pytest.mark.parametrize("limit, route", [("", "enumeration"), ("        max_classes: 0\n", "smt")])
def test_contract_replay_marks_stranded_places_without_parsing_display_names(
    tmp_path: Path, limit: str, route: str
) -> None:
    from adk_libpetri.net.counterexample import counterexample_svg, step_lines, steps
    from adk_libpetri.net.report import verify_file

    path = tmp_path / "stranded.yaml"
    path.write_text(
        "agent_class: adk_libpetri.net.PetriNet\nname: stranded\n"
        "places: {request: {}, waiting: {}, 'env:a': {}, b: {}, 'env:a, b': {},\n"
        "         'env:optional[0]': {}, 'inflight:Finish': {}}\n"
        "ports: {request: {direction: in}, 'env:a': {direction: out}, b: {direction: out}}\n"
        "transitions:\n"
        "  'complete:Finish': {in: [request], out: waiting}\n"
        "  Finish: {in: [waiting], out: {and: ['env:a', b, 'env:a, b',\n"
        "                                     'env:optional[0]', 'inflight:Finish']}}\n"
        "prove:\n  claims:\n    - contract:\n"
        "        expect: {answer: {places: ['env:a', b], min: 2, max: 2}}\n" + limit
    )
    report = verify_file(str(path))
    (claim,) = report.claims
    assert claim.verdict == "violated" and claim.contract is not None
    assert claim.contract.route == route
    assert (witness := claim.contract.witnessed) is not None and witness.kind == "stranded"
    assert sum(witness.markings[0].values()) == 1  # only the mandatory arrival remains
    replay = steps(claim)
    end = replay[-1]
    assert replay[0].marking == {}
    assert [(s.transition, s.verb) for s in replay[-2:]] == [
        ("complete:Finish", "fires"),
        ("Finish", "fires"),
    ]
    assert end.marking == {
        "env:a": 1,
        "b": 1,
        "env:a, b": 1,
        "env:optional[0]": 1,
        "inflight:Finish": 1,
    }
    assert end.bad == {"env:a, b", "env:optional[0]", "inflight:Finish"}
    line = step_lines(claim)[-1]
    assert "+env:a, b" in line and "+inflight:Finish" in line
    assert "inflight:Finish <tspan" in counterexample_svg(None, claim)
    dot = report.graphs[claim.net].to_dot(end.marking, fired=end.transition)
    assert "place:inflight:Finish" in dot and "▶ 1 in flight" not in dot
    payload = report.to_dict()["claims"][0]
    assert set(payload) == _ORDINARY_KEYS | {"contract"}
    assert payload["markings"][-1] == end.marking


@requires_z3
def test_verify_recursive_includes_a_mounted_childs_contract(tmp_path: Path) -> None:
    path = str(_contract_files(tmp_path) / "parent.yaml")
    code, out = run("verify", "--json", path)
    assert code == 0, out
    assert [c["net"] for c in json.loads(out)["claims"]] == ["contract_parent"]
    code, out = run("verify", "--json", "--recursive", path)
    assert code == 1
    report = json.loads(out)
    assert report["nets"] == ["contract_parent", "contract_child"]
    assert [(c["net"], c["kind"]) for c in report["claims"]] == [
        ("contract_parent", "place_bound"),
        ("contract_child", "place_bound"),
        ("contract_child", "contract"),
        ("contract_child", "place_bound"),
    ]
    code, text = run("verify", "--recursive", path)
    assert code == 1
    assert "verify contract_child (" in text
    assert "VIOLATED one answer  [contract]" in text
    assert text.rstrip().endswith("3 proven, 1 violated, 0 unknown")


@requires_z3
def test_a_contract_the_verifier_refuses_is_a_keyed_error_in_text_and_json(
    tmp_path: Path,
) -> None:
    """A ν layout the open-net binding cannot express: the claim's key and fix, no verdict."""
    import shutil

    pkg = tmp_path / "bp_nu_join"
    shutil.copytree(BLUEPRINTS / "bp_nu_join", pkg, ignore=shutil.ignore_patterns("__pycache__"))
    root = pkg / "root.yaml"
    root.write_text(
        root.read_text() + "    - label: one reply\n"
        "      contract:\n"
        "        arrive: [{places: [userIn], min: 1, max: 1}]\n"
        "        expect: {answered: {places: [eventOut], min: 1, max: 1}}\n"
    )
    code, text = run("verify", str(root))
    assert code == 1
    (error,) = [ln for ln in text.splitlines() if ln.startswith("ERROR ")]
    assert f"{root}: prove.claims[3].contract: open-net verification" in error
    assert ". Fix: " in error
    code, out = run("verify", "--json", str(root))
    assert code == 1
    report = json.loads(out)
    assert report["ok"] is False and report["claims"] == []
    assert report["key_path"] == "prove.claims[3].contract"
    assert report["hint"] and report["error"] == error.removeprefix("ERROR ")


@requires_z3
@pytest.mark.parametrize("collision", ["env:arrivals[0]", "env:arrive[0]:request"])
def test_contract_closure_collision_names_the_claim_in_text_and_json(
    tmp_path: Path, collision: str
) -> None:
    place = f"  '{collision}': {{}}\n" if collision.startswith("env:arrivals") else ""
    finish = "Finish" if place else collision
    path = tmp_path / "colliding.yaml"
    path.write_text(
        "agent_class: adk_libpetri.net.PetriNet\nname: collisions\n"
        "places:\n  request: {}\n  answer: {}\n"
        + place
        + "ports:\n  request: {direction: in}\n  answer: {direction: out}\n"
        f"transitions:\n  '{finish}': {{in: [request], out: answer}}\n"
        "prove:\n  claims:\n    - contract: default\n"
    )
    assert run("check", str(path))[0] == 0
    code, text = run("verify", str(path))
    assert code == 1
    assert f"{path}: prove.claims[0].contract:" in text and collision in text
    assert "Fix: rename the conflicting place or transition" in text
    code, out = run("verify", "--json", str(path))
    assert code == 1
    report = json.loads(out)
    assert report["key_path"] == "prove.claims[0].contract"
    assert collision in report["error"] and report["hint"].startswith("rename")
    assert not report["ok"] and report["claims"] == []


@requires_z3
def test_an_unconfirmed_contract_witness_is_kept_but_never_replayed(tmp_path: Path) -> None:
    """Two fresh mints cannot meet at a join: libpetri's SMT route finds the
    violation, but cannot confirm its firing sequence on the net. The JSON keeps
    it as reported; neither text nor JSON offers it as the claim's counterexample."""
    path = tmp_path / "two_mints.yaml"
    path.write_text(
        "agent_class: adk_libpetri.net.PetriNet\n"
        "name: two_mints\n"
        "places:\n"
        "  request: {}\n  request2: {}\n  answer: {}\n"
        "  a: {type: str}\n  b: {type: str}\n"
        "ports:\n"
        "  input: {direction: in, place: request}\n"
        "  input2: {direction: in, place: request2}\n"
        "  output: {direction: out, place: answer}\n"
        "transitions:\n"
        "  Fork: {in: [request], out: a, mint: [a]}\n"
        "  Other: {in: [request2], out: b, mint: [b]}\n"
        "  Finish: {in: [a, b], match: {a: self, b: self}, out: answer}\n"
        "prove:\n  claims:\n    - contract: default\n"
    )
    code, out = run("verify", "--json", str(path))
    assert code == 1
    (claim,) = json.loads(out)["claims"]
    evidence = claim["contract"]
    assert claim["verdict"] == "violated" and evidence["route"] == "smt"
    violations = evidence["violations"]
    assert violations and not any(v["confirmed"] for v in violations)
    assert all(v["transitions"] for v in violations)  # the sequences are kept, as reported
    assert evidence["witness"] is None
    assert claim["fires"] == [] and claim["markings"] == []
    code, text = run("verify", str(path))
    assert code == 1
    assert (
        f"  witness: none of the {len(violations)} violation(s) has a confirmed firing "
        "sequence; see the report\n"
    ) in text
    assert "  fires: " not in text and "  markings:" not in text
    assert "  report:\n" in text
