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
    assert report["net"]["claims"] == 9


@requires_z3
def test_verify_runs_a_petri_workflows_claims() -> None:
    from adk_libpetri.net.report import load_net_node

    path = str(WORKFLOW / "petri_root_agent.yaml")
    code, text = run("verify", path)
    # The loop sample exits through a route with no edge: the route-coverage lint.
    assert code == 1
    assert "8 proven, 1 violated, 0 unknown" in text
    assert "VIOLATED route coverage: " in text
    report = json.loads(run("verify", "--json", "--k", "2", path)[1])
    assert report["nets"] == ["root_agent"]
    assert [c["label"] for c in report["claims"]] == [
        p.label for p in load_net_node(path).verify(2)
    ]
    assert {c["scope"] for c in report["claims"]} >= {
        "userIn: at most 2 arrival(s); turnAbort: at most 2 arrival(s), at any moment",
        "userIn: exactly 2 arrival(s)",
    }
