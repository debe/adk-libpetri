"""Every YAML block in ``AUTHORING.md`` is a file that loads, and its claims are proven.

Each ``yaml`` block starts with ``# file: <name>.yaml``. The blocks are written
into one agent folder with an ``agent.py``: the guide's own ``python`` blocks
(each starting ``# file: agent.py``), then a stub for every other
``.agent.<fn>`` they name. Each net goes through ``adk-libpetri check`` (and
``verify``), so the guide an agent copies from cannot drift from the loader.
"""

from __future__ import annotations

import io
import re
from importlib import resources
from itertools import pairwise
from pathlib import Path

import pytest
import yaml

from adk_libpetri.cli import main
from adk_libpetri.net import PetriNet
from adk_libpetri.net.report import load_node
from support.smt_proofs import requires_z3

from ._harness import answers, session, text_of
from .conftest import Serve

GUIDE = resources.files("adk_libpetri.net").joinpath("AUTHORING.md").read_text(encoding="utf-8")
BLOCKS = re.findall(r"^```yaml\n(.*?)^```", GUIDE, flags=re.S | re.M)
PYTHON = re.findall(r"^```python\n(.*?)^```", GUIDE, flags=re.S | re.M)
FILE_LINE = re.compile(r"\A# file: (\S+\.yaml)\n")
PACKAGE = "cli_authoring_snippets"


def _files() -> dict[str, str]:
    files: dict[str, str] = {}
    for block in BLOCKS:
        m = FILE_LINE.match(block)
        assert m, f"a yaml block in AUTHORING.md must start with '# file: <name>.yaml':\n{block}"
        assert m.group(1) not in files, f"two blocks write {m.group(1)}"
        files[m.group(1)] = block
    return files


FILES = _files()
NETS = sorted(
    name
    for name, text in FILES.items()
    if yaml.safe_load(text).get("agent_class") == "adk_libpetri.net.PetriNet"
)


@pytest.fixture(scope="module")
def folder(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """``<agents dir>/cli_authoring_snippets/``, holding every block and its ``agent.py``."""
    d = tmp_path_factory.mktemp("agents") / PACKAGE
    d.mkdir()
    (d / "__init__.py").write_text("")
    for block in PYTHON:
        assert block.startswith("# file: agent.py\n"), f"a python block must be agent.py:\n{block}"
    own = "\n\n".join(PYTHON)
    defined = set(re.findall(r"^(?:async def|def|class) (\w+)", own, flags=re.M))
    fns = sorted({fn for text in FILES.values() for fn in re.findall(r"\.agent\.(\w+)", text)})
    (d / "agent.py").write_text(
        own
        + "\n\nfrom typing import Any\n"
        + "".join(
            f"\n\ndef {fn}(node_input: Any = None) -> Any:\n    return node_input\n"
            for fn in fns
            if fn not in defined
        )
    )
    for name, text in FILES.items():
        (d / name).write_text(text)
    return d


def run(*argv: str) -> tuple[int, str]:
    out = io.StringIO()
    code = main(list(argv), out=out)
    return code, out.getvalue()


def test_the_guide_has_every_motif() -> None:
    motifs = {"race.yaml", "quorum.yaml", "retry.yaml", "optimistic.yaml", "escalate.yaml"}
    assert motifs | {"late_work.yaml", "catalog.yaml"} <= set(FILES)
    assert len(NETS) >= 7


def test_an_agent_py_block_defines_what_its_net_names() -> None:
    # A motif that shows its agent.py shows the whole file: no stub may stand in
    # for a ref the yaml block just before it names.
    fences = re.findall(r"^```(yaml|python)\n(.*?)^```", GUIDE, flags=re.S | re.M)
    pairs = [
        (y, p)
        for (lang_y, y), (lang_p, p) in pairwise(fences)
        if lang_y == "yaml" and lang_p == "python"
    ]
    assert pairs, "no motif shows its agent.py"
    for y, p in pairs:
        defined = set(re.findall(r"^(?:async def|def|class) (\w+)", p, flags=re.M))
        missing = sorted(set(re.findall(r"\.agent\.(\w+)", y)) - defined)
        assert not missing, (FILE_LINE.match(y), missing)


@pytest.mark.parametrize("name", NETS)
def test_each_guide_block_checks(folder: Path, name: str) -> None:
    code, out = run("check", str(folder / name))
    assert code == 0, out
    assert out.startswith("OK "), out


@requires_z3
@pytest.mark.parametrize("name", NETS)
def test_each_guide_block_is_proven(folder: Path, name: str) -> None:
    code, out = run("verify", str(folder / name), "--recursive")
    assert code == 0, out
    assert "VIOLATED" not in out and "UNKNOWN" not in out, out


async def test_catalog_combines_the_payload_for_each_search(folder: Path, serve: Serve) -> None:
    node = load_node(str(folder / "catalog.yaml"))
    assert isinstance(node, PetriNet)
    chat = await session(serve(node))
    for query, expected in (
        ("Linen", "Matches: linen shirt, linen trousers. Recommendations: canvas belt."),
        ("wool", "Matches: wool sweater. Recommendations: silk scarf."),
        ("ceramic", "Matches: none. Recommendations: none."),
    ):
        turn = await chat.say(query)
        assert turn.error is None, turn.error
        assert [text_of(e) for e in answers(turn.events, node.name)] == [expected]


def test_the_blocks_match_the_schema() -> None:
    import json

    from jsonschema import Draft202012Validator

    schema = json.loads(
        resources.files("adk_libpetri.net").joinpath("schema.json").read_text(encoding="utf-8")
    )
    validator = Draft202012Validator(schema)
    for name in NETS:
        errors = [e.message for e in validator.iter_errors(yaml.safe_load(FILES[name]))]
        assert not errors, (name, errors)
