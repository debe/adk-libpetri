"""The nets of the player at adk.libpetri.org, exported from the nets the tests run.

Each showcase (``stories.py``) becomes ``docs/play/nets/<slug>.json``: the net
(``export.py``), its initial marking, its ``prove:`` verdicts, the story and,
for a violated claim, libpetri's counterexample, read from the structured
``fires`` and ``markings`` of :class:`~adk_libpetri.net.report.ClaimResult`.
A drifted file fails here, and so does a ``docs/index.html`` that embeds other
showcases than these files. Regenerate::

    PLAY_WRITE=1 pytest tests/play
    cd ../docs/diagrams && npm run play
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from google.adk.agents.config_agent_utils import from_config

from adk_libpetri.net import PetriNet
from adk_libpetri.net.proofs import claim_options
from adk_libpetri.net.report import ClaimResult, verify_file
from support.smt_proofs import requires_z3

from .export import net_json
from .stories import SHOWCASES, Showcase

WRITE = os.environ.get("PLAY_WRITE") == "1"
ROOT = Path(__file__).resolve().parents[3]
OUT = ROOT / "docs" / "play" / "nets"
INDEX = ROOT / "docs" / "index.html"
REGENERATE = "regenerate with PLAY_WRITE=1 pytest tests/play"


@contextlib.contextmanager
def _on_path(blueprint: Path) -> Iterator[None]:
    """ADK resolves a blueprint's ``.agent.fast`` as ``<folder>.agent.fast``, imported
    from ``sys.path``, as ``adk run`` does from the agents' folder."""
    sys.path.insert(0, str(blueprint.parent.parent))
    try:
        yield
    finally:
        sys.path.remove(str(blueprint.parent.parent))


def _counterexample(c: ClaimResult) -> dict[str, Any]:
    return {
        "id": "counterexample",
        "title": f"libpetri's counterexample to “{c.label}”",
        "claim": c.label,
        "notes": [line for line in c.report.splitlines() if line.startswith("NOTE (")],
        "fires": list(c.fires),
        "markings": [{p: n for p, n in m.items() if n} for m in c.markings],
    }


def _story(s: Showcase) -> dict[str, Any]:
    steps = [{"fire": x.fire, "branch": x.branch, "text": x.text} for x in s.story]
    return {"id": "story", "title": "Step through a turn", "steps": steps}


def _claim(c: ClaimResult, options: dict[str, Any]) -> dict[str, Any]:
    """A verdict, with the places deadlock freedom lets tokens rest on, as libpetri gets them."""
    when = options.get("sink_places_when", {})
    return {
        "label": c.label,
        "kind": c.kind,
        "verdict": c.verdict,
        "scope": c.scope,
        "places": list(c.places),
        "bound": c.bound,
        "sinks": list(options.get("sink_places", [])),
        "sinksWhen": {m: list(ps) for m, ps in when.items()},
    }


def showcase_json(s: Showcase) -> dict[str, Any]:
    with _on_path(s.blueprint):
        net = from_config(str(s.blueprint))
        report = verify_file(str(s.blueprint))
    assert isinstance(net, PetriNet)
    bp = net.blueprint
    actions = {
        t: f"node:{p.node.name}" if p.kind == "node" and p.node is not None else str(p.kind)
        for t, p in bp.plans.items()
    }
    initial = bp.initial_counts() | dict(bp.proof.options.initial_marking or {})
    claims = {c.label: c for c in bp.proof.claims}
    tracks = [_story(s)] if s.story else []
    for c in report.claims:
        if c.label == s.counterexample:
            assert c.verdict == "violated", f"{s.slug}: '{c.label}' is {c.verdict}"
            tracks.insert(0, _counterexample(c))
    assert len(tracks) == bool(s.story) + bool(s.counterexample), s.slug
    return {
        "format": 1,
        "slug": s.slug,
        "title": s.title,
        "blurb": s.blurb,
        "svg": s.svg,
        "source": str(s.blueprint.relative_to(ROOT)),
        "net": net_json(bp.spec, env=bp.env, actions=actions),
        "initial": {p: n for p, n in sorted(initial.items()) if n},
        "claims": [_claim(c, claim_options(bp, claims[c.label])) for c in report.claims],
        "tracks": tracks,
    }


@requires_z3
@pytest.mark.parametrize("showcase", SHOWCASES, ids=lambda s: s.slug)
def test_showcase_matches_the_net_it_shows(showcase: Showcase) -> None:
    data = showcase_json(showcase)
    text = json.dumps(data, indent=2, ensure_ascii=False) + "\n"
    path = OUT / f"{showcase.slug}.json"
    if WRITE:
        OUT.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        return
    assert path.exists(), f"{path} is missing; {REGENERATE}"
    assert path.read_text(encoding="utf-8") == text, f"{path.name} drifted; {REGENERATE}"


def test_the_page_embeds_these_showcases() -> None:
    """``docs/index.html`` is what Pages serves; ``npm run play`` builds it from the files."""
    if WRITE:
        pytest.skip("npm run play rebuilds docs/index.html next")
    html = INDEX.read_text(encoding="utf-8")
    found = re.search(r'<script type="application/json" id="site-data">(.*?)</script>', html, re.S)
    assert found is not None, "docs/index.html has no site data; run npm run play"
    embedded = {s["slug"]: s for s in json.loads(found.group(1))["showcases"]}
    files = {p.stem: json.loads(p.read_text(encoding="utf-8")) for p in OUT.glob("*.json")}
    assert embedded == files, "docs/index.html is stale; cd docs/diagrams && npm run play"


@requires_z3
@pytest.mark.parametrize("showcase", SHOWCASES, ids=lambda s: s.slug)
def test_every_counterexample_completes_only_split_transitions(showcase: Showcase) -> None:
    """Each counterexample completes only transitions the player splits and starts from
    the player's initial marking. (`fire.test.ts` checks the split set itself against
    libpetri's `splitInFlight`.)"""
    data = showcase_json(showcase)
    split = {t["name"] for t in data["net"]["transitions"] if t["split"]}
    for track in data["tracks"]:
        if track["id"] != "counterexample":
            continue
        assert track["markings"][0] == data["initial"]
        for fire in track["fires"]:
            if fire.startswith("complete:"):
                assert fire.removeprefix("complete:") in split, fire


def test_every_story_step_names_a_transition() -> None:
    for s in SHOWCASES:
        with _on_path(s.blueprint):
            net = from_config(str(s.blueprint))
        assert isinstance(net, PetriNet)
        names = set(net.spec.transition_names)
        for step in s.story:
            assert step.fire.removeprefix("complete:") in names, (s.slug, step.fire)
