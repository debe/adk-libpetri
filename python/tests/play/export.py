"""A net as the JSON the net player at adk.libpetri.org reads.

The shape follows libpetri's situation nets (``spec/situations/README.md`` in
libpetri): each transition lists its inputs with kind and count, its read,
inhibitor and reset places, its output tree, priority and timing. It is built
from the ``NetSpec``, not from :class:`~adk_libpetri.net.graph.NetGraph`, whose
flat arc list cannot tell an ``and`` output from an ``xor`` one.

``split`` marks a transition the player fires in two clicks, start and
complete, as libpetri's in-flight split (VER-004) verifies it: one with an
output place that some transition tests non-monotonically (an inhibitor, a
reset, an ``all`` or ``at_least`` input). VER-004 also counts terminal places
and conflict priority. The showcase nets have no terminal place, and their
verification does not apply conflict priority (``priority_semantics`` is not
``"conflict"``); ``test_play.py`` checks the set against the one libpetri
reports for each claim.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Mapping
from typing import Any

from adk_libpetri._spec import (
    IMMEDIATE,
    And,
    Forward,
    In,
    NetSpec,
    Out,
    OutPlace,
    Timeout,
    Timing,
    TransitionSpec,
    Xor,
    _out_places,
)

_SANITIZE = re.compile(r"[^A-Za-z0-9_]")
_KIND = {"one": "one", "exactly": "exactly", "all": "all", "at_least": "atLeast"}


def dot_id(prefix: str, name: str) -> str:
    """The DOT node id libpetri-py gives a place (``p_``) or transition (``t_``)."""
    return prefix + _SANITIZE.sub("_", name)


def out_json(o: Out) -> dict[str, Any]:
    match o:
        case OutPlace(p):
            return {"type": "place", "place": p.name}
        case And(cs):
            return {"type": "and", "children": [out_json(c) for c in cs]}
        case Xor(cs):
            return {"type": "xor", "children": [out_json(c) for c in cs]}
        case Timeout(ms, c):
            return {"type": "timeout", "afterMs": ms, "child": out_json(c)}
        case Forward(src, to):
            return {"type": "forward", "from": src.name, "to": to.name}


def _in_json(i: In) -> dict[str, Any]:
    n = i.count if i.kind in ("exactly", "at_least") else 1
    return {"place": i.place.name, "kind": _KIND[i.kind], "n": n}


def _timing_json(t: Timing) -> dict[str, Any] | None:
    if t == IMMEDIATE:
        return None
    return {"kind": t.kind, "earliestMs": t.earliest_ms, "latestMs": t.latest_ms}


def tested_places(spec: NetSpec) -> set[str]:
    """Places some transition tests non-monotonically (VER-004's core rule)."""
    tested: set[str] = set()
    for t in spec.transitions:
        tested.update(p.name for p in (*t.inhibitors, *t.resets))
        tested.update(i.place.name for i in t.inputs if i.kind in ("all", "at_least"))
    return tested


def _split(t: TransitionSpec, tested: Collection[str]) -> bool:
    return t.output is not None and any(p.name in tested for p in _out_places(t.output))


def net_json(
    spec: NetSpec,
    *,
    env: Collection[str] = (),
    actions: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """The net's structure; ``actions`` names each transition's action (``node:fast``)."""
    tested = tested_places(spec)
    return {
        "places": [
            {"name": p.name, "id": dot_id("p_", p.name), "env": p.name in env} for p in spec.places
        ],
        "transitions": [
            {
                "name": t.name,
                "id": dot_id("t_", t.name),
                "inputs": [_in_json(i) for i in t.inputs],
                "reads": [p.name for p in t.reads],
                "inhibitors": [p.name for p in t.inhibitors],
                "resets": [p.name for p in t.resets],
                "output": None if t.output is None else out_json(t.output),
                "priority": t.priority,
                "timing": _timing_json(t.timing),
                "split": _split(t, tested),
                "action": (actions or {}).get(t.name, "move"),
            }
            for t in spec.transitions
        ],
    }
