"""ν-joins in a blueprint: ``match:`` joins tokens by name, ``mint:`` makes the names.

``bp_nu_join`` is the timed escalation with names: each turn mints one, a
reply joins its own turn's clock by it, and a reply after the escalation
joins the retired name and is dropped.
"""

from __future__ import annotations

import dataclasses
from typing import Any, cast

import libpetri as lp
import pytest
import yaml
from google.adk.agents.config_agent_utils import from_config
from google.adk.workflow import FunctionNode

from adk_libpetri.net import NodeError, PetriNet, parse_blueprint
from adk_libpetri.net.blueprint import (
    Blueprint,
    Claim,
    NetScope,
    RelayContractError,
    _contract_names,
    _keep_contract,
    _take,
)
from adk_libpetri.net.counterexample import step_lines, steps
from adk_libpetri.net.proofs import (
    TURNS_LEFT,
    Names,
    _flows,
    claim_options,
    claim_spec,
    names,
    split_nodes,
    turn_spec,
    verify_blueprint,
)
from adk_libpetri.net.report import _claim
from support.smt_proofs import requires_z3

from ._harness import answers, runner_of, session, settled, text_of
from .conftest import BLUEPRINTS, Serve
from .test_blueprint_parse import NODES

NU = BLUEPRINTS / "bp_nu_join"


def load(serve: Serve) -> PetriNet:
    node = from_config(str(NU / "root.yaml"))
    assert isinstance(node, PetriNet)
    return serve(node)


def test_match_keys_each_input_by_where_its_token_holds_the_name() -> None:
    data: dict[str, Any] = {
        "places": {"s": {"type": "str"}, "e": {"type": "NodeError"}, "out": {"type": "NodeError"}},
        "transitions": {
            "T_Join": {"in": ["e", "s"], "match": {"e": "node", "s": "self"}, "out": "out"}
        },
    }
    bp = parse_blueprint("n", data)
    match = bp.spec.transition("T_Join").match
    assert match is not None
    (e, by_node), (s, by_self) = match.keys
    assert (e.name, s.name) == ("e", "s")
    assert by_node(NodeError("turn-1", "c", "m")) == "turn-1"
    assert by_self("turn-1") == "turn-1"
    # The str place is the join's witness: the move forwards the NodeError.
    plan = bp.plans["T_Join"]
    assert plan.witnesses == frozenset({"s"})


def run(data: dict[str, Any], **initial: list[Any]) -> lp.MarkingView:
    """Parse ``data`` (move and emit actions only) and run it from ``initial``."""
    bp = parse_blueprint("n", data)
    return lp.run_sync(bp.spec.build(bp.actions(NetScope())), initial=initial)


S = {"type": "str"}


def test_a_join_of_names_alone_forwards_the_name() -> None:
    data: dict[str, Any] = {
        "places": {"s": S, "t": S, "u": S},
        "transitions": {
            "T_Join": {
                "in": ["s", "t"],
                "match": {"s": "self", "t": "self"},
                "out": "u",
                "relay": {"u": "self"},
            }
        },
    }
    bp = parse_blueprint("n", data)
    match = bp.spec.transition("T_Join").match
    assert match is not None
    [(u, _)] = match.relay_to
    assert u.name == "u"
    # No other matched input carries the name, so the first witness stays in.
    assert bp.plans["T_Join"].witnesses == frozenset({"t"})
    final = run(data, s=["x", "y"], t=["y"])
    assert (final.tokens("u"), final.tokens("s"), final.tokens("t")) == (("y",), ("x",), ())


class _Ctx:
    """The ``Ctx`` methods :func:`_take` calls, over fixed tokens."""

    def __init__(self, tokens: dict[str, Any]) -> None:
        self.tokens = tokens

    def input(self, p: Any) -> Any:
        return self.tokens[p.name]

    inputs = read = input


def value_of(decl: dict[str, Any], **tokens: Any) -> Any:
    """The value a node of transition ``decl`` is handed for ``tokens``."""
    places = {"s": S, "t": S, "u": S, "w": S, "cfg": S, "e": {"type": "NodeError"}}
    data = {"places": places, "transitions": {"T_J": {**decl, "out": "u", "node": "f"}}}
    plan = parse_blueprint("n", data, nodes=NODES).plans["T_J"]
    return _take(cast(Any, _Ctx(tokens)), plan, with_reads=True)


def test_a_join_hands_its_node_the_name_when_only_witnesses_hold_it() -> None:
    selves = {"in": ["s", "t"], "match": {"s": "self", "t": "self"}}
    # A read is no matched input: the name stays in next to it.
    assert value_of({**selves, "read": ["cfg"]}, s="n1", t="n1", cfg="c") == {
        "s": "n1",
        "cfg": "c",
    }
    # Nor is an input the match does not key.
    assert value_of({**selves, "in": ["s", "t", "w"]}, s="n1", t="n1", w="v") == {
        "s": "n1",
        "w": "v",
    }
    # A matched input with the name in a field carries it: the witness leaves.
    err = NodeError("n1", "c", "m")
    by_node = {"in": ["e", "s"], "match": {"e": "node", "s": "self"}, "read": ["cfg"]}
    assert value_of(by_node, e=err, s="n1", cfg="c") == {"e": err, "cfg": "c"}


def test_a_self_input_of_a_count_is_no_witness() -> None:
    decl = {"in": ["s", {"place": "t", "count": 2}], "match": {"s": "self", "t": "self"}}
    # t's list holds the name, so s leaves the value and t's tokens stay in.
    assert value_of(decl, s="n1", t=["n1", "n1"]) == ["n1", "n1"]


def test_when_only_self_inputs_match_the_first_in_in_stays() -> None:
    decl = {"in": ["t", "s"], "match": {"s": "self", "t": "self"}, "out": "u", "node": "f"}
    data = {"places": {"s": S, "t": S, "u": S}, "transitions": {"T_J": decl}}
    plan = parse_blueprint("n", data, nodes=NODES).plans["T_J"]
    # The order of in:, not of match:, picks the one that stays.
    assert plan.witnesses == frozenset({"s"})
    assert value_of(decl, s="n1", t="n1") == "n1"


def test_a_join_picks_its_partner_by_name() -> None:
    work = "bp_nu_join.agent.Work"
    data: dict[str, Any] = {
        "places": {
            "reply": {"type": work},
            "waiting": S,
            "retired": S,
            "answered": {"type": work},
            "dropped": {"type": work},
        },
        "transitions": {
            "Nu_Reply": {
                "in": ["reply", "waiting"],
                "match": {"reply": "turn", "waiting": "self"},
                "out": "answered",
                "priority": 10,
            },
            "Nu_DropLate": {
                "in": ["reply", "retired"],
                "match": {"reply": "turn", "retired": "self"},
                "out": "dropped",
            },
        },
    }
    from bp_nu_join.agent import Work

    late, fresh = Work("late", "n1"), Work("fresh", "n2")
    # The late reply is first in the queue, and Nu_Reply has the higher priority:
    # only the names keep it from answering turn n2.
    final = run(data, reply=[late], waiting=["n2"], retired=["n1"])
    assert (final.tokens("answered"), final.tokens("dropped")) == ((), (late,))
    assert final.tokens("waiting") == ("n2",)
    final = run(data, reply=[late, fresh], waiting=["n2"], retired=["n1"])
    assert (final.tokens("answered"), final.tokens("dropped")) == ((fresh,), (late,))


def test_a_mint_from_a_unit_trigger_forks_one_fresh_name() -> None:
    data: dict[str, Any] = {
        "places": {"go": {}, "a": S, "b": S},
        "transitions": {"T_Fork": {"in": ["go"], "out": {"and": ["a", "b"]}, "mint": ["a", "b"]}},
    }
    final = run(data, go=[None])
    [a], [b] = final.tokens("a"), final.tokens("b")
    assert a == b and a.startswith("T_Fork#")


NAMES = "bp_nu_join.names"


def test_names_in_nested_optional_and_pydantic_fields() -> None:
    order = {"type": f"{NAMES}.Order"}
    places = {"o": order, "o2": order, "s": S, "pj": {"type": f"{NAMES}.PJob"}}
    places |= {
        "pj2": {"type": f"{NAMES}.PJob"},
        "p": {"type": f"{NAMES}.Priced"},
        "p2": {"type": f"{NAMES}.Priced"},
    }
    data: dict[str, Any] = {
        "places": places,
        "transitions": {
            # A nested key, relayed on the same path.
            "T_Job": {
                "in": ["o", "s"],
                "match": {"o": "job.id", "s": "self"},
                "out": "o2",
                "relay": {"o2": "job.id"},
            }
        },
    }
    from bp_nu_join.names import Held, Job, Order, PJob

    keyed = Order(Job("n1"))
    final = run(data, o=[keyed], s=["n0", "n1"])
    assert (final.tokens("o2"), final.tokens("s")) == ((keyed,), ("n0",))

    # A key through a Job | None step: a None job has no name, so it never joins.
    held = {"type": f"{NAMES}.Held"}
    data["places"] |= {"h": held, "h2": held}
    data["transitions"] = {
        "T_Held": {
            "in": ["h", "s"],
            "match": {"h": "job.id", "s": "self"},
            "out": "h2",
            "relay": {"h2": "job.id"},
        }
    }
    final = run(data, h=[Held(), Held(Job("n1"))], s=["n1"])
    assert (final.tokens("h2"), final.tokens("h")) == ((Held(Job("n1")),), (Held(),))

    # A str | None field is a name, and so is a str field next to an annotation
    # only a type checker resolves.
    data["transitions"] = {
        "T_Note": {"in": ["o", "s"], "match": {"o": "note", "s": "self"}, "out": "o2"},
        "T_Priced": {"in": ["p", "s"], "match": {"p": "turn", "s": "self"}, "out": "p2"},
    }
    plans = parse_blueprint("n", data).plans
    assert plans["T_Note"].witnesses == plans["T_Priced"].witnesses == frozenset({"s"})

    # mint: as one string, into a pydantic field and into a nested dataclass field.
    data["transitions"] = {
        "T_P": {"in": ["pj"], "out": "pj2", "mint": "pj2.id"},
        "T_O": {"in": ["o"], "out": "o2", "mint": ["o2.job.id"]},
    }
    final = run(data, pj=[PJob()], o=[Order(Job("old", 3), "x")])
    [pj], [o] = final.tokens("pj2"), final.tokens("o2")
    assert isinstance(pj, PJob) and pj.id.startswith("T_P#")
    assert o.job.id.startswith("T_O#") and (o.job.n, o.note) == (3, "x")


async def test_an_answer_in_time_joins_its_own_turns_name(serve: Serve) -> None:
    from bp_nu_join import agent

    agent.SEEN.clear()
    node = load(serve)
    s = await session(node)
    turn = await s.say("fast")
    assert turn.error is None, turn.error
    [answer] = answers(turn.events, "nu_join")
    assert answer.output == agent.Work("answer to fast", agent.SEEN[0])
    assert agent.SEEN[0]  # a minted name, not the open_work default ""
    snap = await settled(runner_of(node, s), lambda m: not m.action_in_flight)
    left = {p.name: snap.marking.count(p.name) for p in node.spec.places}
    assert {p: n for p, n in left.items() if n} == {}  # the sent answer is drained too


async def test_a_relay_that_renames_the_name_fails_its_turn(
    serve: Serve, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Nu_Ask relays the name (NU-051), which the ν proofs assume: a specialist that
    # answers under another name breaks it, and the run fails rather than let the
    # reply join a name it was never asked under.
    from bp_nu_join import agent

    async def renaming(node_input: agent.Work) -> agent.Work:
        return agent.Work(f"answer to {node_input.text}", "forged")

    monkeypatch.setattr(agent, "specialist", renaming)
    node = load(serve)
    assert node.blueprint.plans["Nu_Ask"].contract == (("reply", "work", ("turn",)),)
    s = await session(node)
    turn = await s.say("fast")
    assert turn.error is not None
    assert isinstance(turn.error, RelayContractError), turn.error
    assert "put 'forged' at turn on reply" in str(turn.error), turn.error


async def test_a_relay_that_renames_its_input_in_place_fails_its_turn(
    serve: Serve, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The node gets its input token itself: the names it took are read before it runs.
    from bp_nu_join import agent

    async def in_place(node_input: agent.Work) -> agent.Work:
        object.__setattr__(node_input, "turn", "forged")
        return node_input

    monkeypatch.setattr(agent, "specialist", in_place)
    s = await session(load(serve))
    turn = await s.say("fast")
    assert isinstance(turn.error, RelayContractError), turn.error
    assert "put 'forged' at turn on reply" in str(turn.error), turn.error


def test_a_relay_with_a_read_or_a_second_input_reads_the_name_from_its_own_input() -> None:
    # The node's value is {place: token} here, or a list for an all input: the
    # contract reads the name from the input that carries it, not the whole value.
    from bp_nu_join.agent import Work

    cfg = {"cfg": S, "extra": S}
    ask = {"in": ["work"], "out": "reply", "node": "specialist"}
    for decl, tokens in (
        ({**ask, "read": ["cfg"]}, {"work": Work("q", "N1"), "cfg": "x"}),
        ({**ask, "in": ["work", "extra"]}, {"work": Work("q", "N1"), "extra": "x"}),
        ({**ask, "in": [{"place": "work", "all": True}]}, {"work": [Work("q", "N1")]}),
    ):
        plan = nu_variant(cfg, Nu_Ask=decl).plans["Nu_Ask"]
        assert plan.contract == (("reply", "work", ("turn",)),), decl
        value = _take(cast(Any, _Ctx(tokens)), plan, with_reads=True)
        held = _contract_names(plan, value)
        if isinstance(value, list):
            value.pop()  # a node that empties its all input still passes the name on
        [reply] = [p for p in plan.branches[0].places if p.name == "reply"]
        _keep_contract(plan, held, [(reply, Work("answer", "N1"))])
        for bad in (Work("answer", "forged"), "no field"):
            with pytest.raises(RelayContractError, match="took the name 'N1'"):
                _keep_contract(plan, held, [(reply, bad)])


def test_a_relay_whose_names_are_not_declared_is_not_checked() -> None:
    # The joins key reply by self, but Nu_Ask takes the name at work.turn: the names
    # are not declared, the ν proofs assume nothing, so no contract is checked.
    bp = nu_variant(
        {"reply": S, "dropped": S},
        Nu_Reply={
            "in": ["reply", "waiting"],
            "match": {"reply": "self", "waiting": "self"},
            "out": "eventOut",
            "priority": 10,
            "action": "emit",
        },
        Nu_DropLate={
            "in": ["reply", "retired"],
            "match": {"reply": "self", "retired": "self"},
            "out": "dropped",
        },
    )
    found = names(bp)
    assert found is not None and not found.declared
    assert bp.plans["Nu_Ask"].contract == ()


async def test_a_late_reply_joins_the_retired_name_and_is_dropped(serve: Serve) -> None:
    from bp_nu_join import agent

    agent.SEEN.clear()
    agent.RELEASE.clear()
    node = load(serve)
    s = await session(node)
    try:
        turn = await s.say("slow")
    finally:
        # The turn ended on the escalation's answer, so the reply comes after it.
        agent.RELEASE.set()
    assert turn.error is None, turn.error
    [answer] = answers(turn.events, "nu_join")
    assert text_of(answer) == "a specialist will follow up"
    snap = await settled(
        runner_of(node, s), lambda m: m.marking.count("dropped") and not m.action_in_flight
    )
    [dropped] = snap.marking.tokens("dropped")
    assert dropped == agent.Work("answer to slow", agent.SEEN[0])
    for p in ("reply", "retired", "waiting", "work"):
        assert snap.marking.count(p) == 0, p
    # The next turn mints a name of its own and answers in time.
    again = await s.say("fast")
    assert again.error is None, again.error
    [answer] = answers(again.events, "nu_join")
    assert answer.output == agent.Work("answer to fast", agent.SEEN[1])
    assert agent.SEEN[1] != agent.SEEN[0]


def test_typed_ids_are_names_and_a_newtype_of_str_takes_a_mint() -> None:
    from bp_nu_join.names import Lane, Sid, Tid, Typed

    typed = {"type": f"{NAMES}.Typed"}
    token = Typed(Sid("a"), Tid("a"), Lane.A, "a")
    # A str subclass, a NewType of str, a StrEnum and a Literal of strs all join.
    for name in ("sid", "tid", "lane", "kind"):
        data: dict[str, Any] = {
            "places": {"w": typed, "s": S, "w2": typed},
            "transitions": {
                "T_J": {"in": ["w", "s"], "match": {"w": name, "s": "self"}, "out": "w2"}
            },
        }
        final = run(data, w=[token], s=["q", "a"])
        assert (final.tokens("w2"), final.tokens("s")) == ((token,), ("q",)), name
    # fresh_name()'s plain str is a Tid, so a mint can write one.
    data = {
        "places": {"w": typed, "w2": typed},
        "transitions": {"T_M": {"in": ["w"], "out": "w2", "mint": ["w2.tid"]}},
    }
    [minted] = run(data, w=[token]).tokens("w2")
    assert minted.tid.startswith("T_M#") and minted.sid == "a"


async def test_a_mounted_mint_and_match_work_on_the_prefixed_places(serve: Serve) -> None:
    node = from_config(str(NU / "mount.yaml"))
    assert isinstance(node, PetriNet)
    node = serve(node)
    match = node.spec.transition("first/Pair_Join").match
    assert match is not None
    assert [p.name for p, _ in match.keys] == ["first/tag", "first/held"]
    s = await session(node)
    turn = await s.say("go")
    assert turn.error is None, turn.error
    [answer] = answers(turn.events, "nu_mount")
    r1, r2 = text_of(answer).split()
    # Each instance joined the name its own Pair_Open minted, a fresh one each.
    assert r1 and r2 and r1 != r2
    snap = await settled(runner_of(node, s), lambda m: not m.action_in_flight)
    for inst in ("first", "second"):
        assert snap.marking.count(f"{inst}/tag") == snap.marking.count(f"{inst}/held") == 0


# -- proofs ----------------------------------------------------------------


def nu_variant(
    places: dict[str, Any] | None = None,
    turn: dict[str, Any] | None = None,
    *,
    env: list[str] | None = None,
    claims: list[Any] | None = None,
    **transitions: Any,
) -> Blueprint:
    """``bp_nu_join`` with ``places`` added, ``turn``, ``env`` and ``claims`` set
    and ``transitions`` laid over its own (``None`` drops one)."""
    from bp_nu_join import agent

    data = yaml.safe_load((NU / "root.yaml").read_text())
    data["places"].update(places or {})
    if turn is not None:
        data["turn"] = turn
    if env is not None:
        data["env"] = env
    if claims is not None:
        data["prove"]["claims"] = claims
    for t, decl in transitions.items():
        if decl is None:
            del data["transitions"][t]
        else:
            data["transitions"][t] = decl
    body = {k: v for k, v in data.items() if k not in ("agent_class", "name", "nodes")}
    fns = (agent.open_work, agent.specialist, agent.canned_reply)
    nodes = {f.__name__: FunctionNode(func=f) for f in fns}
    return parse_blueprint("nu_join", body, nodes=nodes, package="bp_nu_join")


RELAY_NOTE = (
    "relay contract (NU-051) for node Nu_Ask: a run puts the name it took into each place it "
    "marks that carries one, in the same field; checked at run time (a run that breaks it "
    "fails as the node's error: RelayContractError, or a NodeError on its error: branch)"
)


def test_the_names_are_the_mints_the_carriers_between_and_the_relay_nodes() -> None:
    bp = load_bp()
    assert names(bp) == Names(("Nu_Start",), ("work",), ("Nu_Ask",), (RELAY_NOTE,))
    deadlock, *_ = bp.proof.claims
    two = claim_options(bp, deadlock)
    assert (two["fragment_mode"], two["carrier_places"]) == ("extended", ["work"])
    # Over two turns Nu_Start is split, and its deposit is what mints.
    assert two["mint_transitions"] == ["complete:Nu_Start:run"]
    assert claim_options(bp, deadlock, 1)["mint_transitions"] == ["Nu_Start"]
    # Nu_Ask's run carries the name, which libpetri cannot split: it stays whole.
    spec = turn_spec(bp)
    assert spec is not None
    assert "complete:Nu_Start:run" in spec.transition_names
    assert "complete:Nu_Ask:run" not in spec.transition_names
    assert "turn:quiet:Nu_Ask" not in two["initial_marking"]
    assert "turn:quiet:Nu_Ask" not in two["sink_places"]


def test_a_net_without_a_match_passes_no_names() -> None:
    bp = nu_variant(Nu_Reply=None, Nu_DropLate=None)
    assert names(bp) is None
    assert "mint_transitions" not in claim_options(bp, bp.proof.claims[0])


def load_bp() -> Blueprint:
    node = from_config(str(NU / "root.yaml"))
    assert isinstance(node, PetriNet)
    return node.blueprint


@requires_z3
def test_no_late_reply_is_stranded_over_one_turn_and_two() -> None:
    bp = load_bp()
    for k in (1, None):
        proofs = verify_blueprint(bp, k)
        assert [(p.label, p.proven) for p in proofs] == [
            ("deadlock_free", True),
            ("no reply is stranded", True),
            ("no retired name is stranded", True),
        ], [p.result.reason or p.result.report for p in proofs]
        # Decided name by name, not by the name-blind over-approximation.
        assert all("Route B" in p.result.report for p in proofs)
        assert all(RELAY_NOTE in p.notes for p in proofs)


@requires_z3
def test_without_the_drop_a_late_reply_is_stranded() -> None:
    bp = nu_variant(Nu_DropLate=None)
    deadlock, reply, retired = verify_blueprint(bp, 1)
    assert reply.violated and retired.violated and deadlock.violated
    assert "Route B" in reply.result.report
    result = _claim("nu_join", reply, bp.proof.claims[1])
    assert result.markings[-1].get("reply") and result.markings[-1].get("retired")
    assert "at rest with a token left on reply" in step_lines(result)[-1]
    ss = steps(result)
    assert ss[-1].bad == {"reply"}
    assert not any(s.bad for s in ss[:-1])  # the claim breaks at rest: the last step only


@requires_z3
def test_without_the_drop_a_late_reply_is_stranded_over_two_turns() -> None:
    proofs = verify_blueprint(nu_variant(Nu_DropLate=None), None)
    assert [(p.label, p.violated) for p in proofs] == [
        ("deadlock_free", True),
        ("no reply is stranded", True),
        ("no retired name is stranded", True),
    ], [p.result.reason or p.result.report for p in proofs]
    assert all("Route B" in p.result.report for p in proofs)


@requires_z3
def test_a_mint_that_leaves_a_key_without_a_fresh_name_proves_nothing() -> None:
    # Nu_Start puts waiting down unminted: its token is no name Nu_Reply can join by.
    start = {
        "in": ["userIn"],
        "out": {"and": ["work", "waiting"]},
        "node": "open_work",
        "mint": ["work.turn"],
    }
    bp = nu_variant(Nu_Start=start)
    nu = names(bp)
    assert nu is not None and nu.mints == ()
    assert any("Nu_Start is not declared to mint" in n for n in nu.notes)
    assert any("add waiting to its mint:" in n for n in nu.notes)
    assert not any(p.proven for p in verify_blueprint(bp, 1))


NO_MINT = (
    "Nu_Start has no mint:, yet its tokens reach the join keys reply, retired, waiting: they "
    "hold no fresh name, so the joins cannot tell them apart and libpetri cannot decide the "
    "claims by name (libpetri's reason may also name a node that only passes the name on, "
    "which needs no mint:); add mint: [waiting, work.turn] to Nu_Start"
)


def test_a_net_that_forgets_mint_names_the_transition_to_mint_in() -> None:
    # libpetri's reason names Nu_Ask too, which only relays the name: the note
    # points at Nu_Start alone.
    start = {"in": ["userIn"], "out": {"and": ["work", "waiting"]}, "node": "open_work"}
    bp = nu_variant(Nu_Start=start)
    assert names(bp) == Names((), (), (), (NO_MINT,))
    if lp.z3_available():
        proofs = verify_blueprint(bp, 1)
        assert [p.result.verdict for p in proofs] == ["unknown"] * 3
        assert all(p.notes == (NO_MINT,) for p in proofs)


def test_a_missing_mint_is_asked_of_the_first_transition_whose_tokens_hold_a_name() -> None:
    # Nu_In starts the tokens but puts a Content down, which cannot hold a name:
    # the note asks the mint of Nu_Start, and that line loads.
    unminted = {"in": ["msg"], "out": {"and": ["work", "waiting"]}, "node": "open_work"}
    bp = nu_variant(
        {"msg": {"type": "Content"}},
        Nu_In={"in": ["userIn"], "out": "msg"},
        Nu_Start=unminted,
    )
    nu = names(bp)
    assert nu is not None
    assert nu.notes == (
        NO_MINT.replace("Nu_Start has no", "Nu_In has no").replace(
            "add mint: [waiting, work.turn] to Nu_Start",
            "Nu_In's tokens cannot hold a name, so add mint: [waiting, work.turn] to "
            "Nu_Start, which takes them on toward the keys",
        ),
    )
    fixed = nu_variant(
        {"msg": {"type": "Content"}},
        Nu_In={"in": ["userIn"], "out": "msg"},
        Nu_Start={**unminted, "mint": ["waiting", "work.turn"]},
    )
    assert names(fixed) == Names(("Nu_Start",), ("work",), ("Nu_Ask",), (RELAY_NOTE,))


def test_a_missing_mint_no_output_can_hold_is_not_given_a_line() -> None:
    # Nu_Start puts a Content on msg and a str on waiting: msg cannot take a
    # mint, and no one transition takes both on, so no mint: line would load.
    bp = nu_variant(
        {"msg": {"type": "Content"}},
        Nu_Start={"in": ["userIn"], "out": {"and": ["msg", "waiting"]}, "node": "open_work"},
        Nu_Open={"in": ["msg"], "out": "work", "node": "open_work"},
    )
    nu = names(bp)
    assert nu is not None
    assert nu.notes == (
        NO_MINT.replace(
            "add mint: [waiting, work.turn] to Nu_Start",
            "add mint: to the first transition that writes the name into a str place "
            "or a str field",
        ),
    )


@requires_z3
def test_a_relay_whose_plain_output_is_tested_proves_nothing() -> None:
    # Nu_Ask stays whole, but Nu_Late inhibits its unit output: libpetri would
    # split it (VER-004) and refuses, since it writes a name-carrying place.
    bp = nu_variant(
        {"asked": {}, "late": {}},
        Nu_Ask={"in": ["work"], "out": {"and": ["reply", "asked"]}, "node": "specialist"},
        Nu_Late={"in": ["due"], "inhibit": ["asked"], "out": "late"},
    )
    assert "Nu_Ask" not in split_nodes(bp)
    for k in (1, None):
        proofs = verify_blueprint(bp, k)
        assert not any(p.proven for p in proofs)
        for p in proofs:
            reason = p.result.reason or ""
            assert reason.startswith("transition 'Nu_Ask'") and "VER-004" in reason, reason


def test_a_permit_holds_no_name() -> None:
    # The permit comes back from Nu_Escalate, which takes a name: a unit token
    # holds none, so the permit is no carrier and Nu_Start stays a mint.
    bp = nu_variant(
        {"permit": {"seed": 1}},
        Nu_Start={
            "in": ["userIn", "permit"],
            "out": {"and": ["work", "waiting"]},
            "node": "open_work",
            "mint": ["work.turn", "waiting"],
        },
        Nu_Escalate={
            "in": ["waiting"],
            "out": {"and": ["retired", "due", "permit"]},
            "timing": {"delayed": 2000},
        },
    )
    assert names(bp) == Names(("Nu_Start",), ("work",), ("Nu_Ask",), (RELAY_NOTE,))
    if lp.z3_available():
        _, reply, retired = verify_blueprint(bp, 1)
        assert reply.proven and retired.proven, [reply.result.reason, retired.result.reason]
        assert "Route B" in reply.result.report and "Route B" in retired.result.report


def test_a_node_join_is_left_whole_and_no_relay_is_assumed_for_it() -> None:
    bp = nu_variant(
        Nu_DropLate={
            "in": ["reply", "retired"],
            "match": {"reply": "turn", "retired": "self"},
            "out": "fallback",
            "node": "canned_reply",
        }
    )
    nu = names(bp)
    assert nu is not None
    assert (nu.relays, nu.notes) == (("Nu_Ask", "Nu_DropLate"), (RELAY_NOTE,))
    assert "Nu_DropLate" not in split_nodes(bp)


HOP = {
    "places": {"work2": {"type": ".agent.Work"}},
    "Nu_Hop": {"in": ["work"], "out": "work2", "action": "move"},
    "Nu_Ask": {"in": ["work2"], "out": "reply", "node": "specialist"},
}


def test_a_name_is_carried_over_several_hops() -> None:
    # work2 is no mint target: only following the name from work through
    # Nu_Hop makes it a carrier, and Nu_Ask a relay.
    bp = nu_variant(**HOP)
    assert names(bp) == Names(("Nu_Start",), ("work", "work2"), ("Nu_Ask",), (RELAY_NOTE,))
    deadlock, *_ = bp.proof.claims
    assert claim_options(bp, deadlock)["carrier_places"] == ["work", "work2"]


@requires_z3
def test_a_name_carried_over_several_hops_is_proven() -> None:
    bp = nu_variant(**HOP)
    for k in (1, None):
        proofs = verify_blueprint(bp, k)
        assert all(p.proven for p in proofs), [p.result.reason or p.result.report for p in proofs]
        assert all("Route B" in p.result.report for p in proofs)


REMINT: dict[str, Any] = {
    "places": {"q1": S, "q2": S, "x": S, "y": S, "joined": S},
    "transitions": {
        "T_Ask": {"in": ["userIn"], "out": {"and": ["q1", "q2"]}, "mint": ["q1", "q2"]},
        "T_A": {"in": ["q1"], "out": "x", "mint": ["x"]},
        "T_B": {"in": ["q2"], "out": "y", "mint": ["y"]},
        "T_Join": {"in": ["x", "y"], "match": {"x": "self", "y": "self"}, "out": "joined"},
        "T_Emit": {"in": ["joined"], "out": "eventOut", "action": "emit"},
    },
    "prove": {
        "options": {"sinks": ["eventOut"]},
        "claims": [
            "deadlock_free",
            {"joined_or_dead_lettered": "x"},
            {"unreachable": ["joined"]},
        ],
    },
}


def test_a_name_a_mint_takes_does_not_pass_through_it() -> None:
    # T_A and T_B each put a fresh name down: q1 and q2 lead to no key.
    bp = parse_blueprint("n", REMINT)
    assert names(bp) == Names(("T_Ask", "T_A", "T_B"), (), ())
    final = run(REMINT, userIn=["go"])
    [x], [y] = final.tokens("x"), final.tokens("y")
    assert x != y and not final.tokens("joined")


@requires_z3
def test_two_fresh_names_never_join() -> None:
    deadlock, stranded, joined = verify_blueprint(parse_blueprint("n", REMINT), 1)
    assert deadlock.violated and stranded.violated, [deadlock.result.reason]
    assert joined.proven
    assert "Route B" in stranded.result.report


def text_key(bp_key: str) -> dict[str, Any]:
    return {
        "in": ["reply", "waiting"],
        "match": {"reply": bp_key, "waiting": "self"},
        "out": "eventOut",
        "priority": 10,
        "action": "emit",
    }


def test_a_key_on_another_field_than_the_name_declares_no_names() -> None:
    bp = nu_variant(Nu_Reply=text_key("text"))
    nu = names(bp)
    assert nu is not None and not nu.declared
    assert (nu.mints, nu.carriers) == ((), ())
    # Two keys read reply, each on its own field: each sees the other's.
    assert nu.notes == (
        "Nu_Reply keys reply by text, but the name reaches it at turn (as Nu_DropLate keys "
        "it): names are not declared, so libpetri cannot use its ν route",
        "Nu_DropLate keys reply by turn, but the name reaches it at text (as Nu_Reply keys "
        "it): names are not declared, so libpetri cannot use its ν route",
    )
    deadlock, *_ = bp.proof.claims
    assert "mint_transitions" not in claim_options(bp, deadlock, 1)
    if lp.z3_available():
        proofs = verify_blueprint(bp, 1)
        assert not any(p.proven or p.violated for p in proofs[:2]), [
            p.result.reason for p in proofs
        ]
    # With one key on reply, the field its name reaches it at is Nu_Start's mint.
    nu = names(nu_variant(Nu_Reply=text_key("text"), Nu_DropLate=None))
    assert nu is not None and not nu.declared
    assert nu.notes == (
        "Nu_Reply keys reply by text, but the name reaches it at turn (minted by Nu_Start): "
        "names are not declared, so libpetri cannot use its ν route",
    )


def test_a_mint_that_takes_a_name_declares_no_names() -> None:
    # Nu_Escalate takes the key waiting and mints retired: libpetri would read
    # it as relaying waiting's name, where the run writes a fresh one.
    escalate = {
        "in": ["waiting"],
        "out": {"and": ["retired", "due"]},
        "timing": {"delayed": 2000},
        "mint": ["retired"],
    }
    bp = nu_variant(Nu_Escalate=escalate)
    nu = names(bp)
    assert nu is not None and not nu.declared and nu.mints == ()
    assert any("Nu_Escalate takes the name on waiting and mints a fresh one" in n for n in nu.notes)
    if lp.z3_available():
        assert not any(p.proven for p in verify_blueprint(bp, 1))


def test_a_mint_whose_fresh_names_reach_no_key_is_no_nu_mint() -> None:
    # Nu_Escalate forwards waiting's name to retired and mints log, which no
    # join keys: libpetri reads it as a forward, and the names stay declared.
    escalate = {
        "in": ["waiting"],
        "out": {"and": ["retired", "due", "log"]},
        "timing": {"delayed": 2000},
        "mint": ["log"],
    }
    bp = nu_variant({"log": S}, Nu_Escalate=escalate)
    nu = names(bp)
    assert nu is not None and nu.declared
    assert (nu.mints, nu.carriers, nu.notes) == (("Nu_Start",), ("work",), (RELAY_NOTE,))
    if lp.z3_available():
        _, reply, retired = verify_blueprint(bp, 1)
        assert reply.proven and retired.proven, [reply.result.reason, retired.result.reason]


def test_an_error_branch_a_join_keys_is_no_place_to_mint_into() -> None:
    # Nu_Start's error branch marks failed with a NodeError, and Nu_Fail keys it:
    # mint: cannot name failed (the loader refuses it), so the note says why.
    start = {
        "in": ["userIn"],
        "out": {"xor": {"default": {"and": ["work", "waiting"]}, "error": "failed"}},
        "node": "open_work",
        "mint": ["work.turn", "waiting"],
    }
    fail = {
        "in": ["failed", "retired"],
        "match": {"failed": "node", "retired": "self"},
        "out": "oops",
    }
    bp = nu_variant(
        {"failed": {"type": "NodeError"}, "oops": {"type": "NodeError"}},
        Nu_Start=start,
        Nu_Fail=fail,
    )
    nu = names(bp)
    assert nu is not None and nu.mints == ()
    [note] = [n for n in nu.notes if n.startswith("Nu_Start is not declared to mint")]
    assert "its error branch or timeout marks failed" in note
    assert "a NodeError holds the node's name" in note
    assert "add failed to its mint:" not in note
    if lp.z3_available():
        proofs = verify_blueprint(bp, 1)
        assert not any(p.proven for p in proofs)
        assert all(note in p.notes for p in proofs)


def error_branch_budget(**extra: Any) -> Blueprint:
    """Nu_Start takes the budget and has a mint:, but its error branch keeps it off
    the declared mints (failed cannot go into mint:)."""
    start = {
        "in": ["userIn", "budget"],
        "out": {"xor": {"default": {"and": ["work", "waiting"]}, "error": "failed"}},
        "node": "open_work",
        "mint": ["work.turn", "waiting"],
    }
    fail = {
        "in": ["failed", "retired"],
        "match": {"failed": "node", "retired": "self"},
        "out": "oops",
    }
    bp = nu_variant(
        {"failed": {"type": "NodeError"}, "oops": {"type": "NodeError"}, "budget": {"seed": 1}},
        Nu_Start=start,
        Nu_Fail=fail,
        **extra,
    )
    return replace_options(bp, budget_places=("budget",))


def test_a_budget_on_a_mint_its_error_branch_undeclares_points_at_that_note() -> None:
    # The budget note sends the user to Nu_Start's own note, not to its mint:.
    bp = error_branch_budget()
    [claim, *_] = bp.proof.claims
    assert "budget_places" not in claim_options(bp, claim)
    notes = verify_notes(bp, claim)
    [note] = [n for n in notes if n.startswith("budget_places is not passed")]
    assert "Nu_Start has a mint: that verify does not declare (see its note)" in note
    assert note.endswith("then the budget is passed"), note
    assert not any("add the names to its mint:" in n for n in notes), notes


def test_a_refused_and_a_plain_budget_consumer_each_get_a_note() -> None:
    # Nu_Copy also takes the budget and puts a name down with no mint:, so fixing
    # Nu_Start alone does not pass the budget, and its note must not say it does.
    copy = {"in": ["due", "budget"], "out": "waiting", "node": "canned_reply"}
    bp = error_branch_budget(Nu_Copy=copy)
    [claim, *_] = bp.proof.claims
    assert "budget_places" not in claim_options(bp, claim)
    notes = [n for n in verify_notes(bp, claim) if n.startswith("budget_places is not passed")]
    assert len(notes) == 2, notes
    [refused] = [n for n in notes if "Nu_Start has a mint: that verify does not declare" in n]
    assert refused.endswith("Nu_Copy still keeps it out"), refused
    assert any("Nu_Copy does not mint them" in n for n in notes), notes
    assert not any("then the budget is passed" in n for n in notes), notes


def fork_join(keyed: bool, **j1: Any) -> Blueprint:
    """T_Fork mints a, b (and w); the join T_J1 of a and b mints z, which T_J2
    keys against w when ``keyed`` and T_Emit answers with otherwise."""
    fork = ["a", "b", "w"] if keyed else ["a", "b"]
    ts: dict[str, Any] = {
        "T_Fork": {"in": ["userIn"], "out": {"and": fork}, "mint": fork},
        "T_J1": {"in": ["a", "b"], "match": {"a": "self", "b": "self"}, "out": "z", **j1},
        "T_Emit": {"in": ["done" if keyed else "z"], "out": "eventOut", "action": "emit"},
    }
    if keyed:
        ts["T_J2"] = {"in": ["z", "w"], "match": {"z": "self", "w": "self"}, "out": "done"}
    stranded = "w" if keyed else "a"
    claims = ["deadlock_free", {"joined_or_dead_lettered": stranded}]
    places = {p: S for p in ("a", "b", "w", "z", "done")}
    return parse_blueprint("n", {"places": places, "transitions": ts, "prove": {"claims": claims}})


JOIN_REMINT = (
    "T_J1 is a join and mints into z, which carries a name a join keys: libpetri gives a "
    "join no mint role and reads that output as a re-mint (NU-010, NU-054), so libpetri "
    "cannot decide the claims by name; mint the new name in a plain transition after the join"
)


def test_a_join_that_mints_into_a_key_is_no_mint() -> None:
    bp = fork_join(True, mint=["z"])
    nu = names(bp)
    assert nu is not None and nu.declared
    assert (nu.mints, nu.notes) == (("T_Fork",), (JOIN_REMINT,))
    if lp.z3_available():
        proofs = verify_blueprint(bp, 1)
        assert [p.result.verdict for p in proofs] == ["unknown", "unknown"]
        assert all(JOIN_REMINT in p.notes for p in proofs)


@requires_z3
def test_a_join_may_mint_into_a_place_no_join_keys() -> None:
    bp = fork_join(False, mint=["z"])
    assert names(bp) == Names(("T_Fork", "T_J1"), (), ())
    for k in (1, None):
        proofs = verify_blueprint(bp, k)
        assert all(p.proven for p in proofs), [p.result.reason or p.result.report for p in proofs]


def test_a_join_that_relays_and_mints_is_a_mint() -> None:
    # T_J1 relays the joined name to r, which T_J2 keys against h, and mints z:
    # its relay target is no place it fails to mint.
    bp = parse_blueprint(
        "n",
        {
            "places": {p: S for p in ("a", "b", "z", "r", "h", "done")},
            "transitions": {
                "T_Fork": {
                    "in": ["userIn"],
                    "out": {"and": ["a", "b", "h"]},
                    "mint": ["a", "b", "h"],
                },
                "T_J1": {
                    "in": ["a", "b"],
                    "match": {"a": "self", "b": "self"},
                    "out": {"and": ["z", "r"]},
                    "relay": {"r": "self"},
                    "mint": ["z"],
                },
                "T_J2": {"in": ["r", "h"], "match": {"r": "self", "h": "self"}, "out": "done"},
                "T_Emit": {"in": ["done"], "out": "eventOut", "action": "emit"},
                "T_Drop": {"in": ["z"], "out": "eventOut", "action": "emit"},
            },
            "prove": {
                "claims": [
                    "deadlock_free",
                    {"joined_or_dead_lettered": "h"},
                    {"joined_or_dead_lettered": "r"},
                ]
            },
        },
    )
    nu = names(bp)
    assert nu is not None and nu.declared
    assert (nu.mints, nu.notes) == (("T_Fork", "T_J1"), ())
    if lp.z3_available():
        # libpetri reads T_J1 as a mint of z beside its relay to r, not as a re-mint.
        for k in (1, None):
            proofs = verify_blueprint(bp, k)
            assert all(p.proven for p in proofs), [
                p.result.reason or p.result.report for p in proofs
            ]


def test_joined_or_dead_lettered_runs_over_two_turns_with_exact_arrivals_and_no_abort() -> None:
    bp = load_bp()
    _, reply, _ = bp.proof.claims
    two = claim_options(bp, reply)
    assert two["initial_marking"][TURNS_LEFT] == 1  # two turns by default, as deadlock_free
    assert "sink_places" not in two  # at rest, with no sinks
    assert TURNS_LEFT not in claim_options(bp, reply, 1)["initial_marking"]
    # Another env place arrives exactly once a turn, and turnAbort never does.
    bp = nu_variant(
        {"sig": {}, "sigged": {}, "aborted": {}},
        env=["sig"],
        claims=[{"joined_or_dead_lettered": "reply"}, {"unreachable": ["aborted"]}],
        Nu_Sig={"in": ["sig"], "out": "sigged"},
        Nu_Abort={"in": ["turnAbort"], "out": "aborted"},
    )
    stranded, safety = bp.proof.claims
    at_rest, safe = claim_options(bp, stranded), claim_options(bp, safety)
    assert at_rest["environment_places"] == ["sig"]
    assert safe["environment_places"] == ["sig", "turnAbort"]
    assert repr(at_rest["environment_mode"]) == repr(lp.arrivals(2, 2))
    assert repr(safe["environment_mode"]) == repr(lp.arrivals(1))


def open_job(node_input: Any = None) -> Any:
    from bp_nu_join.names import Job

    return Job("")


def respond(node_input: Any = None) -> Any:
    from google.adk.models.llm_response import LlmResponse

    return LlmResponse()


JOB_NODES = {"open_job": FunctionNode(func=open_job), "respond": FunctionNode(func=respond)}
STRANDED_WAITING = ["deadlock_free", {"joined_or_dead_lettered": "waiting"}]


def test_an_emit_between_a_mint_and_a_key_declares_no_names() -> None:
    # The Event T_Tick emits has an id field, as the minted Job has: only the
    # emit says the name does not pass.
    data: dict[str, Any] = {
        "places": {"job": {"type": f"{NAMES}.Job"}, "waiting": S, "ev": {"type": "Event"}},
        "transitions": {
            "T_Start": {
                "in": ["userIn"],
                "out": {"and": ["job", "waiting"]},
                "node": "open_job",
                "mint": ["job.id", "waiting"],
            },
            "T_Tick": {"in": ["job"], "out": "ev", "action": "emit"},
            "T_Reply": {
                "in": ["ev", "waiting"],
                "match": {"ev": "id", "waiting": "self"},
                "out": "eventOut",
                "action": "move",
            },
        },
        "prove": {"claims": STRANDED_WAITING},
    }
    bp = parse_blueprint("n", data, nodes=JOB_NODES)
    nu = names(bp)
    assert nu is not None and not nu.declared
    assert any(
        "T_Tick's emit puts a new Event on ev, which holds no name it took" in n for n in nu.notes
    )
    if lp.z3_available():
        assert not any(p.proven for p in verify_blueprint(bp, 1))


def test_a_stock_subnet_between_a_mint_and_a_key_declares_no_names() -> None:
    data: dict[str, Any] = {
        "places": {"resp": {"type": "LlmResponse"}, "waiting": S, "ev": {"type": "Event"}},
        "subnets": {
            "route": {"stock": "router", "bind": {"llmResponse": "resp", "eventOut": "ev"}}
        },
        "transitions": {
            "T_Start": {
                "in": ["userIn"],
                "out": {"and": ["resp", "waiting"]},
                "node": "respond",
                "mint": ["resp.model_version", "waiting"],
            },
            "T_Reply": {
                "in": ["ev", "waiting"],
                "match": {"ev": "invocation_id", "waiting": "self"},
                "out": "eventOut",
                "action": "move",
            },
        },
        "prove": {"claims": STRANDED_WAITING},
    }
    bp = parse_blueprint("n", data, nodes=JOB_NODES)
    nu = names(bp)
    assert nu is not None and not nu.declared
    assert any(
        "route/Router_Route marks ev with a token no blueprint says holds the name" in n
        for n in nu.notes
    )


def relay_chain(relay: bool, hops: int = 2) -> Blueprint:
    """T_Ask mints a, b and h; the join T_J1 of a and b puts r down, ``hops`` moves
    carry it on, and T_J2 joins the last place against h."""
    ts: dict[str, Any] = {
        "T_Ask": {"in": ["userIn"], "out": {"and": ["a", "b", "h"]}, "mint": ["a", "b", "h"]},
        "T_J1": {"in": ["a", "b"], "match": {"a": "self", "b": "self"}, "out": "r"},
    }
    if relay:
        ts["T_J1"]["relay"] = {"r": "self"}
    last = "r"
    for i in range(1, hops + 1):
        ts[f"T_Hop{i}"] = {"in": [last], "out": f"r{i + 1}", "action": "move"}
        last = f"r{i + 1}"
    ts["T_J2"] = {"in": [last, "h"], "match": {last: "self", "h": "self"}, "out": "done"}
    ts["T_Emit"] = {"in": ["done"], "out": "eventOut", "action": "emit"}
    claims = ["deadlock_free", {"joined_or_dead_lettered": last}, {"joined_or_dead_lettered": "h"}]
    places = {p: S for p in ("a", "b", "h", "r", "r2", "r3", "done")}
    return parse_blueprint("n", {"places": places, "transitions": ts, "prove": {"claims": claims}})


def test_a_relayed_name_is_carried_on_to_the_next_join() -> None:
    # r2 is no mint target and no key: only the relay to r makes it a carrier.
    assert names(relay_chain(True)) == Names(("T_Ask",), ("r2",), ())


@requires_z3
def test_a_relayed_name_carried_on_to_the_next_join_is_proven() -> None:
    bp = relay_chain(True)
    for k in (1, None):
        proofs = verify_blueprint(bp, k)
        assert all(p.proven for p in proofs), [p.result.reason or p.result.report for p in proofs]
        assert all("Route B" in p.result.report for p in proofs)


def test_a_join_that_does_not_relay_to_a_key_says_so() -> None:
    hop = (
        "T_J1 puts its token on r, which reaches T_J2's key r3, but does not relay the name "
        "it joined there, so that name is not followed to the key and libpetri cannot decide "
        "the claims by name; add relay: {r: self} to T_J1"
    )
    direct = (
        "T_J1 puts its token on r, which is T_J2's key, but does not relay the name it joined "
        "there, so that name is not followed to the key and libpetri cannot decide the claims "
        "by name; add relay: {r: self} to T_J1"
    )
    for bp, note in ((relay_chain(False), hop), (relay_chain(False, 0), direct)):
        nu = names(bp)
        assert nu is not None and nu.declared
        assert nu.notes == (note,)
        if lp.z3_available():
            proofs = verify_blueprint(bp, 1)
            assert [p.result.verdict for p in proofs] == ["unknown"] * 3
            assert all(note in p.notes for p in proofs)


FAILED = {
    "failed": {"type": "NodeError"},
    "oops": {"type": "NodeError"},
    "oops2": {"type": "NodeError"},
}
FAIL_JOINS = {
    "Nu_Fail": {
        "in": ["failed", "waiting"],
        "match": {"failed": "node", "waiting": "self"},
        "out": "oops",
    },
    "Nu_FailLate": {
        "in": ["failed", "retired"],
        "match": {"failed": "node", "retired": "self"},
        "out": "oops2",
    },
}


def test_a_node_error_holds_no_name_its_run_took() -> None:
    ask = {
        "in": ["work"],
        "out": {"xor": {"default": "reply", "error": "failed"}},
        "node": "specialist",
    }
    bp = nu_variant(FAILED, Nu_Ask=ask, **FAIL_JOINS)
    nu = names(bp)
    assert nu is not None and not nu.declared
    assert (
        "Nu_Fail keys failed by node, but Nu_Ask's error branch marks failed with a NodeError, "
        "which holds the node's name, not the name its run took: names are not declared, so "
        "libpetri cannot use its ν route"
    ) in nu.notes
    if lp.z3_available():
        assert not any(p.proven for p in verify_blueprint(bp, 1))
    # Forwarded by a move first, the NodeError still holds no name.
    ask["out"] = {"xor": {"default": "reply", "error": "err"}}
    hop = {"in": ["err"], "out": "failed", "action": "move"}
    bp = nu_variant({**FAILED, "err": {"type": "NodeError"}}, Nu_Ask=ask, Nu_Hop=hop, **FAIL_JOINS)
    nu = names(bp)
    assert nu is not None and not nu.declared
    assert any("marks err with a NodeError" in n and "reaches failed" in n for n in nu.notes)


def nu_release_variant(**over: Any) -> Blueprint:
    emit = {"out": {"and": ["eventOut", "rel"]}, "action": "emit"}
    return nu_variant(
        {"rel": {}},
        {"release": "rel"},
        Nu_Reply={**text_key("turn"), **emit},
        Nu_FallbackEmit={"in": ["fallback"], **emit},
        **over,
    )


def test_under_a_release_the_mint_is_the_whole_transition() -> None:
    # turn.release splits no node, so the transition itself mints.
    bp = nu_release_variant()
    deadlock, *_ = bp.proof.claims
    assert claim_options(bp, deadlock)["mint_transitions"] == ["Nu_Start"]


@requires_z3
def test_under_a_release_a_late_reply_is_not_stranded() -> None:
    proofs = verify_blueprint(nu_release_variant())
    assert [(p.label, p.proven) for p in proofs] == [
        ("deadlock_free", True),
        ("no reply is stranded", True),
        ("no retired name is stranded", True),
    ], [p.result.reason or p.result.report for p in proofs]
    assert all("Route B" in p.result.report for p in proofs)


@requires_z3
def test_under_a_release_without_the_drop_a_late_reply_is_stranded() -> None:
    proofs = verify_blueprint(nu_release_variant(Nu_DropLate=None))
    _, reply, retired = proofs
    assert reply.violated and retired.violated, [p.result.reason or p.result.report for p in proofs]
    assert all("Route B" in p.result.report for p in (reply, retired))


async def test_a_mounted_relay_is_checked_against_the_childs_own_names(
    serve: Serve, monkeypatch: pytest.MonkeyPatch
) -> None:
    from bp_nu_join import agent

    async def renaming(node_input: agent.Work) -> agent.Work:
        return agent.Work(f"answer to {node_input.text}", "forged")

    monkeypatch.setattr(agent, "specialist", renaming)
    node = from_config(str(NU / "relay_mount.yaml"))
    assert isinstance(node, PetriNet)
    found = names(node.blueprint)
    assert found is not None
    assert found.notes == (RELAY_NOTE.replace("Nu_Ask", "inner/Nu_Ask"),)
    s = await session(serve(node))
    turn = await s.say("fast")
    assert isinstance(turn.error, RelayContractError), turn.error


def test_a_mounted_relay_without_names_of_its_own_is_assumed() -> None:
    from bp_nu_join import agent

    child = from_config(str(NU / "relay_child.yaml"))
    work, s = {"type": ".agent.Work"}, {"type": "str"}
    data = {
        "places": {"q": work, "waiting": s, "r": work},
        "subnets": {"c": {"net": "nu_relay", "bind": {"ask": "q", "answered": "r"}}},
        "transitions": {
            "P_Open": {
                "in": ["userIn"],
                "out": {"and": ["q", "waiting"]},
                "node": "open_work",
                "mint": ["q.turn", "waiting"],
            },
            "P_Join": {
                "in": ["r", "waiting"],
                "match": {"r": "turn", "waiting": "self"},
                "out": "eventOut",
                "action": "emit",
            },
        },
    }
    nodes = {"nu_relay": child, "open_work": FunctionNode(func=agent.open_work)}
    bp = parse_blueprint("p", data, nodes=nodes, package="bp_nu_join")
    found = names(bp)
    assert found is not None and found.declared
    assert found.notes == (
        "relay contract (NU-051) assumed, not checked at run time, for mounted node "
        "c/Relay_Ask: a run puts the name it took into each place it marks that carries "
        "one, in the same field (the mounted net's own names do not cover it)",
    )


def load_mount() -> Blueprint:
    node = from_config(str(NU / "mount.yaml"))
    assert isinstance(node, PetriNet)
    return node.blueprint


MOUNT_MINTS = ("Mount_Ask", "first/Pair_Open", "second/Pair_Open")


def test_a_mounted_mint_is_declared_under_its_prefixed_names() -> None:
    bp = load_mount()
    assert {t: frozenset(f.mints) for t, f in _flows(bp).items() if f.mints} == {
        "Mount_Ask": frozenset({"q1", "q2"}),
        "first/Pair_Open": frozenset({"first/tag", "first/held"}),
        "second/Pair_Open": frozenset({"second/tag", "second/held"}),
    }
    # q1 and q2 feed a mint, which puts a fresh name down: they carry none to a key.
    assert names(bp) == Names(MOUNT_MINTS, (), ())
    deadlock = Claim("deadlock_free", "deadlock_free")
    opts = claim_options(bp, deadlock, 1)
    assert opts["mint_transitions"] == list(MOUNT_MINTS)
    assert (opts["fragment_mode"], opts["carrier_places"]) == ("extended", [])
    # No mint is a node, so none is split over two turns: each still mints itself.
    assert claim_options(bp, deadlock)["mint_transitions"] == list(MOUNT_MINTS)


@requires_z3
def test_a_mounted_join_proves_on_its_prefixed_places() -> None:
    bp = load_mount()
    claims = (
        Claim("deadlock_free", "deadlock_free"),
        Claim("joined_or_dead_lettered", "first", ("first/tag",)),
        Claim("joined_or_dead_lettered", "second", ("second/held",)),
    )
    bp = dataclasses.replace(bp, proof=dataclasses.replace(bp.proof, claims=claims))
    for k in (1, None):
        proofs = verify_blueprint(bp, k)
        assert all(p.proven for p in proofs), [p.result.reason or p.result.report for p in proofs]
        assert all("Route B" in p.result.report for p in proofs)


ENV_NOTE = (
    "job is an env: place, and a join keys on the name its tokens carry: verify cannot assume "
    "a name from outside is fresh (VER-006), so libpetri decides no claim by name; mint the "
    "name in the net, and carry the outside value in another field"
)


def test_a_name_from_an_env_place_says_so_and_asks_for_no_mint() -> None:
    # A mint: on J_Start would not help: job itself is keyed, and libpetri refuses it.
    data: dict[str, Any] = {
        "env": ["job"],
        "places": {"job": S, "waiting": S, "done": S},
        "transitions": {
            "J_Start": {"in": ["job"], "out": "waiting"},
            "J_Answer": {"in": ["userIn"], "out": "eventOut", "action": "emit"},
            "J_Join": {"in": ["job", "waiting"], "match": {"job": "self", "waiting": "self"}},
        },
        "prove": {
            "options": {"sinks": ["eventOut", "waiting"]},
            "claims": ["deadlock_free", {"place_bound": {"place": "eventOut", "bound": 1}}],
        },
    }
    bp = parse_blueprint("n", data)
    nu = names(bp)
    assert nu is not None and nu.notes == (ENV_NOTE,)
    if lp.z3_available():
        # Every claim, the safety one too: libpetri refuses a name from outside.
        assert [p.result.verdict for p in verify_blueprint(bp)] == ["unknown", "unknown"]


def env_name_net(*claims: Any) -> dict[str, Any]:
    """A budgeted net whose name comes from the ``env:`` place ``job``."""
    return {
        "env": ["job"],
        "places": {"job": S, "waiting": S, "done": S, "budget": {"seed": 1}},
        "transitions": {
            "J_Start": {"in": ["job", "budget"], "out": "waiting"},
            "J_Answer": {"in": ["userIn"], "out": "eventOut", "action": "emit"},
            "J_Join": {
                "in": ["job", "waiting"],
                "match": {"job": "self", "waiting": "self"},
                "out": {"and": ["done", "budget"]},
            },
        },
        "prove": {
            "options": {"sinks": ["eventOut", "waiting"], "budget_places": ["budget"]},
            "claims": list(claims),
        },
    }


@requires_z3
def test_with_a_budget_a_name_from_an_env_place_is_decided_name_blind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The budget takes the safety claims off the name-aware graph, which refuses the
    # name from outside: they are decided name-blind, and the env note says only that
    # no claim is decided by name, which a budgeted proven does not contradict. A proven
    # stands. waiting's bound of 0 breaks name-blind on J_Start alone, a run that fires
    # no join, so libpetri keeps that violation (NU-050). The unknown deadlock_free is
    # kept as it is, with no second verify: the name-aware graph refused the name from
    # outside (VER-006), as it does without the budget.
    data = env_name_net(
        "deadlock_free",
        {"place_bound": {"place": "waiting", "bound": 1}},
        {"place_bound": {"place": "waiting", "bound": 0}},
    )
    calls = spy_verify(monkeypatch)
    proofs = verify_blueprint(parse_blueprint("n", data))
    assert [p.result.verdict for p in proofs] == ["unknown", "proven", "violated"]
    assert [(budget, r.verdict) for budget, r in calls] == [
        (True, "unknown"),
        (True, "proven"),
        (True, "violated"),
    ]
    # deadlock_free stays unknown with the budget too, for the same reason.
    assert proofs[0].result.route == "nu-scg", proofs[0].result.route
    assert proofs[0].notes == (ENV_NOTE,), proofs[0].notes
    assert proofs[1].notes == (ENV_NOTE,), proofs[1].notes
    assert proofs[2].notes == (ENV_NOTE,), proofs[2].notes


# -- budget_places ------------------------------------------------------------


def budget_net(
    *, budget: Any = ("budget",), bound: int = 2, copier: bool = False, **claim: Any
) -> dict[str, Any]:
    """Unbounded arrivals, each minting a name that a join retires; ``budget`` (seed 2)
    gates the mint and the join gives it back. ``copier`` adds a relay that takes a
    budget token and a name, and puts the name down twice."""
    transitions: dict[str, Any] = {
        "B_Answer": {"in": ["userIn"], "out": "eventOut", "action": "emit"},
        "B_Start": {
            "in": ["job", "budget"],
            "out": {"and": ["pending", "reply"]},
            "mint": ["pending", "reply"],
        },
        "B_Join": {
            "in": ["pending", "reply"],
            "match": {"pending": "self", "reply": "self"},
            "out": {"and": ["budget", "done"]},
        },
    }
    if copier:
        transitions["B_Copy"] = {"in": ["reply", "budget"], "out": {"and": ["reply", "pending"]}}
    options: dict[str, Any] = {"environment": {"job": "always", "userIn": "always"}}
    if budget is not None:
        options["budget_places"] = list(budget)
    return {
        "env": ["job"],
        "places": {"job": {}, "budget": {"seed": 2}, "pending": S, "reply": S, "done": {}},
        "transitions": transitions,
        "prove": {
            "options": options,
            "claims": [{"place_bound": {"place": "pending", "bound": bound}, **claim}],
        },
    }


def test_budget_places_reach_libpetri_while_every_consumer_mints_or_takes_a_name() -> None:
    bp = parse_blueprint("n", budget_net())
    assert claim_options(bp, bp.proof.claims[0])["budget_places"] == ["budget"]
    # B_Copy takes the name it puts down: libpetri reads it as a relay (NU-051), not a mint.
    bp = parse_blueprint("n", budget_net(copier=True))
    [claim] = bp.proof.claims
    assert claim_options(bp, claim)["budget_places"] == ["budget"]
    assert not any("budget_places is not passed" in n for n in verify_notes(bp, claim))


@requires_z3
def test_a_relay_that_takes_the_budget_is_proven_with_it() -> None:
    [proven] = verify_blueprint(parse_blueprint("n", budget_net(copier=True)))
    assert proven.proven, proven.result.reason or proven.result.report


@requires_z3
def test_a_note_on_names_not_followed_does_not_say_a_budgeted_proven_stays_unknown() -> None:
    # M2 puts tokens on the keys with no mint:, so no claim is decided by name.
    # With the budget, libpetri proves the bound name-blind: M2's note says only that
    # the claims are not decided by name, so it does not contradict the proven.
    transitions: dict[str, Any] = {
        "B_Answer": {"in": ["userIn"], "out": "eventOut", "action": "emit"},
        "M1": {
            "in": ["job", "budget"],
            "out": {"and": ["pending", "reply"]},
            "mint": ["pending", "reply"],
        },
        "J": {
            "in": ["pending", "reply"],
            "match": {"pending": "self", "reply": "self"},
            "out": {"and": ["budget", "done"]},
        },
        "M2": {"in": ["job2"], "out": {"and": ["pending", "reply"]}, "node": "f"},
    }
    arrivals = {p: {"arrivals": 1} for p in ("job", "job2", "userIn")}
    raw = {
        "env": ["job", "job2"],
        "places": {
            "job": {},
            "job2": {},
            "budget": {"seed": 1},
            "pending": S,
            "reply": S,
            "done": {},
        },
        "transitions": transitions,
        "prove": {
            "options": {"environment": arrivals, "budget_places": ["budget"]},
            "claims": [{"place_bound": {"place": "pending", "bound": 2}}],
        },
    }
    [p] = verify_blueprint(parse_blueprint("n", raw, nodes=NODES))
    assert p.proven, p.result.reason or p.result.report
    [note] = [n for n in p.notes if n.startswith("M2 has no mint:")]
    assert "libpetri cannot decide the claims by name" in note
    assert no_budget_promise(p.notes), p.notes
    # With the budget the bound of 1 breaks name-blind, and libpetri hands that
    # violation to the name-aware graph, which finds it by name (NU-050).
    [violated] = verify_blueprint(parse_blueprint("n", budget_net(copier=True, bound=1)))
    assert violated.violated
    assert violated.result.route == "nu-scg", violated.result.route
    assert violated.notes == (), violated.notes


@pytest.mark.parametrize(
    ("place", "node"),
    [("waiting", "canned_reply"), ("work", "open_work")],
    ids=["onto a key", "onto a carrier"],
)
def test_a_budget_consumer_that_puts_a_name_down_without_taking_one_must_mint(
    place: str, node: str
) -> None:
    # Nu_Copy takes the uncoloured `due` and the budget: libpetri would read what it
    # puts down as a fresh name (NU-040), which it does not mint. `work` is a carrier
    # (Nu_Ask carries its name to reply), no match key.
    copy = {"in": ["due", "budget"], "out": place, "node": node}
    bp = nu_variant({"budget": {"seed": 1}}, Nu_Copy=copy)
    nu = names(bp)
    assert nu is not None
    assert (nu.mints, nu.carriers, nu.declared) == (("Nu_Start",), ("work",), True)
    bp = replace_options(bp, budget_places=("budget",))
    [claim, *_] = bp.proof.claims
    assert "budget_places" not in claim_options(bp, claim)
    notes = verify_notes(bp, claim)
    assert any("budget_places is not passed" in n and "Nu_Copy" in n for n in notes), notes


def test_a_budget_consumer_that_puts_a_name_onto_a_relay_target_must_mint() -> None:
    # r is T_J1's relay target and no carrier, so only the relay targets in the gate's
    # coloured places catch T_Copy, which puts a copied token down there and mints none.
    places: dict[str, Any] = {p: S for p in ("a", "b", "h", "r", "r2", "done", "due")}
    places["budget"] = {"seed": 1}
    transitions: dict[str, Any] = {
        "T_Ask": {
            "in": ["userIn", "budget"],
            "out": {"and": ["a", "b", "h"]},
            "mint": ["a", "b", "h"],
        },
        "T_J1": {
            "in": ["a", "b"],
            "match": {"a": "self", "b": "self"},
            "relay": {"r": "self"},
            "out": "r",
        },
        "T_Hop1": {"in": ["r"], "out": "r2", "action": "move"},
        "T_J2": {
            "in": ["r2", "h"],
            "match": {"r2": "self", "h": "self"},
            "out": {"and": ["done", "budget"]},
        },
        "T_Emit": {"in": ["done"], "out": "eventOut", "action": "emit"},
        "T_Copy": {"in": ["due", "budget"], "out": "r", "action": "move"},
    }
    bp = parse_blueprint(
        "n",
        {
            "env": ["due"],
            "places": places,
            "transitions": transitions,
            "prove": {
                "options": {"budget_places": ["budget"]},
                "claims": [{"place_bound": {"place": "r", "bound": 1}}],
            },
        },
    )
    nu = names(bp)
    assert nu is not None and nu.declared
    assert "r" not in nu.carriers
    [claim] = bp.proof.claims
    assert "budget_places" not in claim_options(bp, claim)
    notes = verify_notes(bp, claim)
    assert any("budget_places is not passed" in n and "T_Copy" in n for n in notes), notes


def test_a_budget_consumer_that_puts_no_name_down_need_not_mint() -> None:
    # B_Gate takes the budget and marks only the uncoloured `gated`: it mints nothing,
    # so the budget still reaches libpetri.
    data = budget_net()
    data["places"]["gated"] = {}
    data["transitions"]["B_Gate"] = {"in": ["job", "budget"], "out": "gated"}
    data["transitions"]["B_Start"]["in"] = ["gated"]
    bp = parse_blueprint("n", data)
    [claim] = bp.proof.claims
    assert claim_options(bp, claim)["budget_places"] == ["budget"]
    assert not any("budget_places is not passed" in n for n in verify_notes(bp, claim))


def drain_net(form: dict[str, Any]) -> dict[str, Any]:
    """F1 mints n on A and B, F2 mints m on A and ready; J joins n with a key arc of
    ``form`` on A, and G fires on m's A token left over: X is marked."""
    return {
        "places": {
            "go1": {"seed": 1},
            "go2": {"seed": 1},
            "budget": {"seed": 2},
            "A": S,
            "B": S,
            "ready": {},
            "done": {},
            "X": {},
        },
        "transitions": {
            "F1": {"in": ["go1", "budget"], "out": {"and": ["A", "B"]}, "mint": ["A", "B"]},
            "F2": {"in": ["go2", "budget"], "out": {"and": ["A", "ready"]}, "mint": ["A"]},
            "J": {
                "in": [{"place": "A", **form}, "B", "ready"],
                "match": {"A": "self", "B": "self"},
                "out": "done",
            },
            "G": {"in": ["A", "done"], "out": "X"},
        },
        "prove": {
            "options": {"assume_atomic_firing": True, "budget_places": ["budget"]},
            "claims": [{"place_bound": {"place": "X", "bound": 0}}],
        },
    }


@requires_z3
@pytest.mark.parametrize("form", [{"all": True}, {"at_least": 1}], ids=["all", "at_least"])
def test_a_join_that_drains_a_key_place_is_never_proven(form: dict[str, Any]) -> None:
    # Name-blind, J's arc drains every name's A tokens, so G never fires; the executor
    # takes only n's, and G marks X. libpetri answers unknown and names the drain
    # (NU-050), so the budget is passed as on any other join.
    bp = parse_blueprint("n", drain_net(form))
    [claim] = bp.proof.claims
    assert claim_options(bp, claim)["budget_places"] == ["budget"]
    [p] = verify_blueprint(bp)
    assert p.result.verdict == "unknown", p.result.report
    assert "'J' drains match key 'A'" in (p.result.reason or ""), p.result.reason


@pytest.mark.parametrize("form", [{"all": True}, {"at_least": 1}], ids=["all", "at_least"])
def test_a_join_that_takes_a_non_key_place_with_all_keeps_the_budget(
    form: dict[str, Any],
) -> None:
    # J's arc is on the uncoloured `ready`, not on a key place: name-blind and in the
    # executor it drains the same tokens, so the budget is still passed.
    data = drain_net({})
    data["transitions"]["J"]["in"] = ["A", "B", {"place": "ready", **form}]
    bp = parse_blueprint("n", data)
    [claim] = bp.proof.claims
    assert claim_options(bp, claim)["budget_places"] == ["budget"]
    assert not any("budget_places" in n for n in verify_notes(bp, claim))


def no_budget_promise(notes: tuple[str, ...]) -> bool:
    """No note says the claims stay unknown (a budgeted proven stands) or names
    ``budget_places``: what a budget decides is said only by _budget and _verify."""
    return not any("stay unknown" in n or "budget_places" in n for n in notes)


def undeclared_env_net() -> dict[str, Any]:
    # M2 takes job's name and mints a fresh one: the names are not declared.
    data = env_name_net({"place_bound": {"place": "waiting", "bound": 1}})
    data["places"].update({"a": S, "b": S, "go": {"seed": 1}, "fin": {}})
    data["transitions"].update(
        M2={"in": ["job"], "out": "a", "mint": ["a"]},
        M3={"in": ["go"], "out": "b", "mint": ["b"]},
        J3={"in": ["a", "b"], "match": {"a": "self", "b": "self"}, "out": "fin"},
    )
    return data


def test_where_the_budget_is_not_passed_only_its_own_note_says_what_it_decides() -> None:
    # The names notes, the env note first, promise nothing about the budget; the one
    # note after them, _budget's, says it is not passed and why.
    why = "budget_places is not passed: the names are not declared"
    bp = parse_blueprint("n", undeclared_env_net())
    nu = names(bp)
    assert nu is not None and nu.notes[0] == ENV_NOTE, nu
    assert no_budget_promise(nu.notes), nu.notes
    [claim] = bp.proof.claims
    notes = verify_notes(bp, claim)
    assert notes[: len(nu.notes)] == nu.notes, notes
    [budget] = notes[len(nu.notes) :]
    assert budget.startswith(why), notes


def verify_notes(bp: Blueprint, claim: Any) -> tuple[str, ...]:
    from adk_libpetri.net.proofs import _run

    return _run(bp, claim, None).notes


def spy_verify(monkeypatch: pytest.MonkeyPatch) -> list[tuple[bool, lp.VerificationResult]]:
    """Each ``libpetri.verify`` call ``verify_blueprint`` makes from now on, in order:
    whether it passed ``budget_places``, and its result."""
    from adk_libpetri.net import proofs

    calls: list[tuple[bool, lp.VerificationResult]] = []
    verify = proofs.lp.verify

    def spy(net: Any, prop: Any, **kwargs: Any) -> lp.VerificationResult:
        result = verify(net, prop, **kwargs)
        calls.append(("budget_places" in kwargs, result))
        return result

    monkeypatch.setattr(proofs.lp, "verify", spy)
    return calls


def test_budget_places_on_a_net_without_a_match_has_no_effect() -> None:
    data: dict[str, Any] = {
        "places": {"budget": {"seed": 1}},
        "transitions": {
            "N_Emit": {"in": ["userIn", "budget"], "out": "eventOut", "action": "emit"}
        },
        "prove": {"options": {"budget_places": ["budget"]}, "claims": ["deadlock_free"]},
    }
    bp = parse_blueprint("n", data)
    [claim] = bp.proof.claims
    assert "budget_places" not in claim_options(bp, claim)
    assert "budget_places has no effect: no transition joins by name" in verify_notes(bp, claim)


def test_budget_places_wait_for_declared_names() -> None:
    # Names not declared (a key on another field than the one minted): no budget either.
    reply = {"in": ["reply", "waiting"], "match": {"reply": "text", "waiting": "self"}}
    data = yaml.safe_load((NU / "root.yaml").read_text())
    bp = nu_variant(
        {"budget": {"seed": 1}},
        Nu_Reply={**data["transitions"]["Nu_Reply"], **reply},
    )
    bp = replace_options(bp, budget_places=("budget",))
    [claim, *_] = bp.proof.claims
    assert "budget_places" not in claim_options(bp, claim)
    assert any("the names are not declared" in n for n in verify_notes(bp, claim))


def test_under_always_undeclared_names_withhold_the_budget_for_that_reason() -> None:
    # The same undeclared names under an always environment: no name-aware graph runs,
    # so the budget note names the undeclared names, not the graph's reason.
    reply = {"in": ["reply", "waiting"], "match": {"reply": "text", "waiting": "self"}}
    data = yaml.safe_load((NU / "root.yaml").read_text())
    bp = nu_variant(
        {"budget": {"seed": 1}},
        Nu_Reply={**data["transitions"]["Nu_Reply"], **reply},
    )
    bp = replace_options(
        bp, budget_places=("budget",), environment=("userIn",), mode=("always", 0, 0)
    )
    [deadlock, *_] = bp.proof.claims
    assert deadlock.kind == "deadlock_free"
    assert "budget_places" not in claim_options(bp, deadlock)
    notes = verify_notes(bp, deadlock)
    assert any(
        n.startswith("budget_places is not passed: the names are not declared") for n in notes
    )
    assert not any("name-aware graph" in n and "budget_places" in n for n in notes)


def replace_options(bp: Blueprint, **options: Any) -> Blueprint:
    from dataclasses import replace

    return replace(bp, proof=replace(bp.proof, options=replace(bp.proof.options, **options)))


def test_a_split_mint_node_that_takes_the_budget_still_passes_it() -> None:
    # Over two ordered turns Nu_Start is split: libpetri sees start:Nu_Start take the
    # budget, while the declared mint is complete:Nu_Start:run. The budget passes because
    # Nu_Start is a declared mint.
    start = {
        "in": ["userIn", "budget"],
        "out": {"and": ["work", "waiting"]},
        "node": "open_work",
        "mint": ["work.turn", "waiting"],
    }
    bp = nu_variant({"budget": {"seed": 1}}, Nu_Start=start)
    bp = replace_options(bp, budget_places=("budget",))
    deadlock, *_ = bp.proof.claims
    opts = claim_options(bp, deadlock)
    assert opts["mint_transitions"] == ["complete:Nu_Start:run"]
    assert opts["budget_places"] == ["budget"]


@requires_z3
def test_a_budgeted_violation_on_the_name_aware_graph_stands_as_it_is(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # One budget token and two ordered turns: the second turn cannot start, so
    # deadlock_free is violated. libpetri decides it on its name-aware graph
    # (Route B), so it stands, with no second, budget-free verification.
    start = {
        "in": ["userIn", "budget"],
        "out": {"and": ["work", "waiting"]},
        "node": "open_work",
        "mint": ["work.turn", "waiting"],
    }
    bp = nu_variant({"budget": {"seed": 1}}, Nu_Start=start)
    bp = replace_options(bp, budget_places=("budget",))
    calls = spy_verify(monkeypatch)
    deadlock, *_ = verify_blueprint(bp)
    assert deadlock.violated
    assert deadlock.result.route == "nu-scg"
    # The run's own notes only: no deferred or name-blind note on a decided violation.
    assert deadlock.notes == verify_notes(bp, bp.proof.claims[0]), deadlock.notes
    # Every claim is verified once, with the budget: the violation is not decided again.
    assert all(budgeted for budgeted, _ in calls), calls
    assert len(calls) == len(bp.proof.claims), calls
    assert calls[0][1].is_violated()


def test_a_claims_own_budget_places_lay_over_the_shared_ones() -> None:
    data = budget_net(budget=["job"])
    first = data["prove"]["claims"][0]
    data["prove"]["claims"] = [{**first, "options": {"budget_places": ["budget"]}}, first]
    bp = parse_blueprint("n", data)
    assert bp.proof.options.budget_places == ("job",)
    own, shared = (claim_options(bp, c) for c in bp.proof.claims)
    # The claim's own list wins over the shared one; a claim without one gets the shared list.
    assert own["budget_places"] == ["budget"]
    assert shared["budget_places"] == ["job"]


@requires_z3
def test_class_limits_in_prove_options_reach_libpetri(monkeypatch: pytest.MonkeyPatch) -> None:
    # Route B proves the two mints apart; at one class it is truncated, and the
    # caller's own limit wins over the blueprint's.
    data = two_mints_data({"arrivals": 2}, budget=False)
    data["prove"]["options"]["nu_max_classes"] = 1
    bp = parse_blueprint("n", data)
    [claim] = bp.proof.claims
    assert claim_options(bp, claim)["nu_max_classes"] == 1
    [p] = verify_blueprint(bp)
    assert p.result.verdict == "unknown" and p.result.route == "nu-scg", p.result.route
    assert any(
        a.outcome == "truncated" and a.limit == ("nu_max_classes", 1) for a in p.result.attempts
    ), p.result.attempts
    [own] = verify_blueprint(bp, nu_max_classes=100_000)
    assert own.proven and own.result.route == "nu-scg", own.result.reason
    # A claim's own limit lays over the shared one.
    data["prove"]["claims"][0]["options"] = {"nu_max_classes": 100_000}
    [claimed] = verify_blueprint(parse_blueprint("n", data))
    assert claimed.proven, claimed.result.reason


@requires_z3
def test_an_enumeration_limit_in_prove_options_reaches_libpetri() -> None:
    # The cycle is enumerated by default; at one class the enumeration stops, and the
    # structural phase proves it instead.
    data: dict[str, Any] = {
        "places": {"a": {"seed": 1}, "b": {}},
        "transitions": {"T": {"in": ["a"], "out": "b"}, "U": {"in": ["b"], "out": "a"}},
        "prove": {"claims": ["deadlock_free"]},
    }
    [free] = verify_blueprint(parse_blueprint("f", data))
    assert free.proven and free.result.route == "enumeration", free.result.route
    data["prove"]["options"] = {"enumeration_max_classes": 1}
    [capped] = verify_blueprint(parse_blueprint("f", data))
    assert capped.proven and capped.result.route != "enumeration", capped.result.route
    # The caller's limit wins over the blueprint's.
    [caller] = verify_blueprint(parse_blueprint("f", data), enumeration_max_classes=50_000)
    assert caller.proven and caller.result.route == "enumeration", caller.result.route
    # A caller's None is no limit of its own: the blueprint's stays.
    [unset] = verify_blueprint(parse_blueprint("f", data), enumeration_max_classes=None)
    assert unset.proven and unset.result.route != "enumeration", unset.result.route
    # A claim's own limit lays over the shared one.
    data["prove"]["claims"] = [
        {"deadlock_free": None, "options": {"enumeration_max_classes": 50_000}}
    ]
    [own] = verify_blueprint(parse_blueprint("f", data))
    assert own.proven and own.result.route == "enumeration", own.result.route
    # A claim's own limit reaches libpetri with no shared one.
    del data["prove"]["options"]
    data["prove"]["claims"] = [{"deadlock_free": None, "options": {"enumeration_max_classes": 1}}]
    [alone] = verify_blueprint(parse_blueprint("f", data))
    assert alone.proven and alone.result.route != "enumeration", alone.result.route


def gated_cycle(environment: Any) -> dict[str, Any]:
    """The a/b cycle of the enumeration test, and V, which moves the env place c to d."""
    return {
        "env": ["c"],
        "places": {"a": {"seed": 1}, "b": {}, "c": {}, "d": {}},
        "transitions": {
            "T": {"in": ["a"], "out": "b"},
            "U": {"in": ["b"], "out": "a"},
            "V": {"in": ["c"], "out": "d"},
        },
        "prove": {
            "options": {"environment": {"c": environment}, "sinks": ["d"]},
            "claims": ["deadlock_free"],
        },
    }


@requires_z3
def test_the_enumeration_limit_does_nothing_under_an_always_or_bounded_environment() -> None:
    # libpetri enumerates a net whose arrivals it closed, never one that keeps env places.
    [free] = verify_blueprint(parse_blueprint("g", gated_cycle({"arrivals": 1})))
    assert free.proven and free.result.route == "enumeration", free.result.route
    for environment in ("always", {"bounded": 1}):
        data = gated_cycle(environment)
        [kept] = verify_blueprint(parse_blueprint("g", data))
        assert kept.proven and kept.result.route == "smt", (environment, kept.result.route)
        data["prove"]["options"]["enumeration_max_classes"] = 1
        [capped] = verify_blueprint(parse_blueprint("g", data))
        assert capped.proven and capped.result.route == "smt", (environment, capped.result.route)


def timed_cycle(timing: dict[str, Any] | None, **options: Any) -> Blueprint:
    """The a/b cycle of the enumeration test with ``timing`` on T, or, for ``None``,
    with a source transition S that puts a token on the sink s after a delay."""
    data: dict[str, Any] = {
        "places": {"a": {"seed": 1}, "b": {}},
        "transitions": {"T": {"in": ["a"], "out": "b"}, "U": {"in": ["b"], "out": "a"}},
        "prove": {"options": options, "claims": ["deadlock_free"]},
    }
    if timing is None:
        data["places"]["s"] = {}
        data["transitions"]["S"] = {"out": "s", "timing": {"delayed": 5}}
        data["prove"]["options"]["sinks"] = ["s"]
    else:
        data["transitions"]["T"]["timing"] = timing
    return parse_blueprint("f", data)


@requires_z3
@pytest.mark.parametrize(
    ("timing", "kept", "kind"),
    [
        ({"deadline": 5}, "T", "deadline"),
        ({"exact": 5}, "T", "exact"),
        ({"window": [1, 5]}, "T", "window"),
        (None, "S", "delayed"),
    ],
    ids=["deadline", "exact", "window", "delayed_source"],
)
def test_the_enumeration_limit_does_nothing_on_a_net_that_stays_timed(
    timing: dict[str, Any] | None, kept: str, kind: str
) -> None:
    # verify reads a delay on a transition with inputs as immediate; any other timing
    # keeps the net timed, and libpetri enumerates only an untimed net.
    for options in ({}, {"enumeration_max_classes": 1}):
        bp = timed_cycle(timing, **options)
        [claim] = bp.proof.claims
        timings = {t.name: t.timing.kind for t in claim_spec(bp, claim).transitions}
        assert timings[kept] == kind, timings
        [r] = verify_blueprint(bp)
        assert r.result.route != "enumeration", (timing, options, r.result.route)


@requires_z3
def test_a_delayed_transition_with_inputs_is_enumerated_and_takes_the_limit() -> None:
    bp = timed_cycle({"delayed": 5})
    [claim] = bp.proof.claims
    assert {t.timing.kind for t in claim_spec(bp, claim).transitions} == {"immediate"}
    [free] = verify_blueprint(bp)
    assert free.proven and free.result.route == "enumeration", free.result.route
    [capped] = verify_blueprint(timed_cycle({"delayed": 5}, enumeration_max_classes=1))
    assert capped.proven and capped.result.route != "enumeration", capped.result.route


@pytest.mark.parametrize(
    "option",
    [
        {"environment_mode": lp.always_available()},
        {"sink_places": []},
        {"initial_marking": {}},
    ],
    ids=["environment_mode", "sink_places", "initial_marking"],
)
def test_a_caller_option_the_blueprint_sets_is_refused(option: dict[str, Any]) -> None:
    # Only the class limits give way to the caller: the claim's scope describes the
    # blueprint's environment, sinks and marking, so another overlap stays an error.
    bp = parse_blueprint("g", gated_cycle({"bounded": 1}))
    with pytest.raises(TypeError, match="multiple values for keyword argument"):
        verify_blueprint(bp, **option)


UNTAKEN_NOTE = (
    "budget place {} is taken by no transition in this net, so it marks no transition as "
    "a mint; it is still passed, and changes how libpetri decides the claims"
)


def test_a_budget_place_no_transition_takes_is_still_passed() -> None:
    # A child net that takes its names on ports takes no budget token, yet proves with
    # its parent's budget declared (a 177-place net in the field): dropping it lost that.
    data = budget_net(budget=("budget", "spare"))
    data["places"]["spare"] = {"seed": 1}
    bp = parse_blueprint("n", data)
    [claim] = bp.proof.claims
    assert claim_options(bp, claim)["budget_places"] == ["budget", "spare"]
    assert UNTAKEN_NOTE.format("spare") in verify_notes(bp, claim)
    bp = replace_options(
        nu_variant(
            {"budget": {"seed": 1}}, claims=[{"place_bound": {"place": "reply", "bound": 2}}]
        ),
        budget_places=("budget",),
    )
    [claim] = bp.proof.claims
    assert claim_options(bp, claim, 2)["budget_places"] == ["budget"]
    assert UNTAKEN_NOTE.format("budget") in verify_notes(bp, claim)


def test_an_untaken_budget_place_is_not_called_passed_when_the_budget_is_withheld() -> None:
    # Nu_Copy puts a name down without taking or minting one, so the whole budget is
    # withheld: the note on the untaken `spare` must not say it is still passed.
    copy = {"in": ["due", "budget"], "out": "waiting", "node": "canned_reply"}
    bp = nu_variant({"budget": {"seed": 1}, "spare": {"seed": 1}}, Nu_Copy=copy)
    bp = replace_options(bp, budget_places=("budget", "spare"))
    [claim, *_] = bp.proof.claims
    assert "budget_places" not in claim_options(bp, claim)
    notes = verify_notes(bp, claim)
    assert UNTAKEN_NOTE.format("spare") not in notes, notes
    assert any(n.startswith("budget_places is not passed") for n in notes), notes


@requires_z3
def test_a_budget_place_no_transition_takes_changes_the_route_not_the_verdict() -> None:
    claims = [{"place_bound": {"place": "reply", "bound": b}} for b in (1, 2)]
    bare = nu_variant({"budget": {"seed": 1}}, claims=claims)
    budgeted = replace_options(bare, budget_places=("budget",))
    # Over one turn both bounds are proven either way, by another route with the budget.
    without, with_ = verify_blueprint(bare, 1), verify_blueprint(budgeted, 1)
    assert all(p.proven for p in (*without, *with_))
    assert {p.result.route for p in with_} != {p.result.route for p in without}


def fallback_budget_net(bound: int) -> Blueprint:
    """Nu_Fallback takes the budget and puts no name down, so the budget is passed.
    Over two turns two replies can be on `reply`; with the budget a bound on it
    leaves the name-aware graph."""
    fallback = {"in": ["due", "budget"], "out": "fallback", "node": "canned_reply"}
    bp = nu_variant(
        {"budget": {"seed": 1}},
        claims=[{"place_bound": {"place": "reply", "bound": bound}}],
        Nu_Fallback=fallback,
    )
    return replace_options(bp, budget_places=("budget",))


@requires_z3
def test_a_budgeted_violation_the_encoding_leaves_unknown_is_found_by_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # On the bound of 1 Z3 answers unknown on the name-coloured encoding whatever the
    # timeout, so 1 ms only keeps it fast. libpetri (8.3) then tries the name-aware
    # graph itself, which finds the violation: one verify call.
    bp = fallback_budget_net(1)
    [claim] = bp.proof.claims
    assert claim_options(bp, claim, 2)["budget_places"] == ["budget"]
    calls = spy_verify(monkeypatch)
    [p] = verify_blueprint(bp, 2, timeout_ms=1)
    assert p.result.verdict == "violated", p.result.reason or p.result.report
    assert p.result.route == "nu-scg", p.result.route
    assert [budget for budget, _ in calls] == [True]


@requires_z3
def test_the_class_limits_reach_the_one_call(monkeypatch: pytest.MonkeyPatch) -> None:
    # The blueprint's nu_max_classes and assume_atomic_firing go to the call; the
    # caller's class limit and timeout replace or join them.
    from adk_libpetri.net import proofs

    seen: list[dict[str, Any]] = []
    verify = proofs.lp.verify

    def spy(net: Any, prop: Any, **kwargs: Any) -> lp.VerificationResult:
        seen.append(dict(kwargs))
        return verify(net, prop, **kwargs)

    monkeypatch.setattr(proofs.lp, "verify", spy)
    bp = replace_options(fallback_budget_net(1), assume_atomic_firing=True, nu_max_classes=7)
    verify_blueprint(bp, 2, timeout_ms=1)
    verify_blueprint(bp, 2, timeout_ms=1, nu_max_classes=1)
    own, caller = seen
    assert (own["nu_max_classes"], own["assume_atomic_firing"]) == (7, True)
    assert (caller["nu_max_classes"], caller["timeout_ms"]) == (1, 1)


@requires_z3
def test_a_budgeted_true_bound_is_proven_in_one_call(monkeypatch: pytest.MonkeyPatch) -> None:
    # 1 ms leaves the structural route and Z3 unknown, so libpetri's own name-aware
    # try decides it: the proven direction of the violation test above.
    bp = fallback_budget_net(2)
    [claim] = bp.proof.claims
    assert claim_options(bp, claim, 2)["budget_places"] == ["budget"]
    calls = spy_verify(monkeypatch)
    [p] = verify_blueprint(bp, 2, timeout_ms=1)
    assert p.proven, p.result.reason or p.result.report
    assert p.result.route == "nu-scg", p.result.route
    assert [budget for budget, _ in calls] == [True]


@requires_z3
def test_declared_budget_places_prove_a_bound_the_name_aware_graph_truncated() -> None:
    # The seed already bounds the names. The graph (Route B) truncates because `done`
    # and `eventOut` grow without bound under `always`; the declaration moves the claim
    # off it.
    [without] = verify_blueprint(parse_blueprint("n", budget_net(budget=None)))
    assert without.result.verdict == "unknown"
    assert "truncated" in (without.result.reason or "")
    [proven] = verify_blueprint(parse_blueprint("n", budget_net()))
    assert proven.proven, proven.result.reason or proven.result.report
    # Not vacuous: the seed is 2, so a bound of 1 is broken.
    [violated] = verify_blueprint(parse_blueprint("n", budget_net(bound=1)))
    assert violated.violated


@requires_z3
@pytest.mark.parametrize("environment", ["always", {"bounded": 1}], ids=["always", "bounded"])
@pytest.mark.parametrize(
    "claim", [{"joined_or_dead_lettered": "pending"}, "deadlock_free"], ids=["joined", "deadlock"]
)
def test_under_injection_a_quiescence_claim_is_checked_without_the_budget(
    claim: Any, environment: Any
) -> None:
    # With the budget libpetri would send the truncated claim to its name-coloured
    # encoding, which does not model injection, and report the flat encoding's reason.
    data = budget_net()
    data["prove"]["options"]["environment"] = {"job": environment, "userIn": environment}
    data["prove"]["claims"] = [claim]
    bp = parse_blueprint("n", data)
    [c] = bp.proof.claims
    assert "budget_places" not in claim_options(bp, c)
    [p] = verify_blueprint(bp)
    assert p.result.verdict == "unknown"
    assert "truncated" in (p.result.reason or ""), p.result.reason
    assert any("budget_places is not passed for this claim" in n for n in p.notes), p.notes


@requires_z3
def test_a_net_that_is_never_quiescent_is_proven_vacuously_only_once_the_analysis_closes() -> None:
    # A takes only the env place, so it is always enabled and the net is never
    # quiescent: deadlock_free holds vacuously, and libpetri proves it.
    closed = {
        "env": ["userIn"],
        "places": {"userIn": {}, "x": {}},
        "transitions": {"A": {"in": ["userIn"], "out": "x"}, "B": {"in": ["x"]}},
        "prove": {"options": {"environment": {"userIn": "always"}}, "claims": ["deadlock_free"]},
    }
    [p] = verify_blueprint(parse_blueprint("n", closed))
    assert p.proven, p.result.reason or p.result.report
    assert "vacuous" in p.result.report.lower(), p.result.report
    # An inhibitor disables A once x is marked, so the net rests: not vacuous.
    closed["transitions"] = {"A": {"in": ["userIn"], "inhibit": ["x"], "out": "x"}}
    for env in ("always", {"bounded": 1}):
        closed["prove"]["options"]["environment"] = {"userIn": env}
        [p] = verify_blueprint(parse_blueprint("n", closed))
        assert p.result.verdict == "violated", (env, p.result.report)
        assert "vacuous" not in p.result.report.lower(), p.result.report
    # B_Answer takes only userIn too, but done grows on every arrival and truncates
    # the name-aware graph: no vacuous proven, with or without the budget.
    for budget in (("budget",), None):
        data = budget_net(budget=budget)
        data["prove"]["options"]["sinks"] = ["eventOut", "done"]
        data["prove"]["claims"] = ["deadlock_free", {"joined_or_dead_lettered": "pending"}]
        for q in verify_blueprint(parse_blueprint("n", data), nu_max_classes=200):
            assert q.result.verdict == "unknown", (budget, q.label, q.result.report)
            assert "truncated" in (q.result.reason or ""), q.result.reason


@requires_z3
@pytest.mark.parametrize(
    "claim", ["deadlock_free", {"joined_or_dead_lettered": "reply"}], ids=["deadlock", "joined"]
)
def test_a_quiescence_claim_libpetri_refuses_before_any_route_gives_the_same_reason(
    claim: Any,
) -> None:
    # The inhibitor on B_Answer makes libpetri refuse the claim before any route runs
    # (VER-004), and never read the budget: verifying without it gives the same reason.
    reasons = []
    two = {"arrivals": 2}
    for budget in (("budget",), None):
        data = budget_net(budget=budget)
        data["prove"]["options"]["environment"] = {"job": two, "userIn": two}
        data["prove"]["options"]["sinks"] = ["eventOut", "done"]
        data["transitions"]["B_Answer"]["inhibit"] = ["pending"]
        data["prove"]["claims"] = [claim]
        [p] = verify_blueprint(parse_blueprint("n", data))
        assert p.result.verdict == "unknown", p.result.report
        assert p.result.route == "unavailable", p.result.route
        assert "VER-004" in (p.result.reason or ""), p.result.reason
        reasons.append(p.result.reason)
    assert reasons[0] == reasons[1], reasons


def unbounded_mint(claim: Any, *, budget: bool) -> Blueprint:
    """M mints A and B on every firing, without bound; J joins them by name. The
    budget place no transition takes bounds nothing."""
    options: dict[str, Any] = {"budget_places": ["budget"]} if budget else {}
    return parse_blueprint(
        "n",
        {
            "places": {"go": {"seed": 1}, "budget": {"seed": 1}, "A": S, "B": S, "done": {}},
            "transitions": {
                "M": {"in": ["go"], "out": {"and": ["go", "A", "B"]}, "mint": ["A", "B"]},
                "J": {"in": ["A", "B"], "match": {"A": "self", "B": "self"}, "out": "done"},
            },
            "prove": {"options": options, "claims": [claim]},
        },
    )


@requires_z3
@pytest.mark.parametrize(
    "claim", ["deadlock_free", {"joined_or_dead_lettered": "A"}], ids=["deadlock", "joined"]
)
def test_a_quiescence_claim_the_budget_does_not_bound_lists_its_routes(
    claim: Any,
) -> None:
    # The graph truncates; with the budget libpetri tries other routes, which leave it
    # unknown too. With the budget the reason is libpetri's name-blind quiescence guard
    # (NU-050), not the truncation; the note says where to look.
    [without] = verify_blueprint(unbounded_mint(claim, budget=False), nu_max_classes=200)
    assert without.result.verdict == "unknown"
    assert "truncated" in (without.result.reason or ""), without.result.reason
    [p] = verify_blueprint(unbounded_mint(claim, budget=True), nu_max_classes=200)
    assert p.result.verdict == "unknown", p.result.report
    # libpetri 8.3 lists every route it ran, the truncated name-aware graph among them.
    assert any(a.outcome == "truncated" for a in p.result.attempts), p.result.attempts


def bounded_mint(claim: Any) -> Blueprint:
    """M takes a budget token to mint A and B; J joins them by name and gives the token
    back, so at most one pair is live: the budget bounds the names."""
    return parse_blueprint(
        "n",
        {
            "places": {"go": {"seed": 1}, "budget": {"seed": 1}, "A": S, "B": S, "done": {}},
            "transitions": {
                "M": {
                    "in": ["go", "budget"],
                    "out": {"and": ["go", "A", "B"]},
                    "mint": ["A", "B"],
                },
                "J": {
                    "in": ["A", "B"],
                    "match": {"A": "self", "B": "self"},
                    "out": {"and": ["done", "budget"]},
                },
            },
            "prove": {"options": {"budget_places": ["budget"]}, "claims": [claim]},
        },
    )


@requires_z3
@pytest.mark.parametrize(
    "claim", ["deadlock_free", {"joined_or_dead_lettered": "A"}], ids=["deadlock", "joined"]
)
def test_a_quiescence_claim_the_budget_bounds_is_proven(claim: Any) -> None:
    # The graph truncates and libpetri hands the claim to its name-coloured encoding,
    # which proves it from the budget. A clean budgeted net gets no note.
    [p] = verify_blueprint(bounded_mint(claim), nu_max_classes=200)
    assert p.proven, p.result.report
    assert p.result.route == "smt", p.result.route
    assert p.notes == (), p.notes


def two_mints(
    environment: Any, *, budget: bool = True, bound: int = 0, spin: bool = False
) -> Blueprint:
    """F1 and F2 mint different names, so J, which joins them by name, never fires.
    ``spin`` adds Spin, which fills the unit place ``spill`` without bound."""
    return parse_blueprint("n", two_mints_data(environment, budget=budget, bound=bound, spin=spin))


def two_mints_data(
    environment: Any, *, budget: bool = True, bound: int = 0, spin: bool = False
) -> dict[str, Any]:
    """The source of :func:`two_mints`."""
    options: dict[str, Any] = {"environment": {"job": environment, "job2": environment}}
    if budget:
        options["budget_places"] = ["budget"]
    places: dict[str, Any] = {
        "job": {},
        "job2": {},
        "budget": {"seed": 2},
        "A": S,
        "B": S,
        "done": {},
    }
    transitions: dict[str, Any] = {
        "F1": {"in": ["job", "budget"], "out": "A", "mint": ["A"]},
        "F2": {"in": ["job2", "budget"], "out": "B", "mint": ["B"]},
        "J": {
            "in": ["A", "B"],
            "match": {"A": "self", "B": "self"},
            "out": {"and": ["budget", "done"]},
        },
    }
    if spin:
        places["spill"] = {}
        transitions["Spin"] = {"in": ["job2"], "out": "spill"}
    return {
        "env": ["job", "job2"],
        "places": places,
        "transitions": transitions,
        "prove": {
            "options": options,
            "claims": [{"place_bound": {"place": "done", "bound": bound}}],
        },
    }


@requires_z3
@pytest.mark.parametrize("environment", ["always", {"bounded": 1}], ids=["always", "bounded"])
def test_a_name_blind_violation_with_a_budget_is_refuted_by_name(
    environment: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # With the budget libpetri decides the claim name-blind here (the name-coloured
    # encoding does not model injection): its run joins F1's name with F2's, so it
    # hands the violation to the name-aware graph, which proves the bound (NU-050).
    calls = spy_verify(monkeypatch)
    [p] = verify_blueprint(two_mints(environment))
    assert p.proven, p.result.reason or p.result.report
    assert p.result.route == "nu-scg", p.result.route
    assert [budget for budget, _ in calls] == [True], "verified once"
    assert p.notes == (), p.notes
    # A proven with the budget stands as it is.
    [bounded] = verify_blueprint(two_mints(environment, bound=1))
    assert bounded.proven
    assert bounded.notes == (), bounded.notes


@requires_z3
@pytest.mark.parametrize("environment", ["always", {"bounded": 1}], ids=["always", "bounded"])
def test_a_name_blind_violation_the_name_aware_graph_cannot_decide_is_unknown(
    environment: Any,
) -> None:
    # done stays empty (F1 and F2 mint different names, so J never fires). With the
    # budget, libpetri's name-blind run joins F1's name with F2's; the name-aware graph
    # truncates on Spin's unbounded spill, and libpetri answers unknown, naming J
    # (NU-050). The run without the budget truncates too, so that unknown stays.
    [p] = verify_blueprint(two_mints(environment, spin=True))
    assert p.result.verdict == "unknown", p.result.report
    assert "matched transition(s) 'J'" in (p.result.reason or ""), p.result.reason
    assert p.notes == (), p.notes


def reset_net() -> Blueprint:
    """``budget_net(bound=1)`` with B_Clear, whose reset arc on the coloured ``reply``
    keeps libpetri off its name-coloured encoding; the name-aware graph declines it
    too, so without the budget the claim is unknown."""
    data = budget_net(bound=1)
    data["places"]["clear"] = {}
    data["env"] = ["job", "clear"]
    data["transitions"]["B_Clear"] = {"in": ["clear"], "out": "done", "reset": ["reply"]}
    arrivals = {"arrivals": 3}
    data["prove"]["options"]["environment"] = {
        "job": arrivals,
        "userIn": arrivals,
        "clear": arrivals,
    }
    data["prove"]["options"]["assume_atomic_firing"] = True
    return parse_blueprint("n", data)


@requires_z3
def test_a_true_name_blind_violation_stands(monkeypatch: pytest.MonkeyPatch) -> None:
    # With the budget, two B_Start break the bound name-blind on a run that joins
    # nothing: a true violation, which libpetri keeps though the name-aware graph
    # declines the reset arc (NU-050). It is not verified again without the budget.
    calls = spy_verify(monkeypatch)
    [p] = verify_blueprint(reset_net())
    assert [(budget, r.verdict) for budget, r in calls] == [(True, "violated")]
    assert p.violated
    assert p.notes == ("assumes every firing is one step",), p.notes


@requires_z3
def test_a_budgeted_unknown_stays_as_libpetri_returns_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1 ms: the budgeted run times out, and libpetri's own try on the name-aware graph
    # (8.3) cannot decide the reset arc either. One call, its result kept as it is.
    calls = spy_verify(monkeypatch)
    [p] = verify_blueprint(reset_net(), timeout_ms=1)
    assert p.result.verdict == "unknown", p.result.report
    assert [budget for budget, _ in calls] == [True], "verified once, with the budget"
    assert p.result is calls[0][1]


@requires_z3
def test_under_arrivals_a_budget_decides_the_two_mints_by_name() -> None:
    [p] = verify_blueprint(two_mints({"arrivals": 2}))
    assert p.proven, p.result.reason or p.result.report
    assert p.notes == ()
    # Route B (nu-scg) proves it too without the budget; the budget sends it to the
    # name-coloured encoding.
    assert p.result.route == "smt", p.result.route
    assert "name-colouring over k colour slots" in (p.result.report or "")
    [blind] = verify_blueprint(two_mints({"arrivals": 2}, budget=False))
    assert blind.proven and blind.result.route == "nu-scg", blind.result.route
    # A violation decided by name (Route A) stands as it is.
    data = budget_net(bound=1)
    data["prove"]["options"]["environment"] = {"job": {"arrivals": 3}, "userIn": {"arrivals": 3}}
    [violated] = verify_blueprint(parse_blueprint("n", data))
    assert violated.violated
    assert not any("budget_places is not used" in n for n in violated.notes)
