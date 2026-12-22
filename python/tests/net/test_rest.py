"""A net at rest without an answer: the turn fails, and ``deadlock_free`` reports such a net."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from google.adk.events.event import Event
from google.adk.workflow import FunctionNode
from pydantic import BaseModel

from adk_libpetri._spec import VOID, OutPlace, Place, TransitionSpec, one
from adk_libpetri.net import PetriNet
from adk_libpetri.net.blueprint import BlueprintError, NetLog, NetScope, parse_blueprint
from adk_libpetri.net.node import _EgressTap
from adk_libpetri.net.proofs import verify_blueprint
from adk_libpetri.runner import InMemoryCheckpointStore, SessionExecutorRegistry
from support.smt_proofs import requires_z3

from ._harness import runner_of, session
from .conftest import Serve

NO_ANSWER = "came to rest without an answer"


def load(serve: Serve, tmp_path: Path, body: str) -> PetriNet:
    path = tmp_path / "small.yaml"
    path.write_text(f"agent_class: adk_libpetri.net.PetriNet\nname: small\n{body}", "utf-8")
    return serve(PetriNet.from_config(str(path)))


class Named(BaseModel):
    turn: str | None = None


def answer() -> str:
    return "joined"


def nameless(node_input: Any) -> Named:
    return Named()


async def say(s: Any, text: str) -> str | None:
    """The turn's error, or None; a hang is a timeout."""
    turn = await asyncio.wait_for(s.say(text), 10)
    return None if turn.error is None else str(turn.error)


async def test_the_turn_fails_and_the_next_one_is_served(serve: Serve, tmp_path: Path) -> None:
    node = load(
        serve,
        tmp_path,
        """
places: {seen: {}}
transitions:
  First: {in: [userIn], inhibit: [seen], out: seen}
  Second: {in: [userIn, seen], out: eventOut, action: emit}
""",
    )
    s = await session(node)
    for _ in range(3):
        assert NO_ANSWER in (await say(s, "one") or "")
        assert await say(s, "two") is None


async def test_the_turns_abort_goes_out(serve: Serve, tmp_path: Path) -> None:
    node = load(
        serve,
        tmp_path,
        """
places: {stuck: {type: Content}, never: {}}
transitions:
  Take: {in: [userIn], inhibit: [stuck], out: stuck}
  Answer: {in: [stuck, never], out: eventOut, action: emit}
  Clear: {in: [turnAbort], reset: [stuck]}
""",
    )
    s = await session(node)
    for _ in range(2):  # without the abort, the second input would wait on `stuck`
        assert NO_ANSWER in (await say(s, "x") or "")
        assert (await runner_of(node, s).snapshot()).marking.count("stuck") == 0


@pytest.mark.parametrize("arc", ["read: [never]", "inhibit: [stop]"], ids=["unread", "inhibited"])
async def test_a_token_nothing_may_take_is_at_rest(serve: Serve, tmp_path: Path, arc: str) -> None:
    node = load(
        serve,
        tmp_path,
        f"""
places: {{held: {{type: Content}}, stop: {{}}, never: {{}}}}
transitions:
  Take: {{in: [userIn], out: {{and: [held, stop]}}}}
  Answer: {{in: [held], {arc}, out: eventOut, action: emit}}
""",
    )
    assert NO_ANSWER in (await say(await session(node), "x") or "")


@pytest.mark.parametrize("names", ["same", "other"])
async def test_a_join_waits_for_one_name_and_rests_without(
    serve: Serve, tmp_path: Path, names: str
) -> None:
    node = load(
        serve,
        tmp_path,
        f"""
places:
  left: {{type: str, seed: [same]}}
  right: {{type: str, seed: [{names}]}}
  joined: {{}}
transitions:
  Join: {{in: [left, right], match: {{left: self, right: self}}, out: joined}}
  Answer: {{in: [userIn, joined], out: eventOut, action: emit}}
""",
    )
    assert (await say(await session(node), "same") is None) == (names == "same")


async def test_a_delayed_answer_is_waited_for(serve: Serve, tmp_path: Path) -> None:
    node = load(
        serve,
        tmp_path,
        """
places: {held: {type: Content}}
transitions:
  Take: {in: [userIn], out: held}
  Answer: {in: [held], out: eventOut, action: emit, timing: {delayed: 700}}
""",
    )
    assert await say(await session(node), "x") is None


async def test_a_net_that_waits_for_the_outside_is_not_stuck(serve: Serve, tmp_path: Path) -> None:
    node = load(
        serve,
        tmp_path,
        """
env: [approval]
places: {held: {type: Content}, approval: {}}
transitions:
  Take: {in: [userIn], out: held}
  Answer: {in: [held, approval], out: eventOut, action: emit}
""",
    )
    s = await session(node)
    turn = asyncio.ensure_future(say(s, "x"))
    await asyncio.sleep(0.6)
    assert not turn.done()
    runner_of(node, s).signal("approval")
    assert await turn is None


async def test_a_long_node_run_is_not_rest_and_its_failure_is_the_turns_error(
    serve: Serve,
) -> None:
    async def slow(node_input: Any) -> str:
        await asyncio.sleep(0.5)
        if fails:
            raise ValueError("the node broke")
        return "done"

    node = serve(
        PetriNet(
            name="small",
            nodes=[[FunctionNode(func=slow)]],
            places={"eventOut": {"type": "str"}},
            transitions={"Run": {"in": ["userIn"], "node": "slow", "out": "eventOut"}},
        )
    )
    s = await session(node)
    for fails in (False, True, True, False):
        error = await say(s, "x")
        assert error is None if not fails else "the node broke" in (error or "")


async def test_a_fast_answer_is_never_missed(serve: Serve, tmp_path: Path) -> None:
    node = load(
        serve,
        tmp_path,
        """
transitions:
  Answer: {in: [userIn], out: eventOut, action: emit}
""",
    )
    s = await session(node)
    for _ in range(100):
        assert await say(s, "x") is None


async def test_tokens_without_a_name_join_nothing(serve: Serve) -> None:
    node = serve(
        PetriNet(
            name="small",
            places={
                "left": {"type": "net.test_rest.Named"},
                "right": {"type": "net.test_rest.Named"},
                "joined": {},
            },
            nodes=[[FunctionNode(func=nameless)], [FunctionNode(func=answer)]],
            transitions={
                "Fork": {"in": ["userIn"], "node": "nameless", "out": {"and": ["left", "right"]}},
                "Join": {
                    "in": ["left", "right"],
                    "match": {"left": "turn", "right": "turn"},
                    "out": "joined",
                },
                "Say": {"in": ["joined"], "node": "answer", "out": "eventOut"},
            },
        )
    )
    assert NO_ANSWER in (await say(await session(node), "x") or "")


@pytest.mark.parametrize("final", [False, True])
async def test_a_partial_event_is_not_the_answer(serve: Serve, final: bool) -> None:
    def part(node_input: Any) -> Event:
        return Event(author="n", output=Event(author="n", partial=True, output="half"))

    def whole(node_input: Any) -> str:
        return "whole"

    node = serve(
        PetriNet(
            name="small",
            nodes=[[FunctionNode(func=part)], [FunctionNode(func=whole)]],
            places={"next": {"type": "Event"}},
            transitions={
                "Part": {"in": ["userIn"], "node": "part", "out": {"and": ["eventOut", "next"]}},
                "Whole": {"in": ["next"], "node": "whole", "out": "eventOut"}
                if final
                else {"in": ["next"]},
            },
        )
    )
    s = await session(node)
    for _ in range(2):
        turn = await asyncio.wait_for(s.say("x"), 10)
        if final:
            assert turn.error is None and "whole" in [e.output for e in turn.events]
        else:
            assert NO_ANSWER in str(turn.error)


class _SlowLog:
    """An event store that keeps the log behind the marking: libpetri goes on
    firing while it waits for ``append``."""

    def append(self, event: Any) -> None:
        if event.type == "TransitionStarted":
            time.sleep(0.05)

    def events(self, **_: Any) -> list[Any]:
        return []


async def test_an_answer_the_log_has_yet_to_tell_is_not_missing(
    serve: Serve, tmp_path: Path
) -> None:
    node = load(
        serve,
        tmp_path,
        """
transitions:
  Answer: {in: [userIn], out: eventOut, action: emit}
""",
    )
    node.set_event_store(_SlowLog())
    s = await session(node)
    for _ in range(10):
        assert await say(s, "x") is None


@pytest.mark.parametrize("answers", [False, True])
async def test_a_timeout_branch_is_heard_before_the_net_rests(serve: Serve, answers: bool) -> None:
    async def slow(node_input: Any) -> str:
        await asyncio.sleep(1)
        return "late"

    late = {"in": ["late"], "node": "answer", "out": "eventOut"} if answers else {"in": ["late"]}
    node = serve(
        PetriNet(
            name="small",
            nodes=[[FunctionNode(func=slow)], [FunctionNode(func=answer)]],
            places={"late": {}},
            transitions={
                "Run": {
                    "in": ["userIn"],
                    "node": "slow",
                    "out": {"xor": ["eventOut", {"timeout": 100, "child": "late"}]},
                },
                "Late": late,
            },
        )
    )
    s = await session(node)
    for _ in range(2):
        error = await say(s, "x")
        assert error is None if answers else NO_ANSWER in (error or "")


async def test_a_failed_transition_ends_the_turn_not_the_rest() -> None:
    scope = NetScope(transitions=())
    scope.started_at({})
    turns = [await scope.open_turn("n", None, asyncio.get_running_loop())]
    scope.injected(turns[0], "x")
    scope.token_added("userIn", "x")
    assert await asyncio.wait_for(scope.rests_unanswered(turns[0]), 1)
    scope.failed("T")
    assert not await asyncio.wait_for(scope.rests_unanswered(turns[0]), 1)


async def test_a_node_run_cancelled_before_it_starts_is_counted_out() -> None:
    # A timeout can cancel a run while the invocation's loop is still busy.
    scope = NetScope(nodes=frozenset({"T"}))
    turn = await scope.open_turn("n", None, asyncio.get_running_loop())
    ran: list[int] = []

    async def node() -> None:
        ran.append(1)

    for stop in ("cancel", "abort"):
        assert scope.begin_node("T") is turn
        run = scope.run_node(turn, node())
        if stop == "cancel":
            run.cancel()
        else:
            turn.abort()
        await asyncio.sleep(0.05)
        assert not ran and turn.running == 0, stop
    assert run.cancelled()


async def test_a_node_that_times_out_between_turns_does_not_hold_the_next(serve: Serve) -> None:
    def quick(node_input: Any) -> str:
        return "ok"

    node = serve(
        PetriNet(
            name="small",
            nodes=[[FunctionNode(func=quick)]],
            places={"a": {"type": "str"}, "eventOut": {"type": "str"}, "o": {}},
            transitions={
                "In": {"in": ["userIn"], "node": "quick", "out": {"and": ["a", "eventOut"]}},
                # Fires with no turn open, and is over before the next one.
                "S": {
                    "in": ["a"],
                    "timing": {"delayed": 30},
                    "node": "quick",
                    "out": {"xor": ["eventOut", {"timeout": 60, "child": "o"}]},
                },
            },
        )
    )
    s = await session(node)
    for _ in range(3):
        assert await say(s, "x") is None
        await asyncio.sleep(0.2)


async def test_a_run_withdrawn_as_its_turn_opens_is_counted_out() -> None:
    scope = NetScope(nodes=frozenset({"T"}))
    waiting = [scope.begin_node("T"), scope.begin_node("T")]
    scope.withdraw(waiting[0])
    turn = await scope.open_turn("n", None, asyncio.get_running_loop())
    assert turn.running == 1
    scope.withdraw(waiting[1])
    assert turn.running == 0


@pytest.mark.parametrize(
    ("data", "path"),
    [
        ({"places": {"eventOut": {"type": "str", "seed": ["x"]}}}, "places.eventOut.seed"),
        (
            {
                "prove": {
                    "options": {"initial_marking": {"eventOut": 1}},
                    "claims": ["deadlock_free"],
                }
            },
            "prove.options.initial_marking",
        ),
    ],
)
def test_an_answer_the_net_did_not_give_is_refused(data: dict[str, Any], path: str) -> None:
    say = {"in": ["userIn"], "out": "eventOut", "action": "emit"}
    if "places" in data:
        say = {"in": ["userIn"]}
    with pytest.raises(BlueprintError) as err:
        parse_blueprint("n", {"transitions": {"Say": say}, **data})
    assert err.value.path == path


def test_an_eventout_token_no_turn_could_take_for_its_answer_is_allowed() -> None:
    say = {"in": ["userIn"], "out": "eventOut", "action": "emit"}
    options = {"initial_marking": {"userIn": 1, "eventOut": 1}}
    prove = {"options": options, "claims": ["deadlock_free"]}
    places = {"eventOut": {"type": "Event", "seed": []}}
    parse_blueprint("n", {"places": places, "transitions": {"Say": say}, "prove": prove})


def _heard(
    transitions: tuple[TransitionSpec, ...],
    began_at: dict[str, list[Any]],
    log: str,
    timeouts: dict[str, frozenset[str]] | None = None,
) -> list[bool]:
    """Whether the net is at rest after each event of ``log``, as the tap hears it."""
    scope = NetScope(transitions=transitions, log=NetLog(transitions))
    scope.started_at(began_at)
    tap = _EgressTap(None, scope, timeouts)
    kinds = {
        "+": "TokenAdded",
        "-": "TokenRemoved",
        "(": "TransitionStarted",
        ")": "TransitionCompleted",
        "!": "TransitionFailed",
        "t": "ActionTimedOut",
    }
    rests = [scope.log.at_rest(transitions)]
    for word in log.split():
        tap.append(
            SimpleNamespace(
                type=kinds[word[0]], place_name=word[1:], transition_name=word[1:], token=None
            )
        )
        rests.append(scope.log.at_rest(transitions))
    return rests


A, B, END = Place("a", VOID), Place("b", VOID), Place("c", VOID)
STEPS = (
    TransitionSpec("T", (one(A),), OutPlace(B)),
    TransitionSpec("U", (one(B),), OutPlace(END)),
)


def test_no_event_between_two_firings_looks_like_rest() -> None:
    # The token is off its place before its firing's start is heard, and on the
    # next one before its end is.
    rests = _heard(STEPS, {}, "+a -a (T +b )T -b (U +c )U")
    assert rests == [True] + [False] * 8 + [True]
    assert _heard(STEPS, {}, "+a -a (T !T") == [True, False, False, False, True]


def test_a_timed_out_firing_ends_with_its_last_token() -> None:
    # U's place is told after T's end; nothing says so but the branch's places.
    branch = {"T": frozenset({"b", "c"})}
    rests = _heard(STEPS, {}, "+a -a (T tT +c +b -b (U +c )U", branch)
    assert rests == [True] + [False] * 9 + [True]
    assert _heard(STEPS, {}, "+a -a (T tT +c", {"T": frozenset({"c"})})[-2:] == [False, True]


def test_the_marking_the_run_began_at_counts() -> None:
    assert _heard(STEPS, {"b": [None]}, "-b (U +c )U") == [False, False, False, False, True]


async def test_a_resumed_session_rests_at_its_saved_marking(serve: Serve, tmp_path: Path) -> None:
    node = load(
        serve,
        tmp_path,
        """
places: {seen: {}}
transitions:
  First: {in: [userIn], inhibit: [seen], out: {and: [eventOut, seen]}, action: emit}
  Second: {in: [userIn, seen]}
""",
    )
    store = InMemoryCheckpointStore()
    registry = SessionExecutorRegistry.strong_owned(checkpoints=store)
    node.serve_on(node.orchestrator, registry=registry)
    s = await session(node)
    assert await say(s, "one") is None
    await registry.aclose_all()
    assert NO_ANSWER in (await say(s, "two") or "")  # `seen` came back with the checkpoint


async def test_a_released_turn_may_get_its_answer_from_the_next_input(
    serve: Serve, tmp_path: Path
) -> None:
    node = load(
        serve,
        tmp_path,
        """
turn: {release: done}
places: {held: {}, done: {}, more: {type: Event}}
transitions:
  Hold: {in: [userIn], inhibit: [held], out: {and: [held, done]}}
  Late: {in: [userIn], read: [held], out: {and: [eventOut, more]}, action: emit}
  Own: {in: [more], out: eventOut}
""",
    )
    s = await session(node)
    first = asyncio.ensure_future(say(s, "one"))
    await asyncio.sleep(0.6)
    assert not first.done(), "released, and the next turn may still answer it"
    assert await say(s, "two") is None
    assert await first is None


# ----------------------------------------------------------------------------
#  Proofs: an earlier turn's answer does not excuse the last turn
# ----------------------------------------------------------------------------

# Every second turn takes its input and answers nothing.
EVERY_SECOND = yaml.safe_load("""
places: {seen: {}}
transitions:
  First: {in: [userIn], inhibit: [seen], out: {and: [eventOut, seen]}, action: emit}
  Second: {in: [userIn, seen]}
prove:
  options: {sinks: [eventOut], sinks_when: {eventOut: [seen]}}
  claims: [deadlock_free]
""")


@requires_z3
@pytest.mark.parametrize("k", [None, 2, 4])
def test_the_last_turn_needs_an_answer_of_its_own(k: int | None) -> None:
    [proof] = verify_blueprint(parse_blueprint("n", EVERY_SECOND), k=k)
    assert proof.violated, proof.result.report


TWICE = """
{turn}places: {{a: {{type: Content}}, b: {{type: Content}}, seen: {{}}, done: {{}}}}
transitions:
  First: {{in: [userIn], inhibit: [seen], out: {{and: [a, b]}}}}
  A: {{in: [a], out: eventOut, action: emit}}
  B: {{in: [b], out: {{and: [eventOut, seen, done]}}, action: emit}}
  Second: {{in: [userIn, seen], out: {second}, action: emit}}
prove:
  options: {{sinks: [eventOut, a, b, done], sinks_when: {{eventOut: [seen]}}}}
  claims: [deadlock_free]
"""


@requires_z3
@pytest.mark.parametrize("k", [2, 3])
@pytest.mark.parametrize("turn", ["", "turn: {release: done}\n"], ids=["answer", "release"])
def test_two_answers_of_one_turn_do_not_serve_the_next(turn: str, k: int) -> None:
    for second, proven in (("{and: [seen, done, eventOut]}", True), ("{and: [seen, done]}", False)):
        text = TWICE.format(turn=turn, second=second)
        if not proven:
            text = text.replace(second + ", action: emit", second)
        [proof] = verify_blueprint(parse_blueprint("n", yaml.safe_load(text)), k=k)
        assert proof.proven == proven, proof.result.report


@requires_z3
@pytest.mark.parametrize("second", ["{and: [eventOut, done]}", "eventOut"])
def test_two_releases_of_one_turn_do_not_admit_after_the_next(second: str) -> None:
    data = yaml.safe_load(f"""
turn: {{release: done}}
places: {{seen: {{}}, done: {{}}, again: {{}}}}
transitions:
  First:
    in: [userIn]
    inhibit: [seen]
    out: {{and: [eventOut, done, again, seen]}}
    action: emit
  Again: {{in: [again], out: done}}
  Second: {{in: [userIn, seen], out: {second}, action: emit}}
prove: {{options: {{sinks: [eventOut], sinks_when: {{eventOut: [seen]}}}}, claims: [deadlock_free]}}
""")
    [proof] = verify_blueprint(parse_blueprint("n", data))
    assert proof.proven == ("done" in second), proof.result.report


@requires_z3
@pytest.mark.parametrize("out", ["", ", out: done"], ids=["nothing", "release only"])
def test_one_turn_needs_its_answer_too(out: str) -> None:
    data = yaml.safe_load(f"""
places: {{done: {{}}, never: {{type: Content}}}}
transitions:
  T: {{in: [userIn]{out}}}
  Say: {{in: [never], out: eventOut, action: emit}}
prove: {{options: {{sinks: [eventOut, done]}}, claims: [deadlock_free]}}
""")
    [proof] = verify_blueprint(parse_blueprint("n", data), k=1)
    assert proof.violated, proof.result.report


@requires_z3
def test_a_last_turn_with_its_answer_is_proven() -> None:
    [proof] = verify_blueprint(parse_blueprint("n", EVERY_SECOND), k=1)
    assert proof.proven, proof.result.report


@requires_z3
@pytest.mark.parametrize("k", [2, 3])
@pytest.mark.parametrize(
    ("second", "proven"),
    [
        ("{and: [eventOut, done]}, action: emit", True),
        ("eventOut, action: emit", False),
        ("done", False),
    ],
    ids=["both", "answer only", "release only"],
)
def test_every_released_turn_needs_an_answer_and_a_release(
    second: str, proven: bool, k: int
) -> None:
    data = yaml.safe_load(f"""
turn: {{release: done}}
places: {{seen: {{}}, done: {{}}}}
transitions:
  First: {{in: [userIn], inhibit: [seen], out: {{and: [eventOut, done, seen]}}, action: emit}}
  Second: {{in: [userIn, seen], out: {second}}}
prove:
  options: {{sinks: [eventOut], sinks_when: {{eventOut: [seen]}}}}
  claims: [deadlock_free]
""")
    [proof] = verify_blueprint(parse_blueprint("n", data), k=k)
    assert proof.proven == proven, proof.result.report
