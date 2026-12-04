"""Stock LLM-agent subnet: LlmStep + Router + ToolDispatch in a reask-budgeted loop,
run one turn at a time under a turn permit.

Boundary ports: ``userIn``, ``turnAbort`` and ``turnFailed`` in; ``eventOut``
and ``transfer`` out. The net also holds ``TURN_PERMIT``, which must carry one
token at start (``PetriRunner`` seeds it).

Topology::

    [USER_IN] + [TURN_PERMIT] --StartTurn--> and([TURN_ACTIVE], [TURN_INPUT], [STEP_BUSY])
    [TURN_INPUT] --BuildPrompt--> and([LLM_REQUEST], [REASK_BUDGET]*N, [CONVERSATION])

    [LLM_REQUEST]  --LlmStep------> [LLM_RESPONSE]
    [LLM_RESPONSE] --Router_Route-> xor([TOOL_CALLS], [HANDOFF], [ANSWER])
    [TOOL_CALLS]   --ToolDispatch-> [TOOL_RESULTS]

    [TOOL_RESULTS] + [REASK_BUDGET] + [CONVERSATION]
                   --ReAsk (prio 10)--> and([LLM_REQUEST], [CONVERSATION])
    [TOOL_RESULTS] + inhibitor(REASK_BUDGET)
                   --ReAskExhaustedFallback (prio -10)--> [ANSWER] (canned)

    [ANSWER]  + [TURN_ACTIVE] + [CONVERSATION] + [STEP_BUSY], reset(REASK_BUDGET)
                   --EmitAnswer--> and([EVENT_OUT], [TURN_PERMIT])
    [HANDOFF] + [TURN_ACTIVE] + [CONVERSATION] + [STEP_BUSY], reset(REASK_BUDGET)
                   --EmitTransfer--> and([TRANSFER], [TURN_PERMIT])

    (all prio 30)
    [TURN_ABORT] + [TURN_ACTIVE]         --AbortTurn--> [ABORTED]
    [q] + [STEP_BUSY], read(ABORTED)     --DropLate_<q>--> (nothing), per chain place q
    [ABORTED] + inhibitor(STEP_BUSY), reset(REASK_BUDGET, CONVERSATION)
                                         --ReleaseAborted--> [TURN_PERMIT]
    [TURN_ABORT] + read(ABORTED)         --DropAbortWhileAborting--> (nothing)
    [TURN_ABORT] + read(TURN_PERMIT)     --DropAbort--> (nothing)
    [TURN_ABORT] + [USER_IN] + inhibitor(TURN_ACTIVE)  --WithdrawQueued (prio 31)--> (nothing)
    [TURN_FAILED] + [TURN_ACTIVE], reset(the turn's places)  --FailTurn--> [TURN_PERMIT]
    [TURN_FAILED] + [ABORTED], reset(the turn's places)      --FailAborted--> [TURN_PERMIT]
    [TURN_FAILED] + read(TURN_PERMIT)    --DropFailed--> (nothing)

**One turn at a time.** ``StartTurn`` consumes the single permit and only a
turn's end returns it, so a second ``USER_IN`` waits structurally. Every way
a turn ends goes through ``EmitAnswer``, ``EmitTransfer``, ``ReleaseAborted``,
``FailTurn`` or ``FailAborted``, and each returns the permit. The
permit-moving actions only move tokens, so none can fail and lose it.

**The step chain.** A turn's work is one token moving through its chain
places (``TURN_INPUT``, the step's places, the tool round's, ``ANSWER`` or
``HANDOFF``), or in flight in an action between them. ``STEP_BUSY`` marks
that the chain owes a result: ``StartTurn`` marks it with the permit, and the
emit or a drop consumes it with the chain's last token.

**Abort.** ``AbortTurn`` ends the turn for its caller at once, but keeps the
permit while the chain owes a result: an LLM call or a tool round in flight
lands later, and ``DropLate_<q>`` drops it where it lands (above every step,
the streaming step's chunk emission included). Only then does
``ReleaseAborted`` hand the permit on and clear the conversation and budget,
so an aborted turn's late answer never reaches the next turn, which the
stock proofs check with aborts arriving at any point. In the streaming agent
``EmitChunk`` also reads ``TURN_ACTIVE``: libpetri fixes a pass's ready set
when the pass starts, and the read keeps a chunk queued in the abort's pass
from streaming after ``AbortTurn`` (``DropLateChunk`` takes it next).

An abort that finds no turn in flight but an input waiting is that input's
own: its caller left while an aborted turn still held the permit, or in the
pass its input landed in. ``WithdrawQueued`` drops both, above
``StartTurn``, so the input never starts a turn nobody waits for. With
nothing queued, ``DropAbort`` or ``DropAbortWhileAborting`` drops the abort.

**Failure.** A failed transition consumes its inputs and produces nothing
(EXEC-031), so the chain's token is gone and nothing will land.
``PetriAgent`` signals ``TURN_FAILED`` on every failure; ``FailTurn`` (or
``FailAborted``, for a turn aborted already) clears the turn, the streaming
agent's queued chunks included, and returns the permit at once.

**Reask budget** (commitment 6). ``BuildPrompt`` seeds N unit tokens; each
re-ask consumes one; when the place is empty the inhibitor-guarded fallback
answers with ``fallback_content``. The decision lives in marking and
priority, never in action-level branching.

A convenience template, not the framework: compose your own nets from the
stock building blocks with :meth:`~adk_libpetri.NetSpec.compose`.
"""

from __future__ import annotations

import dataclasses
import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from google.adk.events.event import Event
from google.adk.models.base_llm import BaseLlm
from google.adk.tools.base_tool import BaseTool
from google.genai import types

from .. import colours as C
from .._spec import (
    Action,
    Ctx,
    NetSpec,
    Place,
    Port,
    TransitionSpec,
    and_,
    one,
    out,
    xor,
)
from . import llm_requests, llm_step, router, tool_dispatch
from ._common import IdSupplier, InFlight, random_id
from .actions import bind, merge

log = logging.getLogger("adk_libpetri.subnet")

if TYPE_CHECKING:
    from .llm_streaming_step import LlmResponseChunk

NAME = "LlmAgent"


class Transitions:
    START_TURN = f"{NAME}_StartTurn"
    BUILD_PROMPT = f"{NAME}_BuildPrompt"
    RE_ASK = f"{NAME}_ReAsk"
    RE_ASK_EXHAUSTED_FALLBACK = f"{NAME}_ReAskExhaustedFallback"
    EMIT_ANSWER = f"{NAME}_EmitAnswer"
    EMIT_TRANSFER = f"{NAME}_EmitTransfer"
    ABORT_TURN = f"{NAME}_AbortTurn"
    RELEASE_ABORTED = f"{NAME}_ReleaseAborted"
    DROP_ABORT = f"{NAME}_DropAbort"
    WITHDRAW_QUEUED = f"{NAME}_WithdrawQueued"
    DROP_ABORT_WHILE_ABORTING = f"{NAME}_DropAbortWhileAborting"
    FAIL_TURN = f"{NAME}_FailTurn"
    FAIL_ABORTED = f"{NAME}_FailAborted"
    DROP_FAILED = f"{NAME}_DropFailed"
    DROP_LATE_CHUNK = f"{NAME}_DropLateChunk"
    DROP_LATE_PARTIAL = f"{NAME}_DropLatePartial"

    @staticmethod
    def drop_late(place: Place[Any]) -> str:
        """The transition that drops an aborted turn's late token on ``place``."""
        return f"{NAME}_DropLate_{place.name}"


@dataclass(frozen=True, slots=True)
class Conversation:
    """The invocation's turns, oldest first: the user turn, then each model
    function-call turn followed by its function-response turn."""

    turns: tuple[types.Content, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "turns", tuple(self.turns))

    def append(self, *more: types.Content) -> Conversation:
        return Conversation((*self.turns, *more))


REASK_BUDGET: Place[None] = Place(f"{NAME}_reaskBudget")
"""Reask-budget counter: cardinality is the remaining attempts."""

CONVERSATION: Place[Conversation] = Place(f"{NAME}_conversation", Conversation)
"""The current invocation's turns; every re-ask carries the whole exchange."""

TURN_ACTIVE: Place[None] = Place(f"{NAME}_turnActive")
STEP_BUSY: Place[None] = Place(f"{NAME}_stepBusy")
"""The turn's step chain owes a result: from ``StartTurn`` to the emit, while
its one token is on a step place or in flight (an LLM call, a tool batch)."""
ABORTED: Place[None] = Place(f"{NAME}_aborted")
"""An aborted turn whose step chain still owes a result: its late token is
dropped where it lands, then ``ReleaseAborted`` returns the permit."""
TURN_INPUT: Place[types.Content] = Place(f"{NAME}_turnInput", types.Content)
ANSWER: Place[Event] = Place(f"{NAME}_answer", Event)
HANDOFF: Place[C.TransferTarget] = Place(f"{NAME}_handoff", C.TransferTarget)

DEFAULT_FALLBACK = types.Content(
    role="model",
    parts=[
        types.Part(
            text="I couldn't complete all the requested steps. Please rephrase your question."
        )
    ],
)


@dataclass(frozen=True)
class Config:
    name: str
    model: str
    system_instruction: str | None = None
    tools: Mapping[str, BaseTool] = field(default_factory=dict[str, BaseTool])
    reask_budget: int = 3
    fallback_content: types.Content = field(
        default_factory=lambda: DEFAULT_FALLBACK.model_copy(deep=True)
    )
    invocation_id_supplier: IdSupplier = field(default=random_id)
    callbacks: llm_step.Callbacks = field(default_factory=llm_step.Callbacks.none)
    tool_context_supplier: tool_dispatch.ToolContextSupplier = lambda: None

    def __post_init__(self) -> None:
        if self.reask_budget < 1:
            raise ValueError(f"reask_budget must be >= 1, got: {self.reask_budget}")
        object.__setattr__(self, "tools", dict(self.tools))


def _chain_places(step_def: NetSpec) -> tuple[Place[Any], ...]:
    """Where the turn's one step-chain token can rest: the step's places (its
    chunk queue aside), the router's outcomes and the tool round's."""
    from .llm_streaming_step import Places as Streaming

    ps: dict[str, Place[Any]] = {
        p.name: p for p in (TURN_INPUT, C.LLM_REQUEST, C.LLM_RESPONSE, C.TOOL_CALLS, C.TOOL_RESULTS)
    }
    for p in step_def.places:
        if p.name not in (C.EVENT_OUT.name, Streaming.CHUNK.name, Streaming.UNSENT_PARTIAL.name):
            ps.setdefault(p.name, p)
    ps.update({ANSWER.name: ANSWER, HANDOFF.name: HANDOFF})
    return tuple(ps.values())


def _late_partial() -> Place[LlmResponseChunk]:
    """Where an aborted turn's late stream partials go to be dropped."""
    from .llm_streaming_step import LlmResponseChunk

    return Place(f"{NAME}_latePartial", LlmResponseChunk)


def _turn_ends(step_def: NetSpec) -> tuple[TransitionSpec, ...]:
    """How a turn ends other than by its answer: aborted, or failed.

    An abort does not hand the permit back while the step chain owes a result
    (``STEP_BUSY``): the late token is dropped where it lands, so it never
    reaches the next turn. A failure took the chain's token with it, so it
    ends the turn at once. Above every step of the turn, the streaming step's
    chunk emission (20) included.
    """
    from .llm_streaming_step import Places as Streaming

    chain = _chain_places(step_def)
    # What the chain's actions deposit beside its token: cleared once no chain
    # action can still be in flight, not when the abort lands.
    shell = (REASK_BUDGET, CONVERSATION)
    # A failed turn's stream chunks still queued: they would stream into the next turn.
    stream = (Streaming.CHUNK, _late_partial()) if step_def.has_place(Streaming.CHUNK) else ()
    ts = [
        TransitionSpec(
            Transitions.ABORT_TURN,
            (one(C.TURN_ABORT), one(TURN_ACTIVE)),
            out(ABORTED),
            priority=30,
        ),
        TransitionSpec(
            Transitions.RELEASE_ABORTED,
            (one(ABORTED),),
            out(C.TURN_PERMIT),
            inhibitors=(STEP_BUSY,),
            resets=shell,
            priority=30,
        ),
        *(
            TransitionSpec(
                Transitions.drop_late(q),
                (one(q), one(STEP_BUSY)),
                None,
                reads=(ABORTED,),
                priority=30,
            )
            for q in chain
        ),
        TransitionSpec(
            Transitions.DROP_ABORT_WHILE_ABORTING,
            (one(C.TURN_ABORT),),
            None,
            reads=(ABORTED,),
            priority=30,
        ),
        TransitionSpec(
            Transitions.FAIL_TURN,
            (one(C.TURN_FAILED), one(TURN_ACTIVE)),
            out(C.TURN_PERMIT),
            resets=(*shell, *chain, STEP_BUSY, *stream),
            priority=30,
        ),
        TransitionSpec(
            Transitions.FAIL_ABORTED,
            (one(C.TURN_FAILED), one(ABORTED)),
            out(C.TURN_PERMIT),
            resets=(*shell, *chain, STEP_BUSY, *stream),
            priority=30,
        ),
        TransitionSpec(
            Transitions.DROP_FAILED,
            (one(C.TURN_FAILED),),
            None,
            reads=(C.TURN_PERMIT,),
            priority=30,
        ),
    ]
    if step_def.has_place(Streaming.CHUNK):
        late = _late_partial()
        ts += [
            # A late stream's partials go; its merged response ends the chain.
            TransitionSpec(
                Transitions.DROP_LATE_CHUNK,
                (one(Streaming.CHUNK),),
                xor(C.LLM_RESPONSE, late),
                reads=(ABORTED,),
                priority=30,
            ),
            TransitionSpec(Transitions.DROP_LATE_PARTIAL, (one(late),), None, priority=30),
        ]
    return tuple(ts)


def _chunks_only_while_active(step_def: NetSpec) -> NetSpec:
    """The streaming step with ``EmitChunk`` reading ``TURN_ACTIVE``.

    libpetri fixes a pass's ready set when the pass starts: a chunk queued in
    the pass an abort lands in would still be emitted after ``AbortTurn``
    (ranked higher) fired. A consumed read is seen within the pass, so the
    read arc stops it, and ``DropLateChunk`` takes it in the next pass.
    """
    from .llm_streaming_step import Transitions as Streaming

    if Streaming.EMIT_CHUNK not in step_def.transition_names:
        return step_def
    return dataclasses.replace(
        step_def,
        transitions=tuple(
            dataclasses.replace(t, reads=(*t.reads, TURN_ACTIVE))
            if t.name == Streaming.EMIT_CHUNK
            else t
            for t in step_def.transitions
        ),
    )


def build_composed_def(net_name: str, step_def: NetSpec) -> NetSpec:
    """The agent shell around ``step_def`` (shared with the streaming agent)."""
    own = (
        TransitionSpec(
            Transitions.START_TURN,
            (one(C.USER_IN), one(C.TURN_PERMIT)),
            and_(TURN_ACTIVE, TURN_INPUT, STEP_BUSY),
        ),
        TransitionSpec(
            Transitions.BUILD_PROMPT,
            (one(TURN_INPUT),),
            and_(C.LLM_REQUEST, REASK_BUDGET, CONVERSATION),
        ),
        TransitionSpec(
            Transitions.RE_ASK,
            (one(C.TOOL_RESULTS), one(REASK_BUDGET), one(CONVERSATION)),
            and_(C.LLM_REQUEST, CONVERSATION),
            priority=10,
        ),
        TransitionSpec(
            Transitions.RE_ASK_EXHAUSTED_FALLBACK,
            (one(C.TOOL_RESULTS),),
            out(ANSWER),
            inhibitors=(REASK_BUDGET,),
            priority=-10,
        ),
        router.route_transition(HANDOFF, ANSWER),
        TransitionSpec(
            Transitions.EMIT_ANSWER,
            (one(ANSWER), one(TURN_ACTIVE), one(CONVERSATION), one(STEP_BUSY)),
            and_(C.EVENT_OUT, C.TURN_PERMIT),
            resets=(REASK_BUDGET,),
        ),
        TransitionSpec(
            Transitions.EMIT_TRANSFER,
            (one(HANDOFF), one(TURN_ACTIVE), one(CONVERSATION), one(STEP_BUSY)),
            and_(C.TRANSFER, C.TURN_PERMIT),
            resets=(REASK_BUDGET,),
        ),
        *_turn_ends(step_def),
        # An abort with no turn in flight belongs to the input still waiting:
        # its caller is gone (the gate admits one caller at a time), so the
        # input goes with it, ahead of StartTurn and of the drops below.
        TransitionSpec(
            Transitions.WITHDRAW_QUEUED,
            (one(C.TURN_ABORT), one(C.USER_IN)),
            inhibitors=(TURN_ACTIVE,),
            priority=31,
        ),
        # Nothing queued and no turn: a stale abort. Above StartTurn, so an
        # input landing after it in the same pass is not wiped by it.
        TransitionSpec(
            Transitions.DROP_ABORT,
            (one(C.TURN_ABORT),),
            reads=(C.TURN_PERMIT,),
            priority=30,
        ),
    )
    return NetSpec.compose(
        net_name,
        *own,
        _chunks_only_while_active(step_def),
        tool_dispatch.DEF,
        extra_places=(
            C.TURN_PERMIT,
            TURN_ACTIVE,
            STEP_BUSY,
            ABORTED,
            TURN_INPUT,
            REASK_BUDGET,
            CONVERSATION,
            ANSWER,
            HANDOFF,
        ),
        ports=(
            Port("userIn", "in", C.USER_IN),
            Port("turnAbort", "in", C.TURN_ABORT),
            Port("turnFailed", "in", C.TURN_FAILED),
            Port("eventOut", "out", C.EVENT_OUT),
            Port("transfer", "out", C.TRANSFER),
        ),
    )


DEF = build_composed_def(NAME, llm_step.DEF)
"""Stateless definition: composed body plus the 4-port interface."""


def router_config(c: Config) -> router.Config:
    return router.Config(c.name, c.invocation_id_supplier)


def own_actions(
    config: Config, step_def: NetSpec | None = None, *, inflight: InFlight | None = None
) -> dict[str, Action]:
    """The agent's own transitions, router included (shared with the streaming agent).

    The permit-moving actions (StartTurn, the emits, AbortTurn) only move
    tokens: a failure there would lose the permit with no turn left to abort.
    With ``inflight``, the one the step's and dispatch's actions run their work
    through, ``AbortTurn`` cancels the aborted turn's model call or tool round.
    """

    def start_turn(ctx: Ctx) -> None:
        if inflight is not None:
            inflight.of(ctx).reset()
        ctx.input(C.TURN_PERMIT)
        ctx.output(TURN_INPUT, ctx.input(C.USER_IN))
        ctx.signal(TURN_ACTIVE)
        ctx.signal(STEP_BUSY)

    def build_prompt(ctx: Ctx) -> None:
        user = ctx.input(TURN_INPUT)
        ctx.output(
            C.LLM_REQUEST,
            llm_requests.build(config.model, config.system_instruction, config.tools, [user]),
        )
        ctx.output(CONVERSATION, Conversation((user,)))
        # The place is empty: the transition that ended the last turn reset it.
        ctx.output_many(REASK_BUDGET, [None] * config.reask_budget)

    def re_ask(ctx: Ctx) -> None:
        ctx.input(REASK_BUDGET)
        results = ctx.input(C.TOOL_RESULTS)
        conversation = ctx.input(CONVERSATION)
        # The continuation carries the whole invocation so far: the model's
        # call turn goes back verbatim (thought signatures included) ahead of
        # the responses, in a "user"-role turn, as ADK's own flow sends them.
        response_turn = types.Content(
            role="user", parts=[types.Part(function_response=fr) for fr in results.results]
        )
        nxt = conversation.append(results.model_turn, response_turn)
        ctx.output(
            C.LLM_REQUEST,
            llm_requests.build(config.model, config.system_instruction, config.tools, nxt.turns),
        )
        ctx.output(CONVERSATION, nxt)

    def re_ask_exhausted(ctx: Ctx) -> None:
        ctx.input(C.TOOL_RESULTS)
        ctx.output(
            ANSWER,
            Event(
                invocation_id=config.invocation_id_supplier(),
                author=config.name,
                content=config.fallback_content,
            ),
        )

    def emit(outcome: Place[Any], boundary: Place[Any]) -> Action:
        def run(ctx: Ctx) -> None:
            ctx.input(TURN_ACTIVE)
            ctx.input(CONVERSATION)
            ctx.input(STEP_BUSY)
            ctx.output(boundary, ctx.input(outcome))
            ctx.signal(C.TURN_PERMIT)

        return run

    def abort_turn(ctx: Ctx) -> None:
        ctx.input(C.TURN_ABORT)
        ctx.input(TURN_ACTIVE)
        ctx.signal(ABORTED)
        if inflight is not None:
            try:
                inflight.of(ctx).cancel()
            except Exception:  # never lose the abort over a cancel
                log.warning("could not cancel the aborted turn's work", exc_info=True)

    def release_aborted(ctx: Ctx) -> None:
        ctx.input(ABORTED)
        ctx.signal(C.TURN_PERMIT)

    def drop_abort(ctx: Ctx) -> None:
        ctx.input(C.TURN_ABORT)  # no turn in flight, or one aborting already

    def withdraw_queued(ctx: Ctx) -> None:
        ctx.input(C.TURN_ABORT)
        ctx.input(C.USER_IN)  # its caller is gone

    def fail(ended: Place[None]) -> Action:
        def run(ctx: Ctx) -> None:
            ctx.input(C.TURN_FAILED)
            ctx.input(ended)
            ctx.signal(C.TURN_PERMIT)

        return run

    def drop_failed(ctx: Ctx) -> None:
        ctx.input(C.TURN_FAILED)  # the failed turn has ended already

    def drop_late(place: Place[Any]) -> Action:
        def run(ctx: Ctx) -> None:
            ctx.input(place)  # an aborted turn's late result: nobody waits for it
            ctx.input(STEP_BUSY)

        return run

    def drop_late_chunk(ctx: Ctx) -> None:
        from .llm_streaming_step import Places as Streaming

        chunk = ctx.input(Streaming.CHUNK)
        if chunk.terminal:
            ctx.output(C.LLM_RESPONSE, chunk.partial)  # dropped with the chain's debt
        else:
            ctx.output(_late_partial(), chunk)

    def drop_late_partial(ctx: Ctx) -> None:
        ctx.input(_late_partial())

    from .llm_streaming_step import Places as Streaming

    step = step_def if step_def is not None else llm_step.DEF
    late = {Transitions.drop_late(q): drop_late(q) for q in _chain_places(step)}
    if step.has_place(Streaming.CHUNK):
        late[Transitions.DROP_LATE_CHUNK] = drop_late_chunk
        late[Transitions.DROP_LATE_PARTIAL] = drop_late_partial

    return {
        **late,
        Transitions.START_TURN: start_turn,
        Transitions.BUILD_PROMPT: build_prompt,
        Transitions.RE_ASK: re_ask,
        Transitions.RE_ASK_EXHAUSTED_FALLBACK: re_ask_exhausted,
        router.Transitions.ROUTE: router.route_action(router_config(config), HANDOFF, ANSWER),
        Transitions.EMIT_ANSWER: emit(ANSWER, C.EVENT_OUT),
        Transitions.EMIT_TRANSFER: emit(HANDOFF, C.TRANSFER),
        Transitions.ABORT_TURN: abort_turn,
        Transitions.RELEASE_ABORTED: release_aborted,
        Transitions.DROP_ABORT: drop_abort,
        Transitions.DROP_ABORT_WHILE_ABORTING: drop_abort,
        Transitions.WITHDRAW_QUEUED: withdraw_queued,
        Transitions.FAIL_TURN: fail(TURN_ACTIVE),
        Transitions.FAIL_ABORTED: fail(ABORTED),
        Transitions.DROP_FAILED: drop_failed,
    }


def action_bindings(llm: BaseLlm, config: Config) -> dict[str, Action]:
    """Full binding map: the step's and dispatch's bindings plus the agent's own."""
    inflight = InFlight()  # kept per running net: the map may serve many sessions
    return bind(
        DEF,
        merge(
            llm_step.action_bindings(llm, config.callbacks, inflight=inflight),
            tool_dispatch.action_bindings(
                config.tools, config.tool_context_supplier, inflight=inflight
            ),
            own_actions(config, inflight=inflight),
        ),
    )


__all__ = [
    "ABORTED",
    "ANSWER",
    "CONVERSATION",
    "DEF",
    "DEFAULT_FALLBACK",
    "HANDOFF",
    "NAME",
    "REASK_BUDGET",
    "STEP_BUSY",
    "TURN_ACTIVE",
    "TURN_INPUT",
    "Config",
    "Conversation",
    "Transitions",
    "action_bindings",
    "build_composed_def",
    "own_actions",
]
