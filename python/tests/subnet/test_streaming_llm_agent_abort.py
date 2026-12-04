"""The streaming agent's abort against libpetri's firing passes.

libpetri fixes a pass's ready set when the pass starts. A stream partial
queued in the same pass as an abort was emitted after ``AbortTurn`` had
already ended the turn, so it streamed into whoever listened next. Each case
starts from that marking and runs it to rest.
"""

from __future__ import annotations

import asyncio

import libpetri as lp
from google.adk.models.llm_response import LlmResponse
from google.genai import types

from adk_libpetri import colours as C
from adk_libpetri._aio import OrchestratorLoop
from adk_libpetri.runner import HandleRef, PetriRunner
from adk_libpetri.runner.turn import abort_turns_on_failure
from adk_libpetri.subnet import llm_agent as LA
from adk_libpetri.subnet import llm_streaming_step as LS
from adk_libpetri.subnet import streaming_llm_agent as SA
from support.fake_llm import ScriptedLlm


def _chunk(text: str, *, terminal: bool) -> LS.LlmResponseChunk:
    content = types.Content(role="model", parts=[types.Part(text=text)])
    return LS.LlmResponseChunk(LlmResponse(content=content, partial=not terminal), terminal)


async def _run(initial: dict[str, list[object]]) -> lp.MarkingView:
    config = SA.Config(name="agent", model="fake-model")
    net = SA.DEF.build(SA.action_bindings(ScriptedLlm.of(), config, HandleRef()))
    return await lp.run_async(net, initial=initial)


async def test_a_partial_queued_with_the_abort_is_dropped_not_streamed() -> None:
    marking = await _run(
        {
            LA.TURN_ACTIVE.name: [None],
            LA.STEP_BUSY.name: [None],
            LS.Places.CHUNK.name: [_chunk("half ", terminal=False)],
            C.TURN_ABORT.name: [None],
        }
    )
    assert marking.count(C.EVENT_OUT.name) == 0
    assert marking.count(LA.ABORTED.name) == 1  # the stream still owes its terminal chunk


async def test_the_aborted_streams_terminal_chunk_releases_the_turn() -> None:
    marking = await _run(
        {
            LA.TURN_ACTIVE.name: [None],
            LA.STEP_BUSY.name: [None],
            LS.Places.CHUNK.name: [
                _chunk("half ", terminal=False),
                _chunk("half done", terminal=True),
            ],
            C.TURN_ABORT.name: [None],
        }
    )
    assert marking.count(C.EVENT_OUT.name) == 0
    assert {p: marking.count(p) for p in (LA.ABORTED.name, LA.STEP_BUSY.name)} == {
        LA.ABORTED.name: 0,
        LA.STEP_BUSY.name: 0,
    }
    assert marking.count(C.TURN_PERMIT.name) == 1


async def test_a_failed_turns_queued_chunks_do_not_reach_the_next_turn() -> None:
    marking = await _run(
        {
            LA.TURN_ACTIVE.name: [None],
            LA.STEP_BUSY.name: [None],
            LS.Places.CHUNK.name: [_chunk("half ", terminal=False)],
            C.TURN_ABORT.name: [None],
            C.TURN_FAILED.name: [None],
        }
    )
    assert marking.count(C.EVENT_OUT.name) == 0
    assert marking.count(LS.Places.CHUNK.name) == 0
    assert marking.count(C.TURN_PERMIT.name) == 1


async def test_a_partial_whose_event_cannot_be_built_is_dropped_and_the_turn_answers() -> None:
    """``EmitChunk`` cannot fail on a partial: the stream is still running, and
    a failure (signalled as an abort, then ``turnFailed``) would end the turn
    with its rest still to come, which then answered a later turn. A partial
    whose event cannot be built is dropped; the merged response still answers
    this turn."""
    ids = iter(range(100))

    def flaky_id() -> str:
        n = next(ids)
        if n == 0:
            raise RuntimeError("no id for the first partial")
        return f"inv-{n}"

    config = SA.Config(name="agent", model="fake-model", invocation_id_supplier=flaky_id)
    orchestrator = OrchestratorLoop()
    try:
        runner = await (
            PetriRunner.builder(SA.DEF, SA.action_bindings(ScriptedLlm.of(), config, HandleRef()))
            .environment_place(LS.Places.CHUNK)
            .initial_marking(
                {
                    LA.TURN_ACTIVE.name: [None],
                    LA.STEP_BUSY.name: [None],
                    LA.CONVERSATION.name: [LA.Conversation(())],
                    C.TURN_PERMIT.name: [],  # held by the turn in flight
                }
            )
            .orchestrator(orchestrator)
            .astart()
        )
        async with runner:
            abort_turns_on_failure(runner)
            egress = runner.adk_events().subscribe()
            for chunk in (_chunk("half ", terminal=False), _chunk("more", terminal=False)):
                assert runner.inject(LS.Places.CHUNK, chunk)
            await asyncio.sleep(0.2)  # a failure's signals would have landed by now
            assert runner.inject(LS.Places.CHUNK, _chunk("half more", terminal=True))
            for _ in range(200):
                marking = (await runner.snapshot()).marking
                if marking.count(C.TURN_PERMIT.name):
                    break
                await asyncio.sleep(0.01)
            events = [await asyncio.wait_for(anext(egress), 2) for _ in range(2)]
    finally:
        orchestrator.close()
    assert [bool(e.partial) for e in events] == [True, False]
    assert events[-1].content.parts[0].text == "half more"
    assert marking.count(LS.Places.UNSENT_PARTIAL.name) == 0
