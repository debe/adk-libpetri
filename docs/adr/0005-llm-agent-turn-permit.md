# ADR 0005: One turn at a time for the stock LLM agent

- **Status:** Accepted; amended 2026-12-04 (an aborted turn keeps the permit
  until its late work is dropped, and a queued input's abort withdraws it:
  see below)
- **Date:** 2026-10-03
- **Scope:** Java, unreleased. `LlmAgentSubnet` and `StreamingLlmAgentSubnet`
  (which share `buildComposedDef`), `PetriRunner`, `PetriAgent`,
  `AdkColours`.

## Amendment: aborted turns keep the permit (2026-12-04)

Python 1.1.0 and the next Java release. Gaps the decision below left open
let an aborted turn's work or abort reach the next turn; the amendment
closes them.

- **Late work.** `AbortTurn` returned the permit at once, while the
  aborted turn's model call or tool round could still be in flight; its
  late answer then answered the next turn (the "What an abort does not
  cover" consequence below). `StartTurn` now also marks `STEP_BUSY`, which
  the turn's step chain owes until its last token is consumed. `AbortTurn`
  (priority 30) takes `TURN_ABORT` and `TURN_ACTIVE` and marks `ABORTED`;
  `DropLate_<q>` drops the late token wherever it lands, and `STEP_BUSY`
  with it; then `ReleaseAborted`, under `inhibitor(STEP_BUSY)`, clears the
  conversation and budget and returns the permit. `AbortTurn` also cancels
  the turn's work in flight, as ADK does, so a model call or tool that never
  returns cannot hold the permit for good: the cancelled step lands its
  token (the model call on its error branch, the tool round as error
  results, the stream as an empty terminal chunk), and `DropLate` takes it.
  `DropAbortWhileAborting` drops a further abort meanwhile.
- **Stale aborts.** The rule was that `DropAbort` ranks above `StartTurn`,
  so a stale abort and an input landing in one pass drop the abort first.
  That rule is gone. A turn's end (abort or failure) now waits until the
  net has consumed its turn-end signals before the session's next turn is
  admitted, so a previous turn's abort never meets the next caller's
  input. An abort that finds an input queued and no turn in flight belongs
  to that input: its caller left while an aborted turn still held the
  permit, or in the pass its input landed in. `WithdrawQueued` (priority
  31, `inhibitor(TURN_ACTIVE)`) drops both, so the input never starts a
  turn nobody waits for.
- **Failures.** A failed transition leaves nothing in flight (EXEC-031), so
  waiting for late work would wait forever. The new `TURN_FAILED` place
  ends a failed turn at once: `FailTurn` (with `TURN_ACTIVE`) or
  `FailAborted` (with `ABORTED`) resets the turn's places and returns the
  permit; `DropFailed` drops the signal when the turn has ended already.
  `PetriAgent` signals `TURN_ABORT`, then `TURN_FAILED`.
- **Overlapping callers.** `PetriAgent` (and in Python `PetriWorkflow` and
  `PetriNet`) now admits one turn per session at a time, in arrival order,
  so the "correlates egress by position" consequence no longer needs
  callers that do not overlap. A disposed or cancelled turn signals
  `TURN_ABORT`.
- **Streaming.** `EmitChunk` reads `TURN_ACTIVE`, so a chunk queued in the
  abort's pass no longer streams (`DropLateChunk` takes it), replacing the
  "`AbortTurn` outranks the chunk emission" consequence.

New proofs (`StockSubnetProofsTest` and its Python twin), with `USER_IN`
and `TURN_ABORT` both `arrivals(2, 2)`: deadlock freedom,
`placeBound(STEP_BUSY, 1)` and `mutualExclusion(ABORTED, TURN_ACTIVE)` (no
turn starts while an aborted one owes a result), also under the failure
model. Known limit: answers are still matched to turns by order, not by
identity, so if an aborted turn's in-flight work later fails, that failure
is reported to the session's next turn.

## Context

`LlmAgentSubnet` told its turns apart by position. A second `USER_IN` that
arrived while turn 1 was still in its tool loop fired `BuildPrompt` at once,
and `BuildPrompt` reset `REASK_BUDGET` and `CONVERSATION`. Turn 1's `ReAsk`
then consumed turn 2's conversation. Worse, `ReAsk` and `BuildPrompt` can fire
in one orchestrator pass, and a reset only clears the marking the pass
started with (EXEC-003 AC5), so `CONVERSATION` could end with two tokens and
turn 2 replayed turn 1's turns. Review experiment E2 reproduces it from a
mid-loop marking.

The overlap is not hypothetical. ADK's `Runner` does not serialise
invocations per session, and `PetriAgent` ends a turn on its first terminal
event or failure, so a client that retries after a timeout sends the next
input while the previous turn is still running.

## Decision

A session's agent runs one turn at a time, and a later input queues
structurally until the current turn has ended.

- **The permit.** `AdkColours.TURN_PERMIT` holds one token while the agent is
  idle. `StartTurn` takes it together with the `USER_IN` and marks
  `TURN_ACTIVE`; a second `USER_IN` stays on its place until the permit is
  back. `BuildPrompt` runs after `StartTurn`, so the one transition that can
  throw while building a request does so after the turn holds
  `TURN_ACTIVE`, and the abort below can still clear it.
- **Every turn end returns it.** Router's answer and transfer branches now
  land on agent-owned places (`ANSWER`, `HANDOFF`), and `EmitAnswer` /
  `EmitTransfer` forward them to `EVENT_OUT` / `TRANSFER`, consume
  `TURN_ACTIVE` and the conversation, reset the reask budget, and return the
  permit in the same firing. The reask-exhausted fallback answers through
  `ANSWER`. LlmStep's model-error recovery and `BeforeModel` short-circuit
  land on `LLM_RESPONSE` and end through the router like any answer. Nothing
  of a turn outlives it, so `BuildPrompt` needs no reset arcs.
- **A failure has a way out.** A transition that fails consumes its inputs
  and produces nothing (EXEC-031), which would leave the turn holding the
  permit forever. `AdkColours.TURN_ABORT` is an environment place.
  `AbortTurn` takes it with `TURN_ACTIVE` and marks `ABORTED`;
  `ReleaseAborted` returns the permit once the turn's in-flight work has
  landed and been dropped. An abort that finds an input queued and no turn
  in flight is that input's own, and `WithdrawQueued` drops both;
  `DropAbort` takes an abort that finds neither. `TURN_FAILED` ends a failed
  turn at once (`FailTurn`, `FailAborted`). `PetriAgent` signals
  `TURN_ABORT`, then `TURN_FAILED`, on every transition failure of a runner
  it created, once per failure, from one subscription per runner. (Amended
  2026-12-04; the rule this replaces is in the amendment.)
- **The permit is seeded by the runner.** `PetriRunner` seeds one
  `TURN_PERMIT` token on a fresh start of a net that has the place (not on a
  restore or checkpoint resume, and not when the caller's initial marking
  names it), and declares `TURN_ABORT` as an environment place for a net
  that has it. A bare libpetri executor has to seed the permit itself. An
  agent composed through `DEF.instantiate(prefix)` has a prefixed permit,
  `prefix/turnPermit`, which the caller seeds; `PetriRunner` refuses a
  fresh start that leaves it empty, since no turn would ever start.

## Why a seeded permit, not an inhibitor

The obvious unseeded design is an inhibitor: `BuildPrompt` inhibited by a
`TURN_ACTIVE` place it marks, cleared at every turn end. On the Java executor
it works, because a transition never starts again while an earlier firing is
in flight (CONC-002). It cannot be proved without `assumeAtomicFiring`.
libpetri 8's in-flight split (VER-004) verifies `BuildPrompt` as a start and a
completion, and lets it start again while `inflight:BuildPrompt` is marked,
so two starts both see the place empty. This is VER-004 AC8's own example.
Throwaway experiment E9 (`StartTurn: one(userIn) + inhibitor(turnActive)`,
two arrivals): `placeBound(conversation, 1)` is Violated with the CONC-002
note, and Proven only under `assumeAtomicFiring`.

No unseeded variant escapes this. Any transition gated only by an inhibitor
can start twice from the same marking, so a structure that mints its own
first permit can mint two. Mutual exclusion that holds under the split needs
a token that both contenders consume, and the first one has to come from the
initial marking. We chose a proof without the atomic-firing assumption and
put the seeding in `PetriRunner`, where callers do not see it.

## Proofs

All in `StockSubnetProofsTest`, one property per `verify()`, none under
`assumeAtomicFiring`. The agent nets are verified composed rather than
through `SubnetDef.verify`, because the harness would feed the new
`turnAbort` port the same arrivals as `userIn`.

| Property | Setting |
|---|---|
| `placeBound(TURN_ACTIVE, 1)`, `placeBound(CONVERSATION, 1)`, `budgetPlaceBounded(REASK_BUDGET, 1)` | `USER_IN` `arrivals(2)` |
| `deadlockFree` with `EVENT_OUT`, `TRANSFER`, `TURN_PERMIT` as sinks; `quiescentCount(EVENT_OUT + TRANSFER) == 2` | `USER_IN` `arrivals(2, 2)` |
| `deadlockFree`, `placeBound(TURN_ACTIVE, 1)`, `placeBound(CONVERSATION, 1)` | as above, plus a failure model: a `Fail_<place>` transition per place a turn's token rests on, which takes it and signals `TURN_ABORT` |
| `placeBound(TURN_PERMIT, 1)`, `placeBound(TURN_ACTIVE, 1)` | `USER_IN` and `TURN_ABORT` both `arrivals(2)`: aborts at any moment |
| `placeBound(TURN_ACTIVE, 1)`, `placeBound(TURN_PERMIT, 1)`, `placeBound(CONVERSATION, 1)` | `StreamingLlmAgentSubnet`, `USER_IN` and `CHUNK` `arrivals(2)` |

Each was checked against a mutant: without the permit arc on `StartTurn` the
bounds come back Violated, and with `CONVERSATION` dropped from
`AbortTurn`'s resets the failure-model proof does. The reask-budget bound no
longer needs `assumeAtomicFiring`; ADR 0004 recorded it as one of two proofs
that did.

## Consequences

- **Queued turns.** A second input waits for the first turn, tool loop
  included. It is never dropped or merged, and it is answered in arrival
  order. A slow turn delays the next one by design.
- **`PetriAgent` correlates egress by position.** Two invocations open on one
  session at once both subscribe to the hot egress, so the first answer can
  settle both. The net is now correct under overlap; the adapter still
  assumes callers do not overlap. Correlating events with invocations is
  separate work.
- **What an abort does not cover.** `AbortTurn` clears what is at rest. If a
  failure elsewhere in a composed net triggers an abort while one of the
  agent's own actions is still running (a model call, say), that action's
  late output lands in the next turn. The non-streaming turn runs one action
  at a time, so a failure of one of its own transitions leaves nothing
  running, and the failure-model proof covers exactly that case. The
  streaming turn does not: `LlmCallStream` stays in flight while
  `EmitChunk` fires, so a failed `EmitChunk` leaves the stream running and
  its terminal chunk answers the next turn. Likewise, an abort from outside
  the agent that lands after `StartTurn` has fired but before its outputs
  are visible aborts the fresh turn; that turn's caller is failed by the
  same failure signal only if it had already subscribed. Closing the gap needs
  per-turn correlation (a turn identity on every in-turn token).
- **`AbortTurn` outranks the streaming step's chunk emission**, so a chunk
  admitted in the same pass as the abort is reset rather than emitted as a
  partial of the failed turn.
- **Breaking.** The DEF topology changed (new places and transitions, Router
  rebound, the `turnAbort` port, `CONVERSATION` no longer rests between
  turns); see the CHANGELOG.
