# Guarantees, proofs and building blocks

The detail behind the [README](../README.md): what each guarantee rests on,
how far each proof reaches, and the stock subnets the guarantees are proved
on. Every net diagram here is exported from a net the tests run, except the
sketches marked Illustrative, and several can be run at
[adk.libpetri.org](https://adk.libpetri.org).

## What is proved

Each row names a guarantee, its net mechanism, what ADK does today,
and how far the claim reaches. Five status labels recur: **Proven + foil**
(an SMT proof plus an ADK-only foil test that locks in stock ADK's
behaviour), **Proven, no foil**, **Behavioural + foil**, **Behavioural**
(tests, no SMT), and **Illustrative** (a sketch no port runs). A foil is
what the README calls "ADK side pinned by a test". Read
[How to read the proofs](#how-to-read-the-proofs) before relying on a row;
[Evidence](#evidence) lists the tests.

| Guarantee | Mechanism | In ADK today | Status | Scope |
|---|---|---|---|---|
| [One turn in flight](#g1-one-turn-at-a-time-and-no-stranded-turn) | Seeded `TURN_PERMIT` | Java's `Runner` does not serialise a session; Python's `Workflow` does not model it | Proven, no foil | Two arrivals, no atomic-firing assumption |
| [Every input gets one outcome; aborts and failures recovered](#g1-one-turn-at-a-time-and-no-stranded-turn) | `AbortTurn`, `ReleaseAborted`, `WithdrawQueued`, `FailTurn` | Not modelled | Proven, no foil | `arrivals(k, k)` with aborts at any point, a failure at every step |
| [An aborted turn never answers the next one](#g1-one-turn-at-a-time-and-no-stranded-turn) | `STEP_BUSY`, `ABORTED`, `DropLate_<q>` | Not modelled | Proven, no foil | Two inputs, two aborts at any point; matched by order, not identity |
| [Reask budget never stacks](#g2-bounded-autonomous-loops-reask-budget) | Priority plus `inhibitor(REASK_BUDGET)` | `maxLlmCalls`, which ends the invocation | Proven, no foil | Stated in seeds |
| [Unknown transfer target is a typed error](#g3-typed-fallbacks-no-dead-letters) | `Out.xor` with an `_unknown` branch | Java: a no-op; Python: a `ValueError` | Proven + foil | One turn, multi-agent net |
| [Race: one commit per turn](#g4-at-most-one-commit-per-turn-race-optimistic-commit-quorum) | Consumed `RACE_PERMIT` | First escalation wins (Java); losers not cancelled (Python) | Proven + foil | Per turn, untimed |
| [Optimistic commit: one commit](#g4-at-most-one-commit-per-turn-race-optimistic-commit-quorum) | XOR verdict | A custom `BaseAgent` (Java); pre-warming can commit twice (Python) | Proven + foil | Per turn |
| [K-of-N: one synthesis](#g4-at-most-one-commit-per-turn-race-optimistic-commit-quorum) | `In.exactly(3, RESULT)` | Waits for all N | Proven + foil | Per turn |
| [Silence escalation ladder](#g5-escalation-ladders-timed-recovery-as-places) | `delayed` rungs under `inhibitor(MODEL_ACTIVE)` | Not modelled | Behavioural | Clock tests, to the millisecond |
| [Voice composition deadlock-free](#g6-full-duplex-vad-barge-in-chunk-drop-ordering-experimental) | Env places modelled `bounded(1)` | Not modelled | Proven, no foil | `deadlock_free` only |
| [VAD edges recovered](#g6-full-duplex-vad-barge-in-chunk-drop-ordering-experimental) | `VadTapGemini` plus the `Vad` window | ADK Java 2.0.0 maps them to an error | Behavioural + foil | Java only; ADK Python keeps the edges |
| [Compiled workflow safety](../README.md#compile-a-workflow) | Turn permit, idle place per node, explicit turn ends and retry loops | Raises on terminal conflict; ends the branch on an unmatched route | Structural checks, no foil | Both ports for their supported graphs ([ADR 0014](adr/0014-java-node-architecture.md)); Python separately checks for terminal conflict |
| [Blueprint claims](../README.md#write-the-net-in-yaml-or-json) | The claims in `prove:` | Not modelled | Proven, no foil | Python only; per the claim's printed scope |

Unless a row says otherwise, both ports run the same proof.

## Reading the diagrams

<p align="center"><img src="assets/diagram-legend.svg" alt="Diagram legend: place kinds (in-net, environment, start, end, terminal, cut, seeded with one token, filled K at a time), transitions with priority and timing labels, AND and XOR junctions, subnet clusters, arc kinds (input, output, counted input, inhibitor, read, reset, reset bundle), the comment note used on sketches, and the boxes and arrows of component diagrams" width="860"></p>

Net diagrams are exported from the nets the tests run, and the workflow
diagrams from the Python compiler. Both ports golden-check the stock subnets
against [`spec/fixtures/nets`](../spec/fixtures/nets), so one diagram describes
both. Sketches are marked Illustrative.

<details>
<summary>The notation in full</summary>

- Ellipses are places. Pink dashed: an env place, injected from outside.
  Green: no producer in the view. Blue, double outline: no consumer. Dotted
  grey: continues outside the view.
- `●` marks a place seeded with one token; `●×K` a place one firing fills with
  K tokens (the proofs count such firings).
- Boxes are transitions. `prio=N` ranks enabled transitions; `[3000, ∞]ms` is
  a firing window, shown on timed diagrams only.
- ✚ sends a token to every branch, ✕ to exactly one. On an input arc, `×3`
  takes exactly three, `≥N` at least N, `*` all.
- Red arc ending in a circle: inhibitor. Grey dashed: read. Bold orange:
  reset; a "reset: +N places" note bundles N more.
- A rounded dashed frame is a subnet cluster; its prefix (`LiveApiRecovery_`)
  is omitted inside it.
- Labels are the real place names (`userIn`, `LlmAgent_reaskBudget`); the
  prose uses the constant names (`USER_IN`, `REASK_BUDGET`).
- Component diagrams: grey, an ADK or library component; yellow, the session
  net; blue, your code or an observer. Solid arrow: call or data; dashed:
  return.

</details>

Each section gives the **ADK side** (with the foil test if there is one), the
**net**, what is **proved**, and the **limits**. Test names are Java's; the
Python twin adds a `test_` prefix and lives under `python/tests/`.

## G1 One turn at a time, and no stranded turn

**Status: Proven, no foil.**

**ADK side.** ADK Java's `Runner` does not serialise invocations per session,
so a client that retries after a timeout sends the next input while the last
turn still runs ([ADR 0005](adr/0005-llm-agent-turn-permit.md)). ADK
Python's `Workflow` does not model it either.

**Net.** An admission token:

- `LlmAgent_StartTurn` consumes `USER_IN` and `TURN_PERMIT` and produces
  `TURN_ACTIVE`, `TURN_INPUT` and `STEP_BUSY` (the turn's step chain owes a
  result).
- `LlmAgent_EmitAnswer` and `LlmAgent_EmitTransfer` consume `TURN_ACTIVE`
  and `STEP_BUSY`, return the permit and reset `REASK_BUDGET`.
- `LlmAgent_AbortTurn` (priority 30) consumes `TURN_ABORT` and `TURN_ACTIVE`
  and marks `ABORTED`. The permit stays with the aborted turn while a model
  call or tool round is still in flight: `LlmAgent_DropLate_<q>` drops its
  late token wherever it lands, and `LlmAgent_ReleaseAborted`, under
  `inhibitor(STEP_BUSY)`, then clears the conversation and budget and
  returns the permit. In Python, `AbortTurn` also cancels that work (the
  model call, the tool round, the stream), as ADK cancels an aborted
  invocation's, and the cancelled step lands its token for `DropLate` to
  take, so a call that never returns does not hold the session. Work that
  ignores the cancel holds the permit until it returns.
- `LlmAgent_WithdrawQueued` (priority 31, `inhibitor(TURN_ACTIVE)`) drops an
  abort together with the input it finds queued: an abort that finds no turn
  in flight but an input waiting belongs to that input (its caller left
  while an aborted turn still held the permit, or in the pass its input
  landed in). `LlmAgent_DropAbort` drops an abort that finds neither.
- `LlmAgent_FailTurn` (or `FailAborted`, for a turn already aborted) takes
  `TURN_FAILED`, resets the turn's places and returns the permit at once: a
  failed transition leaves nothing in flight (EXEC-031).

**At run time.** The adapters admit one turn per session at a time, in
arrival order: `PetriAgent` and `PetriWorkflow` in both ports (Java's
`PetriWorkflow` compiles graphs of function nodes, single-turn agents and `JoinNode`s
with routes, several terminals, cycles, a node's retries and timeout, and
opt-in `RequestInput`, ADR 0014), and `PetriNet` in both ports (Java's reads
part of the blueprint format, ADR 0015).
One exception: in Java's `PetriWorkflow`, a turn that waited behind a
transition failure runs on the session's next net, behind any turn that
reached that net first. An invocation that goes away before its answer
aborts its turn (Python: ADK's server sets `abort_signal` and cancels the
task when the client presses stop or goes away; Java's `PetriAgent`: a
disposed `Flowable`; Java's `PetriWorkflow`: a disposed turn, which
signals `TURN_ABORT`), and the session keeps serving. A compiled workflow
starts no new work once its abort is in the marking. An active turn's abort
waits for bookkeeping already in flight, not for nodes to become idle: it
cancels node runs and drops pending retries without waiting out their backoffs. The adapter waits for an accepted
abort to be taken before admitting the next turn. In Java, a close drains
the net: it serves a live turn through its remaining work and backoffs,
and after an accepted abort it still waits for cleanup. If the caller
leaves after draining starts, the net may refuse the abort. It then waits
out enabled backoffs and can stop without a marker when ADK cancels a
child. That runner is not reused. A transition failure during or between
Java compiled turns discards the
session's net and fails the turn open when it arrives. The node also discards
that net if an injection fails exceptionally or an accepted abort cannot
be observed. A stale snapshot never acknowledges an abort. The stock `PetriAgent`
abort and failure signaling is unchanged
([ADR 0005](adr/0005-llm-agent-turn-permit.md)).

A compiled workflow's turn claims are proved on its turn model, in both
ports (Java's `PetriWorkflow.verify(k)`, Python's `verify_workflow`; ADR
0014, decision 6). The model keeps retries, distinguishes each turn's
tokens and firings from the next turn's, models in-flight actions, and
uses a client that waits for the previous answer or taken abort. By
contrast, the separate safety bounds (and Python's route lint) fold retries
and let inputs and aborts arrive independently, with up to `k` resume arrivals
added for an interruptible workflow.

The turn checks ask whether a new turn starts clean, firings stay within
one turn, aborts end only their own turn, live work is not dropped, and
no new work starts after failure, a pending abort or the turn's end.
They check that the right end fires, that joins wait for all arrivals,
that an edge reports exhaustion only on an empty budget, and that permits,
outputs, join slots and credits stay within bounds. Normal ends, including
waiting ends, require a missing slot at each join. Failure and
abort need not wait for a ready join. Each firing must consume its
prerequisites and deliver its complete declared outcome. These checks
cover the net's structure, not the values or effects of its actions.
For queues that an unbudgeted cycle can grow, the verifier tracks empty
versus nonempty. A dequeue may leave more work. This covers arbitrary
lengths but can introduce counterexamples that need checking against the
actual queue (ADR 0014, decision 6).
Python tracks the producer of a queued join arrival through dispatch, but
lets different producers' arrivals be processed in any order in the proof.

The three separate checks are deadlock freedom with aborts only for
cancelled runs, recovery with arbitrary aborts of the current request,
and a total of `k` end markers plus aborts that end a turn at modeled
quiescence. A late abort dropped after a marker does not count again.
Interruptible workflows also get up to `k` resumes; unused resume
opportunities count toward the total of `2k`. A claimed resume checks every
parked request before reopening graph dispatch. The model covers both
outcomes of matching, not ADK's identity or response validation. Java's
unclaimed resume ends without graph work. Disposing it does not cancel
another invocation's wait. A fresh input can supersede an unanswered
invocation without inheriting its waiting work. `deadlock=False` in Python
omits the three checks. None promises that a turn eventually ends.

Each port's topology probe requires a violation on some shape at `k=2`
for each normalized compiler rule it mutates. The probes remove transitions
or individual arcs, including inputs and outputs (with XOR alternatives
considered); one witness per rule is enough, not one per emitted instance.

The permit is a seeded token because the verifier lets an inhibitor-guarded
transition start twice from one marking; exclusion needs a token that both
contenders consume (ADR 0005).

<p align="center"><img src="diagrams/svg/llm-agent-turn-shell.svg" alt="LlmAgent turn shell exported from LlmAgentSubnet: StartTurn takes userIn and the seeded turnPermit and marks turnActive, turnInput and stepBusy; BuildPrompt builds the request; EmitAnswer and EmitTransfer consume turnActive and stepBusy and return the permit; AbortTurn consumes turnAbort and turnActive and marks aborted; ReleaseAborted, inhibited by stepBusy, consumes aborted, resets the budget and conversation and returns the permit; DropAbort reads the permit and drops a stray turnAbort; FailTurn consumes turnFailed and turnActive, resets the turn's places and returns the permit" width="860"></p>

**Proved** in `StockSubnetProofsTest`: one turn in flight, one conversation,
one budget seed, one permit however aborts arrive, one outcome per input,
recovery from a failure at any step, and, with two inputs and two aborts
arriving at any point, recovery from an abort, one step chain at a time
(`STEP_BUSY`) and the permit in one place
(`mutualExclusion(ABORTED, TURN_ACTIVE)`). Python's
`test_stock_subnet_proofs.py` also proves one step-chain token wherever it
rests (`mutual_exclusion` over the chain places), for `LlmAgent` and
`StreamingLlmAgent`: an aborted turn's late result never reaches the next
turn. The permit claim alone does not show that.

**Limits.** The permit serialises turns but does not stamp them (N1). A second
input waits in `USER_IN` for the next turn. Answers are matched to turns by
order, not by identity: if an aborted turn's in-flight work later fails,
that failure is reported to the session's next turn.

## G2 Bounded autonomous loops (reask budget)

**Status: Proven, no foil.**

**ADK side.** `BaseLlmFlow` re-asks the model until an event is final. Its
only cap, `RunConfig.maxLlmCalls` (`max_llm_calls`), raises once exceeded, so
the invocation fails and the user gets no answer.

**Net.** `LlmAgent_BuildPrompt` fills `REASK_BUDGET` with K tokens.
`LlmAgent_ReAsk` (priority 10) spends one per tool round, so it fires at most
K times per turn. `LlmAgent_ReAskExhaustedFallback` (priority -10), under
`inhibitor(REASK_BUDGET)`, answers with the configured fallback once the
budget is empty. K is `reaskBudget` / `reask_budget` (default 3).

<p align="center"><img src="diagrams/svg/reask-budget.svg" alt="Reask budget exported from LlmAgentSubnet: BuildPrompt fills reaskBudget with K tokens; ReAsk at priority 10 consumes one per tool round; ReAskExhaustedFallback at priority -10, inhibited by reaskBudget, answers; EmitAnswer resets reaskBudget" width="640"></p>

**Proved.** `budgetPlaceBounded(REASK_BUDGET, 1)`: the budget never holds a
second turn's seed ([How to read the proofs](#how-to-read-the-proofs)).

**Limits.** The budget bounds autonomous runaway only: the LLM-and-tool loop,
and in either port a workflow back edge the caller budgets
([ADR 0007](adr/0007-compiled-workflow-back-edge-budgets.md)).

## G3 Typed fallbacks: no dead letters

**Status: Proven + foil.**

**ADK side.** ADK Java's `findAgent` returns `Optional.empty()` for a made-up
name and `transferToAgent` records it unvalidated; the failure surfaces later,
untyped or as a silent no-op
([`TransferUnknownTargetAdkFoilTest`](../java/src/test/java/org/libpetri/adk/demos/TransferUnknownTargetAdkFoilTest.java)).
ADK Python 2.16 raises a bare `ValueError` and ends the invocation with no
error `Event`
([foil](../python/tests/demos/test_transfer_unknown_target_adk_foil.py)).

**Net.** `TransferRouter_Demux` routes each `TRANSFER` through `Out.xor` over
one place per known agent plus `TransferRouter_target/_unknown`;
`TransferRouter_EmitUnknownError` turns `_unknown` into a typed error `Event`.
Every token has a consumer.

<p align="center"><img src="diagrams/svg/transfer-router.svg" alt="TransferRouter exported from TransferRouterSubnet with targets billing and tech_support: Demux XOR-routes transfer to a target place or to _unknown, and EmitUnknownError turns _unknown into an error event on eventOut" width="860"></p>

**Proved.** k transfers reach exactly k outcomes; the multi-agent demo net is
deadlock-free with one event per turn (`MultiAgentDemoTest`), and
`hallucinated_agent_name_surfaces_as_typed_error_event_not_npe` runs the typed
error through `InMemoryRunner`.

**Limits.** The target set is fixed when the net is built.

## G4 At most one commit per turn: race, optimistic commit, quorum

**Status: Proven + foil.** Per turn.

**ADK side.** ADK Java 2.0.0's `ParallelAgent` is
`Flowable.merge(branches).takeUntil(escalate)`: first escalation wins, with no
preference order, no K-of-N and no provable at-most-once commit
([detail](../java/README.md#adk-java-200-behaviour-the-argument-relies-on)).
ADK Python 2.16's `Workflow`: `JoinNode` waits for every predecessor, a plain
successor fires once per branch, and losers are not cancelled
([foils](../python/tests/demos/patterns/)).

**Net.** Each pattern commits through one structural gate.

- **A, first wins** (`PatternA_SpeculativeRaceDemoTest`). `Race_Start` mints one
  `RACE_PERMIT`; each `Race_Commit*` consumes it. Unstarted branches are held
  off by `inhibitor(RACE_WON)`; a branch in flight finishes and drains through
  `Race_Discard*`. The gate is a consumed permit because an inhibitor reads
  the pass-start marking, and two commits ready in one pass would both fire.
- **B, K of N** (`PatternB_QuorumDemoTest`). Five branches feed `RESULT`;
  `Quorum_Synthesize` consumes `In.exactly(3, RESULT)`, so K is in the
  topology, and `Quorum_AbsorbLate` sinks the stragglers.
- **C, preference plus fallback** (`PatternC_OptimisticCommitDemoTest`). Cheap
  and slow paths start together; `Opt_Validate` XOR-routes to a verdict, and
  `Opt_CommitCheap` or `Opt_CommitSlow` commits.

<p align="center"><img src="diagrams/svg/speculative-race.svg" alt="Speculative race exported from PatternA: Race_Start resets the per-turn places and mints racePermit; three RunBranch transitions, inhibited by raceWon; each Commit consumes racePermit and marks raceWon; Discard transitions read raceWon and drain to raceDiscarded" width="760"></p>

<p align="center"><img src="diagrams/svg/quorum.svg" alt="Quorum exported from PatternB: Quorum_Start fans out to five branches that feed quorumResult; Quorum_Synthesize consumes exactly three results; Quorum_AbsorbLate reads quorumMet and drains late results to quorumDiscarded" width="860"></p>

<details>
<summary>Optimistic commit (Pattern C) diagram</summary>

<p align="center"><img src="diagrams/svg/optimistic-commit.svg" alt="Optimistic commit exported from PatternC: Opt_StartBoth fans out to cheap and slow paths; Opt_Validate XOR-routes to validationPassed or validationFailed; one of Opt_CommitCheap and Opt_CommitSlow commits; Opt_DiscardSlow drains the slow result once committed" width="590"></p>

</details>

All three also run as YAML blueprints
([`demos/patterns/yaml`](../python/tests/demos/patterns/yaml)), with the same
behaviour tests and proofs.

**Proved**, one property per `verify()`: one commit and one event per turn for
each pattern, exclusive verdicts for C, and a race permit that never stacks
across two turns (assumes atomic firing, exact on both executors).

**Limits.** Per turn and untimed. A branch still running when the next turn
starts lands in that turn; for B it counts as a vote.
[N1](#n1-not-yet-guaranteed-staleness-across-turns) is the fix.

## G5 Escalation ladders: timed recovery as places

**Status: Behavioural** (the demo ladder); **Illustrative** (the SLA sketch).

A ladder is a chain of rung places, each drained by a timed transition that
the awaited event disables. The event must also consume the rung it lands on,
or a later silence escalates from a stale rung.

**Demo.** `LiveApiRecoverySubnet` (test scope, `demos/voice/`) recovers a
Live-API model that goes silent mid-turn. `Nudge`, after `nudgeAfter` and
under `inhibitor(MODEL_ACTIVE)`, asks the host to re-send `turnComplete`;
`Recover`, a further `reconnectAfter` later, asks it to reconnect. `Answered`
and `AnsweredLate` consume the current rung once the model speaks. The host
injects `RESPONSE_AWAITED`, `MODEL_ACTIVE` and `MODEL_QUIET` as env places.

<p align="center"><img src="diagrams/svg/escalation-ladder.svg" alt="Escalation ladder exported from LiveApiRecoverySubnet: Nudge after 3000 ms and Recover after a further 3000 ms, both inhibited by modelActive; Answered and AnsweredLate read modelActive and consume the rung; ModelQuiet consumes modelQuiet and all modelActive tokens; IgnoreQuiet sinks modelQuiet into quietIgnored" width="640"></p>

**Tested.** Seven `ManualClock` tests pin each rung to the millisecond
([list](../java/README.md#silence-ladder-timing-tests)); Python runs them on
`SteppedClock` with the same boundaries.

**Proved.** The composed voice net, ladder included, is deadlock-free.

**Limits.** The verifier is untimed, so no timing is proved.

<details>
<summary>Tiered SLA sketch</summary>

A primary answer if it lands in time, else a fallback after 2 s, else a cached
default after 3 s more. One rung token per turn, consumed by every answer, so
an answer cancels escalation and at most one answer leaves.

<p align="center"><img src="diagrams/svg/sketch-tiered-sla-ladder.svg" alt="Illustrative tiered SLA ladder: Sla_Start emits PRIMARY_CALL and RUNG_1; Sla_Escalate1 after 2 s moves to RUNG_2 and starts the fallback; Sla_Escalate2 after a further 3 s moves to RUNG_3 and the cached answer; every answer consumes the current rung and marks ANSWERED; late results drain to DISCARDED" width="800"></p>

</details>

## G6 Full duplex: VAD, barge-in, chunk drop, ordering *(experimental)*

**Status: Proven, no foil** (deadlock freedom of streaming, barge-in and
recovery); **Behavioural + foil** (VAD-edge recovery); **Behavioural** (the
rest).

**ADK side.** ADK Java 2.0.0's `GeminiLlmConnection` maps a VAD-only frame to
an "Unknown server message" error
([`VoiceVadEdgeAdkFoilTest`](../java/src/test/java/org/libpetri/adk/demos/VoiceVadEdgeAdkFoilTest.java)).
ADK Python 2.16 keeps the edges on `Event.voice_activity`.

**Net.** Each failure mode is a small motif:

- **Vad window.** `Vad_OpenWindow` and `Vad_CloseWindow` track speech; two
  ignore transitions absorb repeated edges.
- **Barge-in.** `BargeIn_SendBargeIn` fires under `read(VOICE_ACTIVITY_OPEN)`,
  `BargeIn_DiscardInterrupt` under its inhibitor.
- **Chunk drop.** `Bidi_EmitChunk` runs under `inhibitor(BARGE_IN_SENT)`, and
  `Bidi_DropQueuedTurn` resets `LLM_RESPONSE`, so a barge-in drops the queued
  chunks.
- **Ordering.** `Bidi_EmitTurnEnd` runs under `inhibitor(LLM_RESPONSE)`, so
  the terminal event waits for queued chunks.

<p align="center"><img src="diagrams/svg/vad-bargein.svg" alt="Vad and BargeIn subnets exported as clusters: speechStarted and speechStopped open and close voiceActivityOpen with ignore branches for redundant edges; interrupted routes to bargeInSent when the window is open and to interruptDiscarded when it is closed" width="860"></p>

<p align="center"><img src="diagrams/svg/barge-in-chunk-drop.svg" alt="Barge-in chunk drop: Bidi_EmitChunk moves llmResponse to eventOut unless bargeInSent is marked; Bidi_DropQueuedTurn consumes bargeInSent and resets llmResponse" width="500"></p>

**Proved.** `LlmStreamingStep` + `BargeIn` + `LiveApiRecovery` is
deadlock-free with its seven inputs as `bounded(1)` env places.

**Limits.** The proved net has no `Vad` subnet and no `Bidi_*` transitions,
and no safety property is proved on it.

## Live/BIDI: the two halves of a live session

<p align="center"><img src="assets/bidi-halves.svg" alt="BIDI halves: bridge pumps LiveRequestQueue frames into a LiveConnection and hands each raw server message to the onServerMessage callback, which injects or signals into the session net; the net authors every Event on its egress stream. Below, three ways to get voice-activity edges: VadTapGemini and SyncGeminiLiveConnection in Java, and in Python stock ADK's Event.voice_activity or GenaiLiveConnection" width="860"></p>

ADK Java 2.0.0 drops the voice-activity edges, so Java recovers them with
`VadTapGemini` (wraps ADK's live transport through the `connectLiveTransport`
seam) or `SyncGeminiLiveConnection` (reads genai directly). ADK Python 2.16
keeps them. Never shadow ADK's classes on the classpath to fix this: that is a
fork. Details are in [java/README.md](../java/README.md#live-bidi).

## Session lifetime

In both ports the runner adds `PetriRunner_DrainEventOut` (in Python, to a
net given as a `NetSpec`), which consumes each `EVENT_OUT` token once its
event is sent, unless the net itself reads `EVENT_OUT`, so a long session's
marking does not grow. The proofs check the net without the drain, where
answers only pile up, so a bound proved on `EVENT_OUT` holds for the running
net.

In Python, `SessionExecutorRegistry.strong_owned(idle_timeout=...)` closes a
session's runner once no turn has used it for that long and it rests at the
marking it started from; the registry a `PetriWorkflow` or `PetriNet` node
makes for itself uses 15 minutes. A runner whose marking holds state
(including spent workflow credits) is checkpointed when the registry has a
checkpoint store, and otherwise kept with one warning. An idle run is saved
as it rests and ended, so a timer due
in between fires again after a resume (at least once). `PetriRunner.close` is bounded (30 s by default): past it
the run is killed, and `close` returns `False` only if even the kill does
not end it within a second (a blocked synchronous action). Details are in
[`python/README.md`](../python/README.md#sessions-at-run-time).

A checkpointed session (`SessionCheckpointStore`, experimental) is drained at
teardown and saved without `EVENT_OUT`; the store is never read during
execution, so the marking stays the state. In Java, a checkpoint that names a
place the net no longer has (taken before a rename) is not restored: the
session starts fresh, with a warning.

*N1 and N2 are tracked in [ADR 0001](adr/0001-pre-port-design-gate.md),
to be backed with a demo, a foil and an SMT property.*

## N1 Not yet guaranteed: staleness across turns

**Status: Illustrative.**

ADK Java's `InvocationContext.endInvocation` is a plain field copied per agent
run and per `ParallelAgent` branch, so one branch's `setEndInvocation(true)`
is invisible to its siblings, and the tool path never reads it
([detail](../java/README.md#adk-java-200-behaviour-the-argument-relies-on)).

The sketch stamps each result with its generation. `BumpGeneration` advances a
seeded `LATEST_GENERATION` on every new turn; each commit site reads it and
routes a stale result to `DISCARDED`. N1 would lift G4 from per turn to
across turns.

<p align="center"><img src="diagrams/svg/sketch-stale-result.svg" alt="Illustrative stale-result sketch: BumpGeneration consumes USER_NEW_TURN and the seeded LATEST_GENERATION and re-emits it; CommitToolResult, CommitChunk and CommitPlaceholder each read LATEST_GENERATION and XOR-route to a committed place or DISCARDED; DrainDiscarded empties DISCARDED" width="860"></p>

## N2 Not yet guaranteed: variable-N fan-out

**Status: Illustrative.**

ADK fixes the branch count when it builds `ParallelAgent`, and its branches'
partial results are `session.state` writes. ADK's graph API fans out per input
(`ParallelWorkers.parallelNode`), and each item emits its output as an event
while the node runs, but the node's own output is the finished list. Neither
has a typed in-flight collector a reader can query structurally, nor a
completion predicate a prover can check. In the sketch, `Spawn` emits N `JOB`
and N `JOB_PENDING` tokens, N chosen per request; `Collect` merges results;
`Finish` fires under `inhibitor(JOB_PENDING)` and returns the permit.

<p align="center"><img src="diagrams/svg/sketch-fanout-monitor.svg" alt="Illustrative fan-out sketch: Spawn consumes SEARCH_REQUEST and the seeded BATCH_PERMIT and emits N JOB and N JOB_PENDING tokens; Worker turns JOB into RESULT; Collect merges RESULT into COLLECTOR; OrthogonalRead reads COLLECTOR on OBSERVE; Finish fires when no JOB_PENDING remains and returns the permit" width="640"></p>

## Building blocks

### Boundary colours (`AdkColours` / `adk_libpetri.colours`)

The typed places every stock subnet shares; the same names in both ports
(`Place<Void>` is `Place[None]` in Python).

| Colour | Type | Use |
|---|---|---|
| `USER_IN` | `Content` | user message in (env place) |
| `EVENT_OUT` | `Event` | agent event out |
| `LLM_REQUEST` / `LLM_RESPONSE` | `LlmRequest` / `LlmResponse` | model call in and out |
| `TOOL_CALLS` / `TOOL_RESULTS` | `ToolCalls` / `ToolResults` | function calls and responses |
| `TRANSFER` | `TransferTarget` | agent-transfer routing token |
| `LEGACY_SESSION_WRITE` | `LegacySessionWrite` | write-only bridge to `Session.state` |
| `END_INVOCATION` | `Void` | termination signal |
| `TURN_PERMIT` | `Void` | one-turn-at-a-time permit, seeded by `PetriRunner` |
| `TURN_ABORT` | `Void` | aborts the turn in flight, or withdraws a queued input (env place) |
| `TURN_FAILED` | `Void` | ends a failed turn at once (env place) |

Add your own colours for in-net state, one typed place per concept, never a
`Place<Map<String, Object>>` bag.

### Stock subnets

Starting points for your own compositions. Each is a `SubnetDef`
(Java) or a module with `DEF: NetSpec` and `action_bindings(...)` (Python);
`NetSpec.build` and `SubnetActions.bindComposed` reject a missing, unknown or
doubly bound action.

| Subnet | In | Out | What it does |
|---|---|---|---|
| `LlmStep` | `LLM_REQUEST` | `LLM_RESPONSE` | One model call; `BeforeModel` can short-circuit, `LlmCall` splits success from error, the subnet's own callbacks (no ADK plugin or agent model callbacks) feed the response |
| `ToolDispatch` | `TOOL_CALLS` | `TOOL_RESULTS` | Runs every call concurrently and joins them; per-call errors go in the response |
| `PromptBuilder` | `USER_IN` | `LLM_REQUEST` | Builds the request (model, instruction, tools) |
| `Router` | `LLM_RESPONSE` | `TOOL_CALLS` ✕ `TRANSFER` ✕ `EVENT_OUT` | Routes by response shape; `transfer_to_agent` wins |
| `LlmAgent` | `USER_IN`, `TURN_ABORT`, `TURN_FAILED` | `EVENT_OUT`, `TRANSFER` | The canonical composition, below |
| `PersistState` | `LEGACY_SESSION_WRITE` | none | The only writer to `Session.state`, one append at a time |
| `TransferRouter` | `TRANSFER` | `target/<name>`, `target/_unknown` | XOR over known targets; a made-up name becomes a typed error ([G3](#g3-typed-fallbacks-no-dead-letters)) |
| `LlmStreamingStep` *(exp.)* | `LLM_REQUEST` | `LLM_RESPONSE`, `EVENT_OUT` | SSE: each chunk becomes a partial `Event`, in order |
| `StreamingLlmAgent` *(exp.)* | `USER_IN`, `TURN_ABORT`, `TURN_FAILED` | `EVENT_OUT`, `TRANSFER` | `LlmAgent` over `LlmStreamingStep` |

The voice subnets (`BargeIn`, `LiveApiRecovery`, `Vad`) are test-scope
exemplars under `demos/voice/`; the library does not ship them.
`RawProviderPassthroughDemoTest` shows a provider feature ADK does not model
yet, reached with one typed place and one transition.

### The canonical composition: `LlmAgent`

`LlmAgent` composes its turn transitions with `LlmStep`, `Router`'s route and
`ToolDispatch`:

1. **`StartTurn`** takes the permit with the input ([G1](#g1-one-turn-at-a-time-and-no-stranded-turn)).
2. **`BuildPrompt`** seeds K budget tokens and puts the user turn on the
   in-net `CONVERSATION` place.
3. **`ReAsk`** spends one token per tool round and replays the conversation;
   `ReAskExhaustedFallback` answers when the budget is empty ([G2](#g2-bounded-autonomous-loops-reask-budget)).
4. **`EmitAnswer` / `EmitTransfer`** end the turn and return the permit.
5. **`AbortTurn`** ends an aborted turn for its caller; **`DropLate_<q>`**
   drops its late work and **`ReleaseAborted`** then returns the permit.
   **`WithdrawQueued`** drops an abort with the queued input it belongs to,
   **`DropAbort`** a stray one. **`FailTurn`** / **`FailAborted`** end a
   failed turn at once ([G1](#g1-one-turn-at-a-time-and-no-stranded-turn)).

<p align="center"><img src="diagrams/svg/llm-agent-inner-loop.svg" alt="LlmAgent inner loop exported from LlmAgentSubnet, with LlmStep and ToolDispatch drawn as clusters and Router_Route between them: BuildPrompt seeds reaskBudget with K tokens; BeforeModel, LlmCall, AfterModel and OnModelError produce llmResponse; Route XOR-routes to toolCalls, handoff or answer; Dispatch produces toolResults; ReAsk consumes a budget token and the conversation; ReAskExhaustedFallback answers when the budget is empty" width="560"></p>

## Verification

CI runs `./mvnw verify` and `REQUIRE_Z3=1 pytest` (Python 3.11, 3.13, 3.14 and 3.15) on
every build. Each SMT row below is a test that asserts the verdict, so a
claim that stops holding fails the build. A gate test (`Z3NativeGateTest`,
`tests/test_z3_gate.py`) fails it when `REQUIRE_Z3=1` is set and `z3` is
missing; locally without `z3` the proofs skip. Both ports golden-check the
stock subnets against `spec/fixtures/nets`.
[spec/coverage-matrix.md](../spec/coverage-matrix.md) maps each requirement to
its tests in both ports.

### How to read the proofs

- **One property per `verify()`.** In Java, `SmtVerifier.property(p)`
  replaces the property, so a chain of calls checks only the last; the test
  helpers prove one at a time.
- **In-flight split.** When a transition's output is tested by another
  transition's inhibitor, reset or drain, the verifier models it as a start
  and a completion step, because the executor fires other transitions in
  between. Two Python proofs (the race permit, the BIDI per-place bound) and
  one Java proof (the race permit) assume atomic firing instead; each is
  exact because the actions involved are synchronous.
- **Pattern bounds are per turn.** Results carry no turn stamp, so only the
  permit bound is claimed across turns.
- **Stock reask bounds are stated in seeds.** libpetri models a stock reask
  seed of N permits as one token. Compiled-workflow budgets instead count
  actual credits, split between remaining and spent places (ADR 0007).

### Evidence

| What is proved | Net | Test | Guarantee |
|---|---|---|---|
| Deadlock-free; k transfers reach exactly k outcomes | `TransferRouter`, `arrivals(k, k)` | `StockSubnetProofsTest` | [G3](#g3-typed-fallbacks-no-dead-letters) |
| `LlmStep`, `Router`, `ToolDispatch` each deadlock-free with k inputs to k outcomes; `PersistState` deadlock-free | each alone, `arrivals(k, k)` | `StockSubnetProofsTest` | [Stock subnets](#stock-subnets) |
| `LlmAgent` deadlock-free, rests holding only its permit, k inputs to k outcomes | `LlmAgent`, `arrivals(k, k)` | `StockSubnetProofsTest` | [G1](#g1-one-turn-at-a-time-and-no-stranded-turn) |
| One turn in flight, one conversation, a budget that never stacks | `LlmAgent`, two arrivals; `StreamingLlmAgent` | `StockSubnetProofsTest` | [G1](#g1-one-turn-at-a-time-and-no-stranded-turn), [G2](#g2-bounded-autonomous-loops-reask-budget) |
| A failure at any step is recovered; aborts never mint a second permit | `LlmAgent` with a failure model | `StockSubnetProofsTest` | [G1](#g1-one-turn-at-a-time-and-no-stranded-turn) |
| Recovers from an abort at any point; one step chain; the permit in one place; one step-chain token (Python: an aborted turn's late result never reaches the next turn) | `LlmAgent`, two inputs and two aborts; `StreamingLlmAgent` (Python) | `StockSubnetProofsTest`, `test_stock_subnet_proofs.py` | [G1](#g1-one-turn-at-a-time-and-no-stranded-turn) |
| Deadlock-free with the chunk stream open | `LlmStreamingStep` | `LlmStreamingStepSubnetTest` | SSE |
| Deadlock-free; one egress event per turn | multi-agent demo | `MultiAgentDemoTest` | [G3](#g3-typed-fallbacks-no-dead-letters) |
| Deadlock-free | voice composition, env places `bounded(1)` | `VoiceSessionDemoTest` | [G5](#g5-escalation-ladders-timed-recovery-as-places), [G6](#g6-full-duplex-vad-barge-in-chunk-drop-ordering-experimental) |
| One commit and one event per turn; exclusive verdicts; each deadlock-free | Patterns A, B, C | `Pattern{A,B,C}_*DemoTest`, YAML twins | [G4](#g4-at-most-one-commit-per-turn-race-optimistic-commit-quorum) |
| The race permit never stacks across turns | Pattern A, two arrivals | `PatternA_SpeculativeRaceDemoTest` | [G4](#g4-at-most-one-commit-per-turn-race-optimistic-commit-quorum) |
| Safety and turn claims, deadlock freedom and recovery from an abort on sample workflows | linear, routed, fan-join, retrying, capped and budgeted-cycle workflows | Python: `tests/workflow/test_compile.py` | [Compile a Workflow](../README.md#compile-a-workflow) |
| One turn at a time; permit, idle, terminal and join-arrival bounds; a cap bounds concurrency permits; turn claims on the unfolded model | route-free DAGs with independent safety arrivals and a sequenced turn client, `PetriWorkflow.verify(2)` | Java: `workflow/WorkflowCompilerTest` | [ADR 0014](adr/0014-java-node-architecture.md) |
| Bounds on each terminal's output and on budget credits; turn claims also checked on an unbudgeted loop, without a termination promise | routed and multi-terminal graphs, budgeted and unbudgeted loops, and a cyclic join, `PetriWorkflow.verify(2)` | Java: `workflow/WorkflowCompilerRoutesTest` | [ADR 0014](adr/0014-java-node-architecture.md) |
| Turn claims checked through public verification and against mutants; probes require a violating witness per normalized rule; both model builders agree arc for arc on the same Java fixture run nets | retry, fan-out, join, route, cap, loop and conflict shapes; Python also repeated arrivals and interrupted turns, `k=2` | Java: `workflow/TurnModelTest`, `workflow/WorkflowTopologyProbeTest`, `spec/SpecFixturesTest`; Python: `tests/workflow/test_turn_claims.py`, `test_turn_model_fixtures.py`, `test_topology_probe.py` | [ADR 0014](adr/0014-java-node-architecture.md) |
| Resume admission, waiting, abort recovery and outcome accounting; scan and handoff rules tested by mutation | Java's interruptible function and agent nodes, passed through or rerun, `k=2` | `workflow/WorkflowResumeTopologyTest`; ADK entry, reply values, join retention and cancellation through `workflow/PetriWorkflowResumeTest` and `workflow/PetriWorkflowRerunTest` | [ADR 0014, decisions 8 and 9](adr/0014-java-node-architecture.md#decision) |
| Safety and turn verdicts agree on the retry-folded and run nets at `k=1` and `k=2`; the folded shape is the one-attempt net | a retried node, a capped retry beside a sibling, and a join of retried predecessors | Java: `workflow/WorkflowCompilerTest` (`folding_the_retry_loop_keeps_the_verdicts`, `the_folded_net_is_the_net_with_one_attempt_per_node`) | [ADR 0014](adr/0014-java-node-architecture.md) |
| Each blueprint's `prove:` claims, including a composed net that mounts the race twice and an `llm_agent` | YAML blueprints | Python: `tests/net`, `demos/patterns/yaml` | [YAML or JSON](../README.md#write-the-net-in-yaml-or-json) |
| The race blueprint's `prove:` claims, over the first turn and the next; with probe claims, every arc removed changes a verdict; both ports' files give one net and the same verdicts | Pattern A as a YAML blueprint | Java: `net/PetriNetRaceTest`, `spec/SpecFixturesTest`; Python: `tests/conformance/test_blueprint_fixtures.py` | [ADR 0015](adr/0015-java-blueprints.md) |
| One answer at rest, no stranded reply, and a join only on matching names | Search and recommendations (one turn for count, two for orphan checks) | Python: `tests/net/test_authoring.py` | [Motif](../python/src/adk_libpetri/net/AUTHORING.md#search-and-recommendations-assemble-only-matching-replies) |
| Rest counts and marked sinks; at most one name; isolated arrival and result contracts | Small blueprint nets with positive and negative cases | Python: `tests/net/test_prove_{count,alignment,contract}.py` | [Authoring guide](../python/src/adk_libpetri/net/AUTHORING.md) |

Rest claims constrain quiescent markings, not eventual quiescence. A count,
sink or quiescent alignment claim over multiple inputs does not check
intermediate turn boundaries. Open-net contracts separately require
termination and check the seeded blueprint under their own arrival and
output assumptions, without an ordered turn driver.

Structural validators (`AdkNetInvariants`, `adk_libpetri.verify`) need no
solver: `singleLegacySessionWriter`, `transferDemuxHasUnknownFallback` and
`endInvocationInhibitsAll`. Java's state-class graph of the composed BIDI
subnets completes from one request; Python, without that binding, proves the
same composition one-bounded with SMT. The verifier is untimed; clock tests
check the timing claims.

### When the proofs caught us

- **Chained properties checked only the last**, and three of the unchecked
  bounds did not hold ([CHANGELOG](../CHANGELOG.md)).
- **Two conversations in one agent.** A second input during a tool loop fired
  `BuildPrompt` again; a reset and a `ReAsk` in one pass left two
  `CONVERSATION` tokens. The seeded turn permit fixed it
  ([ADR 0005](adr/0005-llm-agent-turn-permit.md)).
- **The race committed twice** under `inhibitor(RACE_WON)` when two results
  were ready in one pass; a consumed `RACE_PERMIT` fixed it.
- **`CHUNK_BUDGET` bounded nothing**: the streaming emit returned the permit it
  took. The budget is gone.
- **A compiled workflow could end a turn mid-retry**, in the gap while a
  bookkeeping transition held a token in no place; a seeded `wf/quiet` token
  closed it ([ADR 0007](adr/0007-compiled-workflow-back-edge-budgets.md)).
- **A blueprint proved deadlock-free hung on its second turn**: the proof
  covered one turn and the net never returned its permit. `deadlock_free` now
  covers two turns in a row, and every verdict prints its scope
  ([ADR 0008](adr/0008-petri-net-blueprints.md)).
