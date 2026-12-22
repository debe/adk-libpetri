# Changelog

All notable changes to this project will be documented in this file.

Format: per-language sections under each version. Tags are language-
prefixed (e.g. `java/v1.0.0`).

Both ports follow semver from 1.0 for every surface not marked
`@experimental` (Python) or `@Experimental` (Java). In Java the canonical
constructors of the subnets' `Config` records may also change in a minor;
build those with their builders. Java 1.0.0 is the first published Java
release: the 0.x versions below were never tagged or published.


## Unreleased

## Java 1.0.0 - 2026-12-22

The first Java release on Maven Central. The notes up to "Before 2026-08-21"
describe changes since the 0.4.0 that was dated that day and never published;
"breaking" there is relative to it.

- **Java follows semver from here on.** A breaking change needs a major
  release, except in what is marked `@Experimental`: SSE, BIDI/live,
  checkpoints, compiled workflows and blueprints.
- **Breaking: every deprecated member is removed**, 21 in all.

  | Removed | Use |
  |---|---|
  | `PetriAgent.of(...)`, `PetriAgent.ofLive(...)` | `PetriAgent.builder(...)`, with `.live(...)` and `.tracing(...)` |
  | `PetriRunner.Builder.actionExecutor(...)` | nothing: actions run on `orchestratorExecutor(...)` |
  | `PetriRunner.failureSignal()` | `failures()` |
  | `EventStoreToFlowableBridge.failureSignal()` | `transitionFailures()` |
  | `SessionExecutorRegistry.get(key)` | `find(key)` |
  | `SessionExecutorRegistry.strongOwned(store, ...)`, `cleanerOwned(store, ...)` | `builder()` with `.cleanerOwned()`, `.checkpoints(store)`, `.checkpointTimeout(...)` |
  | `LlmAgentSubnet.REASK_BUDGET` and the other five place constants | `LlmAgentSubnet.Places` |
  | `TransferRouterSubnet.UNKNOWN_TARGET`, `targetPlace(name)` | `TransferRouterSubnet.Places` |
  | `TransferRouterSubnet.actionBindings(Set, Config)` | `forTargets(Set).actionBindings(Config)` |
- **YAML blueprints (`@Experimental`, new `net` package): a Petri net written
  in one file, run as an ADK node and proved by its own claims.** The format is
  the Python port's (ADR 0008) with Java names in it: `agent_class:
  org.libpetri.adk.net.PetriNet`, `nodes: [[.Race.fast]]`, `type:
  .Race.BranchResult`. `PetriNet.builder(Race.class, "root_agent.yaml")` loads
  it, a stock `Runner` runs it, `verify()` checks its `prove:` claims. This
  first slice reads function nodes, typed and unit places, all arcs with one
  token, `and` outputs, priorities, `move`, `emit` and `node:`, and the claims
  `deadlock_free` and `place_bound`; every other key is a load error that names
  it (ADR 0015). A turn sends its answer first and lasts until the net rests;
  a net at rest without an answer fails the turn. `deadlock_free` covers two
  turns in order, each with an answer of its own, unless the claim says how
  its input comes.
  `spec/fixtures/blueprints/race.json` holds the net and verdicts both ports'
  race files must give.
- *(experimental)* `NetNodeBase.inject` also takes the turn's `Context`.
- **`PetriWorkflow` (`@Experimental`, new `workflow` package): an ADK
  `Workflow` compiled into a net.** The first slices of Java's move to the
  Python port's architecture (ADR 0014). `WorkflowCompiler.compile` turns a
  graph of function nodes and `JoinNode`s into the Python compiler's net
  (same place and transition names): fan-out and fan-in (a join's input is
  each predecessor's output by name, on their common branch; a function node
  with two edges in runs once per arrival), routed edges (a selection fires
  exactly the edges ADK's `Graph` fires, DEFAULT included, and a selection
  that fires nothing ends the branch), up to 8 terminal nodes (each keeps
  its latest output; two with an output fail the turn with ADK's
  `WorkflowConfigurationException`, count included), cycles with or without
  a back-edge budget (`PetriWorkflow.Builder.backEdgeBudget(from, to, k)`,
  ADR 0007: a fresh input gets the full allowance; one traversal too many
  fails the turn with `LoopBudgetExhaustedException` and cancels the runs
  in flight;
  `CompiledWorkflow.unbudgetedCycles()` is empty exactly when every cycle
  crosses a budget), `Workflow.maxConcurrency` (`wf/concurrency` permits),
  and a node's retry policy and timeout. A retry is a loop in the net, as in
  the Python port (`wf/N/retryI`, `wf/N/again`, `Wf_N_Retry`,
  `Wf_N_BackoffI`, `Wf_N_CancelRetry_*`): each attempt is one ADK child run
  of the node without its policy, its timeout kept, under the same run id;
  ADK's `RetryConfig` decides each retry and gives the wait (its draw
  fixed at 0.5, the middle of the jitter range for a jitter of at most 1),
  `ctx.attemptCount()` counts up, and a sibling's failure
  cancels a node waiting to retry, as natively. Up to 8 attempts per node.
  The net has the Python port's abort family (`Wf_AbortTurn`,
  `Wf_DropAbort`, `Wf_DropStale_*`, `Wf_N_DropRetry_*`, and
  `Wf_N_HandBack_Failed`/`_Aborted` for a cancelled run): a turn whose
  `Flowable` is disposed before its end signals `TURN_ABORT`. When
  accepted, the abort stops new work from starting, cancels runs in
  flight, and drops a pending retry without waiting out its backoff.
  The adapter waits for the net to take the signal before admitting the
  next turn. It retires the runner on an indeterminate send or acknowledgement.
  A ready join blocks normal ends, not failure or abort. Under a concurrency
  cap, new runs wait for edge and join deliveries to finish before competing
  for permits. Ties follow static order (DEFAULT last), which can differ
  from ADK's queue when routes or repeated triggers change the order.
  A single-turn `LlmAgent` compiles as a node. One with its own retry policy
  is refused, and so is one whose instruction template reads session state
  unless `Builder.stateReads(StateReads.LEGACY_READ)` accepts it.
  A named function node or agent can wait for the user
  (`Builder.interruptible`). Under stock ADK, answering its function call
  continues the same invocation. A node that does not rerun on resume passes
  its answer on without rerunning the body. One that does (`rerunOnResume`,
  every agent) runs again under its run id (`Wf_N_ResumeRun`) with its
  recorded answers, may ask again, and retries under its policy. A function node that
  requires confirmation waits without being named. A rerunning node that
  ended silently is not run again by a later resume, and after a resumed run
  fails the same answer is refused; natively both run the node again (ADR
  0014 decision 9). The live session net keeps partial joins,
  terminal candidates and remaining edge credits through the wait. The
  workflow's own output appears only at successful completion. A fresh
  input supersedes a wait; an aborted claimed resume cannot be restarted
  by replying again. An undeclared request fails the turn. App-level ADK
  resumability remains unsupported.
  Every other construct is refused with a `WorkflowTranslationException`
  naming it: any node that is not a `FunctionNode`, `JoinNode` or single-turn
  `LlmAgent` (nested workflows, a custom node that requires all
  predecessors), nodes that wait for output (chat and task agents included), a routed edge into a
  `JoinNode`, a join whose arrival may come again other than once for each
  of its runs (a kept arrival that repeats, or a repeating arrival beside
  another taken one; ADK Java's barrier is status-based, and the check is
  conservative), more than 10 route labels on one node or more than 8
  terminals, a budget that names no edge or is below 1, a budget or concurrency
  cap of `Integer.MAX_VALUE`, the workflow's own
  retry policy and timeout (ADK does not retry a failure passed on from a
  child run, so the compiled workflow would not retry its nodes' own failures,
  and a compiled turn is not timed as the native one), a workflow with no
  edge from START, more than 8 attempts or a retry delay longer than a net
  can time, node names that would give two parts of the net one name
  (such as a node `Edge_x` beside a budgeted edge `x->Run`, both
  `Wf_Edge_x_Run`, a retried `Edge_x` beside `x->Retry`, or two budgeted
  edges `a -> b->c` and `a->b -> c`, both `wf/edge/a->b->c`), and the
  workflow options this release does not compile (an output schema, waiting for output, not
  rerunning on resume). Terminal runs run at the same time, as natively,
  and the net writes the turn's output as ADK's scheduler does (ADR 0014
  decision 5).
  `PetriWorkflow` runs the net as an ADK node (`App.rootNode`, or a
  child node), one long-lived net per session, and gives the native run's
  events, branches and run ids included; the first failure cancels the node
  runs in flight and starts no other, as ADK's scheduler does. `verify(k)`
  checks base safety bounds with independent inputs, aborts and opt-in
  resumes on the retry-folded net. The turn model keeps retries and sequences the client:
  it checks that turns stay separate, aborts reach only their own turns,
  live work is not lost or started too late, the right end fires when
  ready, resources stay bounded, and each firing consumes its prerequisites
  and delivers its complete outcome. It also checks deadlock freedom and
  recovery from abort, and counts all outcomes at rest without asserting
  termination. `WorkflowTopologyProbeTest` requires one violating witness
  per normalized compiler rule at `k=2`, covering transitions, inputs,
  outputs (including XOR alternatives), reads, inhibitors and resets.
  Python derives matching turn models from the shared Java fixture run nets.
  Java's resume topology has its own `WorkflowResumeTopologyTest`.
  ADK Java 2.0 has no public API for a
  child run's id, branch or routes, a second output delegation, a node's
  attempts or its retry decision, so the package-private `ChildRuns` and
  `NodeAttempts` run each node through ADK's `NodeRunner.startChild`,
  read and write ADK's run state and ask ADK's `RetryConfig` through
  reflection, for now, through one resolver (`AdkMembers`) that checks
  each member's types (ADR 0014 decision 7, pinned by `AdkSeamsTest`);
  `compile` fails naming the member if an ADK release moves one or
  changes its type (retry members are checked only for a graph with a
  retrying node; `WorkflowResumes`'s reply seams only for an interruptible
  graph). Three other event differences: an input a node's port
  rejects records its error event
  at the workflow's path (under a retry the net retries it silently: an
  attempt it retries leaves no event, and a turn the rejection fails sends
  one error event at the workflow's path, where natively each rejected
  attempt sends one at the node's path); resuming
  by id a finished invocation that recorded an output writes the
  workflow's output once more, as an event at the workflow's path
  (natively ADK writes nothing); on an enclosing workflow's retry a node
  that finished with no output after sending an event runs again, where
  natively it is replayed (the outputs match). One known timing
  difference: ADK decodes a node's input in the caller as it starts the
  child, so the node's timeout does not bound the decoding, where natively
  it does (a decoding slower than the timeout fails the node natively; the
  compiled node answers). A session-end `close(key)` or `close()` waits
  until the net is quiescent: made while a node of a running turn waits to
  retry, it serves the turn to its end (the node's remaining attempts and
  backoffs, and the nodes after it, run after the session ended), as
  `PetriAgent`'s close does. After an accepted abort, it still drains
  cleanup but does not wait out the cancelled backoff. A close already
  draining can refuse the signal. Without opt-in, a resume by
  invocation id of an invocation in which the node already ran
  (its session holds the node's events from it: a failed turn, or a finished
  one with no output) is refused on every attempt in that call; reruns
  within one Runner call, such as an enclosing workflow's retry, are served
  (given a session service that returns a new `Session` per fetch, as
  `InMemorySessionService` does). ADK runs the net's nodes as dynamic
  children, which it replays by other rules than its scheduler's, so such a
  resume would differ from the native one (a node that sent an event and
  left no output ran again, and a join's input could change). The opt-in
  resumes only the matching live continuation or acknowledges its last
  successful empty completion; it does not replay a failed graph from
  session history. A transition failure, during a
  turn or between turns, discards the session's net and fails the turn open
  when it comes; the next turn runs on a new net. `runner/NetNodeBase` holds
  the turn logic (turn gate, end marker, the abort of a disposed turn,
  failure teardown) a later net node reuses. `PetriWorkflow.Builder.executorFactory` picks the libpetri
  executor each session's net runs on (default `bitmap()`), as
  `PetriRunner.Builder.executorFactory` does.
- **A session's turns wait for each other.** `PetriAgent` admits one turn
  per session at a time, in subscription order. ADK's `Runner` sequences a
  session's runs only per `Runner` instance and lets the next one go as soon
  as a run is disposed, so two turns could take each other's answers.
- **A disposed turn aborts.** A turn whose `Flowable` is disposed before
  its answer (a client gone, a timeout) signals `TURN_ABORT`, and the next
  turn is admitted once the net has taken it (a failed turn: once it has
  taken `TURN_ABORT` and `TURN_FAILED`). A turn whose setup throws, or that
  is disposed while it is being admitted, no longer holds up the session's
  later turns, however many are disposed while queued.
- **`LlmAgentSubnet` drops an aborted turn's late answer**, as in Python:
  `STEP_BUSY`, `ABORTED`, `ReleaseAborted`, `DropLate_<place>`,
  `WithdrawQueued`, the streaming step's `UNSENT_PARTIAL` and `DropUnsent`,
  `AdkColours.TURN_FAILED` with `FailTurn`/`FailAborted`, and the streaming
  agent's `EmitChunk` reading `TURN_ACTIVE`. Every failure signals every
  abort place, then the `turnFailed` of the part that failed; in a
  composition whose `TURN_FAILED` only composed subnets consume, only a
  failure of one of those subnets signals it. libpetri records only the
  outermost subnet of a transition, so in a nested composition the agent's
  part is the transitions of its subnet linked through shared places (the
  turn's boundary places aside): a part that shares one of the agent's
  interior places counts as the agent's. A net where the net-wide
  `TURN_FAILED` is consumed by more than one part (transitions in no subnet
  count as one) is refused when its first turn starts
  (`IllegalArgumentException`): instantiate those parts so each hears its own
  `prefix/turnFailed`. Turns hear a failure once its signals are out, and a
  turn goes on past a failure settled before its input went in. A failure
  whose aborts went out just before a turn's input went in also aborts that
  input; any other is aborted once, so a net that drops no stray abort keeps
  none. `AbortTurn` cancels the
  aborted turn's work in flight (the model call, the tool round, whose tool
  threads are interrupted, and the stream), so a call that never returns
  does not hold the session; a tool call still queued is not run. The
  cancel is kept per run and instance, so one `actionBindings` map can still
  serve many sessions and one bound subnet many instances. A failure between
  turns has no turn to wait for its signals: the next turn waits until they
  are consumed before its input goes in, so a stale abort never withdraws
  it. Each firing's `ExecutionContext` now also carries its run's
  `PetriNetExecutor` (a caller's own entry for that class wins).
- **Each instantiated agent hears aborts and failures on its own places.**
  Leave an instance's `turnAbort` and `turnFailed` ports unbound:
  `PetriRunner` declares `<prefix>/turnAbort` and `<prefix>/turnFailed`, and
  `PetriAgent` signals every abort place and the failed part's `turnFailed`.
  Before, two instances bound to one `TURN_ABORT` could let the idle one take
  the abort meant for the busy one. Binding `turnAbort` to `TURN_ABORT` still
  works. `StockSubnetProofsTest` proves the abort
  claims. **Breaking:** the subnets take a `turnFailed` port, a replayed
  marking of a turn in flight needs `LlmAgent_stepBusy`, and
  `LlmAgentSubnet.ownActions` takes the step subnet.
- **A session's marking no longer grows by one event per turn.**
  `PetriRunner` adds `PetriRunner_DrainEventOut` to the net it runs, which
  consumes each `EVENT_OUT` token once the egress has sent its event, unless
  the net itself has an arc on `EVENT_OUT` or ends on it
  (`terminal(EVENT_OUT)`). A custom `ExecutorFactory` gets that net in
  `ExecutorSpec.net()`.
- **Tracing:** a turn queued behind another starts after the earlier turn's
  last firing is recorded, so that firing's span stays under the earlier
  turn's invocation span, and its own invocation span keeps the caller's
  span as its parent.
- **`SpecFixturesTest`** writes and golden-checks `spec/fixtures/nets/*.json`,
  the structure the Python port is checked against.
- **`ReadmeDiagramsTest` is tracked again.** A `**/docs/` rule in
  `.gitignore` hid its package from git, so CI never ran the diagram golden
  check.
- **Dependencies**: libpetri `3.0.1` -> `11.1.0` and google-adk `1.8.0` ->
  `1.15.0`. libpetri 9.0 to 11.1 needed no code change: their breaks
  (`NameColouredEncoder.buildPlan`, two new `SmtProperty` records, 11.0's
  build-time output-spec checks and `EncodedScripts.witness`) touch nothing
  here, and every proof keeps its verdict. ADK 1.13 moves genai to
  `1.77.0` transitively; ADK 1.15 keeps it. See
  [ADR 0011](docs/adr/0011-adk-java-1.13.md) and
  [ADR 0012](docs/adr/0012-adk-java-1.15-and-libpetri-11.md).
- **google-adk 2.0.0** (from 1.15.0; genai `1.77.0` -> `2.7.0`, protobuf
  stays `4.33.5`). No public member we use was removed and every turn,
  proof and foil keeps its result. ADK's `Runner` now filters the caller's
  message under a `FileUriPolicy` before `PetriAgent` reads it: by default a
  file URI part becomes a text placeholder, so set `fileUriPolicy(...)` on
  `App` or `Runner` to let trusted URIs reach the net. `VoiceVadEdgeAdkFoilTest`
  follows `convertToServerResponse`'s new transcription argument. See
  [ADR 0013](docs/adr/0013-adk-java-2.0.md).
- **Breaking (`@Experimental`): `BidiPetriAgent.bridge` takes the
  `InvocationContext`** instead of its `LiveRequestQueue`, and runs three of
  the checks ADK 2.0's live flow (`BaseLlmFlow.sendLiveContent`) runs on what the
  caller sends: a message with a function call closes the connection, a
  file URI goes through the invocation's `FileUriPolicy` (by default it
  becomes a placeholder), and a message with no role and no function
  response goes out with the user role, as ADK gives it. It also refuses a
  policy that checks all content; that refusal, and a context without a
  `LiveRequestQueue`, close the caller's connection with the error and
  return an error stream. It does not run the plugins' and the agent's
  before-model callbacks on the caller's content, nor append the user's
  turn to the session, as `sendLiveContent` does; a net's own model calls
  run no plugin model callbacks either, so a guardrail written as a
  before-model callback sees neither. Pass `ctx` where you passed
  `ctx.liveRequestQueue().orElseThrow()`.
- **`PetriAgent` refuses a `FileUriPolicy` that checks all content.** ADK
  applies such a policy to every model request inside `BaseLlmFlow`, which a
  net's own model calls never pass through, so the invocation fails instead
  of running without the check.
- **The Gemini exemplars stay on `v1beta`.** genai 2 defaults a Gemini
  Developer API client to `v1`, which has no Live API. ADK's own `Gemini`
  sets `v1beta` per request for such a client; `SyncGeminiLlm` and
  `SyncGeminiLiveConnection` bypass it, so they now apply the same rule
  (`demos/GeminiBackend`), and a version set on the client still wins. On
  Vertex AI they also clear part metadata, which genai refuses there, as
  ADK's `Gemini` does. Copies of either exemplar need the same change.
- **A model that throws reaches `OnModelError`.** `LlmStepSubnet`'s
  `LlmCall` defers `generateContent`, so a `BaseLlm` that throws instead of
  returning `Flowable.error` takes the model-error path (and its recovery
  callback) rather than failing `LlmCall`. ADK 1.15's `BaseLlmFlow` defers
  the call for the same reason.
- **Live sends keep `partial`.** `BidiPetriAgent.bridge` forwards a
  `LiveRequest`'s `partial` flag (ADK 1.13) to
  `sendContent(content, partial)`, so a partial send leaves the user's turn
  open. `SyncGeminiLiveConnection` implements the two-argument form.
- **Every event `PetriAgent` emits has an id.** ADK's `Event.build()`
  assigns none and ADK reads ids back from the session; the adapter stamps
  `ctx.newUuid()` where the net left none.
- **Breaking: a `ToolContext` per tool call.** `LlmAgentSubnet.Config` and
  `StreamingLlmAgentSubnet.Config` replace `toolContextSupplier` with
  `toolContext`, a `Function<FunctionCall, ToolContext>`, so a tool can see
  its own `functionCallId`. `ToolDispatchSubnet.actionBindings` takes the
  function too. The builders' `toolContextSupplier(...)` and the
  `Supplier` overload of `actionBindings` remain as adapters.
- **Restores check place names.** `PetriRunner.Builder.restore(...)`
  rejects a marking that names a place the net does not have; libpetri
  would restore its tokens onto an orphan place and lose them silently. A
  checkpoint found by `resumeFrom` that does so (taken from an earlier
  version of the net) is skipped with a warning, and the session starts
  from its initial marking.
- **Per-session tracing.** `PetriAgent.Builder.tracingPerSession(tracer,
  key -> store)` gives each session's runner its own `OtelEventStore`. One
  store holds one invocation binding, so with `tracing(tracer, store)`
  concurrent sessions parented their transition spans on whichever turn
  bound last.
- **`LlmAgentSubnet.turnPermitOf(instance)`** names the turn permit of an
  agent composed through `DEF.instantiate(prefix)`, the place a host must
  seed.
- **One compiled net per net.** The default executor factory compiles a
  net once and shares the immutable `CompiledNet` across the sessions that
  run it, instead of recompiling on every session start.
- **Breaking:** colour records copy and null-check their contents.
  `ToolCalls.calls` and `ToolResults.results` are immutable copies
  (`modelTurn` on `ToolCalls` is documented as nullable);
  `LegacySessionWrite.delta` is an ordered unmodifiable copy that still
  accepts null values; `TransferTarget` rejects a null `agentName`.
- **Breaking:** `SubnetActions.bind` and `SubnetActions.merge` return
  unmodifiable maps; the single-map `bind` returns a copy rather than the
  caller's map.
- **Breaking:** `LlmAgentSubnet.Config.Builder` setters reject `null`
  (except `systemInstruction`) instead of failing at `build()`.
- Subnet `Config` records are documented as builder-constructed: their
  canonical constructors and record patterns may change in a minor release.
  `RouterSubnet.Config` and `TransferRouterSubnet.Config` gain
  `builder(author)`.
- `TransferRouterSubnet.forTargets(Set)` returns a `Targets` value whose
  `def()` and `actionBindings(Config)` come from one set. The two-set
  `TransferRouterSubnet.actionBindings(Set, Config)` is gone.
- Internal places move to nested holders: `LlmAgentSubnet.Places`
  (`REASK_BUDGET`, `CONVERSATION`, `TURN_ACTIVE`, `TURN_INPUT`, `ANSWER`,
  `HANDOFF`) and `TransferRouterSubnet.Places` (`UNKNOWN_TARGET`,
  `targetPlace(name)`). The top-level constants are gone.
- `PetriRunner.failures()` returns `Flowable<TransitionFailure>`;
  `failureSignal()` is gone. On `EventStoreToFlowableBridge` the
  typed stream is `transitionFailures()` (`EventStore` already declares
  `failures()`), and its `failureSignal()` is gone too.
- `PetriAgent.of(...)` and `PetriAgent.ofLive(...)` are gone: use
  `PetriAgent.builder(...)`.
- `PetriRunner.terminationReason()` and `PetriRunner.isQuiescent()` read
  the executor's state without going through `executor()`.
- `SessionExecutorRegistry.find(SessionKey)` returns
  `Optional<PetriRunner>`; the null-returning `get` is gone.
  `SessionExecutorRegistry.builder()` covers strong- and cleaner-owned
  registries with an optional checkpoint store and timeout; the four
  checkpointing `strongOwned(...)`/`cleanerOwned(...)` overloads are
  gone. The registry logs through `System.Logger` instead of
  `java.util.logging`.
- `PetriRunner.Builder.deferredExecutorRef` is marked `@Experimental`.
- `StreamingLlmAgentSubnet.runnerFactory` binds through
  `SubnetActions.bindComposed`; stock-subnet javadoc no longer recommends
  a bare `bindActions`.
- **ADK 1.8.0 -> 1.10.1**, the earlier step: genai stays `1.58.0`,
  protobuf stays `4.33.5` and rxjava stays `3.1.12`, so the protobuf floor
  guidance is unchanged. ADK 1.10.x moves
  `io.modelcontextprotocol.sdk:mcp` to `2.0.0`; adk-libpetri does not use it.
  See [ADR 0004](docs/adr/0004-libpetri-8-and-adk-1.10.md).
- **Z3 is now an external binary** (libpetri 4.0). SMT verification runs a
  `z3` executable (4.8+, on `PATH` or named by `LIBPETRI_Z3`) instead of JNI
  natives. This matters only to consumers who run libpetri's verifier; the
  runtime path never needed Z3. The test probes use
  `SmtVerifier.z3Available()`, and CI installs `z3` via apt.
- **Stricter deadlock-freedom proofs.** libpetri 5.0's `deadlockFree()` treats
  any token left on a non-sink place as a stranding. The speculative-race,
  optimistic-commit demo proofs now declare their by-design leftovers
  (cancelled triggers) with `sinkPlacesWhen(marker, ...)`, which excuses
  them only while the explaining marker holds. The multi-agent proof needs
  no such excuse any more: a turn's end clears its reask budget.
- **Fix: proof tests checked only their last property.** Every test that
  chained `.property(...)` calls on one `SmtVerifier` (the multi-agent,
  voice and three pattern demos) verified only the last one, because
  `SmtVerifier.property(p)` replaces the property rather than adding one.
  The bounds in front of `deadlockFree()` were never checked, and three of
  them did not hold: both speculative-race bounds and the voice net's chunk
  budget. Each property now gets its own `verify()`
  call through the new `SmtProofs` test helper, and each asserts
  `isProven()` on its own.
- **Fix: the speculative-race demo could commit twice.** Its commits
  excluded each other with `inhibitor(RACE_WON)`, but an inhibitor reads
  the marking as of the start of an orchestrator pass, and a commit's
  deposit lands at the end of it. Two branch results ready in the same pass
  both committed, so the turn emitted two events. Each commit now consumes
  the turn's single `RACE_PERMIT`, a regression test replays the
  double-commit marking, and the one-commit and one-event bounds prove
  without `assumeAtomicFiring`. `StartRace` also resets the triggers that
  cancelled branches leave behind, and the optimistic-commit demo resets
  its triggers the same way. The optimistic-commit demo never had the
  double commit, because its validation XOR enables only one commit per
  turn. The README's speculative-race case and diagram now show the permit.
- **The streaming chunk budget is gone.** `CHUNK_BUDGET` bounded nothing:
  `EmitChunk` returned the permit it took, emission is serial anyway (the
  action is synchronous and the Java executor never restarts a transition
  in flight), and overlapping requests pushed the place to K+1. Its proof
  passed only because nothing seeded a request. `LlmStreamingStepSubnet`
  now has two transitions, `LlmCallStream` (which takes `LLM_REQUEST`
  directly) and `EmitChunk`. Its proof is now deadlock-freedom with two
  requests and the chunk stream open, checked against a variant with a
  starved emit that must come back Violated.
- **Fix: re-asks carry the whole invocation.** `LlmAgentSubnet`'s re-ask
  (shared by `StreamingLlmAgentSubnet`) sent only the function responses,
  which Gemini rejects because it pairs each response with the preceding
  call. The turns now live on an in-net `LlmAgentSubnet.CONVERSATION`
  place, the model's call turn travels verbatim (thought signatures
  included) on new `ToolCalls`/`ToolResults` `modelTurn` components, and
  function responses use the `user` role, as ADK's own flow does.
- **Fix: `LlmAgentSubnet` runs one turn at a time.** It told turns apart
  by position: a second `USER_IN` while the first turn was in its tool
  loop reset that turn's conversation and reask budget, the first turn's
  re-ask then took the second turn's conversation, and since a reset sees
  only the marking its pass started with, `CONVERSATION` could hold both,
  so the second turn replayed the first one's turns. ADK's `Runner` does
  not serialise a session's invocations, so a client retry is enough. Now
  `StartTurn` takes the session's single `AdkColours.TURN_PERMIT`, and a
  later input queues until the turn ends. Every turn end returns the
  permit: the router's answer and transfer land on agent-owned places and
  `EmitAnswer`/`EmitTransfer` emit them, the reask-exhausted fallback
  answers the same way, and each end clears the turn's conversation and
  budget. `PetriRunner` seeds the permit on a fresh start of a net that has
  the place, so existing wiring keeps working; a bare libpetri executor
  must seed it. `StreamingLlmAgentSubnet` gets the same. The permit is a
  seeded token rather than an inhibitor because only a consumed token
  proves one turn at a time without `assumeAtomicFiring`; see
  [ADR 0005](docs/adr/0005-llm-agent-turn-permit.md).
- **A failed transition no longer wedges an agent's session.** A failure
  consumes its inputs and produces nothing, which would leave the turn
  holding the permit. `AdkColours.TURN_ABORT` is a new environment place
  (`PetriRunner` declares it for a net that has it); `PetriAgent` signals
  it on every transition failure, and the agent's `AbortTurn` clears the
  turn and returns the permit (`DropAbort` drops an abort with no turn in
  flight, ahead of an input that lands in the same pass). An abort clears
  what is at rest: an action of the same turn still running when it lands
  deposits into the next turn. For `LlmAgentSubnet` that takes a failure
  outside the agent; for `StreamingLlmAgentSubnet` a failed `EmitChunk`
  also does it, since the stream is still in flight.
- **`PetriRunner.start()` serves the turn permit.** On a fresh start of a
  net that has `AdkColours.TURN_PERMIT` it seeds one token (unless
  `initialMarking` names the place), and it declares `AdkColours.TURN_ABORT`
  as an environment place for a net that has it. A fresh start whose net
  has an instantiated agent's unseeded `prefix/turnPermit` throws. New
  `PetriRunner.declaresEnvironmentPlace(Place)` tells whether a runner
  accepts injections on a place; `PetriAgent` uses it to signal aborts.
- **`ToolDispatchSubnet` fails a batch with no calls** instead of answering
  it with a model turn of zero parts, which a re-ask would have sent.
- **Fix: SSE sessions no longer share an executor handle.** The documented
  streaming wiring shared one `executorRef` across every session, so a
  second session misrouted the first one's chunks and its turn hung. Use
  `StreamingLlmAgentSubnet.runnerFactory(llm, config, customize)`, which
  binds per session; `Config.executorRef` is now optional. `customize` is a
  `BiConsumer<SessionKey, PetriRunner.Builder>`: it gets the session's key
  (for `.resumeFrom(store, key)`) and runs before the factory's own
  settings, so it cannot replace the per-session executor reference, and
  declaring `USER_IN` or `CHUNK` in it fails the start.
- **Fix: `PersistStateSubnet` now bounds `appendEvent`.** Its
  `Timing.deadline(5s)` bounded how long the transition may stay enabled,
  not how long the call runs, and under libpetri 8.0 a late orchestrator
  reaped it and stranded the write. It is now an action timeout,
  `Config.persistTimeout` (default 5 s, honoured to the nanosecond), and a
  timed-out append has its Rx subscription disposed.
- **Proofs match the README.** `StockSubnetProofsTest` proves `LlmStep`,
  `Router`, `ToolDispatch`, `TransferRouter` and `PersistState` each alone
  (`SubnetDef.verify`, `arrivals(k, k)`), and the composed
  `LlmAgentSubnet` turns every user input into exactly one answer,
  fallback or transfer; the reask budget is proved not to stack across
  inputs (design commitment 6), along with one turn and one conversation
  at a time, recovery from a failure at any step, and a permit no abort
  can duplicate; `eventOutBounded` is proved on the multi-agent net.
  Budget bounds are stated in seeds, since libpetri models an N-permit
  seed as one token. One proof, the race permit, assumes atomic firing;
  the README says why that is exact on the Java executor. Every other
  proof runs with libpetri 8.0's in-flight split.
- **Wiring helpers.** `SubnetActions.merge` and `bindComposed` bind a
  composed net's maps in one checked call. `PetriAgent.builder(...)`, with
  the owner extractor optional under `strongOwned()` (new
  `SessionExecutorRegistry.getOrCreate(key, factory)`); the `of`/`ofLive`
  overloads remain. Demos use `strongOwned()`, the documented default.
  Mixing the ownerless `getOrCreate` with an explicit owner for one key
  throws with a message that says so.
- **libpetri runtime options.** `PetriRunner.Builder` gains `restore`,
  `executionScope`, `executionEnvironment` and `deadlineTolerance`, and
  `PetriRunner.snapshot()`; `snapshot`, `restore` and `executionScope` are
  experimental, since the checkpoint format is the snapshot format.
  `OtelEventStore(tracer, delegate, net)` tags spans with
  `libpetri.transition` and `libpetri.subnet`. libpetri 7.0's terminal
  places need no new API here; `PetriRunnerTest` demonstrates one on
  `END_INVOCATION`. A terminal token ends the whole per-session run, so it
  is a session end rather than ADK's per-invocation `endInvocation`, and
  the registry keeps returning the stopped runner until the key is closed.
- **Session checkpoints** *(experimental)*: `SessionCheckpointStore`
  (`save`, `load`, `remove`); `SessionExecutorRegistry.strongOwned(store)`/
  `cleanerOwned(store)` drain a session's runner at teardown (new injects
  refused, actions in flight completed) and save the marking its run ends
  in, and `PetriRunner.Builder.resumeFrom(store, key)` restores it, taking
  precedence over `initialMarking` so one factory serves first start and
  resume. Until the save lands the key stays taken: a concurrent
  `getOrCreate` waits and then resumes from it, so a key never has two
  serving runners. A run that does not drain to quiescence within the
  checkpoint timeout (30 s by default, `strongOwned(store, timeout)`), or a
  failed save, removes the key's checkpoint instead of leaving a stale one.
  `EVENT_OUT` is never saved, so delivered events no longer pile up across
  resumes; `Builder.excludeFromCheckpoint(places...)` leaves out further
  egress places. `registry.discard(key)` ends a session without saving it
  and drops its checkpoint. Exemplar: `AgentStateCheckpointStore` keeps it
  in ADK's `EventActions.agentState`, with an append-only tombstone for
  `remove`.
- **Exemplars and tests.** `VadTapGemini` recovers the voice-activity edges
  ADK drops by wrapping ADK 1.9's `GeminiLiveTransport`, with no fork; a
  throwing signal callback is logged rather than ending the live stream.
  `ManualClock` drives timed tests on a virtual clock; the silence-recovery
  tests no longer sleep.

#### Breaking

- **libpetri `3.0.1` -> `8.0.0` arrives transitively**, five majors at
  once. Code that uses libpetri directly should read libpetri's own
  CHANGELOG. Three changes reach most such code: SMT verification needs a
  `z3` binary, and `org.sosy-lab:javasmt-solver-z3` (with
  `com.microsoft.z3`) is no longer on the classpath (4.0);
  `deadlockFree()` counts any token left on a non-sink place as a
  stranding, so a proof that passed may now come back Violated (5.0); and
  a transition whose outputs another transition tests with an inhibitor,
  reset or drain is verified as separate start and completion steps, which
  can flip a bound or mutex proof (8.0, VER-004).
- `AdkColours.ToolCalls` and `ToolResults` gained a `modelTurn` component,
  so record patterns must name two components and `equals`/`hashCode`
  now compare the model turn too. `ToolCalls` keeps its one-argument
  constructor (dispatch rebuilds the turn). `ToolResults` drops it, and
  its `modelTurn` (and `results`) must be non-null: the re-ask sends the
  model turn back, and a results token has no calls to rebuild it from.
- `LlmAgentSubnet.DEF` and `StreamingLlmAgentSubnet.DEF` changed topology:
  new transitions `StartTurn`, `EmitAnswer`, `EmitTransfer`, `AbortTurn`,
  `DropAbort`; new places `TURN_ACTIVE`, `TURN_INPUT`, `ANSWER`,
  `HANDOFF` and `AdkColours.TURN_PERMIT`; a new `turnAbort` input port
  (`AdkColours.TURN_ABORT`). `BuildPrompt` now takes `TURN_INPUT`, not
  `USER_IN`, and has no reset arcs. The composed `Router_Route`
  transition writes to `ANSWER`/`HANDOFF` and is bound by
  `LlmAgentSubnet.actionBindings`, which no longer merges
  `RouterSubnet.actionBindings`. The reask-exhausted fallback answers on
  `ANSWER`. `CONVERSATION` and `REASK_BUDGET` no longer rest between
  turns, so checkpoints no longer carry them; they carry the permit. A
  net run on a bare libpetri executor must seed `TURN_PERMIT` with one
  token, or no turn starts. An agent composed through
  `DEF.instantiate(prefix)` must have its `prefix/turnPermit` seeded in
  `initialMarking` and its `turnAbort` port bound to
  `AdkColours.TURN_ABORT`; `PetriRunner` refuses to start it unseeded.
  `SubnetDef.verify` on the agent needs a `turnAbort` generator.
- `ToolDispatchSubnet` fails the firing for a `ToolCalls` with no calls,
  where it used to produce an empty `ToolResults`.
- `PetriRunner.ExecutorFactory.build` takes one `ExecutorSpec` record
  instead of six arguments.
- `PersistStateSubnet.Config` gained `persistTimeout`, and `DEF` no longer
  carries a `Timing.deadline`. A session service that has not answered
  within `persistTimeout` (default 5 s) now fails the `Persist` transition
  with a `TimeoutException`, and that write is dropped.
- `SubnetActions` binding-mismatch messages now start with the net's name
  in quotes (`'LlmAgent' action-binding mismatch: ...`) rather than
  `Subnet 'LlmAgent' ...`, since `bindComposed` reports a composed net.
  Code matching the old text needs updating.
- *(experimental)* `StreamingLlmAgentSubnet.Config.executorRef` is no
  longer required, so `executorRef()` may return `null`; the builder no
  longer throws without one. `actionBindings` still requires it.
- `AdkNetInvariants.noFireAfterEndInvocation` is removed; use
  `SmtProperty.mutualExclusion(AdkColours.END_INVOCATION, place)`.
- *(experimental)* `LlmStreamingStepSubnet` drops `Places.CHUNK_BUDGET`,
  `Places.LLM_REQUEST_INTERNAL`, `Transitions.SEED_AND_START` and
  `Config.chunkBudget` (the record component and the builder method);
  `StreamingLlmAgentSubnet.Config` drops `chunkBudget` too. Remove the
  `.chunkBudget(n)` call; nothing replaces it.

### Before 2026-08-21

- **Streaming SSE path**: promoted `LlmStreamingStepSubnet` into
  `src/main` and added `StreamingLlmAgentSubnet`, the SSE counterpart to
  `LlmAgentSubnet`. `PetriAgent.runAsyncImpl` now honors
  `RunConfig.StreamingMode.SSE` by replaying token partials through to the
  first non-partial terminal event, with one ADK invocation id across the
  whole turn.
- **Live/BIDI path**: `PetriAgent.ofLive(...)` and `PetriAgent.LiveConfig`
  ship a first-class path through `BidiPetriAgent.bridge`; plain
  `PetriAgent.of(...)` keeps the egress-only `runLive` behavior.
- **Live egress is net-owned** (breaking, within the `@Experimental` BIDI
  surface): `BidiPetriAgent.bridge` no longer takes an `author` and no longer
  maps server frames to `Event`s. It returns `PetriRunner.adkEvents()` alone;
  model content enters the net through the consumer's `onServerMessage`
  callback and a net transition authors the `Event`, setting
  `partial`/`turnComplete` from the marking. The old merged path emitted live
  events with neither flag set, which ADK's `runLive` consumers cannot tell
  from finals, and under ADK >= 1.5 each such event also costs a
  `sessionService.appendEvent`. Egress ordering moves into the net with it: a
  burst of frames is admitted to the marking in one pass and each enabled
  transition then fires at most once per pass, so a terminal transition
  enabled alongside queued chunks emits between them. Inhibit the terminal on
  the chunk place and the decode callback stays fire-and-forget.
- **Executor wiring**: `PetriRunner.Builder.deferredExecutorRef(...)`
  populates streaming subnet executor references before the orchestrator
  starts, removing the manual post-build `AtomicReference#set` ordering trap.
- **API surface**: the normal turn-based mode is the settled part; SSE streaming and
  BIDI/live move faster and are marked `@Experimental` in source, meaning
  they may change incompatibly in any release. `LiveConnection` remains
  genai Live-message typed by design.
- **Registry cleanup**: removed the deprecated no-arg
  `SessionExecutorRegistry()` constructor; use `strongOwned()` or
  `cleanerOwned()` explicitly.
- **Dependencies (second bump this release)**: libpetri `2.12.0` ->
  `3.0.1` (a major, spanning 2.13.0/2.14.0/3.0.0/3.0.1) and ADK `1.7.0`
  -> `1.8.0`. genai stays `1.58.0` and protobuf stays `4.33.5`, because ADK
  1.8.0's POM differs from 1.7.0's on the version line alone. Test-scoped:
  JUnit `6.1.2` -> `6.1.3`, `opentelemetry-sdk-testing` `1.64.0` ->
  `1.65.0`, surefire `3.5.5` -> `3.5.6`. ADK 1.8.0 needed no adaptation
  (zero new files; our whole touched surface byte-identical bar
  `Runner`, whose `runLive` append path is unchanged). Both bypass
  rationales re-verified against 1.8.0 sources and all four foils green.
  Details in [ADR 0003](docs/adr/0003-libpetri-3-and-adk-1.8.md).
- **Verification is no longer vacuous or skeletal** (test-facing). libpetri
  CORE-043 rejects a transition that declares an output while carrying
  `passthrough()`, which caught nine sites analysing *unbound* nets,
  proving properties about nets whose transitions could never fire. Every
  site now verifies the bound net it actually runs. Separately,
  `VoiceSessionDemoTest`'s and `LlmStreamingStepSubnetTest`'s budget bounds
  were returning `Unknown` ("a proof would be vacuous") because their
  environment places were unmodelled; both now pass
  `environmentMode(EnvironmentAnalysisMode.bounded(1))` and return
  `Proven`. Six assertions moved from `isViolated()==false` (which also
  passes on `Unknown`) to `isProven()==true`, so a future downgrade fails
  loudly instead of silently outliving the claim.
- **Action failures are no longer silent.** libpetri 2.13 contains an action
  failure to its transition and loses that transition's consumed tokens
  (EXEC-031); its default WARNING is suppressed whenever an `EventStore`
  recorded the failure, and this builder defaults to `EventStore.noop()`,
  whose append succeeds while recording nothing. The built-in
  `ExecutorFactory` implementations now install an `ActionFailureHandler`
  that logs. No new builder setter: `ExecutorFactory` is a public extension
  point and a setter would have to widen its signature.
- **`PetriRunner.Builder.actionExecutor(...)` is no longer required.** It never ran actions. libpetri hands that pool exactly one
  task, and only under `run(Duration)`, which this runner never calls;
  actions are invoked inline on the orchestrator thread. Put your
  virtual-thread executor on `orchestratorExecutor(...)`, which is the pool
  that actually runs them. Pinned by
  `PetriRunnerTest.actions_run_on_the_orchestrator_executor`.
- **`SyncGeminiLlm` exemplar drops the Gemini 3 stream terminator.** ADK
  1.8.0 started filtering the bare empty-text part that ends a Gemini 3
  stream, but that fix lives in ADK's streaming accumulator, which the
  exemplar deliberately bypasses; unfiltered it surfaced as a spurious
  empty partial `Event`.
- **Dependencies**: libpetri floor raised `2.7.1` -> `2.12.0`
  (consumer-visible: the `deferredExecutorRef` streaming wiring and
  `PrecompiledNetExecutor` executor choice need `2.10.4`; `2.11`/`2.12`
  add the opt-in EXTENDED ν-fragment and the conflict-priority state-class
  graph, plus the P-semiflow colour-bound soundness fix, all with
  unchanged defaults). ADK floor raised `1.4.0` -> `1.7.0` (pulls genai
  `1.58.0`; the protobuf `4.33.5` floor is unchanged, ADK 1.7.0 pins the
  same). Test-scoped tooling bumped: JUnit `6.0.3` -> `6.1.2`,
  `opentelemetry-sdk-testing` `1.51.0` -> `1.64.0`. The ADK 1.4 -> 1.7 semantic
  delta, the claims re-verified against 1.7.0, and the procedure for the next
  bump are recorded in
  [ADR 0002](docs/adr/0002-adk-version-compat.md).
- **Test-tree audit.** The demos are presented as documentation, so an
  audit was run over the 37 test classes as well. It found three tests
  that could not fail and one demo teaching a workaround for a problem
  that does not exist:
  - **`VoiceSessionDemoTest` taught a bypass.** An `injectVoid` helper
    reached through `runner.executor().inject(...)` at 8 sites, justified
    by a comment claiming `PetriRunner.inject()` rejects null tokens.
    `PetriRunner.signal(Place<Void>)` exists for exactly this and its own
    javadoc says "there is no reason to drop to `executor()` for
    signals". All 8 sites now use it. This mattered because design
    commitment #1 is env-place injection only, and the demo that exists
    to teach it was violating it in letter.
  - **The bounded-state proof was vacuous.** `assertThat(scg.size()).isAtMost(256)`
    asserts `StateClassGraph.build`'s own cap argument back at itself: an
    unbounded net truncates at exactly 256 and the assertion still
    passes, while the README claims this confirms a finite reachable
    state space. Now `assertThat(scg.isComplete()).isTrue()`, which is
    false precisely when exploration was truncated. The net is genuinely
    complete, so the claim was true but untested.
  - **`strong_mode_does_not_evict_when_owner_is_collected` tested
    nothing**, and could not: STRONG mode stores `OwnerRef.Strong`, so
    the registry pins the owner and it is never collected. The helper it
    waited in returned silently on timeout. Rewritten as
    `strong_mode_pins_the_owner_so_gc_can_never_evict`, asserting the
    real (stronger) guarantee; it goes red if `Strong` is swapped for
    `Weak`. Both GC helpers now throw on timeout rather than returning.
  - **The two flagship `MultiAgentDemoTest` assertions were
    `assertThat(events).isNotEmpty()`** on a stream where ADK emits the
    user-message event unconditionally, so both passed with the net
    producing nothing. They now assert the agent's actual reply and that
    the hallucinated agent name really surfaces as a typed error event.
  - **Deprecated `actionExecutor` removed from 23 call sites** across 13
    demo and test files, plus the `SyncGeminiLlm` prose. Every exemplar
    was teaching a parameter that is deprecated for removal and inert.
  - Flaky-by-construction timing removed where it was a synchronisation
    hack rather than a simulated delay: a sleep landing exactly on the
    reconnect deadline, and a 300ms sleep the same file already knew how
    to replace with an await on the marking. Simulated latency in the
    race and quorum demos is left alone; there the sleep is the scenario.
  - Leaks closed: six registries in `PetriAgentIntegrationTest` were
    never closed (teardown was left to GC, which a test JVM does not
    guarantee), and `ScrollAwareDemoTest` created an anonymous
    single-thread executor that was never shut down.
- **Implementation hygiene pass.** A static sweep (lizard, PMD, CPD) over
  `src/main` found no TODO/FIXME/HACK, no mutable static state, no raw
  types and no stray `printStackTrace`, but four implementation defects
  were worth fixing before publishing:
  - **`ToolDispatchSubnet` caught `Throwable`, so it caught `Error`.** An
    `OutOfMemoryError` was converted into a structured "the tool failed"
    response and handed to the model while the JVM was going down, and
    the one class of failure that must reach the orchestrator was
    swallowed. Now catches `Exception`, matching libpetri, which rethrows
    `Error` for the same reason.
  - **`OtelEventStore` recorded failures off-spec.** `exception.type` and
    `exception.message` were set as attributes on the span itself;
    OpenTelemetry models a failure as an `exception` span *event* carrying
    those attributes, so no backend looked where they were being written
    and a failed transition never rendered as an exception in any UI.
  - **`emitSpan` took seven positional arguments, four of them adjacent
    `String`s.** Any two could be transposed and still compile, producing
    telemetry wrong in a way nothing would catch. Replaced by a named
    `SpanRecord`.
  - **`llmCallStreamAction` was the largest method in the codebase** (60
    NLOC, CCN 8) with three levels of callback nesting and the error path
    repeated five times. Split into a guard, `streamChunks` and
    `completeStream` (CCN 2/1/6), with the completion path expressed as a
    chain. Structured concurrency would say it better but is still a
    preview API in Java 25, and this module builds without preview
    features. Behaviour is unchanged.
  - `RouterSubnet.findTransferCall` returned a `null` sentinel in a
    codebase that models absence with `Optional` everywhere else.
- **API quality pass before the first release.** A domain-split audit
  (runner; subnet; bridge+colours+verify), with every finding attacked by
  an adversarial reviewer, produced 21 verified findings. The ones that
  would have been frozen by publishing are fixed here:
  - **The turn-based path now stamps ADK's invocation id.** Only the SSE
    branch did. On the default path the id came from the subnet's
    `invocationIdSupplier`, which defaults to a fresh random UUID *per
    event*, so a reply was persisted under an id unrelated to the message
    it answered and to the span opened for the turn. Asserting "one
    distinct id per turn" does not catch this, because the net is
    consistently wrong; the regression pins that the emitted id is not the
    net-local one.
  - **`AdkColours.RAW_PROVIDER_REQUEST` / `RAW_PROVIDER_EVENT` and their
    `RawProvider*` records are removed** (breaking). They were
    `(String feature, Object payload)` bags on two shared global places:
    the exact state-bag shape the catalog's own javadoc forbids, with no
    main-source use, and two unrelated escape hatches declaring
    `In.one` on one place would each be enabled by the other's token.
    Declare a place typed to your feature instead;
    `RawProviderPassthroughDemoTest` now demonstrates that in ~15 lines.
  - **The BIDI bridge closes its `LiveConnection`.** `close()` was only
    reachable from the inbound side, so a consumer that merely cancelled
    (a user hanging up) disposed the pumps and left the websocket open
    with no remaining handle to close it.
  - **`failureSignal()` carries a typed `TransitionFailure`** instead of a
    bare `RuntimeException` whose message concatenated the details, so a
    consumer can branch on `transitionName()`, `kind()` and
    `instancePrefix()` rather than pattern-match `getMessage()`. Deadline
    timeouts (`TransitionTimedOut`) now produce a signal at all; they
    previously fell through and left a turn waiting for a terminal event
    that was never coming. `ActionTimedOut` deliberately does not: the net
    already routed those tokens down their declared timeout branch.
  - **`@Experimental` can now be applied to fields and record
    components.** With `@Target({TYPE, METHOD})` it was a compile error to
    mark a colour or a `Places`/`Transitions` constant, so the beta surface
    could not be fenced where it actually lives.
  - **`LlmAgentSubnet.Config` and `StreamingLlmAgentSubnet.Config` gained
    `callbacks` and `toolContextSupplier`** (breaking for anyone calling
    the canonical record constructor; the builders are source-compatible).
    The composites hard-coded `() -> null` for the tool context and never
    forwarded `LlmStepSubnet.Callbacks`, so through a composite no tool
    could reach state, artifacts or auth and an LLM error was
    unrecoverable. These are record components, so adding them after the
    first release would have been the breaking change instead.
  - **`AdkNetInvariants.reaskBudgetIsBounded` is renamed
    `budgetPlaceBounded(Place, int)`** (breaking): every call in the repo
    passes a chunk budget, not a reask budget. `atMostOneCommits` is
    removed; it was `SmtProperty.mutualExclusion` plus two null checks, so
    callers use the libpetri primitive directly. `eventOutBounded`'s
    javadoc no longer promises "(or any output place)" when it takes no
    `Place`.
  - **`PetriRunner.ExecutorFactory` is documented.** Two javadoc blocks sat
    back to back, so the one describing the factory's contract attached to
    nothing and the interface published undocumented, taking the
    "custom factories MUST propagate `contextProvider`" rule with it. PMD
    had been reporting this as an orphaned javadoc comment.
    `ExecutorFactory.loudActionFailure()` is now exposed so a custom
    factory can reuse the default handler rather than silently going
    without and reintroducing the silent-marking-hole fixed above.
  - **Two false doc statements fixed.** The registry's owner-conflict
    exception advised switching to `strongOwned()`, "which needs no
    external owner at all"; `getOrCreate` calls `requireNonNull(owner)` in
    both modes, and that exception is reachable in `strongOwned()`, so it
    told callers to switch to the mode they were already in.
- **A failed transition no longer kills the session's event stream**
  (behaviour change on a stable surface). `EventStoreToFlowableBridge`
  turned a `TransitionFailed` into `onError` on the runner's
  `PublishProcessor`. That processor is one per `PetriRunner`, so one per
  session, and `onError` is terminal: the first failing transition ended
  the egress permanently. libpetri contains an action failure to its own
  transition and keeps the orchestrator running (EXEC-031), so the net
  went on firing while every later turn on that session received nothing.
  Failures are now published on a separate, non-terminating
  `PetriRunner.failureSignal()`, and `PetriAgent` merges it for the life
  of a turn: a failure fails *that* turn and the session stays usable.
  Removing the `onError` alone would have been worse than the bug, since
  a non-SSE turn waits on a future that the `onError` was the only thing
  completing; it would have hung instead. Regressions:
  `PetriAgentIntegrationTest.a_failed_turn_fails_that_turn_and_leaves_the_session_usable`
  (fails both ways: hangs without the merge, wrong answer without the
  bridge fix) and three in `EventStoreToFlowableBridgeTest`.
- **First published release.** Everything before this version was
  developed in-tree and never tagged or pushed to Maven Central. This is
  the first artifact on Central: `org.libpetri:adk-libpetri:1.0.0`.

## Python 2.2.0 - 2026-12-22

- **A blueprint net that comes to rest without an answer fails the turn.** The
  turn used to hang, and every later turn of the session with it. It now ends
  with a `NetRunError`, `turnAbort` goes out as on any abort, and the next turn
  is served. A net that a token on another `env:` place could still move keeps
  waiting, as does a turn already released (`turn.release`).
- **A partial `Event` on `eventOut` no longer counts as the turn's answer.** The
  final answer after it was lost and the turn hung.
- **A node transition that times out between turns no longer hangs the next
  one.** Its node run waits for a turn to run in. If its `timeout` came first,
  the next turn still waited for that run after its answer, forever, and the
  session's later turns with it.
- **`eventOut` cannot be seeded.** A seed there was proven as the first turn's
  answer and never sent. It is a load error now.
- **`deadlock_free` asks every turn for an answer of its own.** An earlier
  turn's answer used to excuse a later turn, so a net whose second turn never
  answers was proven. With `turn.release` every turn also needs its release.
  This holds for one turn (`--k 1`) as well. **A blueprint that was proven can
  now be violated:** the counterexample ends with a turn that never got its
  answer or release. Add the missing one.
- **A compiled workflow settles an abort before admitting the next turn.**
  Pending aborts block new work, and abort waits for bookkeeping already
  in flight so no late result can reach the next turn. A queued input or
  resume starts and is then aborted before node work; a stray abort on
  an idle net is dropped. An accepted signal has no timeout that could
  release the next turn early. A self-cancelling child cancels the other
  in-flight runs so a blocked sibling cannot hold the session open.
  Stock `PetriAgent` behavior is unchanged.
- **A fresh workflow input restores its edge allowance.** Each traversal
  moves one initial credit from remaining to spent; fresh input waits for
  refunds. Resuming after `RequestInput` keeps the remaining allowance.
  Spent credits count as state for the registry's idle eviction policy.
- **`verify_workflow` checks the workflow with retries intact.** Its new
  `turn` claims check that turns stay separate, an abort ends only its own
  turn, no live work is dropped, no work starts after failure or abort,
  and the right end fires only when the work is done. They also check the
  prerequisites of joins and budgeted edges, the run's resource bounds,
  and whether each firing consumes its prerequisites and delivers its
  complete outcome. Deadlock and abort recovery checks now include
  interruptible workflows, with aggregate outcome accounting at rest, not
  a termination claim. The safety and route checks still use the folded
  retry net with independent arrivals.
- **A resume processes the whole batch of answers before waiting again.**
  A partial reply or a correction alone reruns a node with `rerun_on_resume`;
  it must request missing answers again. Asking again replaces any earlier
  answer with a pending request. Without rerun, the net collects replies
  in response order and waits for the rest. A partial join survives a waiting end;
  a ready join blocks normal and waiting ends, not failure or abort.
  Competing predecessors share a FIFO in order of arrival at the join,
  after any budgeted edge has spent its credit.
  A repeat can update its slot while the set is incomplete; after that it
  queues for the next firing.
- **google-adk 2.16.1.** Requires `google-adk~=2.16.1`, with the same
  dependency ranges as 2.16.0. None of the port's seams moved. 2.16.1
  handles Gemini 4 and later Live models the way it handles Gemini 3 Live
  models, and drops `proactive_audio` from their `proactivity` setting. That
  change lives in ADK's own live flow and `GeminiLlmConnection`; the BIDI
  bridge drives its own `LiveConnection`, and `GeminiLlmConnection.receive`
  still forwards voice activity. The rest of 2.16.1 is in the OpenAPI and
  Google API tools (mTLS hosts, service account token refresh), which the
  port does not use.

### Docs

- **The root README covers both ports.** It gains a Java and Python names
  table, numbers the not-yet-guaranteed cases N1 and N2, and promotes
  `from_workflow` to its own section. Java-only detail moves to
  `java/README.md`: the protobuf version floor, calling Gemini without
  `commonPool`, how `PetriAgent` drives a turn, getting voice-activity
  edges and the ADK Java 1.10.1 bytecode facts. The Python ADK foils have
  their own section in `python/README.md`. Diagrams are white cards, and
  the compiled-workflow diagrams are generated by `python/tests/readme_diagrams`.

## Python 2.1.0 - 2026-12-10

- **ADK Python 2.16.** Requires `google-adk~=2.16.0`. Static children of a
  compiled workflow inherit its retry policy in code and both YAML forms
  unless they declare their own. Failed children retry in place while their
  siblings keep running. Exhaustion fails the run without restarting the
  workflow. Native nested workflows, parallel workers and agents that can
  transfer keep retries in ADK. So do nested net nodes (`PetriNet`,
  `PetriWorkflow`): ADK 2.16 does not retry the failure of a node inside
  them, so a `retry_config` on the net node no longer reruns it after one;
  it still retries an error the net raises itself, such as
  `LoopBudgetExhausted`.
- **A resumed run retries.** A node resumed after a `RequestInput` that
  fails now retries under its retry policy, its own or the inherited one,
  with the same answer and its attempts counting from 1, as ADK does. Before,
  the compiled workflow failed on the first resumed attempt, also on ADK
  2.15 with a node's own policy.
- **A retry after a dynamic child's failure replays finished children.**
  When a child started with `ctx.run_node` fails the node, the children that
  completed in the failed attempt are replayed on the retry, not run again,
  and the failed child runs again under the same path, as under ADK's retry.
  Before, they ran again under new paths. After an error the node raises
  itself they still run anew, as in ADK. A `PetriWorkflow` run as an
  agent's tool now installs a dynamic-node scheduler for the turn, as a
  `Workflow` does, so this holds there too.
- **A nested `PetriWorkflow` takes its parent's retry policy.** Without a
  policy of its own, its static children inherit the parent workflow's, as
  a nested `Workflow`'s do (also with `node(petri_workflow,
  retry_config=...)`). `from_compiled` puts the source workflow's policy on
  the wrapper. A copy recompiled under a caller's registry keeps that
  registry. The `session_scope` of a `PetriWorkflow` with a retry policy
  now ends in `+retry#<digest>` of that policy, so two nets of one name and
  structure but different policies never share a runner; one without a
  policy keeps its scope. A checkpoint saved under the old scope of a
  `PetriWorkflow` with a policy is not found under the new one.


## Python 2.0.0 - 2026-12-07

- **Breaking: blueprints own their name assumptions.** `PetriNet.verify()`
  and `verify_blueprint()` no longer accept the native options
  `mint_transitions`, `fragment_mode`, `carrier_places` or `budget_places`.
  Declare names with `match:`, `mint:` and `relay:` and budgets under
  `prove.options.budget_places` so the blueprint can validate them.
- **Verify what a blueprint leaves at rest.** `quiescent_count` checks a
  token count across places, and `terminates_at_sink` needs a marked sink.
  `name_aligned` and `quiescent_name_aligned` check that places never hold
  different correlation names, respectively at any marking or at rest.
- **Verify a blueprint's ports in isolation.** The `contract` claim checks
  arrivals, expected outputs, stranded tokens and termination without a
  turn driver. `verify_contract` derives a contract from the ports or accepts
  a native libpetri contract on a net without `match:`. The CLI reports all
  claims; pass `include_contracts=True` in Python for mixed verdicts and
  native evidence.
- **Blueprint diagnostics preserve authored names.** Replay no longer mistakes
  names such as `complete:Finish` or `inflight:Finish` for verifier steps or
  places. A refused `on_load` gate says how to inspect the failed claims.


## Python 1.1.0 - 2026-12-04

Turns on a live server: concurrent invocations, stop and disconnect. ADK
lets two invocations run on one session at once, and its server aborts an
invocation (`abort_signal`) and cancels its task when the client presses
stop or goes away. Each case now behaves as native ADK does, checked side by
side with ADK's own `Workflow` and `LlmAgent` against the stock
`InMemoryRunner`.

- **A session's turns wait for each other.** `PetriWorkflow` and
  `PetriAgent` admit one invocation per session at a time, in arrival
  order. Two invocations on one session used to take each other's answers.
- **An aborted or cancelled turn no longer wedges its session.** A compiled
  node run that is cancelled gives its node back, a run left over from an
  aborted turn can no longer deposit into the next turn (it is dropped where
  it lands; an interrupt it raises goes through `wf/parking`, parked by
  `Wf_Park` only while its turn is active), and the next turn starts only
  once the aborted one is at rest.
  `PetriNet` blueprints cancel the aborted turn's node runs (also those its
  tokens start after the abort), bound the wait for them, and fail the turn
  rather than hang. They do so before the turn's aborts go out, and a run
  that ends meanwhile puts down no output (its error branch, if it has one):
  a late output would start a mounted agent's turn after that agent's abort
  was dropped, and answer the next turn. `registry.close_all()` returns
  after an aborted turn. A turn's node run that the abort cancels no longer
  fails into a second round of aborts (a net with no drop for a stray abort
  used to keep one, and cancel the next turn with it), and a failure marks
  its turn aborted before its aborts go out, so a sibling run that ends
  just after puts nothing down either. A close that refuses a failing
  turn's end signals no longer checkpoints that turn's marking, and a
  failure the runner hears as the next turn opens no longer aborts that
  turn before its input goes in.
  A workflow node named `DropStale_<x>` keeps its own
  run action (the compiler's stale-token drops are bound by their shape, no
  longer by name alone).
- **An invocation aborted before its turn starts takes its input with it.**
  A turn's end waits until the net has taken its abort (also when ADK
  cancels the aborted invocation's task right after its abort signal: the
  cancel goes on once the wait ends, within its bound), so an abort that
  finds an input waiting and no turn in flight is that input's own:
  `LlmAgent_WithdrawQueued`, `Wf_AbortQueued` and, for a workflow that can
  be interrupted, `Wf_AbortQueuedResume` drop both, even in the pass the
  input landed in. Such an input used to start a turn nobody waited for,
  whose answer went to the next invocation. This replaces 1.0's rule that a
  stale abort landing with an input is dropped first (ADR 0005).
- **The stock `LlmAgent` drops an aborted turn's late answer.** It used to
  hand the permit on while the aborted turn's model call or tool round was
  still in flight, and the late answer then answered the next turn. The
  aborted turn now keeps the permit until its in-flight work lands, which is
  dropped (`STEP_BUSY`, `ABORTED`, `ReleaseAborted`, `DropLate_<place>`).
  `AbortTurn` cancels that work (the model call, its async callbacks, the
  tool round, the stream), as ADK cancels an aborted invocation's, so a call
  that never returns does not hold the session; work that ignores the cancel
  holds it until it returns. The step and dispatch `action_bindings` take
  the agent's `inflight` for this; it keeps that work per running net
  (`Ctx.net`) and instance, so one binding map can still serve many sessions
  and one bound subnet many instances in one net. A bound subnet
  (`subnet_def(actions)`) is one net: build it per session, since sessions
  that share one would cancel each other's work.
  New proofs, with aborts arriving at any point: one step chain at a time,
  one step-chain token wherever it rests (an aborted turn's late result
  never reaches the next turn; the streaming agent's proof included), and
  the agent recovers from an abort. In the streaming agent a chunk queued in the same firing
  pass as the abort no longer streams, and a failed turn's queued chunks are
  cleared (the cause of the free-threaded note in 1.0.1).
- **Each mounted stock agent hears the abort on its own place.** A
  blueprint's mounts used to share one `turnAbort`, so an idle agent could
  take the abort meant for a busy one, whose late answer then answered the
  next turn. Every mount now keeps its `inst/turnAbort`, and the runner
  signals each. A 1.0 bind `turnAbort: turnAbort` keeps working (it now
  means the instance's own); `turnAbort` bound to another place stays the
  blueprint's own abort signal. A net that puts down `turnAbort` itself (a
  transition of its own, or a mounted child's out-port bound to it), or
  declares a port on it, keeps 1.0's wiring: every mount that has a
  `turnAbort`, with or without a port for it, unbound or bound to it, shares
  that place, and so does every agent nested in a mounted child, so the
  net's own abort still reaches them.
- **`TURN_FAILED` (`turnFailed`).** Every transition failure still signals
  the aborts, then `turnFailed` for the part of the net that failed: an
  instance's own `inst/turnFailed` for its transitions, the net's
  `turnFailed` for the rest. In a flat `NetSpec.compose`, the net's
  `turnFailed` is signalled only for a failure of the innermost composed
  part that consumes it (`NetSpec.path_of`; every failure, if only the net's
  own transitions consume it): another part's failure aborts the agent's
  turn without clearing its work in flight. A net where two parts consume
  it (a part and the net's own transitions count as two) is refused when
  its turns are wired (`ValueError`): one place cannot route a failure to
  its owner, so mount or instantiate those parts. **Breaking** for a 1.0 net
  that composed the stock agent flat beside its own `turnFailed` consumer.
  Turns hear a failure once its signals are out, and a turn goes on past a
  failure settled before its input went in. A failure between turns has no turn to wait for its signals:
  the next turn waits until they are consumed before its input goes in, so a
  stale abort never withdraws it. A failure whose aborts went out just before
  a turn's input went in also aborts that input, so it never runs with nobody
  waiting; any other failure is aborted once, so a net that drops no stray
  abort keeps none. The stock agents take a new `turnFailed` port;
  a blueprint that mounts one needs no change, and binding it is refused
  (the runner signals it per instance).
- **A stream partial that cannot be sent no longer ends the turn.**
  `LlmStreamingStep_EmitChunk` gains a third branch, `unsentPartial`
  (dropped by `DropUnsent`): a partial whose event cannot be built is logged
  and dropped while the stream goes on. Before, the failure ended the turn
  with the stream still running, and its merged answer reached a later turn.
- **Idle sessions are closed.** ADK has no session-end hook, so a server
  kept a net per session it ever served. `SessionExecutorRegistry` takes
  `idle_timeout`: a sweeper closes a runner no turn has used for that long
  once it rests at the marking it started from, and checkpoints one that
  holds state when the registry has a checkpoint store (otherwise it is kept,
  with one warning). The registry a `PetriWorkflow` or `PetriNet` node makes
  for itself uses 15 minutes. `registry.using(...)` holds a runner for a
  turn; `PetriRunner.rests_as_started()` is the check. A `PetriWorkflow` or
  `PetriNet` on a registry with a checkpoint store resumes a session from
  its checkpoint, so a closed idle session carries on where it was. A net
  with an action in flight is not idle. An idle run is saved as it rests
  (`PetriRunner.rest_marking()`) and ended, not drained, which a pending
  timer would never let finish; a timer due in between fires again after the
  resume. A runner resumed from a checkpoint never counts as resting as it
  started, nor does one whose seed token an action changed in place. A
  registry's `close` saves the marking a run rested at before its drain when
  the drain does not finish in time (a pending timer), and ends that run
  before the session can be resumed. An idle run whose checkpoint save fails
  keeps serving, and is tried again after another `idle_timeout`. A close
  that saves refuses input before it takes the marking it saves, so no input
  goes in after it. A turn cancelled while it waits for its session's
  teardown no longer cancels that teardown for the others. A
  compiled workflow parked on `RequestInput` is never evicted and a close
  does not checkpoint it: ADK's run ids of the parked run are not in the
  net, so a resume from a checkpoint would diverge. A `close`
  that waited on that sweep still closes it. A runner that loses the race to
  start a session's first turn is ended at once, and a runner a registry
  stops waiting for is closed in the background, so a run with a pending
  timer never outlives its slot. A collected node without a checkpoint store
  kills its sessions' runs at once.
  `registry.get(key)` counts as a use, so a signal injected through it never
  lands in a net an idle sweep is closing.
- **Closing is bounded.** `PetriRunner.close(timeout=30 s)` kills a run that
  does not drain in time, with a warning, and the registry's close uses it.
  A caller that stops waiting on `wait_closed()` or `aclose()` (a cancel, a
  timeout) no longer cancels the run's end, and an `astart()` cancelled
  while its run starts closes that run instead of leaving it behind. A run
  seeded with a token that has no equality (a change to it in place could
  not be seen) is never taken to rest as started: an idle sweep saves it
  with a checkpoint store, and keeps it without one.
- **A session's marking no longer grows by one event per turn.** The egress
  sends an event when its token reaches `eventOut`, and nothing took the
  token. A runner built from a `NetSpec` adds `PetriRunner_DrainEventOut`,
  which consumes each one, unless the net itself has an arc on `eventOut`.
  Proofs check the net without it, so a bound they prove on `eventOut`
  still holds.
- **`verify_workflow` proves two turns by default** (`k=2`, also in the
  CLI), so "one turn at a time" can fail. Safety claims let `turnAbort`
  arrive, and a second deadlock claim, "recovers from an abort", proves the
  net comes back to rest. A compiled workflow reports one more claim, and
  its scope lines name the aborts. A blueprint's safety claims also let
  every `turnFailed` the runner signals arrive (the net's own and each
  mount's `inst/turnFailed`): a claim that a transition taking it never
  fires used to be proven though the runtime fires it on any failure.
- **libpetri `>=8.3.1`**, which ships wheels for Linux (x86_64, aarch64,
  musl x86_64), macOS (x86_64, arm64) and Windows (x86_64): `pip install`
  no longer builds Rust there. CI installs libpetri from wheels only.
- **Breaking, for code that builds or replays the stock agents' nets by
  hand:** `StartTurn` also marks `LlmAgent_stepBusy`, which the emits
  consume, so a hand-written marking of a turn in flight needs it;
  `llm_agent.own_actions(config, step_def)` takes the step subnet; and a
  checkpoint taken mid-abort can name `LlmAgent_aborted`, which 1.0 cannot
  restore (checkpoints are `@experimental`).
- **Known limit.** Answers are still matched to turns by order, not by
  identity: if an aborted turn's in-flight work later fails, that failure
  is reported to the session's next turn. And in a net with
  `turn: {release: ...}`, whose turns overlap, a later turn's abort reaches
  whichever turn a mounted agent is serving (as in 1.0, ADR 0010).

## Python 1.0.1 - 2026-12-02

- **Python 3.14 and 3.15.** CI tests 3.11, 3.13, 3.14 and 3.15, and the
  classifiers list them. The free-threaded builds (`3.14t`, `3.15t`) are not
  tested: on them a chunk of an SSE stream that failed mid-turn can reach the
  next turn's events (the streaming path is `@experimental`).
- **A union field's type reads as written.** A load error about a mint into
  an optional field named its type `Union` on Python 3.14 and later, where a
  union has a `__name__`; it reads `Job | None` again.
- **adk.libpetri.org opens on an introduction:** what adk-libpetri is, what
  the page does, how to read a net and how to start, with a card per net.

## Python 1.0.0 - 2026-12-02

1.0: blueprints and compiled workflows are stable, and every way a `prove:`
verdict could claim more than it shows is closed or printed.

- **Stable surface, semver from 1.0.** `adk_libpetri.net` (`PetriNet`,
  `parse_blueprint`, `verify_blueprint`, the report, graph and
  counterexample modules), the `adk-libpetri` CLI and `adk_libpetri.workflow`
  (`compile_workflow`, `PetriWorkflow`, `verify_workflow`) lose
  `@experimental`, and so does `PerSessionEventStore`, which their
  `event_store` takes. SSE, BIDI/live, checkpoints, and `adk-libpetri web` with
  its `MarkingTraces`, keep it. The classifier is Production/Stable.
- **libpetri 8.3.** The pin moves to `libpetri>=8.3,<9`. Each claim is one
  `verify()` call: the second run without `budget_places` is gone, since
  libpetri now tries its name-aware graph itself when a budget leaves a
  safety claim unknown, and `result.attempts` lists every route it ran.
- **Breaking: proofs cannot hold vacuously.** An `arrivals` maximum of 0 and
  an `initial_marking` that closes an `env:` place with 0 tokens are load
  errors; `PetriNet.verify(k)` and `verify_blueprint(k)` raise `ValueError`
  for `k` below 1.
- **Breaking: `priority_semantics` is refused.** `verify` reads delays as
  immediate, and conflict priority over that net could prune runs the net
  has, so a verify option other than the default raises `TypeError`.
- **The relay contract is checked at run time.** A `node:` that takes a name
  must put it into each name-carrying place it marks, in the same field
  (NU-051, which the ν proofs assume). On a net whose names are declared, a
  run that breaks it now fails as the node's error: `RelayContractError`
  (exported from `adk_libpetri.net`), or a `NodeError` on its `error:`
  branch. `ActionPlan.contract` says what is checked. A mounted child's relay
  is checked against the child's own names; where those do not cover it, it
  is assumed, and its note says so.
- **Breaking: scopes say how far a proof reaches.** "1 turn" reads "the first
  turn only", and "2 turns, each input after the previous answer" reads
  "the first 2 turns only, each input after the previous answer".
- **The README hero resets `won` in `Race_Start`.** Without it the fixed race
  answered its first turn and hung on the second, its branches held off by
  the first turn's `won`. The guide's quorum resets its triggers too.
- **adk.libpetri.org.** `docs/index.html` replays the hero's counterexample
  and lets a reader fire the hero races and Patterns A, B and C by hand
  (`python/tests/play`, `npm run play`).
- Proofs over every turn of a session that never ends are modelled
  (`turn_spec(session=True)`) and stay off until libpetri can start a turn
  only at rest (ADR 0008).

## Python 0.2.5 - 2026-12-02

- **`prove.options` takes libpetri's class limits**, `nu_max_classes` (the
  name-aware graph of a net with `match:`) and `enumeration_max_classes` (the
  state-class enumeration of a net without `match:`, an `always`/`bounded`
  environment or a `deadline`/`exact`/`window` timing; `verify` reads a
  delay on a transition with inputs as immediate), shared or per claim, so
  `adk-libpetri verify` proves what `PetriNet.verify(nu_max_classes=...)`
  proves. A limit the caller passes to `verify` wins over the blueprint's,
  and `None` keeps the blueprint's; any other option the blueprint also sets
  still raises `TypeError`.


## Python 0.2.4 - 2026-12-02

- **libpetri 8.2 (`libpetri>=8.2,<9`) settles a name-blind verdict itself,
  so `verify` no longer works around it.** With `budget_places`, libpetri now
  hands a name-blind violated run to its name-aware graph and answers
  unknown for a proven on a net whose `match:` transition takes a key place
  with `all` or `at_least` (NU-050). `verify` therefore passes the budget on
  such a net too, and keeps a budgeted violated as libpetri returns it
  instead of verifying it again without the budget: a true violation on a
  run that fires no join, which that second run left unknown, is now
  reported as violated. A budgeted safety claim left unknown is still
  decided again without the budget.
- **Neutral wording** in the `budget_places` load error's hint.


## Python 0.2.3 - 2026-12-01

- **`budget_places`: a budgeted safety claim left unknown is decided again
  without the budget.** With the budget, libpetri takes a safety claim off the
  name-aware graph, and its name-coloured encoding may answer unknown where
  the graph finds a violation at once. `verify` now runs such a claim again
  without the budget and keeps that verdict, with a note, when it is proven or
  violated.
- **A budget place no transition takes** gets a plainer note: it marks no
  transition as a mint, and it is still passed, since it changes how libpetri
  decides the claims (a child net proves with it). The 0.2.2 note said it
  bounds nothing.
- **A budget consumer whose `mint:` verify leaves out gets its own note.**
  When a transition that takes a budget token has a `mint:` that verify does
  not declare (an error branch or timeout that marks a place a join keys),
  the budget is still not passed. The note now points at that mint's own
  note and says to fix what it names. When a consumer with no `mint:` also
  takes the budget, the note names it as still keeping the budget out, and
  that consumer gets its own note. The 0.2.2 note said "add the names to its
  mint:", which cannot fix it.
- **The notes on names libpetri cannot follow** (no `mint:`, a `mint:`
  verify does not declare, a join that mints into a key, a join with no
  `relay:` to a key, a name from an `env:` place) said the claims stay
  unknown, which a budgeted safety proven contradicts. They now say only
  that libpetri cannot decide the claims by name, and say nothing about the
  budget: its own notes say what it decided.
- **A budgeted quiescence claim the budget does not decide gets a note.**
  When `deadlock_free` or `joined_or_dead_lettered` stays unknown with
  `budget_places`, the note says the budget did not decide it either. It
  also says that libpetri's reason may be its name-blind quiescence guard's,
  that `result.report` (Python API; the CLI prints only the reason) lists the
  routes tried, and that where the name-aware graph ran and was truncated,
  verifying without `budget_places` gives that graph's own reason. There is
  no note when libpetri refused the claim before any route ran (route
  `unavailable`, for example VER-004), or when the name-aware graph refused
  it (route `nu-scg`, for example a name from an `env:` place, VER-006): the
  budget played no part, and a run without it gives the same reason.
- **Docs.** The 0.2.2 notes and docs said libpetri decides a budgeted bound
  name-blind only under an `always` or `bounded` environment. It also does
  where its name-coloured encoding does not apply, under `arrivals: k` too:
  for example for a name from an `env:` place, a reset, read, inhibitor or
  `all` arc on a place that carries a name, a seeded place that carries a
  name, or a transition without `match:` that takes two such places. A
  violated claim libpetri decided that way is verified again without the
  budget there too, and that verdict is reported, so a true violation can
  come back unknown, for example on a name from an `env:` place. They also
  left out that the budget is not passed when the names are not declared.
  They also said the budget is passed when every transition that takes it
  and puts a name down has a `mint:`; a `mint:` that verify leaves out
  counts as none.


## Python 0.2.2 - 2026-11-28

- **`prove.options.budget_places: [place]`.** On a net with `match:`, name the
  places whose tokens bound the live names it mints (libpetri's budget
  places). `adk-libpetri verify` can then prove safety claims such as
  `place_bound` that the name-aware graph left unknown because it was
  truncated. A truncated `deadlock_free` or `joined_or_dead_lettered` goes to
  libpetri's name-coloured encoding instead, which may decide it or still
  answer unknown.
- **When the budget is not passed**, a note under the verdict says why:
  - a transition that takes a budget token puts a name down without taking
    one and does not mint it (libpetri would read that name as fresh);
  - a `match:` transition takes a key place with `all` or `at_least`
    (libpetri would decide it name-blind, and a proven could be false);
  - a `deadlock_free` or `joined_or_dead_lettered` under an `always` or
    `bounded` environment;
  - a net without `match:`, where the option has no effect.
- **Under an `always` or `bounded` environment** libpetri decides a budgeted
  bound name-blind: a proven stands, and a violated claim is verified again
  without the budget, since its run may join two different names.


## Python 0.2.1 - 2026-11-27

- **Joins by name in blueprints.** A transition joins its inputs by name with
  `match: {place: field}` (`self` for a `str` token), declares with `relay:`
  which outputs carry the joined name (the action puts it there; a firing
  that does not fails), and writes one fresh name per firing into the places
  or `str` fields `mint:` lists. The loader checks each key against
  the place's type (dataclass and pydantic fields, `str` subclasses,
  `StrEnum`, `Literal`, `NewType`, and `| None` for a key), and the schema
  follows it. A mounted subnet's names work under its prefix.
- **`verify` proves nets that join by name.** It follows each name from its
  `mint:` to the joins that key it, reading `match:`, `relay:` and `mint:`,
  so a `prove:` block needs no new option. When it cannot follow a name
  (for example a key on a different field from the one minted, an emit or a
  node's error branch between a mint and a key, a join that passes its
  token on toward a later key without `relay:`, a join that mints into a
  place carrying a name, a missing `mint:`, a name from an `env:` place),
  every claim stays unknown, and a note says where the name is lost (for a
  missing `mint:` or `relay:`, with a suggested line to add). A node that
  takes a name is assumed to copy it, and the verdict says so.
- **`joined_or_dead_lettered: place`**, a new claim: no run leaves a token
  on the place at rest. Like `deadlock_free` it covers two turns by
  default, with exact arrivals and no `turnAbort`.
- **Late-work motif** in the authoring guide (`adk-libpetri guide "late
  work"`): the timed escalation with names, a late reply dropped by name.


## Python 0.2.0 - 2026-11-27

The first release published to PyPI (`pip install adk-libpetri`).
Changes since the unpublished 0.1.0a1 snapshot below.

- **libpetri 8.0.** The pin moves to `libpetri>=8.0,<9`. A timeout branch's
  token now reads back from a marking snapshot, so the timeout-marking test
  is no longer an expected failure, and `check` no longer warns about
  timeout outputs.
- **libpetri's build-time checks run at load.** A blueprint that libpetri 8.0
  rejects (an ambiguous xor, a nested timeout or an xor in a timeout's child,
  an input and a read arc on one place) is now a `BlueprintError` at its
  transition's key path. Before, `check` passed it and the session's first
  turn failed.
- **ADK 2.12.** The port follows google-adk 2.12 (ADR 0006's re-check):
  - `from_workflow` compiles 2.12's new interrupts as interruptible: a
    `FunctionNode` with `require_confirmation`, and a tool node whose tool
    requires confirmation or carries an auth config. A
    `require_confirmation` predicate's parameters that ADK fills from
    `ctx.state` count as state reads.
  - `adk-libpetri web` passes its host to ADK as `bind_host`, as `adk web`
    does.
  - Tests run ADK's own workflow samples at google/adk-python v2.12.0.
- **ADK 2.13.** The port follows google-adk 2.13:
  - A compiled workflow's terminal run on a fan-out lane publishes its
    output event on the compiled node's branch, where `Workflow` keeps the
    lane's: 2.13 moves a delegated output to its claimer's branch unless the
    claimer is a `Workflow`. The compile report's "branches" approximation
    says so.
  - The vendored workflow samples move to google/adk-python v2.13.0;
    `request_input_rerun` takes 2.13's per-run interrupt id.
  - `adk-libpetri check` no longer filters ADK's experimental warning for
    the YAML loader, which 2.13 marks stable.
  - `Runner.close()` closes the toolsets of the agents inside a `PetriNet`
    or a compiled workflow again. 2.13 finds them through a node's static
    children, which a net now names.
  - A compiled `JoinNode` follows 2.13's consumed arrivals: a predecessor's
    repeat arrival replaces its earlier one (ADK keeps the latest output),
    and a join still missing a predecessor when the run ends no longer
    holds the turn open. Before, such a turn never ended.
  - `tests/test_adk_seams.py` checks every private ADK name the port
    uses. The port no longer reads `InvocationContext._abort_signal` or
    `FunctionNode._sig` through `getattr` with a default, which would have
    silently stopped aborting turns, or checking state reads, after a rename.
- **libpetri 8.1.** The pin moves to `libpetri>=8.1,<9`. No code change:
  the port's event consumers dispatch on the event type and skip the new
  `MarkingSnapshot` events, and no action flushes after its firing ends.
- **ADK 2.15.** The pin moves to `google-adk~=2.15.1` (ADR 0006's re-check,
  spanning 2.14.0 and 2.14.1):
  - **Breaking: ADK 2.15 removed its Visual Agent Builder, and so does
    `adk-libpetri web`.** google-adk 2.15.0 dropped the
    `/dev/apps/{app}/builder*` routes, `google.adk.cli.built_in_agents` and
    `__`-prefixed agents. The Petri builder assistant, the canvas guard and
    card, the draft staging and the counterexample-picture route
    (`/dev/petri/counterexamples/{id}.svg`) are removed, and so is
    `adk_libpetri.web.create_petri_builder_assistant`. `serve()` no longer
    changes into the agents folder. The graph panel, its drill-down and its
    highlighting are unchanged. `build_app` still passes `host` as ADK's
    `bind_host`, which since 2.15 turns on ADK's DNS-rebinding guard on a
    loopback bind (ADR 0009).
  - **`adk-libpetri skill`** replaces the assistant with a coding-agent
    skill: it prints `net/SKILL.md` (Agent Skills format), the write, check,
    verify, fix loop the assistant taught, run with the CLI.
    `adk-libpetri guide SECTION` prints one section of `AUTHORING.md`
    (`guide quorum`).
  - A compiled `JoinNode` on a cycle keeps the arrival of a predecessor the
    loop cannot run again (a setup step before the loop), as ADK 2.14 does,
    and START's arrival counts for the whole run. Before, such a join fired
    once and the loop stopped.
  - A compiled parallel worker keeps its per-item `retry_config`. ADK 2.14
    moves a worker's policy onto its item node, and the compiler's copy
    cleared it, so a failed item failed the run; a `Node` with
    `parallel_worker=True` was retried as a whole instead of per item. Its
    retries now stay with ADK, inside its transition.
  - A list route that matches two edges between the same two nodes runs the
    target once under ADK 2.15 too, so native and compiled runs now agree
    there (the net always ran it once).
  - The vendored workflow samples move to google/adk-python v2.15.1.
- **Hardening.**
  - `build_app` refuses to serve when ADK's builder save route moved and
    the guard cannot install: the canvas could then overwrite a net. A
    moved canvas or graph route is logged.
  - Event stores ask libpetri for the tokens of the places they read
    (`EVENT_OUT`) plus their delegate's, instead of every token of every
    place.
  - `adk-libpetri check` warns about a `timeout:` output while libpetri-py
    is 7.3.0 or older, which cannot run one yet.
- **Breaking:** `TurnScope` and `TurnResult` are no longer exported from
  `adk_libpetri.workflow` (they are compiler internals), and
  `CompiledWorkflow` no longer takes `_plans`/`_multi_route` as
  constructor arguments.
- **Breaking:** `verify_workflow(cw, k=None)`: `k` defaults to `None` (one
  user input), matching `verify_blueprint`/`PetriNet.verify`, where `None`
  keeps the claims' own turns; `k < 1` raises `ValueError`.
- **Breaking:** `PetriWorkflow` YAML nodes no longer start
  `OrchestratorLoop.shared()` at load; they take it on their first turn
  unless `serve_on(...)` gives them a loop.
- **Blueprint format versioning:** optional `blueprint_version: 1`
  (`adk_libpetri.net.BLUEPRINT_VERSION`); any other value is a
  `BlueprintError` naming the supported version. The schema's `$id` is a
  URL that resolves (the `main` branch's raw copy); `AUTHORING.md` shows
  how to point `yaml-language-server` at it or at `adk-libpetri schema`.
- **CLI:** `adk-libpetri --version` prints the adk-libpetri, google-adk and
  libpetri versions; every `--json` payload carries `"format": 1`; `check`
  and `verify` accept a `PetriWorkflow` YAML (`check` compiles it, `verify`
  runs `verify_workflow`).
- `WorkflowProof` has `NetProof`'s surface (`proven`, `violated`, `scope`,
  `notes`), and `PetriWorkflow.verify(k=...)` runs `verify_workflow` on a
  node.
- `serve_on(orchestrator, registry=None, event_store=None)` is public on
  `PetriNet` and `PetriWorkflow`, and `from_config` uses it (it no longer
  skips registry ownership); `event_store` / `set_event_store()` replace
  writing `node._event_store`.
- Event stores are typed with `libpetri.EventStoreProtocol`; new
  `bridge.PerSessionEventStore` protocol and `bridge.NodeEventStore` union.
- `PetriAgentBuilder.session_scope(...)`, `PetriAgent.session_key(session)`
  and `PetriAgent.session_scope()`: two `PetriAgent`s on one registry
  serving one session no longer share a runner.
- Fixed: a `PetriAgent` after another node in a `Workflow` crashed, and
  `PetriAgentBuilder.input_mapper(...)` was ignored (pydantic bound the
  default mapper as a descriptor).
- The root package exports `Action`, `SyncAction`, `AsyncAction`, `Match`,
  `IMMEDIATE`, `And`, `Xor`, `Timeout`, `OutPlace`, `PortDirection` and
  `await_on`; every stock subnet module has an `__all__`; `runner` exports
  `PetriRunnerBuilder`, `LiveConnection` and the BIDI `bridge`;
  `transfer_router.spec_for` aliases `def_`.
- `OrchestratorLoop` is a context manager (`with OrchestratorLoop() as
  loop:`), and the shared loop is closed at interpreter exit.
- The public API is golden-checked in `spec/api/python.txt`
  (`PUBLICAPI_WRITE=1 pytest tests/test_public_api.py` regenerates it).
- pyright strict mode for `runner/`, `subnet/` and `_spec.py`.
- **The release is checked on every push.** CI's new `python-wheel` job
  builds the sdist and wheel, `twine check`s them and runs the suite against
  the installed wheel from outside `python/` (`scripts/test-python-wheel.sh`,
  which `scripts/release-python.sh` runs before it uploads).
- **One version source.** `pyproject.toml` reads the version from
  `adk_libpetri.__version__` (`[tool.hatch.version]`), the one place the
  release script stamps. The public-API golden records `__version__` as a
  `str`, so stamping a release no longer fails its own wheel test.


## Python 0.1.0a1 - unpublished

First Python port, prepared as a preliminary release but never uploaded to
PyPI; 0.2.0 is the first published version.
For google-adk `~=2.11.0` and libpetri `>=7.3,<8`. See [ADR 0006](docs/adr/0006-python-port-and-adk-python-compat.md).

- **Parity with Java.** Colours, the 9 stock subnets (as `NetSpec`s under
  the Java names), `PetriRunner`, `PetriAgent` (root agent, or a node inside an
  ADK `Workflow`), `SessionExecutorRegistry` (`strong_owned`, and
  `finalizer_owned` on `weakref.finalize`), checkpoints, the SSE pair, the BIDI
  bridge, `AdkNetInvariants` and the stock-subnet Z3 proofs.
- **`from_workflow` (experimental).** Compiles an ADK 2 graph `Workflow` into a
  net served by `PetriWorkflow`, a drop-in for `Runner(node=workflow)`.
  - Translated: routes, `DEFAULT_ROUTE`, `JoinNode`, `max_concurrency`,
    `RequestInput` interrupts (and `auth_config` / tool-confirmation
    interrupts, detected) and opt-in back-edge budgets
    ([ADR 0007](docs/adr/0007-compiled-workflow-back-edge-budgets.md)).
    `retry_config` becomes a retry loop in the net (timed backoff
    transitions, attempts of one ADK run); the proofs fold it into the run.
    `timeout` stays on the node, for ADK's node runner.
  - The compiled node behaves like `Workflow` towards ADK: the terminal
    node's event is the output event, run ids are per workflow run, a
    resumed node keeps its run id, a failing node fails the run, and
    `input_schema`/`output_schema` carry over (so it works as an agent tool).
  - Rejected: nodes reading session state (parameters, `ctx.state` in the
    body, instruction templates) unless `state="legacy_read"`, and
    `mode='task'`/`'chat'` agents, whose across-turn wait is not modelled.
  - `verify_workflow` proves: one turn at a time, the permit never doubles,
    one output per terminal node and at most one terminal node with output,
    every node runs serially, and deadlock freedom for workflows without
    interrupts. Route coverage is reported as a lint.
  - Loads from ADK's YAML agent config: `agent_class:
    adk_libpetri.workflow.PetriWorkflow` takes a `Workflow`'s edges plus the
    compile options, so `adk web` and `adk run` serve the compiled net.
    `PetriWorkflow.from_config` also compiles an `agent_class: Workflow` file.
  - Tests run ADK's own workflow samples (google/adk-python v2.11.0,
    vendored under `tests/workflow/adk_samples`) natively and compiled.
- **Net blueprints in ADK's YAML (experimental).** `agent_class:
  adk_libpetri.net.PetriNet` writes a net in ADK's YAML agent config, so
  `adk web` and `adk run` serve it ([ADR 0008](docs/adr/0008-petri-net-blueprints.md)).
  - `nodes:` (a `list[EdgeItem]` field, resolved by ADK's loader), `places:`
    with types and seeds, and `transitions:` with every arc, output and timing
    form; actions are `move`, `emit` or `node:` (an ADK node run inside the
    invocation, its route picking a labelled xor branch, a failure taking the
    `error` branch).
  - The turn is `PetriAgent`'s (`userIn` in, the first `eventOut` token out).
    A session's net serves one turn at a time; a node transition that fires
    between turns runs in the next turn. `PetriNet.inject` fills `env:` places.
  - `subnets:` mounts another blueprint by YAML ref, with port binding and an
    `inst/` prefix, or a stock subnet (`llm_agent`, `llm_step`,
    `tool_dispatch`, `router`) configured from an ADK `LlmAgent`.
  - `prove:` states Z3 claims (`deadlock_free`, `place_bound`, `unreachable`,
    `mutual_exclusion`) on the composed net, run by `PetriNet.verify()`, at
    load with `on_load: true`, or by the new `adk-libpetri check` /
    `adk-libpetri verify [--k N] [--recursive]` CLI. By default the inputs
    come turn by turn: one turn for a safety claim, two for `deadlock_free`.
    Across turns a node run is its start and a `complete:T:run` deposit,
    shaped as libpetri's own completion step so VER-004 does not split it
    a second time. Each node holds a `turn:quiet:T` token of its own while
    a run starts, so the runs of different nodes stay independent for
    libpetri's partial-order reduction (VER-024).
  - Load errors name the YAML key path and a fix. A JSON Schema
    (`net/schema.json`) and an authoring guide (`net/AUTHORING.md`) ship with
    the package. Patterns A, B and C have YAML twins with their Python nets'
    fingerprints and proofs.
  - `turn: {release: place}` lets the next turn start while the last one's
    delivery tail still runs ([ADR 0010](docs/adr/0010-turn-release.md)): a
    token on the release place yields an event with `custom_metadata
    {"adk_libpetri": "released"}` (`is_released`) and admits the next
    invocation of the session; answers go to turns in order. The proofs'
    turn model then waits for the release only, with no node split or quiet
    tokens; the release place is a `deadlock_free` sink even when
    `prove.options.sinks` is given. Nets without `turn:` are unchanged.
  - A turn no longer ends between two chained `node:` transitions after its
    answer: one that a finished run's deposit enables (untimed) runs in the
    same invocation. Before, the turn could close first, and the second node
    waited for the session's next turn or failed when the session closed.
  - `PetriWorkflow` and `PetriNet` share their turn and session-runner logic
    (`_net_node.py`). Known gaps: no interrupts, and timeout outputs do not
    run yet (a libpetri-py decode bug).
- **Nets in ADK's web UI (experimental).** `PetriNet` and `PetriWorkflow`
  carry a derived `graph` that stock `adk web`'s graph view draws. A
  `PetriNet`'s answer is emitted as a `Workflow`'s terminal node's is: under
  a child named after the transition that answered
  (`race@1/Race_Commit@1`, `output_for` naming the net), at once whatever
  its type, and with a text part when it is a value.
  `adk-libpetri web AGENTS_DIR` serves ADK's own dev UI, unpatched, and
  answers three of its requests for net apps (and serves counterexample
  pictures)
  ([ADR 0009](docs/adr/0009-web-ui-and-builder-assistant.md)):
  - the graph panel draws the net as a Petri net in the UI's theme, mounted
    blueprints as clusters (one node each in a net of more than 15 places,
    opened in "Agent Structure" with ADK's breadcrumbs), each stock subnet
    as one node (opened as a compact drawing, its model call marked), and a
    key of its shapes. ADK's highlighting lights each `node:` transition as
    its node runs, the transition that answered with the branch that won,
    and the path back to `userIn` through joins on a permit; a failed turn
    lights where it broke, never the out port. A function node mounted in a subnet runs
    as `<mount>·<node>` (`second·fast`), so each mount lights for its own
    runs and the Events tab says which mount ran;
  - the builder assistant (the pencil button) gains tools to write, check
    and verify blueprints (each on a copy of the draft under a package name
    of its own); it writes nothing that fails to load, ends its replies with
    each claim's verdict, and shows a violated claim's counterexample as a
    picture in the UI's theme (`/dev/petri/counterexamples/{id}.svg`; the
    full-size view draws the net, which needs Graphviz `dot`). Without a
    model call it greets a net app with the net's size and each claim's
    verdict, answers `verify` (each claim, the steps that break a violated
    one, its picture) and `check`, and says how to set a Gemini key where
    ADK showed a bare "Error Code: ValueError" (the main chat's model error
    leads with the fix too). Verdicts are remembered per net, its mounted
    files and code included;
  - the builder canvas lists what a net or `PetriWorkflow` runs, cannot
    overwrite one (a file that does not parse included), and Save ships the
    assistant's latest net, which chat then runs (in ADK alone, a net's Save
    failed with 400); what the canvas dropped is told in the next reply.
    The draft is kept in step with the app: a file edited in an editor
    while the builder is open survives Save, and one edited in
    both stops it. After any Save the graph panel and chat show what was
    saved, a net or not.
    Save on a net root with a sub-agent added on the canvas writes nothing
    and keeps the builder open, saying why;
  - helper packages without an agent are left out of the app list (an app
    whose `agent` module is a package is listed), and "Create new app" never
    writes into one. One app's folder (`adk-libpetri web agents/race`) is
    served as ADK serves it, guard and canvas included.

  `bridge.MarkingTraces`, an event-store decorator, records each session's
  firings and markings (pass it to `PetriAgentLoader(traces=...)`). `check`
  and `verify` take `--json`.
- **Cross-language fixtures.** `spec/fixtures/nets` holds every stock subnet's
  structure. Java's new `SpecFixturesTest` writes and golden-checks it, and so
  does Python's `tests/conformance`.
- **Release.** `scripts/release-python.sh` publishes to PyPI from a developer
  machine, tagging `python/v<version>`.


## Java 0.3.0 - 2026-06-04

### Java

Replaces Google ADK Java's orchestration core (`SequentialAgent`,
`ParallelAgent`, `LoopAgent`, `BaseLlmFlow`, `AgentTransfer`, `Runner`)
with a Coloured Time Petri Net runtime on
[libpetri](https://github.com/debe/libpetri), integrated through a
`PetriAgent extends BaseAgent` adapter. **Zero forks** of ADK or genai.

- **Typed boundary catalog** (`AdkColours`) and seven stock subnets:
  `LlmStepSubnet`, `ToolDispatchSubnet`, `PromptBuilderSubnet`,
  `RouterSubnet`, `LlmAgentSubnet` (with the structural reask-budget
  bound), `PersistStateSubnet` (single race-free legacy-session writer),
  and `TransferRouterSubnet` (`Out.xor` over compile-time-known targets;
  hallucinated names become typed error events, not NPEs).
- **ADK integration**: `PetriAgent`, `PetriRunner`, and
  `SessionExecutorRegistry` (two ownership modes: `Cleaner`-bound and
  strong-owned). Stock `InMemoryRunner` consumes a `PetriAgent` with no
  ADK source change.
- **Observability**: `EventStoreToFlowableBridge` and `OtelEventStore`
  (one OpenTelemetry span per transition fire), composed via the
  `EventStore` decorator chain.
- **Verification**: `AdkNetInvariants` ships three structural validators
  on every build, plus SMT property factories proved via libpetri's
  `SmtVerifier`. The two end-to-end demos (`MultiAgentDemoTest`,
  `VoiceSessionDemoTest`) are Z3-proved deadlock-free, with the BIDI
  demo's reachable state space confirmed finite via bounded state-class
  graph exploration.
- **Calling Gemini without `commonPool`**: the `SyncGeminiLlm` exemplar
  calls genai's synchronous API on a virtual thread; voice reads genai's
  Live session directly. ADK's `Gemini`/`GeminiLlmConnection` wrappers
  are bypassed in thin user code rather than forked.
- **Voice/BIDI** subnets (`BargeIn`, `LiveApiRecovery`,
  `LlmStreamingStep`, `Vad`) ship as composable exemplars under
  `src/test/.../demos/voice/`, not as stock library code.

173 tests across 29 test classes, all passing.
