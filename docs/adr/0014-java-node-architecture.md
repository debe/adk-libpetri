# ADR 0014: Java node architecture, a compiled linear Workflow first

- **Status:** Accepted (slice 7: agent nodes and nodes that rerun on resume;
  slice 6: opt-in request input and resume; slice 5:
  the abort family; slice 4: node retries in the net and concurrent
  terminal runs; slice 3
  routes, several terminals and cycles; slice 2 compiled route-free DAGs,
  the tracer slice linear graphs)
- **Date:** 2026-12-15, updated 2026-12-16 (fan-out, joins,
  `maxConcurrency`, and a reflective read of a child's run, decision 7;
  then routes, several terminals, cycles and back-edge budgets; then node
  retries and timeouts), 2026-12-17 (the abort family), 2026-12-18
  (opt-in request input and resume), 2026-12-22 (agent nodes, reruns)
- **Scope:** Java, unreleased, on google-adk 2.0.0
  ([ADR 0013](0013-adk-java-2.0.md)) and libpetri 11.1.0. Adds
  `runner/NetNodeBase` and the package `workflow/` (`WorkflowCompiler`,
  `CompiledWorkflow`, `PetriWorkflow`, `WorkflowTranslationException`,
  `LoopBudgetExhaustedException`, `StateReads`),
  all `@Experimental`, plus the package-private `TurnScope`, `TurnRuns`,
  `ChildRuns`, `NodeAttempts`, `WorkflowResumes` and `AdkMembers` (the one
  resolver of the reflected members), and in `runner/` the package-private `TurnSignals`
  (the abort signalling `PetriAgent` and `NetNodeBase` share). Slice 5 also
  updates compiled-workflow topology and proofs in Python. `PetriAgent`'s
  public API and turn semantics are unchanged.

## Context

The Python port compiles an ADK 2 `Workflow` into a net whose transitions run
each ADK node through ADK's own node runner
([ADR 0006](0006-python-port-and-adk-python-compat.md),
[ADR 0007](0007-compiled-workflow-back-edge-budgets.md),
`spec/07-workflow.md`), runs nets as ADK nodes (`NetNodeBase`), and loads
nets from YAML blueprints ([ADR 0008](0008-net-blueprints.md)). Java had only
`PetriAgent`, a `BaseAgent`. ADK Java 2.0 makes the graph API stable, so
Java moves to Python's architecture, one slice at a time.

A `BaseAgent` root that is not an `LlmAgent` runs on the `Runner`'s legacy
path, `agent.runAsync`, with no node context, and `Context.runNode` needs one.
The Java net node is therefore a node root, as Python's is.

The slice uses these public ADK 2.0 seams: `BaseNode`'s 8-argument
constructor, `Node.runNode`, `RunNodeConfig` (`useAsOutput`,
`useSubBranch`, `overrideBranch`), `Context.eventAuthor`,
`DynamicNodeFailedException`, `NodeRunner.isWaitSignal`, the graph's
getters (`Workflow.edges()` and the `Edge` record, `Start.INSTANCE`,
`FunctionNode`, `JoinNode`, `Node.requiresAllPredecessors()`,
`Workflow.maxConcurrency()`, `NodeConfig`),
`InvocationContext.scheduler()`/`isResumable()`/`branch()`/`session()`,
`Session.immutableEvents()`, `Event.invocationId()`/`nodeInfo()` and
`NodeInfo.path()` (in the `parent/name@runId` format),
`Context.requireNodeState().selectedRoutes()`/`nodePath()`,
`Context.invocationId()`, `Context.resumeInputs()`,
`App.Builder.rootNode`, and since slice 3 `Edge.routes()`,
`Edge.isUnconditional()`, the `Route` records' value equality,
`Route.Default.INSTANCE` and `WorkflowConfigurationException`, and since
slice 4 `FunctionNode.toBuilder()`, `NodeConfig.toBuilder()` with
`retryConfig(null)`, `RetryConfig.maxAttempts()`,
`DynamicNodeFailedException.errorNodePath()`/`error()`,
`NodeInputValidationException` and
`NodeExecutionState.produceOutput()`/`output()`. Since
slice 2 it also reads non-public ADK members through reflection, to run a
child under a known run id and learn its branch and routes (decision 7):
`NodeExecutionState.nextChildRunId`, a child-run entry of `NodeRunner`
(the package-private `runChild` until slice 3, the private `startChild`
since slice 4), `NodeExecutionState.childRuns()` and the private field
`result` of the nested class `NodeRunner.SharedChildRun`; since slice 3
also the private
`NodeExecutionState.outputState` and `NO_OUTPUT` (with `NO_OUTPUT`'s
private nested type `NodeExecutionState.OutputState`, by binary name), so
that each terminal run can claim the caller's output; since slice 4 also
`NodeExecutionState.outputEmitted()`, `markOutputEmitted()` and
`isDelegatedToANode()`, to write the turn's output as ADK's scheduler
does, and, for a node's retries, the private `FunctionNode.body`, the
private final `NodeExecutionState.attemptCount`, its `childRunCounts` and
`childRuns`, and the package-private `RetryConfig.shouldRetry` and
`delayFor` (these six only for a workflow with a node that retries).
`startChild` is what
`Context.runNode` calls (through `runChild`), with the same checks and events, so the
behaviour relied on is pinned on `Context.runNode`, one seam at a time, by
`AdkSeamsTest`, with a bare custom node and no net:

- a child started by `Context.runNode` sends its events straight to the
  root's sink, stamped with its own path under ours and with the author set
  before it starts;
- `useAsOutput` makes the child's output ours, on the child's event
  (`outputFor` names both);
- `runNode` may be subscribed from a foreign thread while the caller is open,
  and is cancelled once the caller has ended;
- a child's failure arrives as `DynamicNodeFailedException`, and a child
  that asks for input fails the call with ADK's wait signal;
- `runNode` refuses a caller that does not rerun on resume, and a run id of
  only digits;
- a caller delegates its output once per run, and `Runner.close()` does not
  close a custom root node.

Where Java 2.0 differs from what the Python port reads: `Context.runNode`
returns the output only (no child context, routes or branch); a caller
delegates its output once per run; `Runner.close()` walks only agents and
`Workflow` edges.

## Decision

1. **`NetNodeBase<S> extends BaseNode`** (`runner/`), with
   `rerunOnResume=true` (`runNode` requires it) and `waitForOutput=false`;
   the source's input and state schemas pass through. One long-lived
   `PetriRunner` per session lives in the node's own `strongOwned()`
   registry, keyed by the plain `SessionKey`: a node never shares runners
   with another node, so no key scope is needed yet, and `SessionKey` is
   unchanged. The node is `AutoCloseable`; `close(SessionKey)` serves a
   session-end hook. A per-session scope `S` links the long-lived net to the
   turn in flight.
2. **A turn.** It is admitted through the runner's `TurnGate`, one turn per
   session at a time, across `Runner`s too. It sets `eventAuthor(name())`,
   binds the scope to the turn's node `Context`, injects the node input on
   `userIn`, and completes or fails once the net's end marker arrives on
   `eventOut`. The node's `Flowable` emits no item: ADK carries the output
   on the terminal's own event by default, or on the completed workflow's
   event on an opt-in graph (decision 8).
   A node's `DynamicNodeFailedException` is rethrown unchanged, so ADK
   records one error event, as natively. The node input goes in wrapped
   (`WfToken`), so a null input, which ADK hands a node after a predecessor
   with no output, reaches the first node as it does natively. An input the
   runner no longer accepts fails the turn at once.
   The turn's outcome is read once the net has ended the turn, on every
   path, whether the turn was disposed meanwhile or not, and before the
   session's next turn is admitted. The end is seen on the orchestrator
   thread, inside the firing that emitted the marker: the node's `Flowable`
   completes on the invocation's scheduler, and the next turn is admitted
   on a virtual thread of its own, off the orchestrator thread.
   A failing transition leaves a marking that can no longer be trusted, so
   the session's runner is discarded. A failure can come at any time,
   during a turn or after its end marker (work a net does after the
   marker), so each runner's failures are watched for the runner's whole
   life, not per turn: the turn open when the failure comes fails with it
   (a net cannot tell a failure the turn before left behind from the open
   turn's own), and a turn that opens after it waits for the discard. The
   failure arrives on the orchestrator thread, which a shutdown waits for,
   so the discard runs on a thread of its own, and only while the session
   still maps to that runner (an identity check). The failed turn ends
   once the session's slot is free; the runner's shutdown, which waits for
   its net to quiesce, goes on in the background, and `close()` waits for
   it. A `close(key)` or `close()` waits until the net is quiescent. Made
   while a node of a running turn waits to retry, it waits for the rest of
   the turn, since each pending `Wf_N_BackoffI` is enabled and the drain
   waits for it: the node's remaining attempts and backoffs, and the nodes
   after it, run after the session ended. A close serves a live turn to its
   end, as `PetriAgent`'s close does; the Python port's drain serves it too,
   but only up to its close timeout (30 s), and then kills the run, where
   Java's close has no bound. Under ADK's default retry policy the
   scheduled backoffs total at most 15 s per node run, not per turn.
   After an accepted abort, close still drains cleanup, but does not wait
   out the pending retry's delay: `Wf_N_DropRetry_<stage>` returns the idle
   token without a new attempt (decision 4).
   `a_close_during_a_backoff_of_a_live_turn_waits_for_the_rest_of_the_turn`
   and `a_close_after_a_disposed_turn_returns_without_waiting_for_the_backoff`
   pin both. A disposed net-node turn signals each abort place the runner
   declares (`TurnEnds.abortPlaces`) that the net takes. It shares
   `TurnSignals` with `PetriAgent`, but uses a strict wait: the next turn
   is admitted only after the old turn settles and the net takes every
   accepted signal. A timed-out snapshot may predate the injection, so
   the node requires an empty abort place in a restore-point snapshot.
   A refused snapshot during drain is not an acknowledgement. An exceptional
   send can follow a deposit; either uncertainty discards the runner, as
   for a failed transition. `PetriAgent`'s existing bounded wait is unchanged.
   A dispose can race the turn's own
   end, so the end marker may still come
   after the signals, and it settles the turn without admitting the next
   one, whose input would otherwise land beside the abort and start a
   turn the abort then ends
   (`a_dispose_that_races_the_turns_end_admits_the_next_turn_once_the_abort_is_taken`,
   which holds the orchestrator in the marker's append). A custom net
   may still emit a marker after taking a signal. `NetNodeBase` waits for
   it unless the node overrides `abortEndsTurn()`, as `PetriWorkflow` does.
   If a close is already draining, it can refuse the signal. A pending
   retry still waits for its timer, but ADK can cancel the attempt because
   its caller has gone. The runner can then stop without a marker. Its
   egress closes, settling the disposed turn; no later turn reuses it.
   A turn that waits for the discard runs on the session's next
   runner, queued behind any turn that reached that runner first, unless a
   session-end hook (`close(key)`) ended the session meanwhile: the hook
   marks the session's latest watch closed (one map entry per session, so
   a close stays constant-time), and a rerun checks the mark and gets its
   runner under one lock, so it either fails as on a closed session or
   installs a runner the hook then ends. A subclass's net must not fire
   before its first input: its failures are watched from when `newRunner`
   returns. `PetriWorkflow`'s net fires nothing before its first request.
   A turn waiting at the gate when `close(key)` closes the session fails
   and starts no net.
   An app with ADK resumability enabled is refused
   (`UnsupportedOperationException`). An interruptible workflow admits a
   resume through `wf/resumeIn` instead of `userIn`, under the same gate
   (decision 8). Without the opt-in, a turn with resume inputs is refused,
   as is a resume by invocation id
   (`Runner.runAsync(userId, sessionId, invocationId, null, runConfig,
   null)`, a later `Runner` call), which ADK 2.0 also allows for a node
   root on any app, of an invocation that already ran the node (the
   session holds events of the node's path, or below it, from that
   invocation id). That covers a failed turn, and a finished one whose
   workflow left no output, which ADK reruns since the node reruns on
   resume (`NodeRunner.java:808-818`, `ResumeScan.java:238-241`). A rerun
   within one `Runner` call is served: an enclosing workflow's retry, or a
   caller reusing a run id (`RunNodeConfig.runId`). `Runner` fetches the
   session from the session service on each call (`Runner.java:746, 847`)
   and keeps that object for the call, so the node decides on a call's
   first entry at a path whether it resumes an invocation (the session
   holds its events from it) and keeps that verdict per `Session` object,
   invocation and path (weak, identity keys): every later entry at the
   path in the call, an enclosing retry's or a caller's, gets the same
   verdict, served or refused
   (`a_caller_reusing_a_run_id_runs_the_child_again_as_natively`,
   `a_resume_by_id_under_an_enclosing_retry_is_refused_on_every_attempt`).
   The invocation is part of the key so that, on a service that hands back
   one shared object, a refused resume does not refuse the fresh turns
   after it (`SharedSessionResumeTest`).
   This rests on the service returning a new object per fetch, as
   `InMemorySessionService` does (a copy); a service that hands back one
   shared object would let a later resume through, as before this check.
   ADK runs the net's nodes as dynamic children (decision 7), whose resume
   replay differs from its scheduler's. The opt-in resumes from a live net's
   continuation, not by replaying the graph (decision 8). The session's
   next turn runs as usual. ADK does not call a node root that recorded an
   output to resume a finished turn; see decision 5.
3. **Thread boundary.** Transition actions run on the caller's orchestrator
   executor. A run action subscribes to `ChildRuns.run` (ADK's `startChild`
   under a reserved run id, decision 7) and returns a `CompletionStage`;
   it never blocks, and it writes its outputs before completing. Function
   nodes run on the invocation's scheduler, as in a native run; a `Runner`
   built with an inline scheduler runs them on the orchestrator thread
   instead. A `JoinNode` runs inline on the orchestrator thread (ADK gives a
   join no retry policy or timeout, so `runChild` does not hop threads for
   it), whereas ADK's scheduler starts every node behind
   `completeOn(scheduler)`. An agent gets no hop from `runChild` either, and
   a model or callback that blocks would hold up the session's whole net, so
   the compiler starts an agent's child behind the same zero-delay timer
   (`WorkflowCompiler.offThread`,
   `a_blocking_model_call_holds_up_neither_its_sibling_nor_the_net`). A retried attempt is a new child run, started
   by `Wf_N_Retry` on the orchestrator thread like a first attempt. Its
   backoff is a timed transition on the net's clock, not RxJava's timer:
   under an inline scheduler a backoff therefore holds up nothing, where
   natively RxJava's trampoline sleeps the invocation's thread for it and
   holds up the session's other runs.
   libpetri invokes actions inline on the net's one orchestrator thread, so
   runs start one at a time; they settle, fail and cancel on whichever
   thread their child ends on (the orchestrator thread itself for a
   `JoinNode` or under an inline scheduler; a timed-out attempt fails on
   RxJava's computation thread), and those take `TurnRuns`' lock. A run
   subscribes outside that lock, so no foreign code runs under it: a
   sibling's failure on another thread is not held up behind a body run
   inline. With an inline scheduler sibling bodies run one at a time on the
   orchestrator thread either way, as natively. ADK's `startChild` reads
   the child's input as the run starts, so the input's decoding (user
   code: the input type's constructor or conversion) runs inline in the
   run action, on the orchestrator thread, for every node: a slow decoding
   holds up the whole session's net (every start, end and backoff) until
   it returns, where ADK's scheduler starts each run off its loop thread
   (`Scheduler.java:313-315`). Since the decoding runs before the child's
   runner, the node's timeout does not bound it either, where natively
   `FunctionNode.runFunction` decodes inside `withTimeout` (a known
   difference, decision 5). No test pins the choice to
   subscribe outside the lock. A cancel that lands while a run subscribes
   ends the run, which then disposes the child it started, whose body may
   have begun, as it may natively when a node starts just before its
   sibling's failure is handled.
4. **Names shared with Python**, so compiled-workflow fixtures can be shared
   later: `wf/N/trigger`, `wf/N/idle`, `wf/N/terminalOutput`,
   `wf/turnActive`, `wf/failed`, `wf/quiet`, `Wf_Start`, `Wf_N_Run`,
   `Wf_EndTurnOutput_N`, `Wf_EndTurnEmpty`, `Wf_EndTurnFailed`, `userIn`,
   `turnPermit`, `eventOut`, `wf/J/from/P` (a join's arrival from P, START's
   as `__START__`), `wf/concurrency`, and the net name `Workflow_<name>`;
   since slice 3 also `wf/N/unmatched`, `wf/edge/A->B`, `wf/budget/A->B`,
   `Wf_Edge_A_B` (priority 10), `Wf_Edge_A_B_Exhausted` (-10),
   `Wf_EndTurnConflict_T1_T2` (-95) and the failure text "back edge A->B
   exhausted its budget of K" (ADR 0007); since slice 4 also a retried
   node's `wf/N/retryI`, `wf/N/again`, `Wf_N_Retry`, `Wf_N_BackoffI` and
   `Wf_N_CancelRetry_<stage>` (30); since slice 5 also `wf/N/cancelled`
   with `Wf_N_HandBack_Failed` and `Wf_N_HandBack_Aborted` (30),
   `wf/J/incoming/P`, `wf/J/missing`, `wf/J/rearm/P` with
   `Wf_J_Arrive_P` (40) and `Wf_J_Rearm_P` (10), and the credit refund
   `wf/spent/A->B` and `Wf_Refund_A_B`.
   Java adds the again places (`wf/S/trigger/2`, moved on by
   `Wf_Again_wf_S_trigger_2`, decision 5), and `wf/T/newOutput` with
   `Wf_NewOutput_T` (40) for a terminal that may run again (decision 5).
   Neither port's ends test the retry places directly. A pending retry
   holds its node's idle token, which the marker-producing ends read.
   `Wf_AbortTurn` does not wait for node idles. A backoff needs no shared
   `wf/quiet` token: sharing it could restart the backoff clock (TIME-012).
   `Wf_N_DropRetry_<stage>` drains the retry once an abort ends its turn.

   `Wf_Start` waits for stale work to drain. Credits rest split between
   remaining and spent. With `userIn` waiting, each refund takes `turnPermit`
   while returning a spent credit. `Wf_Start` is inhibited by spent
   credits; no start, end or abort resets them (ADR 0007). In either port,
   a waiting end keeps parked requests and partial joins for a resume,
   without restoring credits. Failure, an abort of the resumed work, and
   a fresh input discard that continuation (Java: decision 8).
   At ordinary finalization each single-output end excludes the other
   terminals. Java counts all conflicting outputs with one end per subset,
   inhibited by the others. Python needs no count, so any pair gives the
   same error and `wf/terminalConflict` marker; the drops drain the rest.
   A Python waiting end reports its requests and clears the outputs instead.
   Native ADK also defers the conflict check, but on resume it can replay
   completed terminals. The compiled net does not replay those outputs.

   START's arrival goes straight to its slot, via `Wf_Start` or, for a
   budgeted edge from START, the edge transition. `Wf_Start` puts a token
   on `wf/J/rearm/P` for each other predecessor. A run of J also rearms every
   slot it consumes. A cancelled run returns only its idle and any concurrency
   permit: a stopped turn cannot use another arrival. `Wf_J_Rearm_P` moves each rearm token to
   `wf/J/missing`. In both ports `Wf_J_Arrive_P` takes an incoming arrival,
   a missing token and `wf/quiet` to fill its slot; the predecessor does
   not take the missing token. With a Java concurrency cap, contenders
   wait for pending edge and join deliveries and for `wf/quiet`. This puts
   a ready join in contention with a direct trigger from the same firing
   rather than letting the direct trigger take the last permit during
   delivery. A retry already owns its permit. In Python, competing
   predecessors share one FIFO in order of arrival at the join: a budgeted
   edge enqueues only after spending a credit. The join processes one head at a time;
   `Wf_J_Latest_P` can replace that predecessor's value until the set is
   complete. Later arrivals queue for the next firing. Java has no latest
   transition and refuses shapes that need it (decision 5).
   A ready join has no missing token. Normal ends, including Python's
   waiting end, read each join's missing place; the failed end and abort
   do not. This guard does not depend on the ordering of priorities.
   Since slice 5 the net has Python's abort family, under shared names and
   priorities: `Wf_AbortTurn` (30) takes `turnAbort` and `wf/turnActive`,
   hands `turnPermit` back with no end marker and resets nothing, its
   action ending the turn's runs (`TurnScope.abort`:
   the runs in flight are cancelled and none starts, as on a failure);
   every transition that does the turn's work (`Wf_N_Run`, `Wf_N_Retry`,
   `Wf_N_BackoffI`, `Wf_Edge_*`, `Wf_Again_*`, `Wf_NewOutput_T`,
   `Wf_J_Arrive_P`, `Wf_J_Rearm_P`) reads `wf/turnActive` and is inhibited
   by `wf/failed` and `turnAbort`. A pending abort also inhibits every
   marker-producing end, including `Wf_EndTurnFailed`.
   No new work starts after failure or a pending abort, but a firing
   already in flight can still deposit;
   `Wf_DropStale_<place>` (30, the place's name with '/' as '_', numbered
   `_2`, `_3` on a clash) drains each turn-scoped place but the budgets
   while the permit is home, for what the turn left and an output a
   cancelled run puts down after the abort, and `Wf_Start` is inhibited by
   each; a run cancelled, or one that never started because its turn was
   failing or aborted, puts a token on `wf/N/cancelled`, and the net hands
   the node back (`Wf_N_HandBack_Failed` once `wf/failed` is down,
   `Wf_N_HandBack_Aborted` once the permit is home), so no cancelled run
   gives a node back to a turn that could still run it; `Wf_DropAbort`
   (30) drops a stray abort while no turn is active and no input waits.
   If an input is queued, `Wf_DropAbort` leaves the signal for
   `Wf_AbortTurn` to take after `Wf_Start`, before any node runs (the
   adapters send the input before signalling an abort); and
   `Wf_N_DropRetry_<stage>` (30) hands a pending retry's idle token back
   once the permit is home, so an accepted abort cuts short a pending
   backoff even if a close then waits for cleanup. Slice 5's first cut had
   `Wf_AbortQueued` (31), which dropped
   an abort with its queued input, `Wf_Start` inhibited by `turnAbort`,
   and every end and the abort resetting what the turn left; the topology
   probe (decision 6) showed each of these covered by another mechanism,
   so they are gone. Slice 6 adds abort paths for the resume scan and for
   an unclaimed resume (decision 8). Java's `Wf_AbortTurn` and the scan's
   abort read `wf/quiet`, like their ordinary ends: a
   bookkeeping firing in flight (`Wf_Edge_*`, `Wf_Again_*`,
   `Wf_NewOutput_T`) deposits into the turn first, whose drops then take
   it; without the read its token could land in the next turn
   (`an_abort_that_does_not_wait_for_the_bookkeeping_is_caught`), which
   the turn claim "a turn starts with nothing of an earlier one" catches
   on any shape with such a firing, and a join's arrival bound on a join
   on a cycle. The Python port had the same window and now has the same read
   (`test_the_abort_waits_for_the_bookkeeping_in_flight`, which bounds
   `wf/a/trigger` on the join on a cycle). Before
   slice 5 a disposed turn drained by itself, because ADK cancels the
   node runs in flight and each run hands its idle token back, but a node
   waiting to retry handed its token back only after its backoff, so the
   next turn waited that long. A DAG turn can have
   several runs in flight; its first failure cancels all of them
   (`TurnRuns`). Each turn gets a new `TurnRuns`, which each of its runs
   keeps, so a callback that outlives its turn cannot cancel or fail the
   next one (`TurnRunsTest`).
5. **Slice scope: graphs with routes, several terminals, cycles, and a
   node's retries and timeout** (slice 4 adds a node's retries and timeout; slice 3 routes,
   several terminals and cycles; slice 2 compiled route-free DAGs with one
   terminal, the tracer linear graphs). Every node is a `FunctionNode` or a `JoinNode`. Fan-out
   and fan-in (through a `JoinNode`, or into a function node, which runs
   once per arrival as natively), routed edges, up to 8 terminal nodes,
   cycles, with or without a caller's back-edge budget
   (`PetriWorkflow.Builder.backEdgeBudget(from, to, k)`, or
   `WorkflowCompiler.compile(workflow, budgets)`, ADR 0007), and
   `Workflow.maxConcurrency`. A completion emits its successor tokens in
   ADK's edge order (DEFAULT last), each of several on its own sub-branch
   (`<branch>.<name>@<run>`), a single one on its predecessor's branch; a
   join's input is a map of each predecessor's output by name in edge order
   (`__START__` is the turn's input), on the common prefix of their branches;
   `maxConcurrency` permits on `wf/concurrency`; the first failure cancels
   the node runs in flight and starts no other, as `Scheduler` disposes its
   running children.

   *Routes.* A run fires exactly the edges `Graph.nodesTriggeredBy` fires
   for the routes the child selected (`ChildRuns.Result.routes()`): every
   unconditional edge, each routed edge with a selected route, and every
   DEFAULT edge when none matched, one token per fired edge, with the run's
   output as each successor's input (null if none) and a sub-branch for
   each when more than one fires. The net gets one XOR alternative per set
   of places a selection can reach, over every subset of the node's route
   labels (refused above 10 labels). A selection that fires nothing lands
   on `wf/N/unmatched`, pending like a join arrival, and the turn ends with
   no output, as natively. ADK admits a second edge between two nodes only
   with disjoint routes, so a selection can trigger a node twice; a net's
   output names each place once (libpetri IO-015), so the second token goes
   to `wf/S/trigger/2` and `Wf_Again_wf_S_trigger_2` (priority 10) moves it
   on. The proofs then see both runs, where a second token on the same
   place would be invisible to them.

   *Terminals.* Without interrupts enabled, each terminal run uses
   `useAsOutput`, as natively
   (`Scheduler.java:239`); a terminal's latest output is its output, as
   ADK's scheduler keeps a node's latest output (`Scheduler.java:362`: a
   run with no output leaves the earlier one). A terminal that runs once a
   turn writes `wf/T/terminalOutput` directly; one that may run again
   puts its output on `wf/T/newOutput`, and `Wf_NewOutput_T` (40) replaces
   the earlier output with it, so a later run with none leaves the earlier
   one, which still counts toward a conflict. Two or more terminals with an
   output fail the turn after everything ran with ADK's own
   `WorkflowConfigurationException` and message, count included
   (`Wf_EndTurnConflict_<terminals>`, one per subset of two or more,
   inhibited by the others, so the count is exact; refused above 8
   terminals). ADK's `runChild` (behind `Context.runNode`) with
   `useAsOutput` claims the caller's output once per run and refuses a
   second claim before the child starts (`NodeRunner.java:290`,
   `NodeExecutionState.java:667-685`), while ADK's own scheduler skips that
   claim and writes the workflow's output itself as the run ends
   (`Scheduler.finalizeRun`). The net does the same, and terminal runs run
   at the same time, as natively. Each terminal attempt, under a per-turn
   lock (`TurnRuns.outputLock()`), clears the caller's output state and
   claims it (`ChildRuns.run`, decision 7). Every claim but an agent's
   starts on the net's one orchestrator thread; an agent's starts on the
   invocation's scheduler (decision 3). ADK's `startChild`
   decodes the child's input as it claims; that this holds up the whole
   net, under the lock or not, is a matter of the thread (decision 3). The
   child's run itself is outside the lock. The net owns the turn's output: `Wf_EndTurnOutput_T`
   writes T's latest output as `finalizeRun` does (`produceOutput`, and
   marked emitted unless ADK replayed it and the caller delegates its
   output to a node, `ChildRuns.finishTurn`), and every other end writes
   none, so a terminal run with no output leaves the earlier one, as a
   native workflow keeps a terminal's latest output. A graph with no
   terminal compiles, and its turns end with no output. In an interruptible
   graph terminals instead produce candidates without `useAsOutput` on the
   workflow; ordinary finalization gives ADK the selected output (decision 8).

   *Cycles.* The public node list uses Kahn's order without the back edges
   of a depth-first walk from START. Budgets do not change that order.
   Under a cap, declaration order breaks ties between newly enabled runs.
   The compiler walks possible first triggers in edge order, DEFAULT last;
   only a join waits for all predecessors. If A triggers B and J, and J
   also triggers B, B can run before J. This order is static, not ADK's
   live queue. With `A -x-> B`, `A -> J`, `A -y-> B` in that order, ADK
   queues J first on `y`, while the net can run B first. Even first runs
   can therefore differ when routes change the order, and later activations
   can differ too. No safety claim relies on this tie-breaker.
   A re-run takes ADK's next run id (`a@2`), as
   natively. A budgeted edge A->B routes into `wf/edge/A->B`;
   `Wf_Edge_A_B` moves the token on while `wf/budget/A->B` lasts, and
   `Wf_Edge_A_B_Exhausted` fails the turn with
   `LoopBudgetExhaustedException` ("back edge A->B exhausted its budget
   of K") at the workflow's path, cancelling the runs in flight as any
   failure does. The initial marking contains K individual credits;
   traversal moves one from remaining to spent, and before the next fresh
   start refunds restore the allowance without creating tokens (decision 4,
   ADR 0007). Both credit places are legitimate sinks between turns. A
   cycle no budget bounds compiles, as in
   Python, and `CompiledWorkflow.unbudgetedCycles()` reports it (Python's
   `approximated` finding): a turn may go round it without end, as
   natively. It lists the cycles a depth-first walk finds in the graph
   without its budgeted edges, so it is empty exactly when every cycle
   crosses a budgeted edge, though it need not list each cycle. (Python's
   `_check_cycles` walks the whole graph with one visited set and checks
   each cycle it finds for a budget, so it can miss an unbudgeted cycle
   that closes through a node it already left; a Python follow-up.)

   *Joins.* A join on a cycle keeps, as Python's `_kept_arrivals`, START's
   arrival and those of predecessors it cannot reach (read, not taken).
   ADK Java's barrier is status-based (`Scheduler.enqueueBarrierTrigger`):
   when a predecessor completes, the join gets a trigger once every
   predecessor has completed and none has a trigger queued, with each
   one's latest output this turn. The net runs a join on fresh arrivals.
   The two agree when no kept arrival comes again and the one taken
   arrival that may come again comes once for each run of the join, after
   it: the join's own loop (probe P6). The compiler checks that as: the
   join is on a cycle, and the predecessor repeats neither in the graph
   without the join's edges out nor in the part the join reaches without
   its edges in. Every other join with a predecessor that may run twice a
   turn is refused (`join`): two taken arrivals, one of which may repeat
   (ADK reruns the join on the others' earlier outputs); a kept arrival
   that may repeat (each of its completions reruns the join natively); a
   taken arrival that may come again before the join runs (ADK's barrier
   skips a completion while the predecessor's next run is queued, so it
   runs the join fewer times). The check is conservative: `repeats`
   over-approximates (a node with two edges in counts as repeating even
   when no selection fires both, and a join reached without the join's
   edges out as running on any arrival), so some exact joins are refused
   too, for example a loop that sends both arrivals of a join round again,
   an if/else with DEFAULT that merges before a join, or a loop through
   two joins. A join's input for a predecessor whose
   latest run had no output is that predecessor's latest output this turn,
   as in `Scheduler`'s `nodeOutputs`; `TurnRuns` records it per turn, for
   the nodes that feed a join. It fills the input only, as ADK's own
   scheduler state does, and no decision of the net reads it: the net
   decides when the join runs (design principle 2 is about stores the net
   would read). An exact
   status-based model would lift these refusals and the one of routed
   edges into a join.

   *Retries and timeouts* (slice 4). A node's retry policy is a loop in
   the net, as in the Python port (WF-005). With A > 1 attempts,
   `Wf_N_Run` gets one more branch, `wf/N/retry1`, that hands nothing
   back: the retry token stands for the idle token (and permit) the run
   took. `Wf_N_BackoffI` waits ADK's delay before attempt I + 1 and moves
   the token to `wf/N/again`; `Wf_N_Retry`, whose only input is that
   token, runs the next attempt with `Wf_N_Run`'s branches, its retry
   branch going to `wf/N/retry(I+1)` up to the last attempt. Both are
   inhibited by `wf/failed`. A failure stops the turn:
   `Wf_N_CancelRetry_<stage>` (30, reading `wf/failed`) takes a waiting
   retry token at any stage and hands the idle token (and permit) back, so
   the failed end, which reads every idle place, fires once the node is
   back. No arc of the loop reads `wf/quiet`: libpetri restarts a timed
   transition's clock when another firing disables it (TIME-012). The
   retry places are no turn's work: no end inhibits or resets them, and a
   pending retry holds the idle token that marker-producing ends read.
   The abort does not wait for it (decision 4).
   Each attempt is one child run of a copy of the node without its retry
   policy, its timeout kept, under the run id the first attempt reserved
   (ADK runs a failed run id again: `sharedChildRun` drops a failed entry).
   The child reads its input afresh for each attempt, as natively. ADK's
   policy decides: a run retries when the attempt failed by itself (a
   `DynamicNodeFailedException` at the attempt's own path, or the caller's
   rejection of the input), the attempt is not the last, and
   `RetryConfig.shouldRetry(failure, attempt)` agrees (its exception types;
   never a `WorkflowConfigurationException`). The wait is
   `RetryConfig.delayFor(attempt, r)` with r = 0.5, ADK's delay with no
   spread: with no jitter it is ADK's wait exactly; with a jitter of at
   most 1 it is the middle of ADK's range; a larger jitter clamps ADK's
   range at 0, so its middle is later than the net's wait. Where the cap
   binds it is `maxDelay / (1 + jitter)`, as ADK caps before it spreads.
   `AdkSeamsTest` checks the index against ADK's own runner on a virtual
   scheduler (`the_compiled_backoffs_are_the_waits_of_adks_own_runner`).
   The attempt number, and so which backoff follows, is in the retry
   token's colour, not in the topology: one `wf/N/again` cannot carry it,
   so `Wf_N_Retry` offers every later retry place and the run action picks
   `wf/N/retryI` after attempt I
   (`with_four_attempts_the_retry_offers_both_later_retry_places`, and
   four attempts on the clock in `each_backoff_waits_exactly_adks_delay`).
   The copy's body first sets
   `NodeExecutionState.attemptCount`, so `ctx.attemptCount()` counts up,
   and for a later attempt carries the earlier attempt's `childRunCounts`
   and `childRuns`, so a body's own children would take the next run ids,
   as ADK's attempts share them. Only a node that reruns on
   resume reaches that carry, since `ctx.runNode` needs such a caller
   (slice 7, `PetriWorkflowRerunTest`; the seam itself is pinned in
   `AdkSeamsTest`). ADK sends each failed attempt's error event
   itself. `withTimeout` fails an attempt with `NodeTimeoutException`,
   timed from the start of the attempt's run, after its input is decoded
   (below). ADK Java does not pass a workflow's
   policy to its children, unlike Python (WF-005), so nothing is
   inherited. A sibling's failure cancels a node waiting to retry, as
   natively: the backoff is inhibited and `Wf_N_CancelRetry_*` hands the
   idle token back; an attempt in flight is disposed by `TurnRuns`. A node
   takes up to 8 attempts (`MAX_ATTEMPTS`) and a delay a net can time
   (`Timing.MAX_DURATION`); more is refused. The base safety checks fold
   the loop; the turn checks keep it (decision 6). Three timing differences
   remain: the wait runs on the net's clock (decision 3); it is never drawn, where natively each
   wait is random within the jitter (above); the node's timeout does not
   bound the decoding of its input, which ADK does in the caller as it
   starts the child (`startChild`, decision 3), where natively
   `FunctionNode.runFunction` decodes inside `withTimeout`
   (`NodeRunner.java:1097-1115`). Slow decoding can time out the native
   attempt but cannot by itself time out a compiled attempt, which still
   has a timeout once the child run starts
   (`a_slow_input_decoding_times_out_natively_but_not_compiled`). When
   the net takes a disposed turn's abort, it ends the turn and
   `Wf_N_DropRetry_<stage>` hands the
   idle token back without waiting out that delay or starting the next
   attempt (`PetriWorkflowRetryClockTest`). Until slice 5 the net waited
   out the backoff, since Java had no abort family. A session-end close
   drains a live turn through its end; after an accepted abort it drains
   cleanup, not the cancelled backoff (decision 2).
   A rejected input under a retry also differs in its events (below).

   The workflow's own policy is refused. Natively ADK retries the workflow:
   it runs it again and replays the nodes that finished. The compiled node
   would take the policy, but ADK does not retry a failure that a node
   passes on unchanged from a child it runs (`NodeConfig.retryConfig`), and
   a node's own failure reaches the compiled node that way, so the policy
   would not retry it (probe: native reruns the failed node, compiled fails
   the turn); it would retry only a failure the caller raises itself, and
   without the replay. A workflow timeout would time the compiled node's
   whole turn, and that turn's timing is not the native one: it includes
   the wait at the session's turn gate. So it could time out where the
   native workflow does not.

   Refused with a `WorkflowTranslationException` that names each
   construct: a routed edge into a `JoinNode` (natively a predecessor that
   routes away still counts toward the barrier, and the order of
   completions decides whether the join runs, probe P4; neither Python nor
   a simple net matches it); the join above; more than 10 route labels on
   one node; more than 8 terminals; a budget that names no edge or is below
   1; a budget or concurrency cap of `Integer.MAX_VALUE` (the bound monitor
   needs to test one token more); more than 8 attempts or a delay a net cannot time; the workflow's
   own retry policy and timeout (see *Retries and timeouts*);
   `waitForOutput`, and so a chat or task agent; an agent with its own
   retry policy, or one whose instruction template reads session state
   without `StateReads.LEGACY_READ` (decision 9); nested workflows and
   other node types (a custom node that requires all predecessors
   included); a workflow output schema; a
   workflow that does not rerun on resume; node names that would give two
   parts of the net one name (construct `names`): a transition name, such
   as a node `Edge_x` beside a budgeted edge `x->Run` (both
   `Wf_Edge_x_Run`), or a retried `Edge_x` beside `x->Retry`, checked on
   the built net; or two budgeted edges whose places would get one name,
   such as `a -> b->c` and `a->b -> c` (both `wf/edge/a->b->c`), checked
   before the net is built, since libpetri merges places of one name and
   type (`generated_names_that_clash_are_refused_naming_the_nodes`,
   `budgeted_edges_whose_places_clash_are_refused_naming_the_edges`). At run
   time a node that asks for input without being named in `interruptible`
   fails the turn (`NotInterruptibleException`, decision 8). The compiler
   cannot see into a `FunctionNode`'s body, so, unlike Python (WF-009, which refuses a state
   read unless `state="legacy_read"`), it does not refuse a node that reads
   session state (`ctx.state()`): design principle 2 (the marking is the
   state) rests on the workflow's author there. Besides scheduling order
   above, three event differences are pinned by `PetriWorkflowParityTest`
   and, under retries, `PetriWorkflowRetryParityTest`.
   An input that a node's port rejects: ADK checks a child's input in its
   caller (`startChild`), before the child runs, through a package-private
   hook, so the error event sits at the workflow's path (`wf@1`) instead of
   the node's (`wf@1/greet@1`). Under a retry the net retries the
   rejection under ADK's policy, and each attempt reads the input again,
   as natively. Natively each rejected attempt sends its own error event
   at the node's path. Compiled the net retries the rejection silently: an
   attempt it retries leaves no event (ADK throws in the caller, before
   any child event), and a turn the rejection fails sends one error event
   at the workflow's path. So when a sibling fails the turn during the
   rejection's backoff, or a later attempt succeeds, the compiled turn has
   no trace of the rejection. The error and the number of reads match
   (`a_rejected_input_is_retried_by_the_net_with_its_events_at_the_workflows_path`,
   and the sibling case `a_rejected_attempt_the_net_retries_leaves_no_event`). A resume by id of a finished invocation that recorded an output: natively
   ADK finds the workflow done and writes nothing; for our node root ADK,
   without calling the node, writes the root's output once more, as an
   event at the workflow's path (`wf@1`, `outputFor` `[wf@1]`), so no seam
   of ours reaches it. An enclosing workflow's retry, which runs the
   compiled child again at the same path with the native events
   (`an_enclosing_workflows_retry_runs_the_child_again_as_natively`): a
   child node that finished with no output after sending an event runs
   again, its body twice, where natively it is replayed from that event (a
   node that sent nothing runs again natively too); the outputs match
   (`on_an_enclosing_retry_a_node_without_output_runs_again`). This is the
   dynamic-child replay described below. The other difference is span
   shape, since ADK traces a `Workflow` root as one `invoke_workflow` span.
   Without opt-in, a resume by invocation id of an invocation in which
   the node already ran is refused (decision 2). ADK's scheduler
   replays a node as a graph child (`ResumeScan.intercept(...,
   dynamic=false)`, `Scheduler.java:242-249`), but a child run through
   `runChild` is a dynamic child (`dynamic=true`,
   `NodeRunner.java:394-401`), and for a function node the two differ
   (`ResumeScan.java:238-241`): a recorded node with no output, no route
   and no failure is replayed natively (with a null output) but run again
   as a dynamic child, and a routing node run again may pick another
   route. Two cases show it on
   a failed turn's resume: a node that had finished with no output ran
   again (its body twice, its events once more), and a sibling cancelled
   mid-run in the failed turn ran again, so the join got its output where
   natively it gets null, and the workflow's output differed. ADK reruns a
   finished invocation whose workflow left no output as well: natively the
   workflow replays its children and writes nothing, while the net
   refuses, and ADK records the refusal as an error event
   (`resuming_a_finished_turn_without_output_by_id_is_refused`). The
   interruptible path preserves the still-live continuation and recognizes
   its last successful empty completion instead (decision 8). It does not
   recover a failed graph by rerunning it from session events.
6. **Proofs.** `PetriWorkflow.verify(k)` proves the compiled net with Z3 for
   up to `k` inputs. The safety claims, on
   the net with its retry loops folded away, with up to `k` inputs and up
   to `k` aborts arriving at any moment (`turnAbort` an environment place
   beside the input, and up to `k` independent resume arrivals if the graph
   is interruptible): one turn at a time, the permit never
   doubles, one terminal output (with several terminals, "T keeps one
   output" for each), each node serial (its idle token bounded by 1), each
   join arrival single (`wf/J/from/P` bounded by 1: no arrival stacks),
   and with `maxConcurrency` K "the permits never exceed K"
   (`wf/concurrency` bounded by K: no run mints a permit; that each run
   takes one is the net's arcs).

   Since slice 5 the turn claims (`TurnModel`, package-private, on the run
   net with its loops) replace the run net's deadlock freedom and one end
   per input. The turn model copies each turn-scoped place and transition
   per epoch (`p@0`, `p@1`; the permit, `eventOut`, `wf/quiet`, the idle
   tokens, the concurrency permits and the budgets span turns), drives it
   with a client that sends each of `k` inputs once the turn before it
   answered or its abort was taken, as the adapters send them (`C_In`,
   `C_Answered`, `C_Taken`, and an abort `C_Abort` at any moment or
   `C_AbortOnCancel` only after a run is cancelled and while its turn is
   not failing), splits each
   firing in flight (libpetri's VER-004 split), and adds single-use
   monitors, each inhibited by every `obs/*` place, that mark a broken
   claim: "a turn starts with nothing of an earlier one" (`obs/stale`),
   "no firing takes tokens of two turns" (`obs/mixed`), "an abort ends only
   its own turn" (`obs/wrongAbort`), "nothing of a running turn is
   dropped" (`obs/lost`: an exit that takes a token of a running turn, but
   the ones that read `wf/failed`), "no work once the turn failed, was
   aborted or ended" (`obs/busy`: no new firing starts after failure,
   a pending abort or end), and "a turn ends once its work is done,
   by the end its outputs call for" (`obs/early`: no work enabled or in
   flight at a normal end, no join ready, and the end matching the outputs
   or failure). `obs/unready` catches missing prerequisites (including an
   exhausted edge with a credit left); `obs/bounds` catches extra permits,
   idle tokens, outputs, arrivals or credits. A ninth claim checks that
   each firing consumes its prerequisites and delivers its complete
   declared outcome (`obs/flow`). The graph supplies the input and output
   obligations, including whole XOR alternatives. A missing alternative
   can otherwise look safe just because it removes behaviour. The first
   invalid firing has a prefix of valid firings: test its enabling conditions
   there, without exploring the effects of a broken debit. Each observation
   must stay empty. Count
   monitors may take tokens, but only the first observation can fire.
   Mixed-turn monitors test pairs of sources for coexisting tokens from
   opposite epochs, a stronger condition than a mixed firing. A drain
   tests the two copies of its single source too.
   With the bound client, "deadlock free, aborted only for a cancelled
   run"; with the free client, "recovers from an abort" (deadlock free)
   and "one end or abort per input" (`eventOut` plus `Wf_AbortTurn` firings
   totals `k` at modeled quiescence, not at each turn boundary). A late
   signal taken by `Wf_DropAbort` does not count a second time.
   In both ports an interruptible workflow also gets up to `k` resume
   batches, so the total is `2k` with unused resume opportunities included.
   A waiting end permits parked requests and partial joins to rest. A
   claimed batch visits every parked run before graph dispatch resumes.
   Java's model keeps these tokens in the parked invocation's epoch across
   requests, and covers both scan and unclaimed admissions and both hit
   and miss outcomes; it does not prove the ADK identity or reply checks.
   A fresh input may discard the old epoch's waiting latch, but cannot use
   the work it leaves. See decision 8 for the Java action contract.
   In Python a partial reply or a correction alone gives a rerunning node
   the answers so far; it must request missing answers again. Asking again
   invalidates the earlier answer for that id. The proof tracks which node parked through staging
   and matching: a miss keeps that owner; a hit can resume only that node.
   A join rearms the slots it consumed on its first attempt, even when it
   retries or parks. A later attempt or resume does not rearm them again.
   There is no priority-dependent exception to the waiting-end check.

   The verifier sees the split net as atomic. The safety observations on
   one model share its exact reachability graph (VER-017), with solver
   fallback when enumeration hits its limit. Liveness and accounting use
   the unobserved models. `spec/fixtures/turn-models/` holds the
   derived model of each probe shape; Python's
   `tests/workflow/test_turn_model_fixtures.py` derives the model from the
   same run net with its own split and compares it arc for arc, including
   the queue projection. For Python's shared join FIFO, both verification
   paths distinguish the producing predecessor in the queue and in flight.
   Each dequeue chooses a nonempty source, not an arbitrary output slot;
   this can still reorder arrivals between sources. A stale drain empties
   every source. The runtime takes the FIFO head.

   No claim rests on a priority. `WorkflowTopologyProbeTest` and Python's
   `test_topology_probe.py` delete one transition or one input, output,
   read, inhibitor or reset at a time, including outputs in XOR alternatives.
   Each probe checks its base nets and requires a Violated turn claim for
   each normalized compiler rule on at least one shape at `k=2`. It stops
   at the first witness for a rule rather than claiming that every emitted
   instance is independently necessary. Unknown is not a witness. Python
   also probes repeated join arrivals and resumes. Java checks its own
   resume family in `WorkflowResumeTopologyTest`: the rules added by opt-in,
   including new arcs on existing transitions, are probed separately from the
   shared fixtures because the admission and answer-delivery topology differs.
   The probes identified
   redundant mechanisms already covered by another
   arc: slice 5's first cut had `Wf_AbortQueued`,
   `Wf_Start` inhibited by `turnAbort`, every end resetting what the turn
   left, the abort resetting the budgets and a non-repeating terminal's
   run resetting its output. Each claim is also shown Violated through a
   net that lacks its mechanism (`TurnModelTest`), and Proven through
   the public `verify(k)`.

   An unbudgeted cycle can fork work faster than a successor runs. After
   the in-flight split, verification can represent such queues by empty or
   nonempty: a deposit leaves one marker, a drain leaves none, and a single
   dequeue can leave either. No guard counts these queues. Each concrete
   step has a corresponding step with the same enabledness, including at
   rest. This can introduce extra traces, so a violation on such a graph
   needs checking against actual lengths. It never bounds iterations.
   A proof covers every marking a turn reaches, but no claim shows that the turn ends
   (`an_unbudgeted_loop_proves_its_safety_and_deadlock_freedom`).
   Deadlock freedom caught a defect in slice 2's first cut, which held a
   turn open on a join's arrival: a run that ADK cancels sends nothing on,
   so the other arrival stayed, and the session's next turn could never
   start. Use `k >= 2`: with one input no second turn can overlap the
   first. The safety proofs run on the net with every retry loop folded
   away (`WorkflowCompiler.fold`, as Python's verification net: no retry
   place, no transition that takes from one, no branch that puts on one),
   which is the net the workflow compiles to with one attempt per node: a
   run's hand-back branch stands for a retried run that a failure cancels
   (`Wf_N_CancelRetry_*`) or an abort drops (`Wf_N_DropRetry_*`), and a
   pending retry for the run still in flight.
   `the_folded_net_is_the_net_with_one_attempt_per_node` pins the fold, and
   `folding_the_retry_loop_keeps_the_verdicts` proves the safety and turn claims of
   three sample workflows on both nets at k = 1 and 2 (one retried node, a
   capped one with a retried node beside a sibling, a join of two retried
   predecessors). `WorkflowCompilerTest` and `WorkflowCompilerRoutesTest`
   also break one guard at a time: a second idle token, a minted permit, a
   start without the permit, an empty end that does not wait for idle
   nodes, a run that takes no permit but gives one back, an arrival
   `Wf_Start` injects (a non-vacuity check), an abort that leaves the turn
   active, a net without `Wf_DropAbort` or without the drop of the
   terminal's output, a run that mints budget, a `Wf_NewOutput_T` that no
   longer replaces the earlier output, a start that can skip credit
   refunds, and an abort that does not read `wf/quiet`. A selection firing
   two edges into one node puts two tokens on one place, which the net's arcs (sets,
   IO-015) model as one; the again places keep them apart. Since the join
   refusals of decision 5, every join arrival is claimed single, also on a
   cycle ("j takes one arrival from a" on P6's shape).

7. **A reflective read of a child's run** (slice 2, the engineer's call,
   "for the time being"). ADK Java 2.0 has no public API for a child run's
   id, branch or selected routes: `Context.runNode` returns the output
   only, an explicit run id must contain a non-digit, and the child's route
   event goes from the root's sink to the `Runner`, never through the
   caller. Python reads them from `_run_node_internal(return_ctx=True)`.
   The package-private `ChildRuns` resolves, once, through reflection on
   ADK's classes: `NodeExecutionState.nextChildRunId(String)` to reserve the
   run id, as ADK's own handoffs do; the private static
   `NodeRunner.startChild(Context, Node, Object, RunNodeConfig, String)`
   (what `runChild` defers to) to run the child under it, through every
   check `Context.runNode` makes, with its claim of the caller's output made
   at once and the child's run returned unsubscribed; and `NodeExecutionState.childRuns()` with
   the private `NodeRunner.SharedChildRun.result` for the child's `Context`
   once it succeeded (ADK keeps a successful run's entry, so that a later
   call with the same id shares it). From that context the public
   `requireNodeState().selectedRoutes()` and `invocationContext().branch()`
   follow. Since slice 3 the private `NodeExecutionState.outputState` (an
   `AtomicReference`) and its `NO_OUTPUT` constant, of the private nested
   type `NodeExecutionState.OutputState` (resolved by its binary name), and
   since slice 4 the
   package-private `outputEmitted()`, `markOutputEmitted()` and
   `isDelegatedToANode()`. Each terminal attempt sets the caller's output
   state to `NO_OUTPUT` and claims it with `startChild`, both under the
   turn's output lock, so terminal runs may overlap and each claim finds
   the output free. The child's input decoding runs as it claims, on the
   orchestrator thread and outside the node's timeout (decision 3), the
   child's run outside the lock. The lock orders only
   these claims. ADK writes the caller's output state off it in two
   places: a sibling terminal's attempt that fails withdraws the current
   claim (`releaseOutputDelegation`, a compare-and-set against the one
   `DELEGATED_OUTPUT` value, so it withdraws another terminal's claim as
   well), and a sibling's emitted output is recorded on the caller
   (`recordDelegatedOutput`). Either may land between a replayed
   terminal's claim and ADK's adoption of its replayed output
   (`adoptReplayedOutput`), which then fails with an
   `IllegalStateException`. `ChildRuns.run` takes the replayed output all
   the same when ADK holds the run as finished with an output no event
   carried, since the net writes the turn's output itself
   (`a_siblings_failure_between_a_replayed_claim_and_its_adoption_keeps_the_output`).
   As the turn ends,
   `ChildRuns.finishTurn` writes the net's output as
   `Scheduler.finalizeRun` does: it resets the output state, calls the
   public `produceOutput` and marks the output emitted unless the
   terminal's event did not carry it (ADK replayed it) and the caller
   delegates to a node. `AdkSeamsTest`'s
   `a_child_run_with_the_output_lock_claims_again_and_a_plain_claim_is_refused`
   pins the claim, `PetriWorkflowRouteParityTest`'s
   `a_terminal_with_no_output_after_one_that_answered_keeps_the_answer` the
   output kept, as a child node whose successor takes it, and
   `PetriWorkflowParityTest`'s
   `a_replayed_terminal_output_is_sent_for_a_delegating_caller_as_natively`
   the replayed output left unmarked for a delegating caller.
   For a node's retries, `NodeAttempts` reads the package-private
   `RetryConfig.shouldRetry(Exception, int)` and `delayFor(int, Random)`,
   so the net retries exactly when ADK would and waits ADK's delay; the
   private `FunctionNode.body`, to wrap an attempt's body; and the private
   final `NodeExecutionState.attemptCount`, which the wrapper writes, and
   `childRunCounts` and `childRuns`, which it carries from the earlier
   attempt, so an attempt counts up and its body's children would take the
   next run ids, as ADK's own attempts do (only a node that reruns on resume reaches the carry, decision 5). `compile` checks these members only for a
   workflow with a node that retries, so a workflow without retries never
   depends on them (`a_workflow_without_retries_compiles_when_a_retry_seam_moved`,
   which renames `shouldRetry` in a class loader of its own). Writing a
   final field through reflection works on Java 25 for a non-static,
   non-record field; a JDK that enforces JEP 500 will refuse it unless
   final-field mutation is enabled, so a public seam is the way out. Such a
   refusal can show only at the write, inside an attempt; the attempt then
   fails with a `WorkflowConfigurationException` naming the member, which
   ADK's `shouldRetry` never retries
   (`a_write_refused_inside_an_attempt_names_the_seam_and_is_not_retried`),
   and a retry decision that throws fails the turn rather than leaving it
   open (`TurnRunsTest.a_retry_decision_that_throws_fails_the_turn`).
   `attempts_run_one_at_a_time_give_the_events_of_adks_own_retry_loop`
   pins the attempts against ADK's own loop, and
   `a_childs_failure_passed_on_is_not_the_nodes_own` the own-failure check. The events are those `Context.runNode` gives, and the child is
   a dynamic child to ADK, as one `Context.runNode` starts is, which is
   why a resume by invocation id without opt-in is refused and why, on an
   enclosing workflow's retry, a node that finished with no output after
   sending an event runs again (decisions 2 and 5). `compile`
   fails with an `IllegalStateException` naming the member when an ADK
   release moved one, and a missing registry entry fails the node's run.
   `AdkSeamsTest` pins that the members resolve and that a child run
   reports the right run id, branch, routes and output. It tests
   `NodeAttempts.check()` and `ChildRuns.check()` failing with ADK's
   classes loaded anew and one member renamed
   (`isDelegatedToANode` for `ChildRuns`); it does not test the
   missing-entry path. Both classes resolve through one resolver
   (`AdkMembers`), which checks every method's parameter and return types
   (`startChild` a `Maybe`, `outputEmitted()` and `isDelegatedToANode()`
   a `boolean`, `markOutputEmitted()` `void`, `nextChildRunId` a `String`,
   `childRuns()` a `ConcurrentMap`, `shouldRetry` a `boolean`, `delayFor`
   a `Duration`) and every field's declared type (`FunctionNode.body` a
   `NodeBody`, `SharedChildRun.result` a `SingleSubject`,
   `childRunCounts` and `childRuns` `ConcurrentMap`s,
   `attemptCount` an `int`, `outputState` an `AtomicReference`,
   `NO_OUTPUT` the private nested `NodeExecutionState.OutputState`), and
   makes each member accessible as it resolves it, so a changed type or a
   refused access fails `check()` naming that member. This is
   reflection, not a fork (design
   principle 4); an upstream request for a public seam is drafted, and the
   reflection goes when ADK has one. Re-check it on every ADK bump
   (ADR 0002).

   **Public alternatives.** The [Java](../upstream/adk-java-child-run-seams.md)
   and [Python](../upstream/adk-python-child-run-seams.md) proposals are
   drafts against upstream `main`, not APIs we build against. The first two
   changes stand alone:

   - Use ADK's own decision and capped delay before jitter. Copying the
     formula from getters drifts; setting jitter to zero changes the cap;
     a fake random source couples the caller to how ADK draws it. Python
     upstream already exposes `should_retry` and `get_retry_delay`.
   - Return a snapshot of the child outcome, not its mutable context. A
     session event scan depends on write order, a plugin needs registration
     by every app, and wrapping the child changes input validation and
     dispatch. The design intent is to preserve absent routes versus an
     empty selection and have failure take precedence over a request for
     input. A caller can name the run by number before it starts and reuse
     that number on replay. Reserving the next ID instead would pick from
     counters that can restart on resume. Only output an event carried
     survives a failure; only the failing call's unpublished delegation can be freed.
     Waits follow the existing call. Returning a wait instead would let the
     caller keep running: even if its output were held, a delegate or a
     route could still publish and run a successor before replay.

   These do not replace the whole bridge. Running a copy with retries off
   restarts the attempt count and loses the previous attempt's child state.
   A single-attempt API must preserve both and, in Python, rewind dynamic
   counters on child failure and wait for queued events before retrying.
   Concurrent terminals need candidate outputs and an explicit adoption
   step; serial delegation changes event order and which failure wins.
   Reporting a wait without unwinding the caller needs its own replay and
   output contract; decision 8 describes the one used by compiled nodes.

8. **Pass-through `RequestInput` (slice 6).** Opt in by naming function
   nodes with `PetriWorkflow.builder(workflow).interruptible("ask")`, or pass
   the names with the budgets to `WorkflowCompiler.compile`. An ADK node
   root or a compiled child of a native workflow can wait, with app-level
   ADK resumability disabled. Nodes that rerun on resume and agent nodes
   came with decision 9. An undeclared node asking for input fails the turn.
   A confirmation node puts its workflow in this mode without opting in, so
   the output rules below hold for it too.

   - ADK sends the request as a long-running function call. The node
     releases its idle token and any concurrency permit; `wf/N/parking`
     stages the wait, `Wf_Park_N` puts it on `wf/N/parked`, and other
     branches still run. A second trigger for the same node is deferred
     rather than overtaking its wait. When all runnable work is done,
     `Wf_EndTurnWaiting_N` releases the turn permit and parks the origin
     (invocation and workflow node path) with the run-number counters and
     latest values needed by joins. Partial joins, deferred triggers and
     terminal candidates rest in the net. No live ADK context is retained.
   - A matching `Wf_Resume` takes the waiting latch and the permit, without
     spending or refunding a credit. It gets ADK's recovered child runs once;
     ADK caches the history scan on the current node execution state. Each
     wait looks up answers by child run id, not in a flattened map of
     response ids. ADK validates and accumulates the replies, including a
     null answer. A wait with its full group proceeds with the reply, or
     its recorded route, on the original branch without running its body
     again. Misses park again, and deferred triggers are restored before
     the scan opens graph dispatch. The run numbers are carried forward
     so a later visit to the same node has a new id. No already finished
     node is replayed to reconstruct the join or terminal state.
   - A waiting workflow must not advertise a terminal candidate as its
     own output: ADK can otherwise replay it instead of reentering the
     node on the answer. In opt-in graphs, terminal events retain their
     own output and path; a successful nonempty finish lets ADK emit the
     selected output on the workflow's path. A waiting end emits no
     workflow output. A by-id resume of the live net's last successful
     empty completion is a quiet no-op if ADK calls the node; ADK can
     still replay a recorded nonempty root output itself (decision 5).
   - A resume that matches neither the live wait nor the last successful
     empty completion is refused, not replayed. `Wf_EndTurnUnclaimed`
     returns the permit without starting graph work.
     A wrong-origin resume must not remove the waiting continuation. A
     disposed unclaimed resume also leaves it alone. A disposed claimed
     resume aborts either at `Wf_AbortResume` before graph dispatch, or at
     `Wf_AbortTurn` after dispatch; the stale drops drain what it leaves.
     `Wf_DiscardWaiting` takes the latch only for a queued fresh input;
     the new turn starts after the stale drops and budget refunds finish.
     Failure, session close and runner discard do not make a continuation
     recoverable from session history.
   - `WorkflowResumes` uses `AdkMembers` for `NodeExecutionState`'s child
     run counters, pending interrupt registration and `recoveredChildren`,
     and the recovered child's answers and routes. The compiler checks
     the seams only for an opt-in graph. See ADR 0002 for the upgrade
     checklist. `PetriWorkflowResumeTest` exercises these seams through a
     stock `Runner`, including stale replies, disposal before and after
     dispatch and an empty completion. `WorkflowResumeTopologyTest` checks the same run
     topology with the turn model at `k=2`, including scan, wait, resume
     and abort paths; token values and ADK event ordering are integration
     test obligations, not solver claims.

9. **Agent nodes and nodes that rerun on resume (slice 7).** The compiler
   admits an `LlmAgent` that runs as `SINGLE_TURN` and a `FunctionNode`
   with `rerunOnResume`, so a body may run children with `ctx.runNode`.
   Either may be named in `interruptible`. A function node that requires
   confirmation is interruptible without being named; the compiler finds
   it through the public builder, which refuses exactly such a node a
   `rerunOnResume` of false. ADK has no public way to see that an agent's
   tool asks for confirmation, so such an agent must be named, where the
   Python port finds it.

   - **When a parked node runs again.** `Wf_Match_N` sends a node that
     reruns on resume to `wf/N/resume` once any of its answers is
     recorded, in this turn or an earlier one, whether or not the resume
     brought it something new. That is ADK's own rule
     (`ResumeScan.intercept`, probe P6), so a sibling's answer can run the
     node again. With every answer in, ADK replays a route the node recorded
     before it asked instead, and the resumed run sends that on. With no
     answer recorded it parks again. A pass-through
     node still waits for its whole group (decision 8).
   - **The resumed run.** `Wf_N_ResumeRun` (the Python port's name) takes
     the parked run, the node's idle token and any concurrency permit, and
     has the outcomes of `Wf_N_Run`: it sends on, asks again and parks,
     fails, is cancelled, or enters the retry loop, with its attempts
     counted from 1. The parked token carries the original trigger and run
     id. ADK looks up what that run id recorded and hands the child its
     answers, on each retry too; the net decides only when it runs. Under
     a concurrency cap it waits for the deliveries in progress, as a first
     run does.
   - **Proof.** `TurnModel` treats `Wf_N_ResumeRun` as a run, its outcomes
     derived from the graph. `WorkflowResumeTopologyTest` proves the turn
     claims at `k=2` on 18 more shapes: alone, routed, retried, retried under a cap,
     on a budgeted cycle, under a cap beside a pass-through answer that
     feeds a join or a budgeted edge, and feeding a join, a budgeted edge or
     one node twice, or as a terminal that runs twice, the last
     group with and without a cap. It requires a
     violating witness for each new rule on those shapes, and that every
     outcome a first run has on any probe shape is among a resumed run's. libpetri tells places
     apart by name and token type, the verifier by name alone. A net with
     two types for one place name is therefore refused at compile time
     (`oneTypePerName`): its proofs would not be about the net that runs.
   - **Known difference: silent ends.** ADK reads a node's progress from its
     events. Natively a rerunning node that ended with no output and no
     route runs again at each later resume of its turn, unless its own last
     event since the answer shows it finished. It has none if the body
     returned nothing, even if a child sent one, and a function call or
     response does not count, as after an agent's tool that skips the
     summary. The marking knows that the node ended, and the net does not
     run it again
     (`a_run_that_ended_silently_is_not_run_again_by_a_later_answer_as_it_is_natively`,
     `an_agent_that_ended_on_a_tool_response_is_not_run_again_as_it_is_natively`).
   - **Known difference: a failed resume.** Natively the client can send the
     same answer again after the resumed run failed, and the node reruns.
     Compiled, a failure ends the turn and its wait (decision 8), so the
     second answer is refused and the user starts afresh
     (`a_resumed_run_that_fails_ends_its_wait_where_natively_the_answer_can_be_sent_again`).
     An agent has no retry in the net, so one failed model call on a resume
     is enough. Keeping the wait would be a change of topology.
   - **Agents.** An agent with its own retry policy is refused: `LlmAgent`
     has no `toBuilder()`, so the net cannot run a copy without the
     policy, and retries left with ADK would be a loop no proof sees. An
     instruction template that reads session state is refused unless the
     caller passes `StateReads.LEGACY_READ`; an instruction provider's
     code cannot be checked. `PetriWorkflowAgentParityTest` and
     `PetriWorkflowRerunTest` compare both kinds of node with native runs.

## Roadmap (later slices)

1. ~~Routes and back edges with `back_edge_budget` (ADR 0007)~~ (slice 3,
   decision 5). Left: an exact status-based join model (lifts the refusals
   of routed edges into a join and of joins whose arrival may come again
   other than once for each of their runs, and the conservative
   cases of decision 5), Python's `multi_route='first'`, the route-coverage
   lint, and Python's `_check_cycles` gap (decision 5).
2. ~~`JoinNode` and `maxConcurrency`~~ (slice 2, decision 5).
3. ~~Retries~~ (slice 4, decision 5): in the net, as in Python. Left: the
   workflow's own retry policy, which needs a replay of the nodes that
   finished, and its timeout, which needs a turn timed as the native one.
   Dropping a disposed turn's pending retry came with the abort family
   (slice 5, item 4).
4. ~~The abort family~~ (slice 5, decision 4): `Wf_AbortTurn`,
   `Wf_DropAbort`, `Wf_DropStale_*`, `Wf_N_HandBack_*` and
   `Wf_N_DropRetry_*`, so an accepted abort drops a pending retry without
   waiting out the backoff or starting another attempt. A close still drains
   cleanup or serves a live turn to its end (decision 2).
5. ~~`requestInput` park and resume~~ (slice 6, decision 8). Pass-through
   function nodes and the last empty completion on a live runner.
6. ~~Agent nodes (`LlmAgent` single turn) and rerun-on-resume nodes~~
   (slice 7, decision 9).
7. Registry parity with Python: shared registries with a key scope, an idle
   sweep, a hold while a turn runs, close on collection, and the rest of the
   turn helpers shared with `PetriAgent` (the abort signalling is shared
   since slice 5, `TurnSignals`; the turn gate and the failure handling are
   not).
8. `PetriAgent` as a node.
9. A net IR in main code (a `NetSpec` equivalent with a fingerprint) and
   `NetGraph`/DOT.
10. YAML blueprints (ADR 0008): started, [ADR 0015](0015-java-blueprints.md),
    with a shared fixture under `spec/`.
11. Blueprint proofs (started with item 10) and the CLI.
12. The dev-UI graph (ADR 0009).
13. One coherent README, java/README and guarantees rework.

## Consequences

- `Wf_AbortTurn` ends an active disposed turn without an end marker
  (slice 5, `PetriWorkflowAbortTest`). When a running node is cancelled, the next
  turn can answer with the session's events equal to native's for the same
  dispose. A dispose that races the turn's own end admits the next turn only once
  `Wf_DropAbort` has taken the abort; an abort with an input queued and no
  turn active ends that turn right after it starts, before any node runs;
  an abort on an idle net is dropped (`Wf_DropAbort`); the abort's action cancels the runs in flight
  itself, not only through ADK's cancel; and a node named like a drop keeps
  its run. `PetriWorkflowRetryClockTest` pins the dropped retry and the
  close after a dispose.
- A node's retry policy and timeout give the native events and outcome
  (`PetriWorkflowRetryParityTest`: a retry, out of attempts, a failure the
  policy does not name, timeouts, retried terminals and join
  predecessors, retried nodes on a cycle, a sibling's failure cancelling a
  backoff, terminals running at the same time), except for known
  difference 1 (a rejected input's error events), which it pins. The
  backoff's timing is pinned on a virtual clock
  (`PetriWorkflowRetryClockTest`). The workflow's own retry policy and
  timeout are refused.
- A compiled linear workflow gives the native `Workflow`'s events turn for
  turn: authors, node paths, `outputFor`, outputs, error events (except on
  a rejected input, on the finished turn's resume and on an enclosing
  retry's node that sent an event and left no output, decision 5) and the
  failure.
  `PetriWorkflowParityTest` compares them over two turns of one session,
  after a failed turn, after a node with no output, for a compiled
  workflow run as a child on a null input, and under an enclosing
  workflow's retry
  (`an_enclosing_workflows_retry_runs_the_child_again_as_natively`; a
  node that sent an event and left no output runs again there,
  `on_an_enclosing_retry_a_node_without_output_runs_again`). It also
  resumes by invocation id: a finished turn that recorded an output
  writes the one extra output event
  (`resuming_a_finished_turn_by_id_writes_one_more_output_event`); a
  failed turn's resume is refused, where the native one replays the node
  that left no output, and the session's next turn then runs the whole
  workflow (`resuming_a_failed_turn_by_id_is_refused`); so is the resume
  of a finished turn with no output, where natively it writes nothing
  (`resuming_a_finished_turn_without_output_by_id_is_refused`), and of a
  turn whose events sit only at the workflow's own path
  (`resuming_a_turn_with_events_only_at_the_workflows_path_is_refused`).
  Those refusals describe the default graph. Opt-in graphs serve the live
  resume paths of decision 8; a resumable app is still refused. `NetNodeBaseTest`
  pins the turn mechanics with a bare net: a disposed turn's successor
  waits for the net's end; a failing transition fails its turn and
  discards the runner, and the turn waiting behind it runs on a fresh one;
  a failure between turns still discards the net; a failure fails the
  turn open when it comes, and `close()` waits for the discarded net to
  stop; a turn waiting behind a `close(key)` fails and starts no net, also
  when a transition fails during the close, and when the close comes after
  a failure's discard but before the waiting turn reruns (that last one also
  runs on one carrier thread, a second surefire execution, where the race
  between a failure and the open turn's own end always resolves one way); an input the runner refuses
  fails the turn at once.
- A compiled route-free DAG gives the native events too, branches
  included: `PetriWorkflowDagParityTest` compares START's fan-out into a
  join over two turns, a join on a nested fan-out (it runs on `a@1`), a
  join with an arrival from START, a fan-out to a node and a join (branches
  and the join's key order), `maxConcurrency(2)` (two nodes at once),
  `maxConcurrency(1)` (one node at a time, in the native order, event for
  event), both orders of a ready join and a failing sibling competing for
  the only permit (also when the join feeds the sibling and with each edge
  budgeted in turn), and a node that fails while its
  sibling blocks (both runtimes fail the turn at once, the sibling is
  interrupted and writes nothing, and the next turn answers).
- Routes, several terminals and cycles give the native events too:
  `PetriWorkflowRouteParityTest` compares a router over each route,
  DEFAULT for an unknown route and for none, and a selection of two routes
  into two terminals (ADK's error, count included, after both ran); three
  terminal outputs; a selection that fires no edge; an unconditional edge
  beside routed ones; a route with no output and a routed `Event`; flag
  and number routes and a replaced selection; two matched edges into one
  terminal (run twice, the latest output the workflow's); fan-in to a
  function node; an unbudgeted loop that exits and a budgeted one (event
  for event, in order); a loop past its budget (the typed error, its text,
  the error event at the workflow's path, and the next turn budgeted
  afresh, a second turn looping within it); an exhausted budget that
  cancels the runs in flight; a loop with no terminal; a join on a cycle
  (P6); a join that takes a predecessor's earlier output when its rerun
  has none, per turn; a terminal with no output after one that answered,
  and a terminal rerun with no output that still counts toward a conflict;
  a loop through a fan-out with two terminal outputs (P7); and two back
  edges into one node under `maxConcurrency(1)` (P9).
- The session reuses its net across turns. At rest it can retain remaining
  and spent credits; the next fresh input restores the allowance before
  it runs.
- ADK's javadoc advises implementing `Node` rather than extending
  `BaseNode`. If `BaseNode` closes to us, `NetNodeBase` implements `Node`;
  `NodeRunner` adapts any node the same way.

## Benchmarks

`WorkflowTurnBench` (hand-run JMH, `src/test/java/org/libpetri/adk/bench`)
runs a workflow as the root of an `App` under the stock `Runner`,
natively and compiled: each operation opens a session, runs one or ten
turns and ends the session. The first table is the tracer slice's run of
the linear two-node workflow: 2 forks of 5 x 2 s, `-prof gc`, ADK 2.0.0,
on the revision committed. One fork of the compiled ten-turn case sat at 1
to 2.5 ms while the machine was busy, so that row is a rerun with 3 forks,
whose 15 iterations all fell between 626 and 709 µs.

| Operation | native `Workflow` | `PetriWorkflow` |
|---|---|---|
| one-turn session | 40.9 ± 1.3 µs, 59.6 KB | 118 ± 11 µs, 180.4 KB |
| ten-turn session | 437 ± 12 µs, 743.2 KB | 655 ± 27 µs, 989.8 KB |
| each later turn (difference / 9) | about 44 µs, 76 KB | about 60 µs, 90 KB |
| GC time per 2 s iteration, one-turn / ten-turn | 5.4 / 5.2 ms | 102 / 55 ms |

A later compiled turn costs about 16 µs (35%) and 14 KB (18%) more than a
native one; the stage timing below the slice-2 table shows where the time
goes (thread hand-offs, not firings). That 16 µs is a difference
of differences, and the error bars spread it from about 10 to 21 µs. The
one-turn gap, 77 µs and 121 KB, holds that per-turn cost plus the
session's net: its start, its failure watch, and its teardown, which waits
for the orchestrator thread to exit; about 62 µs of it once a session, a
point estimate that the error bars (118 ± 11 against 40.9 ± 1.3, less the
later-turn cost) spread from about 44 to 80 µs. A first cut of the
session-end mark scanned every watch on each `close(key)`, and this bench
showed it: one-turn sessions at 180 to 300 µs, ten-turn sessions unchanged,
so the cost was per session. The mark now sits on one map entry per
session. The compiled runs spend about 19 times (one-turn) and 10 times
(ten-turn) the native GC time at about the same allocation rate, which
points at objects that outlive a young collection, the session's net and
its executor state; the slice does not trace it further. Both runtimes stay
far below a model call (hundreds of milliseconds).

Slice 2 adds a `diamond` shape (START fans out to two function nodes, a
`JoinNode` joins them, a function node reads the join) and runs every node
through `ChildRuns`' reflective seam. Its first run (3 forks of 5 x 2 s,
`-prof gc`) had a machine under other load (load average 7.6 to 9.9), so
only its allocations are kept, which do not depend on load:

| Allocation per operation | native `Workflow` | `PetriWorkflow` |
|---|---|---|
| linear, one-turn session | 58.1 ± 0.1 KB | 179.8 ± 0.2 KB |
| linear, ten-turn session | 723.5 ± 3.9 KB | 982.0 ± 3.1 KB |
| linear, each later turn (difference / 9) | about 74 KB | about 89 KB |
| diamond, one-turn session | 87.7 ± 0.2 KB | 275.8 ± 2.1 KB |
| diamond, ten-turn session | 1107.4 ± 2.1 KB | 1532.4 ± 16.0 KB |
| diamond, each later turn (difference / 9) | about 113 KB | about 140 KB |

The compiled linear rows are within 1% of the tracer's (180.4 and
989.8 KB). Native moved about 2.6% between the runs (59.6 and 743.2 KB
then), so a per-turn change of about 1 KB is within run-to-run variation,
and the reflective seam costs no measurable allocation. A later
diamond turn allocates about 26 KB (23%) more than a native one, against
15 KB (21%) on the linear shape: the extra is the two more node runs and
the join's arrivals, at about the linear rate per node.

This table was measured before the resume refusal's check (decision 2),
which makes one pass over the session's events per turn, linear in the
session's length. ADK makes the same pass each turn already: the turn's
first child run builds its recovered children with `ResumeScan.scan`, which
walks every event under the same invocation filter. So the check adds a
constant factor to a cost the native run pays, and keeps no state that
grows (its verdicts are weakly keyed, one entry per Runner call).

The timing rerun, on the committed revision with the check (`fcc0141`), ran
on a quiet machine: the 1-minute load average was 1.1 when it started, and
the run waited until it had stayed below 1.0 for five minutes; by its end
the load had risen to 3.3. It used 3 forks of 5 x 2 s, `-prof gc`. Every
error bar is within 5% of its score:

| Operation | native `Workflow` | `PetriWorkflow` |
|---|---|---|
| linear, one-turn session | 39.6 ± 0.8 µs, 58.2 KB | 122.4 ± 9.4 µs, 180.2 KB |
| linear, ten-turn session | 432.2 ± 4.5 µs, 726.2 KB | 695.9 ± 31.4 µs, 989.1 KB |
| linear, each later turn (difference / 9) | about 44 µs | about 64 µs |
| diamond, one-turn session | 59.2 ± 1.0 µs, 87.5 KB | 166.5 ± 5.4 µs, 276.0 KB |
| diamond, ten-turn session | 653.8 ± 8.1 µs, 1110.5 KB | 930.8 ± 29.6 µs, 1530.2 KB |
| diamond, each later turn (difference / 9) | about 66 µs | about 85 µs |
| GC time per 2 s iteration, one-turn / ten-turn | 5.1 to 5.7 / 5.1 ms | 110 / 57 to 59 ms |

A later compiled turn costs about 20 µs more than a native one on both
shapes (45% on linear, 29% on diamond), where the tracer measured 16 µs;
the difference is within the spread of the error bars. The allocations
match the first slice-2 run within 1%: linear ten-turn 989.1 against
982.0 KB, diamond 1530.2 against 1532.4 KB. So the check's pass over the
session's events costs no measurable allocation or time at ten turns. The
one-turn gap, 83 µs on linear and 107 µs on diamond, is the session's net
start and teardown as before, and the GC pattern is the tracer's.

Where a later turn's time goes was measured by stamping each stage of a
linear turn (scratch instrumentation, not committed: `System.nanoTime()`
at each stage's first reach, with its thread), averaged over 27,000 turns
(turns 2 to 10 of ten-turn sessions), native and compiled, twice. That
machine was under other load (load average 3.4 to 4.7), so each step is a
few µs slower than on the quiet run, but the shape repeated within about
3 µs. The firings are not the cost: from `Wf_Start` to the first node's
run firing takes about 2 µs, and from the end transition to the turn's
end marker, the settle and the hand to ADK's scheduler about 2 µs. The
cost is the thread hand-offs, each about 4 to 6 µs (a park and an
unpark):

- the input: the caller's thread injects, and the orchestrator thread
  wakes to fire `Wf_Start` (about 4 µs);
- each node's result: ADK's child run ends on an RxJava worker, and the
  orchestrator thread wakes to fire the next transition (about 6 µs, once
  per node in sequence). Natively ADK's scheduler goes straight from one
  node to the next, so between the two node bodies the compiled turn
  takes about 21 µs against 15 to 16 µs;
- the end: the net ends the turn on the orchestrator thread, and the
  result moves to the invocation's scheduler (`observeOn`, about 4 µs),
  since ADK's continuation must not run on the net's thread.

With two nodes that is four hand-offs, about 20 µs, which is the measured
gap. The time from a node's run firing to its body (about 9.5 µs, ADK's
`runChild` and its own hop to a worker) and from a body to its result
(about 7 µs) is ADK's and matches the native path. A platform thread as
the orchestrator (`Executors.newCachedThreadPool()`) instead of a virtual
one gave the same times, so the cost is the wake-up, not the thread kind.
The turn's release on a thread of its own runs alongside ADK's tail and is
off the turn's path. The per-node hand-off would show as about 6 µs more
per node in sequence; the diamond's two nodes in parallel hand off at the
same time, so their cost overlaps.

Against a model call of hundreds of milliseconds the hand-offs do not
matter, so the default stays. The executor is the caller's to choose:
`PetriWorkflow.Builder.executorFactory` takes a `PetriRunner.ExecutorFactory`
(default `bitmap()`), so an application that needs fewer hand-offs can
supply a libpetri executor that fires differently
(`a_supplied_executor_factory_runs_each_sessions_net` runs one on
`precompiled()`).

Slice 5 (aborts and join delivery) was measured against `b319ed9` with
`WorkflowTurnBench -p runtime=compiled -f 1 -wi 3 -w 500ms -i 3 -r 500ms -prof gc`.
Each operation opens a session, runs the turns and closes it. The two
revisions ran back to back. These are short samples, not steady-state
estimates: the time error bars exceeded the scores, and allocations were
still falling during measurement.

| Mean allocation per compiled session | before | after |
|---|---|---|
| linear, one turn | 216 kB | 289 kB |
| linear, ten turns | 1092 kB | 1204 kB |
| diamond, one turn | 316 kB | 534 kB |
| diamond, ten turns | 1696 kB | 2135 kB |

Both shapes paid more even on the first turn. A session builds and binds
its larger net once; the diamond also runs the new join bookkeeping.
The benchmark does not isolate those costs, exercise an abort or run the
verification model. No latency or per-firing cost is inferred from it.

