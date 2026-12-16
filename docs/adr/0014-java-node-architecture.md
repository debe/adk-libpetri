# ADR 0014: Java node architecture, a compiled linear Workflow first

- **Status:** Accepted (slice 3: routes, several terminals and cycles;
  slice 2 compiled route-free DAGs, the tracer slice linear graphs)
- **Date:** 2026-12-15, updated 2026-12-16 (fan-out, joins,
  `maxConcurrency`, and a reflective read of a child's run, decision 7;
  then routes, several terminals, cycles and back-edge budgets)
- **Scope:** Java, unreleased, on google-adk 2.0.0
  ([ADR 0013](0013-adk-java-2.0.md)) and libpetri 11.1.0. Adds
  `runner/NetNodeBase` and the package `workflow/` (`WorkflowCompiler`,
  `CompiledWorkflow`, `PetriWorkflow`, `WorkflowTranslationException`,
  `LoopBudgetExhaustedException`),
  all `@Experimental`, plus the package-private `TurnScope`, `TurnRuns`
  and `ChildRuns`. Python is unchanged. `PetriAgent`'s public API and turn
  semantics are unchanged.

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
`Route.Default.INSTANCE` and `WorkflowConfigurationException`. Since
slice 2 it also reads non-public ADK members through reflection, to run a
child under a known run id and learn its branch and routes (decision 7):
`NodeExecutionState.nextChildRunId`, `NodeRunner.runChild`,
`NodeExecutionState.childRuns()` and the private field `result` of the
nested class `NodeRunner.SharedChildRun`; since slice 3 also the private
`NodeExecutionState.outputState` and `NO_OUTPUT`, so that terminal runs
can take turns at the caller's output. `runChild` is what
`Context.runNode` calls, with the same checks and events, so the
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
   `eventOut`. The node's `Flowable` emits no item: a terminal node runs
   with `useAsOutput`, so ADK carries the output on that node's own event.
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
   it. A turn that waits for the discard runs on the session's next
   runner, queued behind any turn that reached that runner first, unless a
   session-end hook (`close(key)`) ended the session meanwhile: the hook
   marks the session's latest watch closed (one map entry per session, so
   a close stays constant-time), and a rerun checks the mark and gets its
   runner under one lock, so it either fails as on a closed session or
   installs a runner the hook then ends. A subclass's net must not fire
   before its first input: its failures are watched from when `newRunner`
   returns. `PetriWorkflow`'s net fires nothing before `Wf_Start` takes an
   input. A turn waiting at the gate when `close(key)` closes
   the session fails, and starts no net.
   Three cases are refused at the turn (`UnsupportedOperationException`),
   since the net does not take part in ADK's resume protocol yet: an app
   with a `ResumabilityConfig`; a rerun with resume inputs (answering an
   earlier turn's input request, which ADK 2.0 allows for a node root on
   any app); and a resume by invocation id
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
   replay differs from its scheduler's, so a resume would not match the
   native one (see decision 5). The session's
   next turn runs as usual. ADK does not call a node root that recorded an
   output to resume a finished turn; see decision 5.
3. **Thread boundary.** Transition actions run on the caller's orchestrator
   executor. A run action subscribes to `ChildRuns.run` (ADK's `runChild`
   under a reserved run id, decision 7) and returns a `CompletionStage`;
   it never blocks, and it writes its outputs before completing. Function
   nodes run on the invocation's scheduler, as in a native run; a `Runner`
   built with an inline scheduler runs them on the orchestrator thread
   instead. A `JoinNode` runs inline on the orchestrator thread: `runChild`
   hops threads only under a node timeout, which the compiler refuses,
   whereas ADK's scheduler starts every node behind
   `completeOn(scheduler)`. libpetri invokes actions inline on the net's
   one orchestrator thread, so runs start one at a time; they settle, fail
   and cancel on whichever thread their child ends on (the orchestrator
   thread itself for a `JoinNode` or under an inline scheduler), and those
   take `TurnRuns`' lock. A run
   subscribes outside that lock, so no foreign code runs under it: a
   sibling's failure on another thread is not held up behind a body run
   inline. With an inline scheduler sibling bodies run one at a time on the
   orchestrator thread either way, as natively. No test pins the choice to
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
   exhausted its budget of K" (ADR 0007). Java adds four things Python has
   no need of: `wf/outputClaim` (decision 5), the conflict ends for three
   or more terminals (`Wf_EndTurnConflict_T1_T2_T3`, so that ADK's error
   carries its count), the again places (`wf/S/trigger/2`, moved on by
   `Wf_Again_wf_S_trigger_2`, decision 5), and `wf/T/newOutput` with
   `Wf_NewOutput_T` (40) for a terminal that may run again (decision 5).
   It has no `Wf_J_Latest_P`: a join whose arrivals could stack is refused
   (decision 5).
   Every bookkeeping place and transition appears only in a graph that
   needs it, so a route-free net with one terminal keeps slice 2's arcs.
   Arcs and priorities are `compiler.py`'s, with these differences. Java's
   `Wf_Start` inhibits the pending join-arrival places where Python's
   resets them. Python resets them to drop a parked run's arrivals; Java
   has no parked run and no abort family, and every Java turn end already
   resets them, so a stale arrival never meets `Wf_Start`. Java's turn ends
   differ for several terminals: Python's `Wf_EndTurnOutput_T` resets the
   other terminals' outputs and its conflict end puts a token on
   `wf/terminalConflict`, where Java's `Wf_EndTurnOutput_T` is inhibited by
   the other terminals' outputs and each conflict end takes the outputs of
   one subset, inhibited by the rest, so ADK's error gets its count; Java's
   `Wf_Start` also inhibits the terminal outputs, which every end clears. As in Python, a
   join's arrivals are pending rather than work: they do not hold a turn
   open, and every turn end clears them, since once every node is idle an
   arrival still waiting for its siblings (one whose sibling run ADK
   cancelled) can never be joined. `verify` proves that no join arrival
   stacks (`wf/J/from/P` bounded by 1, decision 6): a join that compiles
   takes each arrival before the next one can come (decision 5). The slice
   leaves out Python's abort family (`Wf_AbortTurn`, `Wf_AbortQueued`,
   `Wf_DropAbort`, `Wf_DropStale_*`, `turnAbort`) and `wf/parked`: a
   disposed turn drains by itself, because ADK cancels the node runs in
   flight, and each run hands its idle token back. A DAG turn can have
   several runs in flight; its first failure cancels all of them
   (`TurnRuns`). Each turn gets a new `TurnRuns`, which each of its runs
   keeps, so a callback that outlives its turn cannot cancel or fail the
   next one (`TurnRunsTest`).
5. **Slice scope: graphs with routes, several terminals and cycles**
   (slice 3; slice 2 compiled route-free DAGs with one terminal, the tracer
   linear graphs). Every node is a `FunctionNode` or a `JoinNode`. Fan-out
   and fan-in (through a `JoinNode`, or into a function node, which runs
   once per arrival as natively), routed edges, up to 8 terminal nodes,
   cycles, with or without a caller's back-edge budget
   (`PetriWorkflow.Builder.backEdgeBudget(from, to, k)`, or
   `WorkflowCompiler.compile(workflow, budgets)`, ADR 0007), and
   `Workflow.maxConcurrency`. ADK's scheduler is matched as follows:
   successors in edge order, each of several on its own sub-branch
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

   *Terminals.* Every terminal run uses `useAsOutput`, as natively
   (`Scheduler.java:239`); a terminal's latest output is its output, as
   ADK's scheduler keeps a node's latest output (`Scheduler.java:362`: a
   run with no output leaves the earlier one). A terminal that runs once a
   turn resets `wf/T/terminalOutput` as it runs; one that may run again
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
   claim. So when a terminal may run more than once a turn, or there are
   several, terminal runs take turns at a net-wide `wf/outputClaim` token,
   and `ChildRuns` clears the caller's output state before each such run
   claims (decision 7). A run that ends with no output puts the earlier
   output back (ADK keeps such a delegation, with no value, and releases
   one only when the child fails), as a native workflow keeps a terminal's
   latest output.
   Terminal runs are therefore serialized, where natively two terminals
   may overlap; event order between concurrent branches is not fixed
   natively either. A graph with no terminal compiles, and its turns end
   with no output.

   *Cycles.* The back edges of a depth-first walk from START, in edge
   order, plus every budgeted edge, are left out of the topological order
   (Kahn's, over the rest). A re-run takes ADK's next run id (`a@2`), as
   natively. A budgeted edge A->B routes into `wf/edge/A->B`;
   `Wf_Edge_A_B` moves the token on while `wf/budget/A->B` lasts, and
   `Wf_Edge_A_B_Exhausted` fails the turn with
   `LoopBudgetExhaustedException` ("back edge A->B exhausted its budget
   of K") at the workflow's path, cancelling the runs in flight as any
   failure does. `Wf_Start` resets and seeds the K
   tokens (structurally one: libpetri models an N-permit seed as one
   token), every end resets them. A cycle no budget bounds compiles, as in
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

   Refused with a `WorkflowTranslationException` that names each
   construct: a routed edge into a `JoinNode` (natively a predecessor that
   routes away still counts toward the barrier, and the order of
   completions decides whether the join runs, probe P4; neither Python nor
   a simple net matches it); the join above; more than 10 route labels on
   one node; more than 8 terminals; a budget that names no edge or is below
   1; node or workflow retries and timeouts;
   `waitForOutput`; a node that reruns on resume (confirmations); agent
   nodes, nested workflows and other node types (a custom node that
   requires all predecessors included); a workflow output schema; a
   workflow that does not rerun on resume. At run
   time a node that asks for input fails the turn
   (`NotInterruptibleException`). The compiler cannot see into a
   `FunctionNode`'s body, so, unlike Python (WF-009, which refuses a state
   read unless `state="legacy_read"`), it does not refuse a node that reads
   session state (`ctx.state()`): design principle 2 (the marking is the
   state) rests on the workflow's author there. Nothing is approximated in
   events, with three exceptions, all pinned by `PetriWorkflowParityTest`.
   An input that a node's port rejects: ADK checks a child's input in its
   caller (`runChild`), before the child runs, through a package-private
   hook, so the error event sits at the workflow's path (`wf@1`) instead of
   the node's (`wf@1/greet@1`); the error and the turn's failure match. A
   resume by id of a finished invocation that recorded an output: natively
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
   A resume by invocation id of an invocation in which the node already
   ran is refused (decision 2), because it would differ: ADK's scheduler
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
   (`resuming_a_finished_turn_without_output_by_id_is_refused`). Matching
   ADK's replay would need more of its internals (`recoveredChildren`, `RecoveredNode`,
   `ResumeScan.intercept`, `replayContext`) or a public non-dynamic child
   seam upstream, so the resume waits for the net to take part in ADK's
   resume protocol (roadmap 4). This predates slice 2 (the tracer's
   `ctx.runNode` took the same path).
6. **Proofs.** `PetriWorkflow.verify(k)` proves the compiled net with Z3 for
   up to `k` inputs, each claim on its own verifier: one turn at a time, the
   permit never doubles, one terminal output (with several terminals, "T
   keeps one output" for each), each node serial (its idle token bounded by
   1), each join arrival single (`wf/J/from/P` bounded by 1: no arrival
   stacks), each back-edge budget
   seeded once ("the budget of A->B is seeded once"), "one terminal run at
   a time" when terminal runs take turns (`wf/outputClaim` bounded by 1),
   with `maxConcurrency` K "the permits never exceed K" (`wf/concurrency`
   bounded by K: no run mints a permit; that each run takes one is the
   net's arcs), and, with exactly `k` inputs, deadlock freedom and one end
   marker per input. Two terminals with an output are a run-time failure
   natively, so no claim says it never happens. On a cycle no budget
   bounds, the safety claims and deadlock freedom hold for every marking a
   turn reaches, but no claim shows that the turn ends
   (`an_unbudgeted_loop_proves_its_safety_and_deadlock_freedom`). Deadlock freedom caught a defect
   in slice 2's first cut, which held a turn open on a join's arrival: a
   run that ADK cancels sends nothing on, so the other arrival stayed, and
   the session's next turn could never start.
   `a_compiled_dag_with_joins_and_a_cap_proves_every_claim` fails on that
   cut. Use `k >= 2`: with one input no second turn can overlap the first.
   The claims are blind to priorities: what a priority orders (a join
   firing before `Wf_EndTurnEmpty` may end the turn) rests on the compiled
   arcs and priorities, which `WorkflowCompilerTest` pins arc by arc, not
   on a proof. Deadlock freedom, one end per input and the two turn bounds
   are the load-bearing claims; in a compiled net, linear or not, the
   terminal-output and serial claims also follow from the structure (each
   run takes its idle token and gives one back, and the terminal run resets
   its output). `WorkflowCompilerTest`
   breaks one guard at a time and checks that the claim the guard upholds
   is violated: on a linear net a second idle token, a minted permit, a
   start without the permit, and an empty end that does not wait for idle
   nodes (`each_claim_catches_the_net_that_breaks_it`); on a capped diamond
   a run that takes no permit but gives one back, which violates "the
   permits never exceed 1" (`each_dag_claim_catches_the_net_that_breaks_it`).
   That test also has `Wf_Start` mint a's arrival at j, so that a's run
   stacks a second, which violates "j takes one arrival from a". This one
   is an injected arrival, a non-vacuity check, not a broken guard: the
   join-arrival claim is guarded twice (`Wf_Start`'s inhibitor on the
   pending arrivals and the turn ends' resets of them), and removing only
   one leaves the claim proven. `WorkflowCompilerRoutesTest` does the same
   for slice 3's claims: a run that mints budget violates "the budget of
   b->a is seeded once", a terminal run that skips the output claim
   violates "one terminal run at a time", and a `Wf_NewOutput_T` that no
   longer replaces the earlier output violates "one terminal output"
   (`each_new_claim_catches_the_net_that_breaks_it`). That last mutant
   (then on the run's reset) proved at first, which showed a gap: a
   selection firing two edges into one node put two tokens on one place,
   which the net's arcs (sets, IO-015) model as one, so no proof saw the
   second run. The again places close it. Since the join refusals of
   decision 5, every join arrival is claimed single, also on a cycle
   ("j takes one arrival from a" on P6's shape).

7. **A reflective read of a child's run** (slice 2, the engineer's call,
   "for the time being"). ADK Java 2.0 has no public API for a child run's
   id, branch or selected routes: `Context.runNode` returns the output
   only, an explicit run id must contain a non-digit, and the child's route
   event goes from the root's sink to the `Runner`, never through the
   caller. Python reads them from `_run_node_internal(return_ctx=True)`.
   The package-private `ChildRuns` resolves, once, through reflection on
   ADK's classes: `NodeExecutionState.nextChildRunId(String)` to reserve the
   run id, as ADK's own handoffs do; `NodeRunner.runChild(Context, Node,
   Object, RunNodeConfig, String)` to run the child under it, through every
   check `Context.runNode` makes; and `NodeExecutionState.childRuns()` with
   the private `NodeRunner.SharedChildRun.result` for the child's `Context`
   once it succeeded (ADK keeps a successful run's entry, so that a later
   call with the same id shares it). From that context the public
   `requireNodeState().selectedRoutes()` and `invocationContext().branch()`
   follow. Since slice 3 a fifth member: the private
   `NodeExecutionState.outputState` (an `AtomicReference`) and its
   `NO_OUTPUT` constant. Before a terminal run that may claim the caller's
   output again, `ChildRuns` sets the caller's output state to `NO_OUTPUT`,
   keeping the earlier one, and puts the earlier one back when the run ends
   with no output (ADK keeps that delegation, with no value: it releases a
   claim only when the child fails); the net runs one such child at a time
   (`wf/outputClaim`). `AdkSeamsTest`'s
   `a_reclaiming_child_run_delegates_again_and_a_plain_claim_is_refused`
   pins the claim, `PetriWorkflowRouteParityTest`'s
   `a_terminal_with_no_output_after_one_that_answered_keeps_the_answer` the
   output kept, as a child node whose successor takes it. The events are those `Context.runNode` gives, and the child is
   a dynamic child to ADK, as one `Context.runNode` starts is, which is
   why a resume by invocation id is refused and why, on an enclosing
   workflow's retry, a node that finished with no output after sending an
   event runs again (decisions 2 and 5). `compile`
   fails with an `IllegalStateException` naming the member when an ADK
   release moved one, and a missing registry entry fails the node's run.
   `AdkSeamsTest` pins that the members resolve and that a child run
   reports the right run id, branch, routes and output. It cannot test
   `check()` failing or the missing-entry path without a broken ADK, and
   `getDeclaredMethod` matches parameter types only, so a changed return
   type of `runChild` would surface only when a run is invoked (as
   `AdkSeamsTest`'s child runs are). This is reflection, not a fork (design
   principle 4); an upstream request for a public seam is drafted, and the
   reflection goes when ADK has one. Re-check it on every ADK bump
   (ADR 0002).

## Roadmap (later slices)

1. ~~Routes and back edges with `back_edge_budget` (ADR 0007)~~ (slice 3,
   decision 5). Left: an exact status-based join model (lifts the refusals
   of routed edges into a join and of joins whose arrival may come again
   other than once for each of their runs, and the conservative
   cases of decision 5), Python's `multi_route='first'`, the route-coverage
   lint, and Python's `_check_cycles` gap (decision 5).
2. ~~`JoinNode` and `maxConcurrency`~~ (slice 2, decision 5).
3. Retries. ADK's child runner already retries a node under its own policy
   inside `Context.runNode`; keep them with ADK and fold them into the run
   for proofs.
4. `requestInput` park and resume, and agent nodes (`LlmAgent` single turn),
   with the abort family.
5. Registry parity with Python: shared registries with a key scope, an idle
   sweep, a hold while a turn runs, close on collection, turn helpers shared
   with `PetriAgent`.
6. `PetriAgent` as a node.
7. A net IR in main code (a `NetSpec` equivalent with a fingerprint) and
   `NetGraph`/DOT.
8. YAML blueprints (ADR 0008), with shared YAML fixtures under `spec/`.
9. Blueprint proofs and the CLI.
10. The dev-UI graph (ADR 0009).
11. One coherent README, java/README and guarantees rework.

## Consequences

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
  A run with resume inputs and a resumable app are refused. `NetNodeBaseTest`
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
  event), and a node that fails while its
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
- The session's net serves every turn and is back at rest after each one.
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
