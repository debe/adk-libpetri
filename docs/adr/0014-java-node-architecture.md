# ADR 0014: Java node architecture, a compiled linear Workflow first

- **Status:** Accepted (tracer slice)
- **Date:** 2026-12-15
- **Scope:** Java, unreleased, on google-adk 2.0.0
  ([ADR 0013](0013-adk-java-2.0.md)) and libpetri 11.1.0. Adds
  `runner/NetNodeBase` and the package `workflow/` (`WorkflowCompiler`,
  `CompiledWorkflow`, `PetriWorkflow`), all `@Experimental`. Python is
  unchanged. `PetriAgent`'s public API and turn semantics are unchanged.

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

Every ADK 2.0 seam the slice uses is public: `BaseNode`'s 8-argument
constructor, `Node.runNode`, `Context.runNode` with `RunNodeConfig`,
`Context.eventAuthor`, `DynamicNodeFailedException`,
`NodeRunner.isWaitSignal`, `Workflow.edges()` and the `Edge` record,
`Start.INSTANCE`, `Node.requiresAllPredecessors()`, `Workflow.maxConcurrency()`,
`NodeConfig`, `InvocationContext.scheduler()`/`isResumable()`,
`Context.resumeInputs()` and `App.Builder.rootNode`. No private ADK member is read. The behaviour relied
on is pinned one seam at a time by `AdkSeamsTest`, with a bare custom node and
no net:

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
   Two cases are refused at the turn (`UnsupportedOperationException`),
   since the net does not take part in ADK's resume protocol yet: an app
   with a `ResumabilityConfig`, and a rerun with resume inputs (answering
   an earlier turn's input request, which ADK 2.0 allows for a node root on
   any app). A resume by invocation id
   (`Runner.runAsync(userId, sessionId, invocationId, null, runConfig,
   null)`), which ADK 2.0 also allows for a node root on any app, is not
   refused: for a failed turn ADK reruns the net, replays the nodes that
   had finished instead of running them again, and the events match the
   native resume; for a finished turn see decision 5.
3. **Thread boundary.** Transition actions run on the caller's orchestrator
   executor. A run action subscribes to `ctx.runNode(...)` and returns a
   `CompletionStage`; it never blocks, and it writes its outputs before
   completing. Function nodes run on the invocation's scheduler, as in a
   native run; a `Runner` built with an inline scheduler runs them on the
   orchestrator thread instead.
4. **Names shared with Python**, so compiled-workflow fixtures can be shared
   later: `wf/N/trigger`, `wf/N/idle`, `wf/N/terminalOutput`,
   `wf/turnActive`, `wf/failed`, `wf/quiet`, `Wf_Start`, `Wf_N_Run`,
   `Wf_EndTurnOutput_N`, `Wf_EndTurnEmpty`, `Wf_EndTurnFailed`, `userIn`,
   `turnPermit`, `eventOut`, and the net name `Workflow_<name>`. Arcs and
   priorities are `compiler.py`'s. The slice leaves out Python's abort family
   (`Wf_AbortTurn`, `Wf_AbortQueued`, `Wf_DropAbort`, `Wf_DropStale_*`,
   `turnAbort`) and `wf/parked`: a disposed turn drains by itself, because
   ADK cancels the node it was running and the run hands its idle token back.
5. **Slice scope: linear graphs.** START has one successor, every node has at
   most one predecessor and one successor, and every node is a
   `FunctionNode`. Everything else is refused with a
   `WorkflowTranslationException` that names each construct: routes, cycles,
   fan-out, fan-in and joins; node or workflow retries and timeouts;
   `maxConcurrency`; `waitForOutput`; a node that reruns on resume
   (confirmations); agent nodes, nested workflows and other node types; a
   workflow output schema; a workflow that does not rerun on resume. At run
   time a node that asks for input fails the turn
   (`NotInterruptibleException`). The compiler cannot see into a
   `FunctionNode`'s body, so, unlike Python (WF-009, which refuses a state
   read unless `state="legacy_read"`), it does not refuse a node that reads
   session state (`ctx.state()`): design principle 2 (the marking is the
   state) rests on the workflow's author there. Nothing is approximated in
   events, with two exceptions, both pinned by `PetriWorkflowParityTest`.
   An input that a node's port rejects: ADK checks a child's input in its
   caller (`Context.runNode`), before the child runs, through a
   package-private hook, so the error event sits at the workflow's path
   (`wf@1`) instead of the node's (`wf@1/greet@1`); the error and the
   turn's failure match. And a resume of a finished invocation by id:
   natively ADK finds the workflow done and writes nothing; for our node
   root ADK, without calling the node, writes the root's output once more,
   as an event at the workflow's path (`wf@1`, `outputFor` `[wf@1]`), so no
   seam of ours reaches it. The other difference is span shape, since ADK
   traces a `Workflow` root as one `invoke_workflow` span.
6. **Proofs.** `PetriWorkflow.verify(k)` proves the compiled net with Z3 for
   up to `k` inputs, each claim on its own verifier: one turn at a time, the
   permit never doubles, one terminal output, each node serial (its idle
   token bounded by 1), and, with exactly `k` inputs, deadlock freedom and
   one end marker per input. Use `k >= 2`: with one input no second turn
   can overlap the first. On a linear net the terminal-output and serial
   claims follow from the structure; deadlock freedom, one end per input and
   the two turn bounds are the load-bearing ones. `WorkflowCompilerTest`
   breaks one guard at a time (a second idle token, a minted permit, a start
   without the permit, an empty end that does not wait for idle nodes) and
   checks that the claim the guard upholds is violated.

## Roadmap (later slices)

1. Routes (an XOR output per route, `Default`) and back edges with
   `back_edge_budget` (ADR 0007). Needs a child's selected routes, which
   `Context.runNode` does not return, and a terminal node that runs twice in
   one turn needs a second output delegation, which ADK refuses.
2. `JoinNode` and `maxConcurrency`. Concurrent children need explicit run
   ids, never all digits.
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
  a rejected input, decision 5) and the failure. `PetriWorkflowParityTest`
  compares them over two turns of one session, after a failed turn, after
  a node with no output, and for a compiled workflow run as a child on a
  null input. It also resumes by invocation id: a failed turn matches the
  native resume (`resuming_a_failed_turn_by_id_matches_native`), and a
  finished one writes the one extra output event
  (`resuming_a_finished_turn_by_id_writes_one_more_output_event`); a run
  with resume inputs and a resumable app are refused. `NetNodeBaseTest`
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
- The session's net serves every turn and is back at rest after each one.
- ADK's javadoc advises implementing `Node` rather than extending
  `BaseNode`. If `BaseNode` closes to us, `NetNodeBase` implements `Node`;
  `NodeRunner` adapts any node the same way.

## Benchmarks

`WorkflowTurnBench` (hand-run JMH, `src/test/java/org/libpetri/adk/bench`)
runs the linear two-node workflow as the root of an `App` under the stock
`Runner`, natively and compiled: each operation opens a session, runs one or
ten turns and ends the session. 2 forks of 5 x 2 s, `-prof gc`, ADK 2.0.0,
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
native one: the turn gate, the injection, the release on a thread of its
own and the net's firings around each node run. That 16 µs is a difference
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
