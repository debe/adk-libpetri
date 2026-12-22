# Compiled workflows (WF)

Python's `from_workflow` and Java's `PetriWorkflow` compile supported ADK 2
graphs into nets whose node transitions run through ADK's own node runner.

The Java port (`PetriWorkflow`, ADR 0014) covers graphs of function nodes,
single-turn agents and `JoinNode`s so far: fan-out and fan-in, routed edges, up to 8 terminal
nodes, cycles with or without a back-edge budget (WF-007), `maxConcurrency`,
a node's retry policy (a loop in the net, as in Python, WF-005) and timeout,
and opt-in `RequestInput`, passed through or answered by a rerun (WF-006).
It refuses an agent with its own retry policy, the workflow's
own retry policy and timeout, more than 8 attempts or a retry delay longer
than a net can time, a routed edge into
a `JoinNode`, a join whose arrival may come
again other than once for each of its runs (ADK Java's barrier is
status-based; the check is conservative), node names that would give two
parts of the net one name (a node `Edge_x` beside a budgeted edge
`x->Run`, or two budgeted edges `a -> b->c` and `a->b -> c`), and
everything else outside that scope (ADR 0014 decision 5). Its terminal runs run at the same time, as
natively, and the net writes the turn's output as ADK's scheduler does.
Of WF-008 it does not prove "at most one terminal node with output": as
natively, two terminals with an output fail the turn at run time (ADK's
`WorkflowConfigurationException`). It has Python's abort family (WF-011)
and its "recovers from an abort" claim (WF-012). Without the interruptible
opt-in, a resume by invocation id of an invocation in which the node already
ran (its session holds the node's events from it) is refused on every
attempt in that call; reruns within one Runner call, such as an enclosing
workflow's retry, are served, given a session service that returns a new
`Session` per fetch (ADR 0014 decision 2). On such a retry a node that
finished with no output after sending an event runs again, where natively
it is replayed (ADR 0014 decision 5). Even with the opt-in, an app with
ADK resumability enabled is refused.
`coverage-matrix.md` lists what each Java test covers.

- **WF-001** A compiled workflow and the native `Workflow` give the same
  final output, event authors and node paths for the same input, checked on
  ADK's own workflow samples (`tests/workflow/adk_samples`). The compiled
  node adds no events of its own on the default path: the terminal node
  runs with `use_as_output`, and a failing node fails the run as it fails
  a `Workflow`. For Java opt-in graphs, terminal events carry candidates
  and ADK emits the workflow's output only at successful completion (WF-006).
- **WF-002** Each node's runs are serialized (a seeded idle token). Run ids
  are per workflow run, and a resumed node keeps its interrupted run's id.
- **WF-003** Unrouted edges fire on every outcome; each route is one XOR
  branch; `DEFAULT_ROUTE` is the no-match branch; a node with routed edges and
  no match reaches a named `unmatched` place.
- **WF-004** A `JoinNode` requires one arrival per predecessor. START's
  arrival goes straight to its slot; other arrivals take a missing-slot
  token under `wf/quiet` when they fill a slot, not when the predecessor
  runs. A join firing consumes its arrivals except those kept for a later
  firing (START or a cyclic join's predecessor it cannot reach again).
  At least one arrival is consumed. Normal and waiting ends require a
  missing slot per join; failure and abort need not wait. In Python,
  competing predecessors share one FIFO, in order of arrival at the join.
  A budgeted edge enqueues only after spending a credit. An arrival can replace
  its predecessor's value while the set is incomplete; further arrivals queue
  once it is ready. Java refuses join shapes that would need replacement.
  Under a Java concurrency cap, new runs wait for edge and join deliveries
  to finish before competing for a permit. Ties follow static first-trigger
  order (DEFAULT last), not a live queue. Routes or repeated triggers can
  change which node runs first compared with ADK.
- **WF-005** The compiler uses ADK's effective static graph in code and both
  YAML forms: children inherit the `Workflow`'s `retry_config` unless they
  declare their own. For an ordinary child, the net retries the same ADK run
  (same path, `ctx.attempt_count` counting up), with ADK's retry decision and
  a timed backoff while the node stays busy. Base safety and route checks
  fold the loop into the run; turn checks use the full loop.
  When a dynamic child's error propagates out of the node, a retry rewinds
  the node's dynamic-child run counters, as ADK's does: the next attempt
  replays the dynamic children the failed one completed. After an error the
  node raises itself (also on catching a child's) they run anew.
  Native nested workflows and parallel workers keep retries with ADK for
  their static children and items, respectively. Nested net nodes also leave
  raised errors to ADK, and transfer-capable agents leave each hop's retries
  to ADK. A nested `PetriWorkflow` without its own policy takes its parent's
  as a nested `Workflow` does: the copy ADK makes with the policy compiles
  anew, so its static children inherit it. A child's final error fails the
  workflow without restarting it. This does not translate event replay or
  rebuild the net when `retry_config` is assigned in place.
  Child `timeout` stays with ADK;
  `from_compiled` does not translate a source root `Workflow`'s timeout.
  Java: ADK Java's children do not inherit the `Workflow`'s policy, and
  the compiler refuses the workflow's own retry policy and timeout. A
  node's own policy compiles to Python's loop (`wf/N/retryI`,
  `wf/N/again`, `Wf_N_Retry`, `Wf_N_BackoffI`, `Wf_N_CancelRetry_*`):
  each attempt is one ADK child run of the node without its policy, its
  timeout kept, under the same run id (same path, `ctx.attemptCount()`
  counting up), with ADK's retry decision (`RetryConfig.shouldRetry`,
  only the node's own failure) and ADK's delay with its draw fixed at 0.5
  (`delayFor`: the middle of the jitter range for a jitter of at most 1).
  The attempts carry a body's own children, which take the next run ids, as
  natively; only a node that reruns on resume can run children
  (`ctx.runNode`). The base safety checks fold retries;
  agreement with the run net is checked at `k=1` and `k=2` on sample
  workflows. Turn checks use the run net with retries intact.
  A rejected input is retried too, silently: an attempt the net retries
  leaves no event, and a turn the rejection fails sends one error event at
  the workflow's path, where natively each rejected attempt sends one at
  the node's path (ADR 0014 decision 5). Each attempt keeps the node's
  timeout, but it does not bound the decoding of the node's input, which
  ADK does in the caller as it starts the child, where natively the
  timeout bounds it (a known difference). When the net takes a disposed
  turn's abort, the abort family hands a pending retry's idle token back
  without waiting out the pending delay or starting the next
  attempt. A session-end close drains the net. It waits for the rest of a
  live turn, including remaining attempts, backoffs and successors, or
  for cleanup if the turn was aborted. A close already draining can refuse
  an abort. Python's nested net nodes,
  parallel workers, transfer-capable agents and `from_compiled` have no
  Java counterpart yet.
- **WF-006** A `RequestInput` parks the node; a waiting turn ends with the
  pending interrupt ids. A resume matches each reply to its waiting child
  run and interrupt id. Pass-through nodes accumulate replies in response
  order and wait for the full group before continuing without a body rerun.
  Java requires the function node or agent to be named in
  `Builder.interruptible` (or in the compiled workflow's interruptible names). It accepts a resume
  only for the matching invocation and workflow node path on the live net.
  It keeps partial joins and terminal candidates and does not run other
  bodies again to recover them. A rejected or unclaimed resume leaves a
  different parked invocation untouched. A resume by id of the latest
  successful empty completion does nothing if the live net still holds
  that completion and ADK calls the node (ADR 0014 decision 8).
  A node with `rerun_on_resume` (`rerunOnResume`; every agent has it) runs
  again instead (`Wf_N_ResumeRun`), under its run id, and must ask again for
  any answers it still needs. In Python a matching batch reruns the node,
  even if it only corrects an earlier answer, and asking again invalidates
  the old answer for that id. In Java each accepted resume reruns the node
  once any of its answers is recorded, new or not, as ADK Java does; with
  every answer in, a route recorded before the question is replayed instead.
  After a resumed run fails, Java refuses the same answer sent again, where
  native ADK reruns the node (ADR 0014 decision 9). A resumed run that fails retries under its effective policy
  (WF-005) as the same run with the same answer, its attempts counting
  from 1 again, as ADK's
  node runner does on a resume. Nodes that interrupt by construction
  (`auth_config`, tools requiring confirmation) are compiled interruptible
  without being named. Java does so for a function node that requires
  confirmation; an agent whose tool asks for one must be named there.
- **WF-007** A budget starts with `K` individual credits. Each traversal
  moves one from remaining to spent; exhaustion fails the run with
  `LoopBudgetExhausted` (`LoopBudgetExhaustedException` in Java). A refund
  reads a queued fresh input and holds the turn permit while returning one
  spent credit. Start waits until none are spent. Start, end and abort
  do not reset either place; resuming does not refill the budget
  (ADR 0007). Java requires budgets and concurrency caps below
  `Integer.MAX_VALUE` so the verifier can test the first excess token.
- **WF-008** Base safety checks cover one turn at a time, no duplicated
  turn permit, at most one retained output per terminal at a time and
  serialized nodes. Python separately checks whether `terminalConflict`
  can be reached. In both ports, ordinary finalization fails if two
  terminals retain output. A waiting end in Python reports its interrupts
  instead and clears those outputs. Unlike native ADK it cannot replay
  them on resume, so the conflict check excludes pre-wait outputs.
  Python also reports route coverage as a lint. These checks use
  the retry-folded net with independent arrivals of up to `k` inputs and
  `k` aborts, and up to `k` resumes when the workflow is interruptible.
  Python defaults to `k=2`.
- **WF-012** Turn claims use the unfolded run net. The model separates
  turn-scoped places and firings by epoch, splits in-flight actions and
  sends `k` inputs with a client that waits for the previous answer or
  taken abort. Observers detect a dirty start, mixed-turn firings, aborts
  affecting the wrong turn, dropped live work, or new work starting after
  failure, pending abort or end. They check that the right end fires only
  when ready; work waits for prerequisites, exhaustion needs an empty
  budget, and permits, outputs, join slots and credits stay within bounds.
  Each firing must consume its prerequisites and deliver its complete
  declared outcome. These are structural checks, not checks of action code.
  Queues fed by unbudgeted cycles may be represented by empty or nonempty
  after the in-flight split. A dequeue may leave more work. This can add
  traces but does not assume a length or iteration bound.
  Python's proof of a shared join FIFO keeps each queued arrival's producer
  but permits reordering between producers.
  The three additional checks are deadlock freedom when only a turn with a
  cancelled run is aborted, recovery when the client may abort any turn,
  and an aggregate outcome count at modeled quiescence, not a per-turn
  count or a termination claim. With interrupts the client can send
  up to `k` resume batches, and unused resume opportunities count alongside
  end markers and aborts that end a turn. A stray abort dropped after an
  ordinary end does not count. A claimed resume checks each parked run
  before waiting again. A match can resume only the node that parked. Pending
  request groups and partial joins survive a waiting
  end, not failure, an abort of the claimed continuation or a fresh input.
  The model checks both match outcomes, not identity or schema validation.
  Python's `deadlock=False` omits the three additional checks. Both ports
  derive the same turn models from the shared non-resumable Java fixture
  run nets. Java probes its own resume topology separately. At `k=2` each
  port's topology probes require a violating witness per probed normalized
  generator rule on some shape,
  covering transitions, inputs, outputs (including XOR alternatives),
  reads, inhibitors and resets rather than each emitted instance.
- **WF-011** A session's turns wait for each other, and an aborted or
  cancelled invocation aborts its turn. A node run left over from an aborted
  turn is dropped where it lands (`Wf_DropStale_<place>`, `/` written `_`,
  numbered `_2`, `_3` when two places map to one name), and no later turn
  uses that work. With no active turn, a queued fresh input or resume is
  admitted and then aborted before node work; a stray
  abort on an idle net is dropped (`Wf_DropAbort`). An accepted signal is
  taken before the adapter reuses the runner, not released by a signal
  timeout. If a send or its acknowledgement is indeterminate, the Java
  node discards the runner. Close drains rather than aborting a live turn.
  If the drain refuses a later abort, the runner can stop without sending
  a marker; the closed runner is never reused. A cancelled run
  hands its node back only once its turn failed or no turn is active
  (`Wf_N_HandBack_Failed`,
  `Wf_N_HandBack_Aborted`). `Wf_AbortTurn` waits for `wf/quiet`, not for
  node idles. Graph ends that emit a marker wait for both; Java's unclaimed
  resume never opens graph work. The read of `wf/quiet` ensures a bookkeeping
  firing in flight (`Wf_Edge_*`, `Wf_Park*`) deposits into the aborted turn,
  whose drops clear it, and never into the next one. Both ports read it;
  Python's net lacked the read until this was found in the Java
  port (ADR 0014 decision 4).
- **WF-010** A `PetriWorkflow` loads from ADK's YAML agent config
  (`agent_class: adk_libpetri.workflow.PetriWorkflow`, a `Workflow`'s edges
  plus compile options) through ADK's own loader, and serves the same run as
  the `agent_class: Workflow` file.
- **WF-009** What cannot be compiled faithfully is rejected: a node reading
  session state (a parameter, `ctx.state` in its body, an instruction
  template), unless `state="legacy_read"`; a `mode='task'`/`'chat'` agent;
  unknown names. What is approximated is listed in the translation report.
