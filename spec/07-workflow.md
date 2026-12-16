# Compiled workflows (WF) (Python)

`from_workflow` compiles an ADK 2 graph `Workflow` into a net whose node
transitions run the ADK nodes through ADK's own node runner.

The Java port (`PetriWorkflow`, ADR 0014) covers graphs of function nodes
and `JoinNode`s so far: fan-out and fan-in, routed edges, up to 8 terminal
nodes, cycles with or without a back-edge budget (WF-007), `maxConcurrency`,
and a node's retry policy (a loop in the net, as in Python, WF-005) and
timeout. It refuses the workflow's own retry policy and timeout, more than
8 attempts or a retry delay longer than a net can time, a routed edge into
a `JoinNode`, a join whose arrival may come
again other than once for each of its runs (ADK Java's barrier is
status-based; the check is conservative), node names that would give two
parts of the net one name (a node `Edge_x` beside a budgeted edge
`x->Run`, or two budgeted edges `a -> b->c` and `a->b -> c`), and
everything else outside that scope (ADR 0014 decision 5). Its terminal runs run at the same time, as
natively, and the net writes the turn's output as ADK's scheduler does.
Of WF-008 it does not prove "at most one terminal node with output": as
natively, two terminals with an output fail the turn at run time (ADK's
`WorkflowConfigurationException`). It has no interrupts or aborts, and it
refuses a resume by invocation id of an invocation in which the node already
ran (its session holds the node's events from it: a failed turn, or a
finished one with no output), on every attempt in that call; reruns within
one Runner call, such as an enclosing workflow's retry, are served, given a
session service that returns a new `Session` per fetch (ADR 0014 decision
2). On such a retry a node that finished with no output after sending an
event runs again, where natively it is replayed (ADR 0014 decision 5).
`coverage-matrix.md` lists what each Java test covers.

- **WF-001** A compiled workflow and the native `Workflow` give the same
  final output, event authors and node paths for the same input, checked on
  ADK's own workflow samples (`tests/workflow/adk_samples`). The compiled
  node adds no events of its own: the terminal node runs with
  `use_as_output`, and a failing node fails the run as it fails a
  `Workflow`.
- **WF-002** Each node's runs are serialized (a seeded idle token). Run ids
  are per workflow run, and a resumed node keeps its interrupted run's id.
- **WF-003** Unrouted edges fire on every outcome; each route is one XOR
  branch; `DEFAULT_ROUTE` is the no-match branch; a node with routed edges and
  no match reaches a named `unmatched` place.
- **WF-004** A `JoinNode` consumes one output per predecessor.
- **WF-005** The compiler uses ADK's effective static graph in code and both
  YAML forms: children inherit the `Workflow`'s `retry_config` unless they
  declare their own. For an ordinary child, the net retries the same ADK run
  (same path, `ctx.attempt_count` counting up), with ADK's retry decision and
  a timed backoff while the node stays busy. Proofs fold the loop into the run.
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
  The attempts would carry a body's own children, which take the next run
  ids natively, but no compiled node can run children yet: `ctx.runNode`
  needs a node that reruns on resume, which the compiler refuses, so the
  carry is pinned at seam level only. Proofs fold the loop into the run;
  the run net with its loops gets the same verdicts, checked at k = 1 and
  2 on sample workflows (the fold argument is in `PetriWorkflow.verify`).
  A rejected input is retried too, silently: an attempt the net retries
  leaves no event, and a turn the rejection fails sends one error event at
  the workflow's path, where natively each rejected attempt sends one at
  the node's path (ADR 0014 decision 5). Each attempt keeps the node's
  timeout, but it does not bound the decoding of the node's input, which
  ADK does in the caller as it starts the child, where natively the
  timeout bounds it (a known difference). A disposed turn's net waits out
  a pending backoff, since Java has no abort family, and the session's
  next turn waits that long; the next attempt starts nothing. A
  session-end close waits until the net is quiescent: during a backoff of
  a running turn it waits for the rest of the turn (the node's remaining
  attempts and backoffs, and the nodes after it, run); after the turn was
  disposed it waits only for the pending backoff. Under ADK's default
  policy the backoffs add up to at most 15 s. Python's nested net nodes,
  parallel workers, transfer-capable agents and `from_compiled` have no
  Java counterpart yet.
- **WF-006** A `RequestInput` parks the node; the turn ends with the pending
  interrupt ids; the next turn's function response resumes the node. A
  resumed run that fails retries under its effective policy (WF-005) as the
  same run with the same answer, its attempts counting from 1 again, as ADK's
  node runner does on a resume. Nodes that interrupt by construction
  (`auth_config`, tools requiring confirmation) are compiled interruptible
  without being named.
- **WF-007** A budgeted back edge consumes one permit per traversal and fails
  the run with `LoopBudgetExhausted` when none is left (ADR 0007).
- **WF-008** Proved for every compiled workflow: one turn at a time, the
  permit never doubles, one output per terminal node, at most one terminal
  node with output, every node serial; deadlock freedom, and recovery from
  an abort (deadlock freedom with aborts arriving), for workflows without
  interrupts. Route coverage (unmatched routes unreachable) is a lint.
  `verify_workflow` takes `k` user inputs (default 2) and, for an
  interruptible workflow, `k` resumes on `wf/resumeIn`; safety claims and
  the recovery claim let up to `k` aborts arrive at any moment, plain
  deadlock freedom exactly `k` inputs and none. Each proof's scope names
  the inputs and aborts it assumed.
- **WF-011** A session's turns wait for each other, and an aborted or
  cancelled invocation aborts its turn. A node run left over from an aborted
  turn is dropped where it lands (`Wf_DropStale_<place>`, `/` written `_`,
  numbered `_2`, `_3` when two places map to one name), and no turn
  starts or resumes until it has. An abort that finds an input or a resume
  queued and no turn in flight drops both (`Wf_AbortQueued`,
  `Wf_AbortQueuedResume`, priority 31, inhibited by `wf/turnActive`).
- **WF-010** A `PetriWorkflow` loads from ADK's YAML agent config
  (`agent_class: adk_libpetri.workflow.PetriWorkflow`, a `Workflow`'s edges
  plus compile options) through ADK's own loader, and serves the same run as
  the `agent_class: Workflow` file.
- **WF-009** What cannot be compiled faithfully is rejected: a node reading
  session state (a parameter, `ctx.state` in its body, an instruction
  template), unless `state="legacy_read"`; a `mode='task'`/`'chat'` agent;
  unknown names. What is approximated is listed in the translation report.
