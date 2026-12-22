# Java blueprints, slice 1: one YAML net end to end (ADR 0014 roadmap 9 to 11)

Status: built 2026-12-22. Two review rounds; their findings are fixed. All gates green.

Decided 2026-12-22: Java blueprints work like the Python version. One file per
net, ADR 0008's keys, with the language's own refs in it. No split into a
shared net file and per-language parts.

## Contract

- `org.libpetri.adk.net.PetriNet extends NetNodeBase`, `@Experimental`.
- Same keys, defaults and error style (YAML key path) as Python. A key this
  slice does not support is a load error that names it, never ignored.
- Only these differ from a Python file:
  - `agent_class: org.libpetri.adk.net.PetriNet`
  - `nodes: [[.Race.fast]]` and `type: .Race.BranchResult` name a public static
    member or nested type of a Java class. A leading dot means the package of
    the YAML's classpath directory, as Python's means the file's directory. A
    file outside the classpath needs full names. ADK's `ComponentRegistry`
    names work too.
- Our own loader. ADK Java's `ConfigAgentUtils.fromConfig` accepts only
  `BaseAgent` classes and hands an unknown one a `BaseAgentConfig`, which drops
  `places` and `transitions` silently; a net is a `BaseNode`. Jackson YAML is
  already a compile dependency of google-adk 2.0.0.

## Slice: the speculative race (`yaml_race`)

In: `nodes` (function nodes), `places` with types, `in`, `out` (single, `and`),
`read`, `inhibit`, `reset`, `priority`, move, `action: emit`, `node:`, and
`prove:` with `place_bound`, `deadlock_free`, `initial_marking`, `sinks`,
`sinks_when`, `environment` arrivals and the two atomic options.

Later slices: xor and routes, timing, seeds, `env`, ports and subnets,
`match`/`mint`/`relay`, turn release, contracts, inline agents, CLI, UI graph.

## Steps

- [x] Probe: libpetri Java expresses each claim and option above as Python does
- [x] Net description: libpetri's own net serves, no separate `NetSpec`
- [x] Parser, ref resolver, refusals
- [x] `PetriNet` node: load, run under ADK's runner, abort, failure
- [x] `verify()` runs the `prove:` claims
- [x] Fixture in `spec/fixtures`: both ports load their race file and must give
      the same net and the same claim verdicts
      through the public load and verify calls, both checked against the
      committed fixture
- [x] Each claim fails when the mechanism it covers is removed from the net
- [x] ADR (Java blueprints), spec, READMEs, CLAUDE.md, CHANGELOG
- [x] Gates and review rounds (two; low-severity fixes after the second were not reviewed again)

Python had the same two bugs, both fixed 2026-12-22: a net at rest without an
answer hung the turn, and the two-turn `deadlock_free` counted the first turn's
answer for the second. Python tests: `tests/net/test_rest.py`.
In both ports a turn's second answer no longer excuses the next turn
(`TurnOrder`, `_answer_steps` in `net/proofs.py`).

---

# Java workflow slice 7: agent nodes and rerun-on-resume (ADR 0014 roadmap 6)

Status: contract accepted 2026-12-22; probes first.

## Is slice 7 the last gap? No

Checked in both compilers and google-adk 2.0.0's sources on 2026-12-22.
Python takes any `BaseNode`; Java takes only `FunctionNode` and `JoinNode`.

| Gap in Java | Python today | Where |
|---|---|---|
| Single-turn `LlmAgent`, `rerunOnResume` nodes | compiled | **slice 7** |
| Nested `Workflow`, `parallelNode`, tool nodes, `ClassifierNode`, nested `PetriWorkflow`, custom `Node`, `waitForOutput` | compiled, opaque or approximated | slice 8 |
| Translation report, route-coverage lint | present | slice 9 |
| Routed edge into a join, a join whose arrival repeats | compiled; Java refuses, as ADK Java's barrier is status-based | slice 10 |
| Shared registry with a key scope, idle sweep, YAML load (WF-010) | present | slice 11; whether ADK Java's loader can load a `Workflow` is not checked |

Not parity gaps:
- `mode='task'` and `'chat'` agents: Python rejects them too.
- `multi_route`: ADK Java fires every matching route, and the net does so.
- The workflow's own retry policy: ADK Java's children do not inherit it.

Open the other way: Python's `_check_cycles` can miss an unbudgeted cycle.

## Contract

**Admitted**
- An `LlmAgent` that runs as `SINGLE_TURN`: set so, or no mode, no parent
  and no sub-agents. Its inline transfer targets run inside its transition.
- A `FunctionNode` with `rerunOnResume`, so `ctx.runNode` works in its body.
- Both may be named in `interruptible`. A node that asks for confirmation by
  construction is interruptible without being named, as in Python.

**Refused**, each naming the construct
- A task or chat agent (`waitForOutput()` is true for both).
- An agent whose instruction reads session state (`{var}`), unless the caller
  opts in (decision 1).
- An agent with a retry policy (decision 2).
- Everything in slices 8 to 10.

**Topology** (a rerun node N that can park; pass-through nodes unchanged)

| Transition | Change |
|---|---|
| `Wf_Match_N` | any recorded answer makes N ready, new or not (P6, ADK's rule), not only the full group; none parks it again |
| `Wf_N_ResumeRun` (Python's name) | takes `wf/N/resume`, N's idle and any concurrency permit; same outcomes as `Wf_N_Run`: outputs, parking, failed, cancelled, first retry; rearms no join |
| `Wf_N_Retry` and the backoffs | also serve a resumed run: same run id, attempts from 1 |
| Hand-backs, drops, `Wf_AbortTurn` | cover the resumed run |

ADK supplies the answers: a child run started again under its old run id
goes through `ResumeScan.intercept`, which passes `resumeInputs` and the calls
still open. The net decides when it runs; it does not pass answers itself.

**Proof obligations**
- `TurnModel` gives `Wf_N_ResumeRun` a run's role, with Flow outcomes derived
  from the graph, not from the net's arcs.
- `WorkflowResumeTopologyTest` gains shapes: rerun; rerun with retry; rerun
  under `maxConcurrency`; rerun on a budgeted cycle; rerun beside a
  pass-through wait. Every new rule has a violating witness at `k=2`.
  Extended in review: every outcome of a first run on any probe shape must
  also be probed for a resumed run (18 rerun shapes).
- Non-resumable fixtures in `spec/fixtures` must not change.

## Probes before the build (each can change the contract)

- P1: a single-turn agent under `ChildRuns` against native: events, authors,
  paths, branch, output, and a terminal agent's output event.
- P2: two sibling agents at once. `injectNodeInput` adds to and removes from
  the shared session; compare the prompts with native.
- P3: an agent with a long-running tool: interrupt ids, resume, second ask.
- P4: a resumed run that fails and retries: does `childFailedThisTurn` rerun
  it with the same answers?
- P5: a retried body with children from `ctx.runNode`. The carry in
  `NodeAttempts` is pinned only at seam level so far.

## Steps

- [x] Engineer's check-in on the two decisions below
- [x] P1 to P5 as foil tests (`RerunChildProbesTest`): all five match native,
      so the topology above stands. Found on the way: ADK's child run does not
      leave the caller's thread for an agent, so a blocking model stopped the
      net; the compiler now hops as ADK's scheduler does (ADR 0014 decision 3)
- [x] Tracer: START -> function -> single-turn agent, scripted `BaseLlm`,
      stock `Runner`, parity with native, `verify(2)` proven
- [x] Agents in fan-out, joins, cycles; failure, inline transfer, abort during
      a model call (`PetriWorkflowAgentParityTest`)
- [x] Rerun topology, turn model and probes: 18 shapes proven at `k=2`,
      a violating witness per new rule. Found on the way: an inhibitor on
      `wf/N/resume` with the wrong token type was proved but guarded nothing at
      run time; one name with two types is now refused at compile time
- [x] Rerun actions: function node, then agent; partial answers, asking
      again, retry after resume, dispose before and after dispatch
      (`PetriWorkflowRerunTest`). Known differences, pinned: a silent end is
      not run again by a later resume; a failed resume ends the wait
- [x] Refusal tests, one per construct (agents; `WorkflowCompilerTest`)
- [x] `spec/07-workflow.md`, `coverage-matrix.md`, ADR 0014 (decision and
      roadmap), ADR 0002 seams, both READMEs, CLAUDE.md, CHANGELOG
- [x] `./mvnw verify` with z3; Python `REQUIRE_Z3=1 pytest`, ruff, pyright
- [x] Review and fix rounds until a clean review of the fixed revision

## Decisions (the engineer, 2026-12-22)

1. **Instructions that read session state** are refused by default, with an
   opt-in on the builder (Python's `state="legacy_read"`). Only instruction
   templates can be checked: Java cannot read a lambda's source.
2. **An agent with its own retry policy is refused.** `LlmAgent` has no
   `toBuilder()`, so the net cannot run a copy without the policy, and retries
   left with ADK would be a loop the proofs do not see. A later ADK with a
   copy seam lifts the refusal.

---

# Java workflow slice 5: the abort family (ADR 0014 roadmap 4, split)

Decision (2026-12-17, the engineer): roadmap item 4 is split. Slice 5 is the abort family alone; requestInput park and resume is slice 6, agent nodes slice 7.

## What it fixes

A disposed turn (a client gone, a timeout) runs on in the net today:
- ADK cancels our child runs when the caller's scope closes, and each
  cancelled run ends with no output (`WorkflowCompiler.settle`).
- A pending backoff still waits out its delay, and the attempt after it
  then meets an ended caller.
- The session's next turn and a close both wait for all of that.

Native ADK disposes the whole run at once (`Scheduler` `doFinally`, the
`ActivationScope` cancel): no further attempt runs and no event is sent.
Slice 4 documents three differences that this causes. Slice 5 removes
them.

## Contract

**Inventory: the paths.**
- The turn's dispose path: `NetNodeBase.turn` and `releaseOnEnd`.
- The close path: `NetNodeBase.close(key)` and `close()`, then the
  registry drain.
- ADK's cancel of child runs, which arrives as a `CancellationException`
  in `settle`.
- Each net transition's action: `TurnScope`, `TurnRuns.Run.cancel`, and
  `ChildRuns.finishTurn`.

**Inventory: the writers.**
- `turnAbort` is written only by the dispose path, through the
  `PetriRunner.signal` env place.
- `turnPermit` is written by `Wf_AbortTurn`.
- The idle tokens are written by `Wf_N_DropRetry_*` and the run's
  hand-back branch.

**Inventory: the boundaries.** Two threads are involved:
- the orchestrator thread, where the aborts are deposited and taken;
- the invocation's scheduler, where the next turn is admitted.

**Topology, with Python's names** (`python/src/adk_libpetri/workflow/compiler.py:1150-1380`):

| Transition | Inputs, reads, inhibitors | Effect | Priority |
|---|---|---|---|
| `Wf_AbortTurn` | `turnAbort` + `wf/turnActive` | resets every work place, terminal output, `unmatched`, budget, `wf/failed` and pending join arrival; outputs `turnPermit`; the action is `TurnScope.abort()` | 30 |
| `Wf_DropStale_<place>` | one per stale place, reads `turnPermit` | drains the place; `Wf_Start` is inhibited by every stale place | 30 |
| `Wf_AbortQueued` | `turnAbort` + `userIn`, inhibitor `wf/turnActive` | drops the abort with its queued input | 31 |
| `Wf_DropAbort` | `turnAbort`, reads `turnPermit` | drops the abort | 30 |
| `Wf_N_DropRetry_<retryI or again>` | reads `turnPermit` | gives the node's idle back, the same shape as `CancelRetry` | 30 |

- A run that is aborted, or that ends after its turn was aborted, hands
  back only its idle token: the hand-back branch of the run's XOR.
- Name clashes are refused by the existing `refuseClashes` and
  `refusePlaceClashes`.
- **Not part of this slice:**
  - `wf/parked`, `Wf_AbortQueuedResume` and anything about resume
    (slice 6);
  - agent nodes (slice 7).

**Dispose path.** Move `PetriAgent`'s helpers into one package-private
class in `runner/` that both callers share, with no behaviour change for
`PetriAgent`:
- `signalAborts`;
- `consumed`;
- `releaseOnceTaken`;
- `awaitTaken`.

`NetNodeBase` then signals every abort place the runner declares when a
turn is disposed before its end. It admits the next turn once the abort
is taken, which is `PetriAgent`'s rule: an abort, once in the marking,
outranks anything the old turn can still emit. The outcome is still read
once.

**Close.** A close while a turn is live still serves that turn, as
`PetriAgent` and Python's drain do. After a disposed turn, a close no
longer waits for a backoff.

**Proofs.** `verify(k)` adds Python's claims:
- the safety claims hold with `turnAbort` as an environment place, up to
  k aborts;
- "recovers from an abort": the net stays deadlock free under at most k
  arrivals and k aborts.

The folded proof net has no `DropRetry` and no `CancelRetry`, as in
Python. The full net still gets the same verdicts as the folded one.

**Non-goals.**
- requestInput, park and resume;
- agent nodes;
- the workflow's own retry and timeout;
- registry parity;
- aborting a live turn on close;
- any `PetriAgent` behaviour change.

**Must-change tests.** They go in a new `PetriWorkflowAbortTest`, plus
flips in `PetriWorkflowRetryClockTest`. All run on `ManualClock` where
time matters, with `NetHealth` on.
- A turn disposed while a node runs:
  - the next turn answers at once;
  - the session's events equal native's for the same dispose.
- A turn disposed during a backoff:
  - the next turn is admitted without advancing the clock;
  - attempt 2 never runs (a counter);
  - a close returns without advancing the clock.
- An abort that comes before the turn starts fires `Wf_AbortQueued`.
- An abort that comes when the net is idle fires `Wf_DropAbort`.
- The structure pins in `WorkflowCompilerTest`:
  - every abort-family name and arc matches Python;
  - `Wf_Start` is inhibited by the stale places.
- `verify(k)` gives the new claims Proven. A mutant that drops one reset
  of `Wf_AbortTurn`, or that leaves `Wf_N_DropRetry_*` out of the full
  net, gets Violated or a deadlock.
- The slice 4 tests that pin the three removed differences now assert the
  new behaviour.

**Must-stay-untouched tests.**
- Every other slice 2 to 4 workflow test;
- the `PetriAgent` turn and abort tests, which guard the helper move;
- the foils;
- the `SpecFixturesTest` and `ReadmeDiagramsTest` goldens;
- the Z3 proofs;
- `AdkSeamsTest`.

**Borg lessons in every worker prompt, word for word:**
- "a test may pass because one mechanism covers for another";
- "search every doc that states the old scope";
- "check the exact CI run for the pushed SHA".

**Docs.** Drop the three differences everywhere they are stated:
- `PetriWorkflow` javadoc;
- ADR 0014 decisions 4 and 5, plus the roadmap, where item 4 is split
  into abort (done), requestInput and agent nodes;
- `docs/guarantees.md`;
- `spec/07-workflow.md` and the coverage matrix;
- `java/README.md`;
- `CLAUDE.md`'s workflow bullet;
- the CHANGELOG.

## Loop

Build, then the gate:
- `./mvnw -B -o verify` with z3;
- `javadoc:javadoc` with no warnings;
- `lizard -C 10`;
- PMD, with no new kinds of finding;
- `WorkflowTurnBench` before and after. Abandoning a turn costs nothing
  per firing, but the added transitions cost something per turn, so the
  numbers go in ADR 0014.

Then review rounds, run as a Workflow. There are five lenses (adk-parity,
concurrency, net-design, tests, docs), each with a verifier. Each round
reviews the last fix first. Findings are classified, then fixed by class.
The loop stops only on a clean review of the fixed revision; 5 rounds is
the escalation trigger. Then one neutral commit with no trailer, and the
push after your word.


## Contract amendment (the engineer, 2026-12-17): no gap in topology

Verbatim: "there should not be any gap in topology we should absolutely ensure
that the proposed petrinets are absolutely safe, with their proofs. What is
debateable is how you unittest the layer up to adk and their integration part.
okay... this happens and we need a bug fix. But topology is not accepted"

- Every topology mechanism of the compiled net is guarded by a proof claim. That covers each
  transition, arc, reset, inhibitor and read of the abort family, and the retry loop. The claim
  runs on the net that runs, not only the folded one. Removing that mechanism alone makes a
  claim Violated or deadlock.
- A runtime test alone never guards a topology mechanism. Runtime tests guard the ADK layer:
  NetNodeBase, TurnSignals, ChildRuns, event parity and threading.
- Safety may not rest on priorities or timing that the verifier abstracts away. Where it does
  today, change the topology so it is safe by construction (for example a read of
  wf/turnActive where a run must belong to a turn), then prove it.
- The gaps the builder reported become required work, not documented limits:
  - no proof catches a missing Wf_N_DropRetry;
  - only the budget reset of Wf_AbortTurn is caught by a proof on its own;
  - Wf_AbortQueued is guarded only at run time;
  - the wf/quiet read is guarded on one shape only.
- Python has the same claims and the same fixes, including the wf/quiet read on Wf_AbortTurn.
  A gap found in one port is fixed in every port.
- If a property cannot be expressed in libpetri's verifier, stop and escalate to the engineer
  with the property and why. Never downgrade it to a test.

## Contract amendment 2 (the engineer's choice, 2026-12-17): topology plus a turn model

The engineer chose: "Topology + turn model". No libpetri change. The same work goes into Java and Python.

**Context.** The mechanism probes ran on the run net at k=2. 126 of 149 single-mechanism
mutants still proved. libpetri's verifier is untimed, priority-blind (NONE) and value-blind.
`arrivals` feeds each env place independently. It splits a firing into
`t`/`complete:<t>` (VER-004).

**A. Safe by construction (topology; it ships in the run net).**
1. **An abort outranks the turn's work without priority.** Every transition that does turn work
   is inhibited by `turnAbort`: runs, retries, backoffs, edges, joins, ends and bookkeeping. The
   abort family itself is not. Then, without `Wf_AbortTurn`, a pending abort deadlocks the turn,
   and "recovers from an abort" catches it (property 4, liveness).
2. **The hand-back is a decision the net makes, not the action.** A run's XOR branch "no
   output" goes to `wf/N/cancelled`. Only the following consume it:
   - `Wf_N_HandBack_Failed`, which reads `wf/failed`;
   - `Wf_N_HandBack_Aborted`, which reads `turnPermit` or is otherwise tied to the abort.

   No hand-back is possible in a live turn that is not failing. The same rule applies to
   every other "ends with nothing" exit: DropRetry, CancelRetry and the drops.
3. **Where the run net keeps a mechanism only for priority or timing**, make it structural
   or remove it. The engineer accepts removing redundant mechanisms (for example resets
   that the drops make redundant), as long as every remaining mechanism is guarded.

**B. The turn model (a verification copy, derived mechanically from the run net).**
1. **Epochs.** Every turn-scoped place gets two copies, epoch 0 and epoch 1, including the
   in-flight places libpetri adds.
   - Each run-net transition becomes one copy per assignment of epochs to its input and
     read tokens.
   - A copy whose tokens mix epochs, or do not match the current turn's epoch, marks an
     observer place `obs/mixed`.
   - The places that span turns (`turnPermit`, the idles, `wf/quiet`, budgets as declared)
     stay single.
2. **A dirty start.** `Wf_Start` of epoch e has one ghost variant per previous-epoch place
   (read of that place), which marks `obs/stale`.
   - Claim: `unreachable(obs/stale)`. When a turn starts, nothing of the previous turn is
     left: no token and no in-flight firing.
   - By induction, two epochs are enough.
3. **The client is environment transitions.** For each epoch, the client sends `userIn_e`,
   then may send `turnAbort_e`, then the next epoch. This replaces independent `arrivals`
   (VER-022, where libpetri supports it; else a bounded generator subnet).
   - Every run-net transition that takes `turnAbort` gets copies per (abort epoch, turn
     epoch).
   - A mismatch marks `obs/wrongAbort`.
   - Claim: `unreachable(obs/wrongAbort)`. An abort ends only its own turn.
4. **Ghost partitions for exits.** Each exit transition gets two ghost variants:
   - a live variant, which reads `wf/turnActive_e` and is inhibited by `wf/failed_e`, and
     marks `obs/lost`;
   - the remaining variants, which carry the other conditions and mark nothing.

   The variants together enable exactly when the original does. The exit transitions are
   DropRetry, CancelRetry, HandBack and the drops.
   - Claim: `unreachable(obs/lost)`. Nothing of a live, non-failing turn is dropped.
5. **Projection test.** Forgetting epochs, ghosts and observers maps the copy onto the run net
   exactly, with the same transitions and arcs. A test checks this in both ports, so the copy
   cannot drift from the net that runs.
6. **Claims on the copy:**
   - `obs/mixed`, `obs/stale`, `obs/wrongAbort` and `obs/lost` are unreachable;
   - every existing safety claim holds;
   - "recovers from an abort" holds, with the client model;
   - "one end per input" is accounting: outcomes equal inputs at quiescence.

**C. Acceptance.**
- Rerun the mechanism probe on the new run net and its copy, both ports, at k=2. Every
  single-mechanism mutant gives Violated or deadlock on at least one shape, and each
  claim gives Proven on the correct net.
- Report any Unknown with its cause. A raised timeout is acceptable; a missing guard is not.
- The probe becomes a permanent test, one mutant per mechanism, so a new mechanism without
  a guard fails the build. Shard it if it is slow, and report the cost.
- Public path: `PetriWorkflow.verify(k)` and `verify_workflow` prove the copy's claims and
  report them. Each claim is tested Proven through the public API. Violated is shown on the
  mutant table through the package-private entry.
- Run the tracer bullet first: one shape, the copy and 3 mutants, plus a cost measurement.
  Then check in before the full build.
- If a claim cannot be expressed in libpetri's verifier, stop and escalate.

## Amendment 2 decisions after the tracer (2026-12-17)

These follow from the engineer's rule: no gap in topology, and topology is safe by construction.
1. **Design changes accepted:**
   - mixed-epoch and ghost firings are read-only monitors;
   - the client is strict, as `NetNodeBase` is (the ADK layer, guarded by the race test);
   - two client models: free aborts for the observers, recovery and accounting; aborts only after a cancelled run for "deadlock free";
   - `obs/lost` excludes only the exits that read `wf/failed`.
2. **Redundant mechanisms are removed in both ports:**
   - every reset of `Wf_AbortTurn` except budgets;
   - `Wf_AbortQueued`'s `wf/turnActive` inhibitor;
   - `Wf_Start`'s `turnAbort` inhibitor, together with `Wf_AbortQueued` itself if, once the inhibitor is gone, the mutant table shows it unguarded. Then an abort that arrives before its turn starts is taken by `Wf_AbortTurn` right after `Wf_Start`, and no node runs, because the runs are inhibited by `turnAbort`.

   The mutant table on the final net decides. No mechanism stays unguarded.
3. **The join-readiness fix is in scope** (slice 2 and 3 topology, both ports). A turn end must not be enabled while a join is ready or any turn work is enabled or in flight. `obs/early` is a claim.
4. **Python reimplements VER-004's in-flight split.** Java writes the turn-model copy of every probe shape into `spec/fixtures`. Python builds its own copy and golden-checks it against them arc for arc, so the two ports cannot drift.
5. **Every mechanism must be guarded on at least one probe shape.** Add shapes until the table has no Proven mutant. If a mechanism cannot be guarded on any shape, it is redundant: remove it, or escalate.

## Checklist

- [ ] Build (fresh builder, this contract)
- [ ] Gate: verify, javadoc, lizard, PMD, WorkflowTurnBench before/after
- [ ] Review rounds until a clean review of the fixed revision
- [ ] Commit (neutral, no trailer); push on the engineer's word

## Build notes (slice 5)

Built to the contract, uncommitted. Deviations, each with its reason:

- **`Wf_AbortTurn` also reads `wf/quiet`** (Python's does not). Without
  it a bookkeeping firing in flight (`Wf_Edge_*`, `Wf_Again_*`,
  `Wf_NewOutput_T`) can deposit after the abort and after the next
  `Wf_Start`, into the next turn: "j takes one arrival from a" was
  Violated on the join on a cycle (a 22-step counterexample). Every Java
  turn end already reads `wf/quiet`. Guarded by
  `an_abort_that_does_not_wait_for_the_bookkeeping_is_caught`. Python had
  the same window and now reads `wf/quiet` too (review round 1),
  guarded by `test_the_abort_waits_for_the_bookkeeping_in_flight`.
- **Drop names are numbered, not refused**, as Python's compiler does
  (`_2`, `_3` against every earlier transition name), where the contract
  says clashes are refused by `refuseClashes`. `refuseClashes` still runs
  on the whole net, abort family included.
- **No proof catches a missing `Wf_N_DropRetry_*`.** On the full net
  without it every claim is Proven: the proofs are timing-blind, and the
  backoff, the retry and its hand-back drain the token anyway. The clock
  tests guard it (mutant M4). The contract's "Violated or a deadlock" for
  that mutant does not hold.
- **The empty-end mutant** (`Wf_EndTurnEmpty` without the idle reads)
  now proves on the full net, because the stale drops drain the late
  output (one mechanism covering for another).
  `each_claim_catches_the_net_that_breaks_it` checks it on the net
  without the drops (`assertViolatedWithout`).
- **Of `Wf_AbortTurn`'s resets only the budget's is caught by a proof
  alone**: every other reset has a stale drop behind it. Dropping all
  resets but `wf/failed` (M12) is caught.
- **`Wf_AbortQueued` is guarded at run time only** (a bare
  `PetriRunner` over `WorkflowCompiler.bind` with an idle token held
  back, since through ADK the queued case is a narrow race): without it
  `Wf_DropAbort` drops the abort and the input starts a turn nobody
  waits for, which is still deadlock-free.
- **`TurnScope.abort` needed its own test**: on a dispose, ADK's cancel
  of the child run covers for it (M3 passed the suite at first).
  `the_abort_cancels_the_runs_in_flight_itself` signals `turnAbort` on
  the session's net while ADK still runs the turn.
- **Two clock tests renamed**, since their names stated the old
  behaviour: `a_disposed_turn_drops_its_pending_retry_and_the_next_turn_runs_at_once`,
  `a_close_after_a_disposed_turn_returns_without_waiting_for_the_backoff`.
  `PetriWorkflowParityTest.a_disposed_turn_drains_and_the_next_turn_answers`
  keeps its name and assertions; only its javadoc changed.
- **`TurnSignals` logs under `PetriAgent`'s logger name**, so
  `PetriAgent`'s warnings keep their category; `NetNodeBase`'s release
  warnings go there too. The release thread keeps the name
  `petri-agent-turn-release`.
- ADR 0014's roadmap: item 4 is the abort family (done), 5 requestInput,
  6 agent nodes, the rest renumbered.

Mutants, one mechanism at a time (sources restored after each, `diff -r`
clean):

| Mutant | Fails |
|---|---|
| M1 `NetNodeBase` signals no abort | AbortTest disposed-while-running, both disposed clock tests |
| M2a next turn admitted on the turn's end only (the reviewed code) | `a_dispose_that_races_the_turns_end_admits_the_next_turn_once_the_abort_is_taken`: 10 of 10 runs |
| M2b early release: signal, then admit at once | the same race test: 10 of 10 runs (fixed code: 0 of 10) |
| M2c next turn not admitted once the abort is taken | AbortTest disposed-while-running, ParityTest disposed turn, clock disposed test |
| M3 `TurnScope.abort` a no-op | `the_abort_cancels_the_runs_in_flight_itself` (added for it) |
| M4 no `Wf_N_DropRetry_*` | both disposed clock tests, retry-loop pin |
| M5 no stale drops | every "proves every claim" test, pins |
| M6 no `Wf_AbortQueued` | `an_abort_before_its_turn_starts_drops_the_queued_input`, pins |
| M7 no `Wf_DropAbort` | `an_abort_on_an_idle_net_is_dropped`, every proof test, pins |
| M8 abort keeps the budgets | budgeted loop and join-on-cycle proofs, abort-resets pin |
| M9 abort does not read `wf/quiet` | join-on-cycle proof, pins |
| M10 drops bound by name only | `a_node_named_like_a_drop_runs_as_a_node` |
| M11 drop names not numbered | `places_that_differ_only_in_slash_and_underscore_get_their_own_drops` |
| M12 abort resets only `wf/failed` | budgeted loop and join-on-cycle proofs, pins |
| M13 `TurnSignals.consumed` finds nothing | `PetriAgentTurnsTest.a_failure_between_turns_is_settled_before_the_next_input`, AbortTest |

Gate (local only; no CI result is claimed):
- `./mvnw -B -o verify`: 536 + 9 tests, 0 failures (final tree);
- `javadoc:javadoc`: 0 warnings;
- `lizard -C 10` on `runner/` and `workflow/`: the same 3 warnings as
  HEAD, all in unchanged methods, none new;
- PMD (bestpractices, errorprone, multithreading) on main: 236 findings,
  the same kinds and counts as HEAD (two new ones, `LooseCoupling` on
  `staleDrops` and `UseVarargs` on `abortStructure`, were fixed);
- `PetriWorkflowAbortTest`, `PetriWorkflowRetryClockTest` and
  `NetNodeBaseTest` 5 times under a parallel full verify (load 7 to 13):
  19/19 each time;
- `WorkflowTurnBench` before/after: allocations in ADR 0014 Benchmarks;
  timings too noisy to compare (load 7 to 24).

Open questions (resolved): Python's `Wf_AbortTurn` had the `wf/quiet`
window and is fixed; `TurnSignals` keeps `PetriAgent`'s logger name.

### Gate after review round 1 and the probes (local only, no CI result claimed)

- Java `./mvnw -B -o verify`: 537 + 9 tests, 0 failures; javadoc 0
  warnings; lizard the same 3 warnings as HEAD; PMD 236 findings, the
  same kinds and counts as HEAD (`signalAborts` now delegates to
  `signal`, so the move adds no `AvoidCatchingGenericException`).
- Python `REQUIRE_Z3=1 pytest`: 1644 passed, 1 xfailed; ruff, `ruff
  format --check` (281 files), pyright 0 errors; `tests/readme_diagrams`
  9 passed, no DOT or hero drift.
- `npm run build` ran (node 24, graphviz 2.42.4). The modified SVGs in
  the tree are re-renders of unchanged DOT by a newer graphviz, not
  changes of this slice.

### Review round 1 fixes

- Class 1: a dispose racing the turn's own end admitted the next turn
  before the net took the abort. `NetNodeBase` now admits it once the
  turn has settled and the net has taken every signal; when the net
  refuses the signals (a close's drain), it waits for the turn's own end.
  Regression test holds the orchestrator in the `eventOut` append
  (M2a, M2b above).
- Class 2: Python `Wf_AbortTurn` reads `wf/quiet`; CHANGELOG Python note;
  ADR 0014 and spec/07 record it.
- Class 3: docs as listed (empty-end qualifier, Verification rows, ADR
  decisions 4 and 6, one claims term, Python 30 s drain, roadmap item 7,
  Consequences bullet, `NetNodeBaseTest` javadoc).
- Class 4: the abort mutants copy reads, inhibitors and timing.

### Amendment: mechanism probes on the net that runs (STOP, escalated)

A throwaway probe (`MechanismProbeTest`, deleted again; copy in the
scratchpad) removed one mechanism at a time from the bound run net
(`node.net(false)`, retry loop included) and ran every claim at k = 2.
Shapes: chain, a retried node, fan-out with a retried branch into a join,
a budgeted loop, a join on a cycle. Base net: all Proven on every shape
(0.5 s chain to 2.2 s fan-out).

| Mechanism removed alone | Current topology | With `wf/turnActive` reads on runs, retries, backoffs, edges |
|---|---|---|
| `Wf_AbortTurn` | all Proven | all Proven |
| `Wf_AbortTurn` budget reset | Violated (loop, join on cycle) | Violated |
| every other `Wf_AbortTurn` reset | all Proven | all Proven |
| `Wf_AbortTurn` `wf/quiet` read | Violated on join on cycle only | the same |
| `Wf_DropStale` of terminal output, failed, unmatched, join arrivals | Violated ("recovers from an abort"); Unknown after 2 to 6 min on retried shapes | the same |
| `Wf_DropStale` of triggers, edges, new output | all Proven | Violated on chain, loop, join on cycle; Unknown on fan-out |
| each drop's `turnPermit` read | all Proven | all Proven |
| `Wf_AbortQueued`, its inhibitor | all Proven | all Proven |
| `Wf_DropAbort` | Violated | Violated |
| `Wf_DropAbort`'s read | all Proven | all Proven |
| `Wf_N_DropRetry_*` | all Proven | Violated (retry1, retried shape, 91 s); others Unknown after 2 to 5 min |
| `Wf_N_DropRetry_*`'s read | all Proven | all Proven |
| `Wf_N_CancelRetry_*` | Violated on fan-out (deadlock, one end, recovers); Proven on a lone retried node | the same |
| `Wf_N_Retry` / `Wf_N_Backoff*` `wf/failed` inhibitors | all Proven | all Proven |
| `Wf_Start` inhibitors | Violated on join on cycle for its places; others Proven | the same |

Totals: 149 mutants on the current topology, 126 all Proven; 49 on the
fan-out shape, 38; 220 with the `turnActive` reads, 172.

Verifier semantics (libpetri 11.1.0 sources, quoted):
- `SmtVerifier`: "Operates on the marking projection (integer vectors) -
  no timing"; "Guards ... are ignored - over-approximation is sound".
- VER-004: "SMT verification operates on untimed Petri net semantics
  (marking projection, integer token counts)".
- `PrioritySemantics.NONE` (the default): "Ignore priority; expand every
  base-enabled transition"; it "treats a delayed low-priority transition
  as free to fire before an immediate high-priority one". `CONFLICT`
  exists only as a Route-B option.
- Value-blind: "it carries token counts, not token values. Every
  value-dependent choice ... is over-approximated as freely available".
- Inhibitors are enabling conditions; resets "clear then add post"
  (exact). `arrivals(k)` adds an independent source per env place, any
  moment, with no order between places (VER-006).

Why the remaining mechanisms cannot be guarded by a claim the verifier
expresses (escalated, not downgraded to tests):
1. Turn identity: "no token of an aborted turn is consumed in a later
   turn" (resets, permit reads, most `Wf_Start` inhibitors, `wf/quiet`
   off the join on a cycle). Tokens carry no turn, so a stale token and
   a new turn's token are the same count; only a place a claim bounds
   (join arrivals, budgets) shows the mix.
2. Protocol identity: "an abort ends only the turn of its own input"
   (`Wf_AbortQueued`, `Wf_DropAbort`'s read). `arrivals` makes `userIn`
   and `turnAbort` independent; the client protocol (an abort follows
   its own input) is not in the net. Options: a client model as
   environment transitions (VER-022), or `Wf_DropAbort` inhibited by
   `userIn`.
3. Value-blind retry: a pending retry ending only by its next attempt, a
   failure or an abort (`DropRetry`'s read, `CancelRetry` on a lone
   node, the `wf/failed` inhibitors) is indistinguishable from a run's
   hand-back branch the verifier treats as freely available.
4. Liveness: "an abort ends the turn" (`Wf_AbortTurn` itself). With it
   gone the turn still ends by its own path in the untimed net.
Options for the engineer: turn epochs (a ν-net name per turn), observer
places per claim, `wf/turnActive` reads (closes the trigger, edge and
new-output drops and one `DropRetry`, at 2 to 5 min Unknowns on retried
shapes), removing resets the drops make redundant. The Python probes
were not run, and whether libpetri-py's verifier has the same semantics
was not checked.

Proof cost on the run net, k = 2: base 0.5 to 2.2 s per shape; mutants
Violated in 0.3 to 5 s on small shapes, Unknown after 2 to 6 min on the
retried and fan-out shapes. k = 1 was not measured separately.

### Amendment 2 tracer (one shape, then the fan-out shape for cost; stopped for check-in)

Prototype in `java/src/test/java/org/libpetri/adk/workflow/TurnModelTracerTest.java`
(test scope, skipped unless `-Dtracer=true`; nothing in `src/main` changed).
`byConstruction` applies A as a rewrite of the run net; `copy` derives the turn
model mechanically; the probe removes each transition, read, inhibitor and reset
of the rewritten run net alone and proves the copy derived from that mutant.

Verifier facts checked (libpetri 11.1.0 Java sources; libpetri-py 8.3.1 stubs):
- VER-004's split applies to the copy because the copy calls libpetri's own
  `InFlight.split(net, coloured, environment)` (public), with the client's
  transitions as the environment ("A transition that models the environment
  ... stays atomic"), then verifies with `assumeAtomicFiring(true)`, so the
  verifier does not split twice. Monitors added after the split read the
  `inflight:<t>` places. libpetri-py 8.3.1 has no public split: the Python
  port would reimplement the rule (spec 07-verification.md, VER-004 "shall
  split exactly the transitions that ...").
- VER-022 environment transitions exist only inside the open-net contract
  (`OpenNetContract.environment(...)`, Python `OpenNetContractBuilder.environment`),
  which judges quiescent markings against a contract, not `SmtProperty`
  claims. The client is therefore a closed generator subnet (the design's
  fallback). That also makes the copy a closed net, and with the copy
  untimed and priority-free (what the verifier reads anyway) the exact
  enumeration route runs: "skipped ... for nets with environment places ...
  and for timed nets" (`enumerationMaxClasses` javadoc). The first copy,
  timed, with ghost transitions instead of monitors (323 places, 682
  transitions), timed out on every claim at k = 1 (873 s).
- Two epochs: every in-flight firing that deposits turn-scoped tokens holds
  a node's idle, `wf/quiet` or the permit, so none spans a turn start. This
  is checked, not assumed: `obs/stale` monitors fire when `Wf_Start` is
  enabled while any turn-scoped token or any `inflight:<t>` place of either
  epoch is marked.

Design as built (changes to the amendment's text, each with its reason):
- Mixed and ghost firings are read-only monitors (enabled exactly when the
  run transition is under that epoch assignment and the extra condition
  holds; they mark `obs/*` once and change nothing else). The copy keeps one
  transition per run transition per epoch, so the projection check is
  exact, arc for arc, and its size stays near twice the run net. Sound: the
  first mixed firing of a run needs a marking the uniform copy reaches.
- The client is strict, as `NetNodeBase` is: the next input only once the
  turn answered or its abort was taken. With independent arrivals an abort
  of turn n+1 can arrive while turn n runs, and no run net can tell them apart.
- Two client models: free aborts (observer claims, "recovers from an
  abort", accounting) and aborts only after a run was cancelled while not
  failing ("deadlock free"). With free aborts every stuck turn is rescued
  by an abort, so deadlock freedom alone would be vacuous.
- `obs/lost` is an exit firing in a live turn, except exits that read
  `wf/failed` (failure cleanup). With "and not failing" a drop of
  `wf/failed` itself was never watched.
- `obs/busy`: turn work enabled while failing, while an abort is pending,
  or without its turn. `obs/wrongAbort`: an abort consumed with another
  epoch's turn or input, or a turn end after its abort was sent.

Results (single retried node; k = 1 and 2; seconds per proof):
- Copy: 53 places, 150 transitions (86 monitors) for a run net of 14 and 22.
  Base: all claims Proven, 0.2 to 0.5 s; projection errors 0.
- Requested mutants, on the rewritten run net with the abort's resets
  removed (A3), k = 2:
  `no Wf_AbortTurn`: Violated (deadlock free, recovers, one end per input);
  the reset of `wf/a/trigger`: unguarded while the resets exist (the drop
  covers it) and redundant: with the resets removed, `no Wf_DropStale_wf_a_trigger`
  is Violated (recovers) and `Wf_a_Run without read wf/turnActive` is
  Violated (`obs/busy`), both Proven while the reset covered for them;
  `Wf_a_DropRetry_* without read turnPermit`: Violated (`obs/lost`) for all three stages;
  `no Wf_a_DropRetry_*`: Violated (recovers);
  `no Wf_AbortQueued`: Violated (recovers, one end per input);
  `Wf_DropAbort without inhibitor userIn`: Violated (`obs/wrongAbort`).
- Redundant under the strict client, so A3 removes them: `Wf_AbortQueued`'s
  `wf/turnActive` inhibitor, and either `Wf_Start`'s `turnAbort` inhibitor or
  `Wf_AbortQueued` (each covers for the other). With both removed
  (`-Dtracer.variant=startFree,noQueued`) every remaining abort-family
  mechanism is guarded on this shape.
- Still Proven on this shape, all needing another shape: `wf/failed`
  inhibitors and `CancelRetry` (a failure of another node), the ends'
  `wf/quiet` reads (bookkeeping), `Run`/`Retry` resets of the terminal
  output (a loop), `HandBack_Failed`, `EndTurnEmpty` (unreachable here once
  a hand-back needs a failure or an abort).
- Fan-out with a retried branch into a join (run net 24, 34; copy 76
  places, 234 transitions): base Proven in 0.8 to 0.9 s; 128 mutants at k =
  2, each 1 to 4.7 s; it guards the `wf/failed` inhibitors, `CancelRetry`
  and `HandBack_Failed` of `a` and `s`; 42 still Proven (ends' idle reads
  and trigger inhibitors, the ends' resets, `wf/quiet` reads, `no Wf_j_Run`).

Finding beyond the abort family (needs a decision): the ends wait for a
ready join by priority only. An `obs/early` monitor (a turn end enabled
while turn work is enabled or in flight) is Violated on the fan-out base
net at k = 1 in 8 steps: both arrivals of `j` present, `j` idle, and
`Wf_EndTurnEmpty` (priority -100) enabled with `Wf_j_Run`. Priority-blind,
the turn ends empty and resets the arrivals. This is the same class of gap
as the abort's, in the slice 2 and 3 topology, and it is why `no Wf_j_Run`
and the ends' idle reads are unguarded. A structural fix needs the ends to
see a join's readiness (for example a per-turn `wf/J/missing` count the
arrivals consume, which the ends read), in both ports.

Outputs: `/tmp/claude-1000/s/982475130815/scratchpad/tracer/` (`mut-resets.txt`,
`mut-noresets.txt`, `var-*.txt`, `fanmut.txt`, `early-*.log`).

# Java workflow slice 4, v2: retries in the net (the engineer's decision)

The first design (ADK's `runAttempts` retrying inside one run) is
superseded: four review rounds kept finding differences that came from it
(terminals holding the claim through a backoff, one input object for all
attempts, a rejected input not retried). Decision (2026-12-16): retries
work as in the Python port, with Petri-net semantics: each attempt reads
its input and produces a fresh token, the retry loop and its backoff are
topology, and terminals behave as in Python. Research:
`research-17761.md` (Python), `research-20613.md` (ADK Java seams),
`research-20621.md` (Java change points) in the session scratchpad.

## Contract (draft, for the engineer's check-in)

**Topology (Python's names), per function node N with A = maxAttempts > 1:**
- Places `wf/N/retry1..retry{A-1}` and `wf/N/again`, colour `Retry(trigger,
  runId, attempt)`.
- `Wf_N_Run`'s XOR gains `retry1` (no give-back: the token holds N's idle
  and its concurrency permit). `Wf_N_Retry`: in `wf/N/again`, the same XOR
  with `retry{a+1}`, inhibitor `wf/failed`, the terminal reset as Run.
- `Wf_N_Backoff{i}`: `retry{i} -> again`, `delayed(d_i)` (ADK's delay for
  attempt i without jitter), inhibitor `wf/failed`. No `wf/quiet` arc
  (libpetri Java restarts a timed transition's clock when another firing
  disables it; the ends cannot fire anyway while the token holds the idle).
- `Wf_N_CancelRetry_<stage>` per stage (read `wf/failed`, priority 30)
  hands the idle (and permit) back. No `DropRetry` (Java has no abort).
- Retry places stay out of `work()`, `againPlaces()` and every end's
  resets and inhibitors: every end and `Wf_Start` read the idles.
- `verify(k)` proves the folded net (the net without retries, which is
  today's net); a fold-equivalence test proves the full net with A = 3 and
  k = 1 gives the same verdicts (Python's
  `test_folding_the_retry_loop_keeps_the_verdicts`). Attempts capped (8).

**Each attempt is one `runChild` of a copy without a retry policy**
(`toBuilder().config(...retryConfig(null))`, public), under the same
reserved run id (ADK reruns a failed run id): the same path and branch, an
input decoded afresh, ADK's own error event per failed attempt, the
node's timeout per attempt (kept on the copy).
- Retry decision: ADK's own `RetryConfig.shouldRetry` and the undrawn
  `delayFor` (package-private: called reflectively, pinned in
  `AdkSeamsTest`, so the decision cannot drift from ADK's), and only for
  the node's own failure (`errorNodePath` equals the attempt's path, one
  `ChildRuns` helper), as ADK's `!childFailed`.
- A rejected input (raised in the caller) counts as an attempt failure and
  is retried by the same decision; its events stay known difference 1
  (one event at the workflow's path, natively one per attempt at the
  node's).
- `ctx.attemptCount()`: set on the attempt's state by a body wrapper on
  the copy (reflection: `FunctionNode.body`, the final
  `NodeExecutionState.attemptCount`; JEP 500 warns from JDK 26), as Python
  patches `_attempt_count`.
- Dynamic children of a body (`ctx.runNode`): natively attempts share
  `childRunCounts`/`childRuns`; the wrapper carries them into the next
  attempt (reflection), so grandchildren get the next run ids.
- A retryable failure holds the run (`TurnRuns` "hold" end: no give-back,
  no `failTurn`); a sibling's failure then cancels the pending retry
  through `CancelRetry`.

**Terminals as in Python: no `wf/outputClaim`.** Terminal runs run at the
same time. Each terminal attempt resets the caller's output state and
claims it under a per-turn lock (reflective `startChild`, which claims
eagerly, subscribed outside the lock), and the net owns the turn's output:
`Wf_EndTurnOutput_T` writes it as ADK's `Scheduler.finalizeRun` does
(`produceOutput`, public, plus the package-private `markOutputEmitted`).
That removes known difference 4, `ChildRuns`' restore of the earlier
output, and the claim's one proof claim, "one terminal run at a time"
(`wf/outputClaim` bounded by 1); every other claim stays as it was. Terminal outputs keep today's
places (`terminal(T)`, `newOutput`, the conflict ends).

**Still refused:** the workflow's own retry policy and timeout (ADK Java
does not pass a workflow's policy to its children; a workflow retry
reruns the workflow replaying finished nodes).

**Non-goals:** `requestInput`, agent nodes, an abort transition, jitter
windows (the backoff waits ADK's undrawn delay, as Python).

**Must change:** `PetriWorkflowRetryParityTest` (the terminal tests become
parity tests; a dynamic-child retry test; a rejected-input retry test), a
structure pin of the loop (names, Retry inputs exactly `wf/a/again`,
Backoff timing), the claim-related tests and proofs, ADR 0014 decisions
5 and 7, ADR 0002, spec/07 WF-005, the coverage matrix, CHANGELOG.
**New:** a ManualClock net test (the backoff waits d_i; a failure during
it fires CancelRetry), `TurnRunsTest` hold end, `AdkSeamsTest` pins for
every new reflective member and the same-run-id rerun. **Must stay:** every
non-retry workflow test (the nets without retries do not change, except
that `wf/outputClaim`, its arcs and its claim are gone), the proofs on
the folded net, the goldens.

## Build notes (v2)

- **Tree.** A second builder edited the same files until it was stopped.
  Kept its pieces that match this contract: `NodeAttempts` (the retry
  seams), `TurnRuns.attempted`/`outputLock`/`hold`, the `Retry` colour,
  the loop structure, `fold` and `bindFolded`, the removal of
  `OUTPUT_CLAIM`. My `ChildRuns` rewrite replaced its version and was cut
  to its call sites (`reserve`, `path`, `run(..., runId, outputLock)`,
  `finishTurn`). Dropped its `retainAll` in `bind` (it weakened the exact
  key check): the folded bind now leaves the loop's actions out on purpose.
- **Output as `finalizeRun`.** `NodeOutput` carries `carried` (the
  terminal event carried the output); `Wf_EndTurnOutput_T` writes it
  through `ChildRuns.finishTurn`, marked unless not carried and the
  workflow delegates to a node. Pinned by
  `a_replayed_terminal_output_is_sent_for_a_delegating_caller_as_natively`.
- **Tests.** New: `PetriWorkflowRetryClockTest` (3: exact backoffs on
  `ManualClock`, a sibling failure during the backoff, a disposed turn's
  backoff), `WorkflowCompilerTest` structure pins, the 8-attempt refusal,
  the fold equivalence (Proven per claim on both nets) and the fold equal
  to the one-attempt net, `TurnRunsTest` hold tests, `AdkSeamsTest` (the
  claim under the lock, attempts against ADK's own loop, own failure),
  `PetriWorkflowRetryParityTest` (a failure the policy does not name, the
  two terminal tests as parity tests, the rejected input retried).
  A dynamic-child retry test at workflow level is impossible: a node that
  calls `ctx.runNode` must rerun on resume, which the compiler refuses;
  the carry is pinned at seam level instead.
- **Gate.** `./mvnw -B -o verify`: 510 + 9 tests, 0 failures, 0 skipped;
  javadoc clean; SpecFixturesTest and ReadmeDiagramsTest unchanged (no
  golden net has a retry policy).
- **Mutants** (`mut-v2/`): 17 killed (retry branch, decision skipped,
  backoff timing, no backoff, CancelRetry gone, hold gives back, hold
  fails the turn, own-failure check, shouldRetry ignored, attemptCount
  not written, child maps not carried, net output dropped, carried always,
  carried never, claim reset gone, fold drops Run, fold drops failure
  branches); 1 survives: the claim lock (claims start on the one
  orchestrator thread, so the lock is redundant with libpetri's executors;
  kept per the contract). A `disposed` hook I tried in `NetNodeBase`
  survived its mutant too (ADK already refuses the next attempt once the
  caller ended), so it was removed: `NetNodeBase` is unchanged.
- **Static.** lizard -C 10: 0 warnings (avg CCN 1.5). PMD: 71 findings on
  the 7 main files (41 on HEAD's 6), the same kinds (reflection catches,
  accessibility, synchronized, field names).
- **Deviations.** The workflow timeout refusal drops "runs terminals one
  at a time" (no longer true). A rejected input is now retried by the net
  (difference 1 changes: one error event at the workflow's path instead
  of one per attempt). A disposed turn's net waits out a pending backoff
  (no abort family), the next attempt runs nothing.
- **Open risks.** A replayed terminal's `adoptReplayedOutput` needs the
  caller DELEGATED; a sibling's emit or a sibling's failed attempt
  (`releaseOutputDelegation`) between its claim and its replay withdrew
  the claim and failed the turn. Fixed in review round 1 (class C):
  `ChildRuns.run` takes the replayed output all the same. Writing the
  final `attemptCount` works on Java 25; a JDK enforcing JEP 500 will
  refuse it (round 1, class B: the attempt then fails at once with a
  `WorkflowConfigurationException` naming the member). A session-end
  `close(key)`/`close()` waits until the net is quiescent: made while a
  node of a running turn waits to retry, it waits for the rest of the
  turn (the node's remaining attempts and backoffs, and the nodes after
  it, run after the session ended); made after the turn was disposed, it
  waits only for the pending backoff. Under ADK's default policy the
  backoffs add up to at most 15 s (rounds 3 and 4; no abort family by the
  contract, roadmap 4 adds `Wf_AbortTurn` and `Wf_N_DropRetry_*`).

## Review round 1 (28 findings: 1 major, 27 minor, all confirmed)

Fixed by class, not by instance.

- **A. Seams required beyond their use** (adk-parity-1, tests-1).
  `ChildRuns.check()` no longer calls `NodeAttempts.check()`;
  `refuseRetries` calls it only for a node with more than one attempt,
  and `backoffs`/`attempt` require the seams only then. The carry
  (`childRunCounts`/`childRuns`) is kept, for roadmap slice 4's agent and
  rerun-on-resume nodes, and every description of it (NodeAttempts'
  javadoc, spec/07 WF-005, ADR 0014 decisions 5 and 7, CLAUDE.md, the
  coverage matrix, the upstream draft) now says no compiled workflow
  reaches it while rerun-on-resume nodes are refused, and that it is
  pinned at seam level only. New test
  `AdkSeamsTest.a_workflow_without_retries_compiles_when_a_retry_seam_moved`:
  ADK's and this package's classes loaded anew by a test class loader
  with `RetryConfig.shouldRetry` renamed in the class bytes; a retry-free
  workflow compiles, a retried one fails naming the member.
- **B. A runtime seam failure misattributed or hanging the turn**
  (concurrency-1, concurrency-2). (1) The run's error handling moved to
  `WorkflowCompiler.settle`, which never throws: a retry decision that
  throws fails the turn with a `WorkflowFailure` naming the node and the
  throw. (2) `Seams.resolve` checks `shouldRetry` returns `boolean` and
  `delayFor` a `Duration` (`NodeAttempts.declared`), and that
  `NodeExecutionState` is not a record. (3) `continueFrom`'s writes go
  through `NodeAttempts.written`: a failure becomes a
  `WorkflowConfigurationException` naming the member, which ADK's
  `shouldRetry` never retries. A probe of the final-field write at resolve
  time needs a `NodeExecutionState` instance, which only ADK's
  package-private builder makes (more reflection), so it is not done; the
  record check is the cheap part. Tests: `TurnRunsTest.a_retry_decision_that_throws_fails_the_turn`
  (tests `settle` directly), `AdkSeamsTest.a_seam_whose_return_type_changed_counts_as_moved`
  (tests `declared` directly), `AdkSeamsTest.a_write_refused_inside_an_attempt_names_the_seam_and_is_not_retried`
  (tests `written` directly, then runs an attempt that fails with its
  exception and checks the net's retry decision says no, where a plain
  failure says yes). No package-private hook was added. (Superseded:
  round 2 added the `countWrite` hook and ran a real attempt 2; round 3
  replaced the hook with writes handed to one attempt, `Writes`.)
- **C. A replayed terminal's claim withdrawn off the lock** (concurrency-3).
  A structural fix exists without new reflection: ADK's adoption fails
  only after the child run succeeded, and ADK keeps a successful run's
  entry. `ChildRuns.run` (with an output lock) maps an
  `IllegalStateException` to the replayed output when ADK holds the run as
  finished with an output no event carried; the net writes the turn's
  output itself, so the adoption is not needed. New test
  `PetriWorkflowParityTest.a_siblings_failure_between_a_replayed_claim_and_its_adoption_keeps_the_output`:
  the replayed terminal's input decoding (a record constructor, which ADK
  runs between the claim and the adoption) holds the window open until a
  sibling's retried failure has withdrawn the claim (it watches the
  caller's output state); natively the same turn succeeds, and compiled
  the traces match. Without the fix it fails with "Node 'wf' adopted a
  replayed output without a pending delegation". Docs: ADR 0014
  decision 7, ADR 0002's re-check list, `ChildRuns.run` and
  `TurnRuns.outputLock` javadoc say the lock orders only our own claims.
- **D. Tests that could not fail for their target** (net-design-1,
  net-design-2, tests-2, tests-4, tests-5, tests-7, tests-8, tests-9).
  `PetriWorkflow.net(boolean folded)` is what `verify` proves; the fold
  test asserts the run net holds `Wf_N_Retry`, `Wf_N_Backoff1` and
  `wf/N/retry1` (and the folded one not), and verifies both at k = 1 and
  2 on three shapes (one retried node, the capped fan-out, a join of two
  retried predecessors), Proven per claim. A budgeted-loop shape was
  tried and declined: its run net takes 40.9 s at k = 1 and 127 s at
  k = 2 (b retried twice, budget 1; Proven on both), and with two retried
  nodes at budget 2 already 49 s at k = 1, too slow for the gate.
  tests-2: "b attempt 1" asserted on both sides first. tests-4: the
  disposed-turn test starts the session's next turn, which has not
  answered before `clock.advance(DELAY)` and answers after. tests-5:
  `ManualClock.awaitTimer()` (waits until the executor parks on a timer)
  replaces the sleep, and the test asserts the timer is due exactly the
  delay away; the real-time parity margins are wider (backoff 1000 ms,
  sibling after 300 ms, constants documented). tests-7: a retried
  terminal's `Wf_t_Retry.resets()` equals `Wf_t_Run.resets()`
  (`terminal(t)`). tests-8: `AdkSeamsTest.the_compiled_backoffs_are_the_waits_of_adks_own_runner`
  runs a native retried node (factor 3) on an RxJava `TestScheduler` set
  as the runner's scheduler and compares the measured waits with
  `NodeAttempts.backoffs`. tests-9: the capped Run's XOR is asserted
  exactly (the retry branch `and(retry1)` alone), and
  `PetriWorkflowRetryParityTest.a_capped_node_keeps_its_slot_through_its_backoff_as_natively`
  compares the event order with native under `maxConcurrency(1)`.
  The 4-argument `ChildRuns.run` (concurrency-4) is gone; `AdkSeamsTest`
  has a `runChild` helper.
- **E. Doc restatements** (docs-upstream-workaround-table-stale [major],
  docs-disposed-turn-drain-restatements, docs-python-arc-differences-incomplete,
  docs-fold-equivalence-overstated, docs-coverage-matrix-missing-tests,
  docs-delay-refusal-missing, docs-jitter-wording, docs-stale-claim-wording,
  net-design-3, tests-3, tests-6, adk-parity-2, adk-parity-3,
  adk-parity-4). The Java upstream draft names both classes, `startChild`
  instead of `runChild`, `outputEmitted()` and `isDelegatedToANode()`,
  says "on main, unreleased", has the `isDelegatedToANode` condition in
  `takeOutput`, and describes the lock race in Part 4's alternatives. The
  Python draft's table matches `compiler.py`; it now names
  `_delegates_item_retry` among the members outside the proposal.
  Grepped and fixed every other restatement: the disposed-turn drain
  (guarantees, ADR 0014 decision 4, WF-011 row), the Python arc
  differences and `Wf_N_DropRetry_*` (decision 4), the fold qualification
  (CHANGELOG, spec/07, guarantees, ADR 0014, `PetriWorkflow.verify`,
  `WorkflowCompiler.fold`), the delay refusal (spec/07, CHANGELOG,
  coverage matrix), the jitter wording incl. jitter > 1 (NodeAttempts,
  WorkflowCompiler, ADR 0014, spec/07, CHANGELOG), the claim wording (two
  test javadocs, two test comments, java/README), ADR 0014's dating of
  `startChild` (slice 4; `runChild` before), the timing-difference list
  (three, incl. the undrawn jitter, plus the rejected input), spec/07's
  one error event, the coverage matrix (the disposed-turn test, the fold
  pin, the replay tests, the new seam tests), and the reflective-member
  lists (ADR 0014 Context and decision 7, ADR 0002, CLAUDE.md).

**Mutants** (`mut-r1/`): 10 mutants, all killed (11 runs): the replay recovery removed, the
seams required for every compile, `settle` rethrowing, the return-type
check off, `written` raising an `IllegalStateException`, the retried
terminal's reset dropped, the retry branch giving the permit back (killed
by the structure pin and by the capped parity test), the backoff index
off by one, `net(false)` proving the folded net, the release of the next
turn skipped on a disposed turn (`doOnTerminate`). Two mutants survived:
holding a cancelled run instead of ending it, and releasing the next
turn only after a turn with no error (the disposed turn ends with none).
Corrected in round 2: the first did reach its path. The disposed turn's
next attempt is ended through the cancel branch; held instead, it hands
nothing back, `Wf_a_Retry` fails (`OutViolationException`), NetNodeBase
discards the session's runner, and the next turn's fresh net gives the
same answer and marking. `NetHealth` now fails the test on that
transition failure, and the mutant is killed. The
`written` test calls the helper directly: a `continueFrom` that bypassed
it would survive (no JDK here refuses the write). (Superseded: round 2's
test ran a real attempt 2 and killed that bypass, round 3's pins both
writes.) tests-2's target (a
regression that runs terminals one at a time) has no one-line mutant.

## Review round 2 (17 findings: 3 major, 14 minor, all confirmed)

Fixed by class. Class 1 came back from round 1, so its shared mechanism
is fixed, not each test.

- **1. Tests passing because another mechanism covers for them** (major:
  concurrency-1, tests-disposed-turn-masked-by-runner-discard,
  tests-replay-race-test-flaky; minor: net-design-1).
  (a) New test support `NetHealth` (JUnit extension, `workflow/`): every
  workflow parity and clock test (`PetriWorkflowParityTest`, `...Dag...`,
  `...Route...`, `...Retry...`, `...RetryClock...`,
  `SharedSessionResumeTest`) registers it and builds its nets with
  `health.factory()`. It decorates the event store the runner's
  `failures()` reads and fails the test, after its `@AfterEach`, on a
  transition failure the test did not name with `expect(...)` (removed in
  round 3, unused; timeouts recorded too). A
  transition failure is the only thing that makes `NetNodeBase` discard
  a runner, so no failure means the session kept its runner. No test
  expects one today. (b) A recovery test asserts that the path ran:
  `ChildRuns.RECOVERED_REPLAYS` (package-private counter) must rise by 1
  in the replay race test, and greet's body must run once on both sides
  (superseded in round 3: a DEBUG log of the recovery, no counter).
  concurrency-1: `NodeAttempts.countWrite` (package-private, volatile,
  superseded in round 3 by `Writes` handed to one attempt;
  the reflective write by default) lets the test stand in a refusing
  write; the test now runs attempt 2 through `ChildRuns.run` and asserts
  a `WorkflowConfigurationException` naming
  `NodeExecutionState.attemptCount`, the body not reached, and
  `retries()` false; beside it a real attempt 2 counts 2 and is retried.
  Replay race: quiet's first run waits until the session holds greet@1's
  output event (`awaitStored`), in `replayBesideRetried` and
  `answerBesideFailingOnce`; both tests assert greet's event and the
  workflow's replayed output once each. net-design-1: the clock test runs
  four attempts (third backoff 4 s, `retry3`), and
  `with_four_attempts_the_retry_offers_both_later_retry_places` pins
  `Wf_a_Retry`'s exact XOR at A = 4; ADR 0014 decision 5 says the attempt
  number is in the token's colour. The clock test's `tearDown` now moves
  the clock while it closes: a failing clock test left a backoff pending
  and the close's drain hung the build (found by the retry-place mutant).
  The round-1 mutant note is corrected above.
- **2. Seam resolution checks uneven** (concurrency-2). One resolver,
  `AdkMembers`, for `ChildRuns` and `NodeAttempts`: method parameter and
  return types (`startChild` `Maybe`, `outputEmitted`/`isDelegatedToANode`
  `boolean`, `markOutputEmitted` `void`, `nextChildRunId` `String`,
  `childRuns()` `ConcurrentMap`, `shouldRetry` `boolean`, `delayFor`
  `Duration`), field types (`FunctionNode.body` `NodeBody`,
  `childRunCounts`/`childRuns` `ConcurrentMap`, `attemptCount` `int`),
  `setAccessible` per member, the unreachable message and `rethrown`
  shared. `ChildRuns.Resolver` and `NodeAttempts.declared` are gone.
  Tests: `a_seam_whose_type_changed_counts_as_moved` (a method's return
  type, a field's type, the member named) and
  `a_moved_child_run_seam_fails_the_compile_naming_it` (the moved-seam
  class loader, generalised to `MovedSeam(owner, from, to)`, renames
  `isDelegatedToANode`).
- **3. Generated-name collisions** (net-design-2). `refuseClashes` runs
  in `compile` right after `plan`, on the built net (only there do all
  generated names exist, and a name a later change adds is covered too):
  duplicate transition or place names are refused, naming the nodes
  whose names the clash holds. (Round 3: the place half could not fire,
  libpetri merges same-named places first; places are now checked in
  `plan()`.) Test
  `generated_names_that_clash_are_refused_naming_the_nodes` (`Edge_x`
  beside `x->Retry` and `x->Run`, both budgeted; without the budget it
  compiles).
- **4. Docs** (adk-parity-1, concurrency-3, docs-adr0007-quiet-rule-not-java,
  docs-adr0002-touched-surface-and-public-seams-stale,
  docs-spec07-wf005-java-note-splits-python-text,
  docs-return-type-note-only-names-startChild,
  docs-reflective-lists-omit-outputstate-type,
  docs-undrawn-javadoc-jitter-recurrence, and the orphaned TurnRunsTest
  javadoc, one finding under three ids: adk-parity-2, concurrency-4,
  tests-orphan-javadoc-turnruns). A rejected attempt the net retries
  leaves no event: reworded in `PetriWorkflow`, ADR 0014 decision 5,
  spec/07, CHANGELOG and the coverage matrix, and pinned by
  `a_rejected_attempt_the_net_retries_leaves_no_event`. The input
  decoding under the output lock: ADR 0014 decisions 5 and 7, ADR 0002,
  the upstream draft, `ChildRuns.run`, `TurnRuns.outputLock`; "short"
  dropped (the cause was wrong, corrected in round 3: the decoding stalls
  the whole net through the orchestrator thread, and the lock is
  uncontended). ADR 0007's scope and consequence name Java's quiet-free
  backoff. ADR 0002's touched surface and ADR 0014's public seams list
  slice 4's classes and members. spec/07's Java note moved to the end of
  WF-005, with a line that Python's nested nets, workers, agents and
  `from_compiled` have no Java counterpart. The return-type note now
  lists every checked type. `NodeExecutionState.OutputState` added to
  the three reflective lists; `attemptCount (read)` dropped; Part 4
  names `recordDelegatedOutput`. Jitter: grepped every restatement;
  `UNDRAWN`'s javadoc and the upstream draft's "jitter-free" fixed.

**Declined:** none.

**Mutants** (`mut-r2/`), each with only its target changed, all killed:
the round-1 `cancelend` (settle's cancel ends to hold; now killed by
`NetHealth`), `continueFrom` writing past `written`, the replay recovery
removed, the recovery bypassing `replayed` (killed by the counter), the
retry place `Math.min(attempt, 2)`, `later` without `retry3`, the
resolver's return-type check off, its field-type check off, a moved
`isDelegatedToANode` tolerated, the clash refusal removed.

## Review round 3 (18 findings, none critical or major after verification)

concurrency-settle-error-escapes was refuted (no reachable Error); left
as is.

- **1. Test-only state in production statics**
  (tests-production-test-hooks-global, concurrency-test-hooks-in-production-statics,
  tests-childmap-write-wrapper-unpinned, tests-nethealth-overclaims-and-dead-expect,
  concurrency-nethealth-expect-unchecked). `NodeAttempts.countWrite` and
  `ChildRuns.RECOVERED_REPLAYS` are gone. A later attempt's writes are a
  `NodeAttempts.Writes` (count, carry) handed to one attempt: the
  compiler's are ADK's reflective writes (`Seams` implements it), and
  `AdkSeamsTest` hands a refusing one to one `attempt(...)` call only.
  The test runs attempts 1 and 2 under one run id in one `TurnRuns`, so
  attempt 2 writes both the count and the carry; each refused in turn
  gives a `WorkflowConfigurationException` naming its member, the body
  not reached, `retries()` false. The replay recovery logs at DEBUG
  (it swallows an error that nothing else reports); the race test
  captures that one record on the `ChildRuns` logger. `NetHealth.expect`
  removed (no caller); it records `TransitionTimedOut` too, the other
  event `failures()` carries, and its javadoc says exactly that.
- **2. A close during a backoff** (concurrency-close-waits-out-backoff,
  minor after verification). No abort family by the contract. Documented
  in the `PetriWorkflow` javadoc beside the close example, ADR 0014
  decisions 2 and 5, roadmap 3 and 4 (`Wf_AbortTurn` plus
  `Wf_N_DropRetry_*`), CHANGELOG, spec/07, guarantees, the coverage
  matrix and the open risks. Pinned by
  `a_close_during_a_backoff_waits_it_out_and_the_attempt_runs`: the close
  has not returned 300 ms after the backoff's timer is set, returns once
  the clock reaches its end, and attempt 2 ran. `tearDown`'s clock pump
  stays as a safety net only, so documented; with the pump removed the
  close test still passes.
- **3. Decoding stall misattributed** (concurrency-decoding-stall-misattributed).
  ADK decodes a child's input inline in the run action, on the net's one
  orchestrator thread, for every node, so a slow decoding holds up the
  whole session net; the output lock is uncontended. Corrected in
  `TurnRuns.outputLock`, `ChildRuns.run`, ADR 0014 decisions 3 (new
  text), 5 and 7, ADR 0002's re-check, the upstream draft and the
  round-2 note above. Grepped "under the lock" and "sibling terminal":
  no other site blames the lock.
- **4. The name-clash refusal** (net-design-1, adk-parity-1,
  docs-name-clash-refusal-not-in-adr-or-spec). The place half could not
  fire: libpetri merges two places of one name and type before the check
  sees them. `refusePlaceClashes` runs in `plan()` on the generated
  names: only a budgeted edge's places join two node names (with `->`,
  which a node name may hold), so it compares those; every other place
  name is `wf/`, one node name, and a fixed `/`-led suffix, and a node
  name holds no `/` (stated in its javadoc). `refuseClashes` keeps the
  transition half. Test
  `budgeted_edges_whose_places_clash_are_refused_naming_the_edges`
  (`a -> b->c` beside `a->b -> c`); the transition test adds `x->Run`
  with no retry policy. The examples now say `x->Run`, or a retried
  `Edge_x` beside `x->Retry`; the refusal is in ADR 0014 decision 5's
  list, spec/07's scope paragraph and `compile`'s `@throws`.
- **5. Docs** (docs-reflective-member-lists-incomplete-at-other-sites,
  docs-adkmembers-missing-from-scope-and-upstream, adk-parity-2,
  tests-stale-mutant-notes). `OutputState` in ADR 0014's Context list
  and `ChildRuns`' javadoc, "these six", `SharedChildRun.result` a
  `SingleSubject` in decision 7; `AdkMembers` in ADR 0014's scope, the
  upstream draft, ADR 0002's re-check and the CHANGELOG. `backoffs`
  says Python rounds to whole ms with a 1 ms floor and waits the delay
  with no spread for a jitter above 1. Stale round-1 and round-2 notes
  marked superseded.
- **6. Stray file** (docs-stray-b-out-in-test-sources, tests-stray-b-out,
  concurrency-stray-b-out). `b.out` deleted; the untracked files left are
  the slice's own.

**Declined:** none.

**Mutants** (`mut-r3/`), one target each, all killed: `continueFrom`
writing the count past `written`, writing the carry past `written`, the
replay recovery removed, the recovery bypassing `replayed` (killed by the
log record), `cancelend`, the place-clash refusal removed, the
transition-clash refusal removed, a close that does not wait for the
net (`PetriRunner.shutdown` skipping its wait). The close test also
passes with `tearDown`'s pump removed, so it does not rely on it.

## Review round 4 (8 findings, all minor and confirmed)

Round 4 had no critical or major finding, so `refs/review/slice4-v2-r4`
passes the stop rule. These are the final polish.

- **1. A close during a backoff, stated once** (tests-close-during-backoff-docs-overgeneralise-live-turn-case,
  adk-parity-1, concurrency-close-blocks-through-whole-turn,
  docs-close-wait-minutes-overstated, docs-guarantees-close-sentence-antecedent).
  The round-3 text said the close waits out the backoff and the remaining
  attempts still run. That held for a live turn only, and it read as if
  the close returned after the first backoff. One statement now, at every
  restatement (the `PetriWorkflow` javadoc, ADR 0014 decisions 2 and 5,
  CHANGELOG, spec/07, guarantees, the coverage matrix, the open risks):
  a close waits until the net is quiescent. With a running turn that is
  the rest of the turn (remaining attempts, backoffs and successors).
  With a disposed turn it is the pending backoff only, and the next
  attempt starts nothing. Under ADK's defaults the backoffs add up to at
  most 15 s (1, 2, 4, 8 s); decision 2 gives 91 s for 8 attempts. In
  guarantees, the clause now follows "the next turn is admitted once the
  net has ended the disposed one". The live test is renamed
  `a_close_during_a_backoff_of_a_live_turn_waits_for_the_rest_of_the_turn`.
  In it, a fails twice and t follows. The close is still open after
  backoff 1, the next timer is 2 s away, and the close returns only after
  backoff 2, with the log `a 1, a 2, a 3, t ran`. The new test
  `a_close_after_a_disposed_turn_waits_only_the_pending_backoff` has a
  node failing every attempt. The close is open until backoff 1 ends, and
  then returns with only attempt 1 logged.
- **2. Input decoding escapes the node's timeout** (adk-parity-2). Now a
  documented known difference in the `PetriWorkflow` javadoc (one timing
  difference), ADR 0014 decisions 3, 5 (four timing differences) and 7,
  `NodeAttempts`' "times out each attempt", `ChildRuns.run`, ADR 0002's
  re-check, the upstream draft, spec/07, the coverage matrix and the
  CHANGELOG. Pinned by
  `a_slow_input_decoding_times_out_natively_but_not_compiled`. The port
  type's constructor takes 600 ms against a 200 ms timeout. The native
  turn fails with `NodeTimeoutException`; the compiled node answers.
- **3. Mistyped budgets** (net-design-1). `refusePlaceClashes` looks only
  at budgets that name an edge (`edges(workflow)`, shared with
  `refuseBudgets`). Test
  `mistyped_budgets_that_would_clash_are_refused_only_as_naming_no_edge`.
- **4. Upstream draft** (docs-upstream-recover-sentence-misplaced). "We
  recover by taking the replayed output anyway" is back after the
  `adoptReplayedOutput` sentence. The decoding sentence follows it,
  starting with "Separately,". It now names the timeout too and says
  neither has a workaround on our side.
- **5a. Fixed sleeps.** The sibling tests in `PetriWorkflowRetryParityTest`
  now fail on an explicit signal, not 300 ms after a's attempt began:
  - a sibling failure cancelling a node waiting to retry, and a
    terminal's failure cancelling its sibling's retry: the sibling waits
    until a's attempt-1 error event is in the session (`awaitErrorStored`).
    That works the same on both sides.
  - the rejected attempt the net retries: compiled, the rejection leaves
    no event, so the signal is per side. Natively it is the error event;
    compiled, `wf/a/retry1` holds a's run.
  - a terminal out of attempts: a's last attempt waits until b runs, and
    b blocks until it is cancelled. The test then waits for "b cancelled"
    instead of sleeping.
  `FAILS_AFTER_MS` is gone. The fixed waits left bound negative
  assertions only, and each says so: `pastTheBackoff()`, the clock
  tests' 300 ms "the close has not returned" and the disposed test's
  200 ms.
- **5b. Claim statements.** Checked every statement that names which
  claims a change affects. The places checked: the `PetriWorkflow`
  javadoc, ADR 0014 decision 6, the guarantees table, spec/07, the
  CHANGELOG and `WorkflowCompiler.fold`. They were checked against
  `safetyClaims` and `verify` as built: on the folded net, the run net
  and the routes tests (no "one terminal run at a time"). All match. The
  contract above was loose: "the claim's proof claims" is now its one
  claim, "one terminal run at a time", with every other claim unchanged.
  The nets without retries lose `wf/outputClaim`, its arcs and its
  claim.

**Declined:** none.

**Mutants** (`mut-r4/`), all killed:
- the place-clash check over every budget key (the mistyped-budgets
  test);
- `Wf_N_CancelRetry_*` never enabled: all three signal-based sibling
  tests time out compiled;
- `cancelend` against the disposed-then-closed test, killed by
  `NetHealth`: the hold fails `Wf_a_Retry`, which would discard the
  runner;
- a close that does not wait for the net: both close tests.

**Gate:**
- `./mvnw -B -o verify`: 526 + 9 tests, 0 failures, BUILD SUCCESS.
- javadoc: clean.
- `PetriWorkflowRetryParityTest` and `PetriWorkflowRetryClockTest`: 5 of
  5 runs green.
- lizard `-C 10 -w` on the 9 main files: 0 warnings (avg CCN 1.6).
- PMD: 74 findings, the same set as round 3.

# Java workflow slice 4: node retries and timeouts (ADR 0014 roadmap 3)

## Contract

**Decision (ADR 0014 roadmap 3, already taken):** retries stay with ADK.
`NodeRunner.runAttempts` retries a child under `node.config().retryConfig()`
(backoff on the invocation's scheduler, `ctx.attemptCount()`), and
`withTimeout` fails an attempt with `NodeTimeoutException`, for every child,
`runChild`'s dynamic children included. ADK Java does not pass a
workflow's policy to its children (unlike Python, WF-005). So a compiled
run is one net transition whatever its attempts: the net, the claims and
the proofs are unchanged ("the loop folds into the run").

**Inventory.** Writers: `WorkflowCompiler.refuseConfig` (node and
workflow), `refuseWorkflowOptions`; `PetriWorkflow` passes the workflow's
`NodeConfig` to its own node (`NetNodeBase`), so ADK's `NodeRunner` applies
a workflow timeout to the compiled node. Boundaries: `ChildRuns.run`
(dynamic child, reclaim), `TurnRuns` cancel (disposing the shared child
run cancels its backoff timer: `SharedChildRun.leave`), the output claim.

**Tracer probe (scratch copy, refusals lifted), native vs compiled:**
SAME for a retry that succeeds, retries exhausted, a timeout, a timeout
with a retry, a retrying terminal, a retrying terminal beside another, a
retrying join predecessor, a workflow timeout over two turns, and a
non-terminal sibling failing during a backoff (cancelled as natively).
DIFF: (1) a workflow retry: natively the workflow reruns and replays its
finished nodes; ADK does not retry a failure passed on from a `runNode`
child, and the compiled node cannot replay; (2) a terminal failing while
another terminal waits in backoff: terminal runs take turns at the output
claim (slice 3's known difference), so the waiting one starts after the
running one ends, retries and backoff included, and its failure comes
later, after the other's output event.

**Scope (revised in round 1):** compile a function node's retry policy and
timeout (ADK gives a `JoinNode` neither). **Refused still:** the workflow's
own retry policy and timeout (new messages saying why; the timeout was
first compiled, then refused again in round 1: it times the compiled
node's whole turn, whose timing is not the native one). **Non-goals:** Python's net-side
retries with timed backoff places, `requestInput`, agent nodes, an
enclosing workflow's retry (already served, ADR 0014 decision 5).

**Must change:** `WorkflowCompilerTest.node_retries_and_timeouts_are_refused`
(becomes: compiled, arcs unchanged), `workflow_options_are_refused` (both
stay refused, with the reasons). **New:** parity tests for the
SAME shapes and the cancel during backoff; a test pinning the terminal
serialization consequence (documented difference). **Must stay:** every
other workflow test, the structure tests (a retry changes no arc), the
proofs.

## Checklist
- [x] Contract (this block), tracer probe
- [x] Lift refusals, parity tests, docs (ADR 0014 decision 5 and roadmap 3,
      spec WF-005 Java note, coverage matrix, CHANGELOG, CLAUDE.md, README)

## Build notes

- `PetriWorkflowRetryParityTest` (8 tests); the parity harness helpers of
  `PetriWorkflowRouteParityTest` are package-visible for it.
- The claim-order test accepts either terminal taking `wf/outputClaim`
  first (libpetri fires concurrent runs in no fixed order).
- `a_node_on_or_after_a_cycle_is_checked` now uses `waitForOutput` as its
  refused construct.
- Mutants (all killed): node retry refused again, node timeout refused
  again, the workflow retry allowed, the workflow timeout refused again,
  `TurnRuns.failTurn` not cancelling.
- Gate: `./mvnw -B -o verify` 495 + 9 green, javadoc clean, lizard no
  function over CCN 10, PMD silent on the new test.
- Round 1 (4 lenses, each verified). Major, fixed:
  - F1, F4/C4, T3 (one class: a workflow timeout clocks the compiled
    node's whole turn, which waits at the session's turn gate and runs
    terminals one at a time, so it can time out where native succeeds or
    fails with the conflict): the workflow's own timeout is refused again,
    as its retry is. A node's timeout is unaffected: it starts once the
    node runs, after the output claim.
  - D1, D2/F2: spec/07's Java paragraph, a WF-005 Java sentence and
    java/README now state the scope.
  - D3: PetriWorkflow's javadoc names the fourth event difference.
  - D4/C1, F3: the backoff-cancel test could not fail; b now waits for a's
    first attempt, and each side waits past the backoff before checking.
  Minor, fixed: D5 (ADR 0002 names runAttempts, backoff, withTimeout, the
  only retryConfig reader, the scope cancel), D6, D7, D8, T1 (an "xy"
  first turn: p holds the claim through its backoff), T2 (the timing bound
  is gone), T4 (retried nodes on a cycle: run ids and routes), T6 (the
  arcs test compares every arc, the timing and the places), F5/C3 (thread
  note). Refuted: D9 (the import was already gone), T5 (native also keys
  on the final attempt). Declined: C2 (close during a backoff waits for
  it, unverified, and it is the registry's unchanged teardown, so it is
  not documented).
- Round 2 (3 lenses, each verified). Major, fixed: K1 (a claim holder that
  fails in the end decides the turn's error, not the native first
  failure; the ADR, javadoc, spec/07 and CHANGELOG now say so, pinned by
  `a_terminal_failing_after_its_retries_decides_the_turns_error`), D1 (the
  count of event differences is four everywhere), D2/D3 (the paragraph
  named the wrong terminal). Minor, fixed: D4/K3 (each attempt is timed),
  D5/K2 (a JoinNode has no retry or timeout; thread note), D6 (order of
  p and q not fixed by the net), D7/T6 (contract), D8 (wording), T1 (a
  retried terminal alone and beside another), T2 (the event difference
  asserted, per order), T4 (400 ms timeouts), T5 (refusal reasons).
  Refuted: K4 (the claim arc is pinned structurally), K5 (the default
  executor sorts stably). Plausible, declined: T3 (the per-attempt timer
  starts after the claim by construction; K4's verifier shows the arc is
  pinned). Both claim-order tests take the a-first (differing) branch on
  the default executor, checked with a throwing probe in each branch.
  `assertSameAsNative` now requires non-empty native turns, so two empty
  turns cannot compare equal.
- Round 3 (3 lenses, each verified). Major, fixed: K1 (a rejected input on
  a retried node: natively each attempt rejects and is retried, compiled
  the caller checks once; known difference 1 extended everywhere, pinned by
  `a_rejected_input_is_not_retried_when_compiled`: 3 native rejection
  events at the node's path against 1 at the workflow's), D1/D3/K3 (the
  terminal difference, back for the third round: fixed as a class by one
  rule in ADR 0014 decision 5, *Terminals that take turns*: a turn's
  terminal events and error are those of its terminals run one after
  another, up to the first failure; every other doc states that rule and
  points to it), D2 (the reason for refusing the workflow's retry was
  wrong: ADK does not retry a failure passed on from a child run, so the
  compiled workflow would never retry; message, ADR, CHANGELOG fixed).
  Minor, fixed: K2 (an inline scheduler's backoff sleeps the orchestrator
  thread: documented), D4, D5, D6, D7, D8 (Consequences bullet), D9
  (reflow), K4/T4 (javadoc), T1 (a's first error event asserted, so a was
  in its backoff), T2 (the a-first order asserted; the default executor
  keeps ties of priority and enablement time in transition id order, and a's run is compiled first). Refuted: T3.
- Round 4 (3 lenses, each verified). Major: D1/K1 (the terminal rule
  missed a non-terminal's failure cutting the sequence; rule restated: the
  turn's first failure, of any node, ends the turn and a waiting terminal
  sends nothing), K2 (the caller decodes the input once for all attempts;
  natively each attempt decodes afresh, so a body that changes a converted
  input sees its change on the retry; documented under difference 1), D2
  (the inline-scheduler note was false: each session's net has its own
  orchestrator thread; corrected). Minor, fixed: K3 (not "never"), K4
  (only retried attempts reject again), K5/T4/D5 (pointer), K6/D4
  (CHANGELOG qualifier), K7/T5/D6 (coverage, pinned-by), D3, D7, D8
  (reflow, partly), K8 (failing attempts set other routes), T2 (300 ms
  backoff), T3 (200 ms). Refuted: T1. ESCALATED: the terminal difference
  returned for the fourth round; asked the engineer whether to narrow the
  scope or accept the documented difference.
- Mutants after round 1: workflow timeout allowed (killed); `Run.cancel`
  not disposing SURVIVES, because ADK's activation scope of the failing
  workflow node also cancels its child runs. The ADR names both.
- CI: `0a83af2` failed on the javadoc (`<D/k>` in WorkflowCompiler) and a
  transient apt 403 on python 3.14; `82fcd34` escapes it, CI green.
- [ ] Mutants, static checks, review rounds to a clean review, gate, commit,
      push on the user's word

# Java workflow slice 3: routes and budgeted back edges

Research (read-only, three lanes): `research-routes/{python,adk,java}.md` in
the session scratchpad. Native probes P1 to P13 there.

## Contract (builders and reviewers get this block verbatim)

**Goal.** `WorkflowCompiler` compiles ADK Java 2.0.0 workflows with routed
edges (`Route.Tag/Num/Flag`, `Route.Default`), several terminals and cycles
(with or without a caller back-edge budget, ADR 0007), with the Python
compiler's names. The compiled run gives the native run's events,
outputs and failures, except where listed below.

**Inventory (paths, writers, boundaries).**
- `WorkflowCompiler`: `plan` (refusals), `graph` (edges keep their routes;
  Kahn order over the graph minus budgeted edges; `terminals` as a list),
  `structure` (route XOR alternatives, unmatched places, edge and budget
  places, `Wf_Edge_A_B` / `_Exhausted`), `bind` (`Wf_Start` seeds budgets),
  `run` (choose the alternative from `ChildRuns.Result.routes()`).
- `CompiledWorkflow`: terminals and budgets; `sinks`, `initialMarking`.
- `PetriWorkflow`: `Builder.backEdgeBudget(from, to, k)`, `verify(k)`.
- New typed run-time error (public, `@Experimental`, package `workflow`):
  `LoopBudgetExhaustedException`; ADK's `WorkflowConfigurationException`
  for two terminal outputs.
- `ChildRuns.Result.routes()` gets its first consumer; `ChildRuns` gains the
  output-claim reset (fifth reflective member).
- ADK seams read: `Edge.routes()`, `Edge.isUnconditional()`, `Route` and its
  record equality, `Route.Default.INSTANCE`. Pinned in `AdkSeamsTest`.
- Writers of net state: actions only (`run`, `Wf_Start`, `Wf_Edge_*`, ends).
  Turn boundary: `Wf_Start` seeds, every end resets budgets and unmatched.
  Threads: unchanged (actions inline on the orchestrator thread; children on
  ADK's scheduler; `TurnRuns` per turn).

**Decisions (the user, 2026-12-16).** Unbudgeted cycles compile, as in
Python; a selection matching several edges fans out as natively; full Python
parity now: loops and several terminals in graphs that fan out, the
terminal-conflict ends, `Wf_J_Latest_P` and kept join arrivals.

**Semantics (native = `Graph.nodesTriggeredBy`, `Graph.java:165-198`).**
1. Plan per node, in edge order: the realizable trigger SETS, one XOR
   alternative each. For every subset of the node's concrete route labels,
   the matched edges are those with a label in it; the set is the
   unconditional targets plus the matched targets, or plus every DEFAULT
   target when no edge matched. Equal sets are one alternative. An empty set
   (routed edges, no unconditional or DEFAULT edge, nothing matched) is
   `wf/N/unmatched`. A node with more than 10 distinct labels is refused (the
   alternatives grow as 2^labels).
2. At run time the action computes the native trigger LIST from the child's
   selected routes exactly as `nodesTriggeredBy` does (absent and empty mean
   none; `Default` emitted means none), outputs one token per entry (a target
   on two matched edges gets two tokens and runs twice, serially, as
   natively), under the alternative whose set equals the list's.
3. A routed node's output is every successor's input, `null` when it has
   none (P11). The sub-branch flag is the list's size > 1.
4. `wf/N/unmatched` is pending like a join arrival: it never holds a turn
   open, every end resets it, `Wf_Start` inhibits it. A turn whose branch
   ends there ends with no output, as natively (no error).
5. Terminals (nodes with no out edge): every terminal run uses `useAsOutput`.
   A terminal may run more than once and several may run in one turn, as
   natively (`Scheduler.java:239`, `505-566`): the latest output of a
   terminal is its output (`Wf_T_Run` resets `wf/T/terminalOutput`), and two
   or more terminals with an output fail the turn after everything ran with
   ADK's `WorkflowConfigurationException` and its message, count included
   ("Workflow 'wf': multiple terminal nodes produced output (n). ..."). The
   ends: `Wf_EndTurnConflict_<T...>` per subset of two or more terminals
   (inputs: their outputs; inhibitors: the other terminals; priority -95),
   so the count is the subset's size; more than 8 terminals is refused.
   ADK lets a non-`Workflow` parent delegate its output once per run
   (`NodeRunner.java:280`, `NodeExecutionState.java:667-680`), so:
   terminal runs take a net-wide `wf/outputClaim` token (Java only, one,
   given back on the run's end), and before a terminal claims again
   `ChildRuns` resets the parent's output state to none (a fifth reflective
   seam, `NodeExecutionState.outputState` / `NO_OUTPUT`, pinned in
   `AdkSeamsTest`), after which the new claim and the run's `outputFor` are
   native's. Zero terminals is admitted (no output).
6. Cycles. Back edges are the DFS back edges from START in edge order plus
   every budgeted edge; the order is Kahn's over the graph minus back edges.
   A budgeted edge A->B routes into `wf/edge/A->B`; `Wf_Edge_A_B` (priority
   10: edge + `wf/budget/A->B` + `wf/quiet` -> target + quiet) and
   `Wf_Edge_A_B_Exhausted` (priority -10, inhibited by the budget: edge +
   quiet -> `wf/failed` + quiet) fail the turn with
   `LoopBudgetExhaustedException("back edge A->B exhausted its budget of K")`
   at the workflow's path. `Wf_Start` resets each budget and seeds K tokens
   (structural arc: one); every end resets budgets. Edge places are work
   places. An unbudgeted cycle compiles and is listed by
   `CompiledWorkflow.unbudgetedCycles()` (Python's `approximated` finding);
   `verify` cannot show termination for it. Re-runs take new run ids
   (`a@2`), as natively. Fan-in to a non-join is admitted (each arrival is a
   trigger; natively each fired edge enqueues a trigger).
7. Joins on cycles, as Python (`compiler.py:668-680, 1198-1211`): a join on a
   cycle reads (keeps) START's arrival and the arrivals of predecessors it
   cannot reach; `Wf_J_Latest_P` (priority 40, `exactly(2)` of
   `wf/J/from/P` + quiet -> that place + quiet) keeps the latest arrival.
   Native probes decide each case; a case where native differs is pinned and
   documented.

**Refusals (new or changed), in `plan`'s one list.**
- a routed edge into a `JoinNode` (natively a predecessor that routes away
  still counts toward the barrier and the order of completions decides
  whether the join runs, `JoinNode.java:28-32`, P4; Python has no special
  case and neither matches);
- a node with more than 10 route labels; more than 8 terminals;
- a budget that names no edge, or a budget below 1;
- `route`, `cycle`, `terminals` and non-join `fan-in` refusals go away.

**Proofs (`verify(k)`).** Existing claims stay, names unchanged on route-free
nets with one terminal. With several terminals, per terminal "N keeps one
output" and "at most one terminal node outputs" is NOT claimed (it is a run
time failure natively, not an invariant). Per budget "the budget of A->B is
seeded once" (`placeBound(wf/budget/A->B, 1)`). "J takes one arrival from P"
only for joins off cycles. Budget, edge, unmatched and claim places: claim is
a sink (given back), the others are not.

**Non-goals.** Python's `multi_route='first'`; routed edges into joins; the
route-coverage lint; retries, timeouts, interrupts, agent nodes, YAML,
diagrams, spec fixtures, the abort family.

**Must-change tests.** `routes_are_refused`, `several_terminal_nodes_are_refused`,
`fan_in_to_a_node_that_is_not_a_join_is_refused`, `a_cycle_is_refused`,
`a_cycle_is_named_after_a_node_on_it...`: these constructs now compile; each
becomes a structure or parity test, and its refusal test goes.
New: route structure and names; parity with native for a router (each
route, DEFAULT, unmatched, a route with no output, a routed `Event`, a
selection matching two edges, two edges into one target), fan-in to a
function node, a terminal run twice, two terminals (the conflict error and
count), a budgeted loop (paths `a@1, b@1, a@2...`), exhaustion (typed error,
exact text, error event at the workflow path), an unbudgeted loop that exits,
a loop with no terminal, a join on a cycle (P6), the claim reset seam; each
new refusal; `verify` on a router, a loop, two terminals, a join on a cycle,
and a mutant per new claim.

**Must stay green unchanged.** Everything the java lane lists: every
existing `WorkflowCompilerTest` structure and proof test on route-free nets
(exact arcs and claim key sets), `AdkSeamsTest`, `PetriWorkflowDagParityTest`,
`PetriWorkflowParityTest`, `SharedSessionResumeTest`, `TurnRunsTest`,
`NetNodeBaseTest`, `SpecFixturesTest`, `ReadmeDiagramsTest`, the bench.
The mutant helper's `CompiledWorkflow` constructor call is updated, not its
assertions. A route-free single-terminal net keeps its exact arcs: the claim
place, conflict ends, budgets and unmatched places appear only when needed.

**Known differences to document (ADR 0014).** Terminal runs are serialized
(natively concurrent terminals overlap; event order between concurrent
branches is not fixed natively either). Resume by id stays refused (the
dynamic-child replay reruns a routing node, which may pick another route).

## Checklist
- [x] Contract (this block)
- [x] Tracer: routes (fan-out exact), parity green
- [x] Several terminals: claim seam, conflict ends, parity green
- [x] Cycles: budgets, unbudgeted, joins on cycles, parity green
- [x] Refusals, proofs, mutants (mutant run in progress)
- [x] Docs (ADR 0014, 0007 note, spec, coverage matrix, CHANGELOG, CLAUDE.md, java/README, guarantees)
- [x] Review rounds to a clean review of the fixed revision (3 rounds)
- [ ] Gate, commit, push on the user's word

## Build notes (changes to the contract, with reasons)

1. **Again places** (new, Java only). ADK admits a second edge on a pair
   only with disjoint routes, so one selection can trigger a node twice.
   libpetri outputs are sets (IO-015: a place twice in one AND branch is
   refused), so the second token went to the same place unseen by the
   proofs: the mutant "terminal run twice keeps its first output" PROVED
   "one terminal output". Fix of the class: the k-th token for one
   destination goes to `wf/S/trigger/k`, `Wf_Again_wf_S_trigger_k`
   (priority 10, takes and gives back quiet) moves it on; they are work.
   The mutant is now violated.
2. **Join refusal** (new). ADK Java's barrier is status-based
   (`Scheduler.enqueueBarrierTrigger`: every predecessor COMPLETED and not
   queued, inputs each one's latest output), not Python's consume
   semantics. The first refusal (two taken arrivals, one repeating) was
   too narrow (review round 1, class B below); now refused: every join with
   a predecessor that may run twice a turn outside the join's own loop.
   Refused instead of approximated, as the compiler refuses every other
   inexact construct; an exact status-based model is roadmap (it would
   also lift the routed-into-join refusal).
3. **START all routed**: ADK's validation refuses a routed edge from START
   (pinned in `AdkSeamsTest`), so that refusal branch was unreachable and
   is gone.
4. **Kept arrivals only where needed**: kept only for a join that may run
   more than once a turn; a route-free single-terminal DAG keeps slice 2's
   arcs exactly (its structure tests are unchanged). `Wf_J_Latest_P` is
   gone (round 1): with the wider join refusal no arrival can stack, and
   "J takes one arrival from P" is now claimed for every arrival.
5. **`repeats`** is an over-approximation (on a cycle, a non-join with two
   or more edges in, or after one of them); it decides the claim place,
   Latest, kept arrivals and which "J takes one arrival from P" claims are
   stated, and (since round 1) which joins are refused. Over-approximating
   adds bookkeeping and refuses some exact joins (review round 2), never
   accepts an inexact one.
6. **Proof claim added**: "one terminal run at a time" (`wf/outputClaim`
   bounded by 1), with a mutant.
7. **Output claim restore**: ADK keeps the delegation of a child that ends
   with no output (it releases one only on a failure), so the caller would
   hold no output; `ChildRuns` puts the earlier output state back then.
   The first version restored only from `NO_OUTPUT` and so never did: the
   mutant "no restore" survived, and the new parity test
   `a_terminal_with_no_output_after_one_that_answered_keeps_the_answer`
   (as a child node: the successor got `null`) failed on the real code.
   Fixed (`set(earlier)`); the seam test only pinned the claim, renamed.

## Gate and analysis (before review)
- `./mvnw -B verify`: 482 + 9 tests, BUILD SUCCESS (before the complexity
  split; rerun at the end).
- PMD design rules, HEAD vs now: `run` cognitive 28 -> 16 after splitting
  `sendOn`; `refuseNode` split (`refuseJoin`), `runStructure` split
  (`branches`, `keptPlaces`), `verify` split (`safetyClaims`, cognitive
  15). No method above cyclomatic 10 left in the package except none
  reported. Lizard's Java parser misreads the file (records), so PMD is the
  reference. Other PMD findings are the existing reflection and
  MethodHandle patterns.
- The split introduced a bug (`kept` without a join check gave a repeating
  function node a read on a join place); fixed in `Graph.kept`, and a
  mutant pins it.

---

# Java workflow slice 2: fan-out, joins, maxConcurrency (routes wait on ADK)

## Decision: routes and back edges wait on an ADK Java seam (superseded: reflection, below)
ADK Java 2.0's `Context.runNode` returns a child's output only (`Maybe<Object>`,
`Context.java:484`); no public API returns a child's context or its selected
routes (`NodeExecutionState.selectedRoutes()` is public but the child's state is
not reachable; `NodeRunner.runChild` returns `Maybe<Object>` too, `:237`). The
child's route event goes from the root's event sink straight to
`Runner.processEvent` (`NodeRunner.java:189-200`, `Runner.java:1109-1136`),
never through the calling node. Python reads `child.route` from
`_run_node_internal(return_ctx=True)`. Back edges need routes too (ADK refuses an
unconditional cycle, `GraphValidation.java:278-318`).
Options weighed: read the session event log (bends principle 2, session-service
dependent), an App plugin (every App must register it). Engineer's decision
(2026-12-16): ask ADK Java upstream for a public seam, build joins now.

## Contract (builders and reviewers get this block verbatim)

### Scope
Compile a route-free DAG: fan-out (from START and from nodes, unconditional
edges), fan-in through a `JoinNode`, `Workflow.maxConcurrency`, exactly one
terminal node. Every node then runs exactly once per turn, so every run id is
`1` (the compile-time invariant this slice rests on).

### Native semantics to match (ADK Java 2.0.0, sources in the scratchpad)
- Successors: edge order; `useSubBranch = successors.size() > 1` (joins count),
  branch = the completed run's branch (`Scheduler.java:445-460`, START
  `:96-114`). `scheduledContext` (`NodeRunner.java:979-995`): sub-branch =
  `base + "." + name@runId` (base = override or the caller's branch; bare
  `name@runId` when base is null/empty); a single successor keeps the
  predecessor's branch verbatim. `Context.runNode` with
  `RunNodeConfig.useSubBranch/overrideBranch` gives the same string
  (`NodeRunner.java:415-434`).
- Join (`requiresAllPredecessors`, `Scheduler.java:466-494`): fires once all
  predecessors completed; input = `LinkedHashMap` over `Graph.predecessorsOf`
  (edge order), value = the predecessor's output or null, `__START__` = the
  workflow input; branch = `commonBranchPrefix` of the predecessors' branches
  (START: the workflow's branch; `Scheduler.java:583-600`), `useSubBranch=false`.
  `JoinNode` outputs its input map.
- `maxConcurrency` (`Workflow.java:75`, >= 1): caps the workflow's own node
  runs; dynamic children are not counted.
- A failing node: its error event first, then the scheduler cancels the running
  siblings (`childRuns.dispose()`, `Scheduler.java:171-184`); they write nothing
  more; the workflow waits for them to stop.

### Seam (engineer, 2026-12-16: "enable visibility in their class via reflection" for now)
A package-private `ChildRuns` resolves, once, through reflection on ADK's own
classes (classpath: unnamed module, so `setAccessible` needs no flags):
- `NodeExecutionState.nextChildRunId(String)` (pkg-private, `:475`): reserve the
  run id, as ADK's own handoffs do (`NodeRunner.java:471, 585`);
- `NodeRunner.runChild(Context, Node, Object, RunNodeConfig, String)`
  (pkg-private static, `:251`): `startChild` with that id, so every check
  `Context.runNode` makes still runs;
- `NodeExecutionState.childRuns()` (pkg-private, `:527`) ->
  `NodeRunner.SharedChildRun.result` (private `SingleSubject<Context>`): the
  child's context after it succeeds (a successful run keeps its entry,
  `keepsItsRun`, `:725`). Public from there: `requireNodeState().selectedRoutes()`,
  `invocationContext().branch()`.
Gives exact run ids and branches now, and the routes for the next slice. Pinned
in `AdkSeamsTest`; a missing member fails compile of every workflow with a
message naming it; a missing registry entry fails the node's run loudly.
Replaces the upstream wait; the issue draft stays as the long-term ask.
Still holds: `useAsOutput` claims the caller's output once
(`NodeRunner.java:280`, `NodeExecutionState.java:667-685`), so one terminal run
per turn: refuse several terminals and a terminal that can run twice.

### Net (Python's names, ADR 0014 decision 4)
- New: `wf/<J>/from/<P>` (WfToken; START is `__START__`), `wf/concurrency`
  (seeded `maxConcurrency` permits; every `Wf_N_Run` takes one, every
  outcome returns it). `WfToken` gains the producer's branch (read from the
  child's context) and `useSubBranch`.
- `Wf_Start` puts one token on each START destination (`wf/N/trigger` or
  `wf/J/from/__START__`). `Wf_J_Run` takes one token from each `from` place.
- `from` places are work places: they inhibit `Wf_Start` and the normal ends
  like triggers; `Wf_EndTurnFailed` resets them.
- No `Latest` transitions: each `from` place holds at most one token per turn
  (each predecessor runs once).
- Sibling cancel: the turn's `TurnScope` tracks each in-flight child
  subscription; the first failure disposes the others and hands their idle and
  permit back with no outputs (a once-guard per run against a racing
  completion).

### Refusals (WorkflowTranslationException, every construct named)
- `terminals`: more than one terminal node.
- `fan-in`: a non-join node with more than one predecessor.
- `node type`: a node that is not a `FunctionNode` or `JoinNode` (a custom
  `requiresAllPredecessors` node included).
- Unchanged: routes, cycles, retries, timeouts, interrupts, output schema,
  resumable apps.

### Non-goals
Routes and back edges (wait on the upstream seam), agent nodes, retries,
requestInput, several terminals, the Python divergences below.

### Must-change tests
- Parity vs native through `InMemoryRunner`/`App.rootNode` (events: author,
  branch, path, output, outputFor; final output):
  1. START->(a,b)->J->t;
  2. nested fan-out with a join on a sub-branch:
     START->(a,x); a->(c,d); (c,d)->J; (J,x)->J2->t (J runs on `a@1`);
  3. START->J directly (a `__START__` arrival);
  4. `maxConcurrency=1` fan-out (event order compared; record if the start
     order differs);
  5. two turns on one session (run ids restart at 1);
  6. a failing node while a sibling blocks: the compiled turn fails as promptly
     as native, the blocked sibling is cancelled and writes no output event.
- Refusal tests for `terminals`, `fan-in`, a custom join node type.
- Z3: `verify(k)` proves the diamond and the nested shape (with a cap).

### Must-stay-untouched
Linear parity tests, `NetNodeBaseTest`, `PetriAgent`/BIDI tests, foils,
`SpecFixturesTest`/`ReadmeDiagramsTest` goldens, existing proofs, Python suite.

### Python follow-ups found by the inventory (not this slice, carried forward)
(a) a join runs on the parent's branch, not the predecessors' common prefix
(nested fan-out); (b) a failing node does not cancel running siblings;
(c) the terminal-conflict message drops ADK's `(N)` count; (d) a join
predecessor that runs again fires the join with its older arrival;
(e) a negative `max_concurrency` skips the permit place but the action reads it.
Found in slice 4 (Java retries): (f) `_check_cycles` has the same flaw
recorded in the slice-3 notes; (g) no tests for `Wf_N_CancelRetry_*`,
`Wf_N_DropRetry_*`, node timeouts or retried terminals; (h) the Python
`Wf_N_BackoffI` takes and returns `wf/quiet`, which in libpetri Java
restarts a timed transition's clock on every disabling firing: check
whether libpetri-py does the same; (i) untested: ADK 2.16.1 publishes a
child's output event on the caller's branch when the caller is not a
`Workflow` (`_node_runner.py:59-87`, `:592-599`), so a compiled terminal
on a fan-out sub-branch may publish on `PetriWorkflow`'s branch (from
the upstream draft's research).

## Checklist
- [x] Draft the upstream issue: /tmp/claude-1000/s/982475130815/scratchpad/adk-java-issue-child-routes.md (file only on the engineer's word)
- [x] `ChildRuns` reflective seam + `AdkSeamsTest` pins (14 seam tests)
- [x] Compiler: DAG plan, refusals, net, branches, join input, cap, sibling cancel
- [x] Tests: parity 1-6 (`PetriWorkflowDagParityTest`, 5 tests; two turns folded into 1), refusals, Z3
- [x] Docs: ADR 0014 (decisions 4-7, roadmap), CHANGELOG, coverage matrix, guarantees, spec/07, CLAUDE.md, java/README, package-info
- [x] Static analysis, complexity, bench (diamond native vs compiled; allocation only, times pending a quiet machine)

## Build notes (slice 2)
- Z3 found a real deadlock in the first cut (sound and complete, VER-017): join
  arrivals inhibited the turn ends, so a run ADK cancels (no outputs) left the
  sibling's arrival and the session's next `Wf_Start` could never fire. Fixed as
  Python does: arrivals are pending, not work; every end resets them.
  `a_compiled_dag_with_joins_and_a_cap_proves_every_claim` fails on that cut.
- Mutants (scratch copies, one mechanism each): no-sibling-cancel, no-common-prefix,
  no-cap, start-no-sub-branch, drop-child-branch, pending-not-reset-on-empty all
  KILLED. no-failing-guard (TurnScope.track refusing after a failure) SURVIVED:
  a run that fired just before `wf/failed` reached the marking and tracks after
  the cancel's snapshot; a microsecond window no deterministic test reaches.
  Guard kept, recorded (same class as R5L-5).
- Static: lizard -C 10 no warnings (max new CCN 3); javac -Xlint:all clean in
  workflow/; PMD new findings are the seam's own (setAccessible, catch Throwable
  around MethodHandle.invoke, Error rethrown) plus house style.
- Gate: `./mvnw verify` 431 + 9 one-carrier, 0 skipped; javadoc step exit 0.
## Review round 1 (slice 2): 5 lenses, each verified; classified by root cause
Workflow wf_e29323dc-923 (adk-contract, concurrency, net-design, tests, docs).

**Class A, major (C1, C2 = SEM-2), reproduced:** a run's callback outlives its
turn and writes per-session state the next turn reads. A late `cancelRunning`
cancelled turn N+1's runs; a late `failing()` (set before the once-guard) made
turn N+1 refuse every run and end empty with no error. Root cause: per-turn
state in `TurnScope` with no per-turn identity. Fix (the class): `TurnRuns`,
new per turn from `TurnScope.open`; each run keeps its own turn's instance, so
an ended turn's callbacks reach only that turn. `failing` is set only after
the once-guard. Tests: `TurnRunsTest` (5), each mechanism alone.

End-to-end replay of C1 and C2 on the fixed code (scratch copy, the
reviewer's `StaleCancelProbeTest`/`StaleFailingProbeTest` with the same 300 ms
delays injected at the equivalent points: before the cancels' snapshot in
`TurnRuns.Run.fail`, and before `run.fail` in the error callback): turn 2
answers in full in both, identical to the zero-delay control (the round-1 code
gave `TURN2 [complete]` with no events, and turn 2 without j and t). Not
committed as a test: it needs a delay hook in main code.

**Class B, minor (C3 = SEM-3), declined after a first fix:** a cancel
between `track` and `subscribe` still starts the child, which the run then
disposes. The outcome is a native interleaving (a node that started just
before its sibling's failure is handled; SEM-3's verifier showed the same for
a join's output event). A first fix subscribed under the turn's lock; dropped,
because with an inline scheduler the child's body runs inside `subscribe`,
so sibling bodies would run one at a time under the lock, and two that wait
on each other would deadlock. `Run.start` registers under the lock,
subscribes outside it, and disposes a child whose run ended meanwhile
(`a_cancel_while_a_run_subscribes_disposes_the_child`).

**Class C, major (SEM-1), reproduced:** resuming a failed turn by id runs a
node again that finished with no output (ADK classifies `runChild` children
as dynamic, `ResumeScan.intercept(dynamic=true)`; the scheduler passes false).
Predates the slice (the tracer's `ctx.runNode` took the same path); no seam
passes `dynamic=false`. Fix: documented as the third known event difference
(ADR 0014 decisions 2 and 5), pinned by
`resuming_a_failed_turn_by_id_runs_a_node_without_output_again`; the false
"replays the nodes that had finished" sentence corrected. Reopen when ADK
offers a non-dynamic child seam (add it to the upstream issue).

**Class D, minor/nit (test and claim gaps):** T1 cap > 1 never run (now
`max_concurrency_two_runs_two_nodes_at_once`, waits for the overlap so a cap
of one fails); T2 + T5 node fanning out to (fn, join) and join key order (now
`a_fan_out_to_a_node_and_a_join_matches_native_branches_and_key_order`, keys
in edge order z, a); T3/NET-8 uncapped diamond proof (now
`a_compiled_diamond_proves_every_claim`); NET-1 no cap claim (now "the permits
never exceed K"); NET-2 join-arrival claim never falsified (now
`each_dag_claim_catches_the_net_that_breaks_it`, both DAG claims violated by
their mutants); T4 refusals skipped nodes on or after a cycle (now every node
is checked; `a_cycle_is_refused` back to route, cycle, fan-in, timeout); T6
anonymous node class named "" (now the class name, plus "that requires all
predecessors"); T8 interrupt read without waiting (now `await(5 s)`); NET-4
priority-blind claims (stated in `verify`'s javadoc).

**Class E, minor/nit (docs stale after the seam change):** D1-D13, NET-3,
NET-5, SEM-4: fixed in ADR 0014, ADR 0002, CHANGELOG, guarantees, coverage
matrix, CLAUDE.md, java/README, javadoc.

**Declined, with reasons:** C4 (no test depends on the net's dispose; ADK's
attempt-end cancel interrupts the child anyway): the dispose stays, it only
narrows the window, nothing observable to pin. NET-6 (no DAG disposal test):
the cancel-to-idle mapping is shared code, covered by the linear
`a_disposed_turn_drains_and_the_next_turn_answers`, and the DAG reset is
proved. NET-7: refuted (the arc tests pin the inhibitor). T7 (seam failure
paths): reachable only with a broken ADK.

**Mutants on the fixes (scratch copies, one mechanism each):**
scope-shares-runs, no-cancel, no-failing-check, no-dispose-if-settled,
one-permit, joins-not-counted, refuse-order-only, no-cap-claim all KILLED
(the TurnRuns three rerun on the subscribe-outside-the-lock cut: KILLED).
fail-before-guard SURVIVED, as expected: with a `TurnRuns` per turn, a late
failure sets `failing` only on its own turn, which is already failing, so the
order is no longer load-bearing (the class fix subsumes the instance fix).
The slice-2 survivor no-failing-guard is now killed by `TurnRunsTest`.

## Review round 2 (slice 2): fix delta since round 1, 4 lenses, verified
Workflow wf_06235433-3b4 (concurrency, semantics, tests, docs).

**Class C returned, major (SEM2-1), reproduced:** on a resume by id, a
sibling cancelled mid-run in the failed turn runs again, so the join gets its
output where natively it gets null: the workflow's output differs, not only
its events. Same mechanism as round 1's SEM-1 (`runChild` children are
dynamic; `ResumeScan.intercept` reruns a recorded no-output node only when
dynamic). The class came back at a second site, so documenting the instance
was too local. Fix (the class): `NetNodeBase` refuses a resume by invocation
id of an invocation that already ran the node (its session holds events of
the node's path from that invocation), as it refuses resumable apps and
resume inputs: the net does not take part in ADK's resume protocol yet.
Matching ADK would need its replay decision through four more internals
(`recoveredChildren`, `RecoveredNode`, `ResumeScan.intercept`,
`replayContext`): rejected as duplicating ADK's control logic; the upstream
issue draft now asks for a non-dynamic child seam. Tests:
`resuming_a_failed_turn_by_id_is_refused` replaces
`resuming_a_failed_turn_by_id_matches_native` and
`..._runs_a_node_without_output_again`. The finished-turn resume (ADK does
not call the node) keeps its pinned extra output event. SEM2-3 (wording of the
removed difference) is moot.

**Minor/nit, fixed:** CON2-1 = TES2-2 (the lock rationale was wrong: actions
run inline on the one orchestrator thread, so runs never start at once, and
an inline scheduler serialises bodies anyway; the real reason is that no
foreign code runs under a lock other threads' callbacks take; stated, and
marked as pinned by no test). SEM2-2 (cycle named after a node not on it:
now a node on the cycle, `returnsTo`). TES2-1 (custom join message: whole
detail asserted). TES2-4 (terminals after a cycle: new
`a_cycle_is_named_after_a_node_on_it_and_nodes_after_it_are_checked`).
TES2-5 (cap two "never three": bodies hold 100 ms past the overlap). TES2-3,
TES2-6, DOC2-1..5, DOC2-7..10: docs (stacked-arrival mutant is a non-vacuity
check, the join-arrival claim is guarded twice; scope keeps "fan-in only
through a JoinNode"; ADR 0002 adds `Context`; CHANGELOG claim and refusal
lists; matrix counts and wording; bench wording; TurnRuns "whether it is
failing"; problems() order).

**Commit checklist (DOC2-6):** add ChildRuns.java, TurnRuns.java,
PetriWorkflowDagParityTest.java, TurnRunsTest.java and
SharedSessionResumeTest.java explicitly; check
`git ls-files` after.

**Mutants on round 2's fixes:** no-resume-refusal, cycle-any-node,
terminals-order-only, simple-name, cap-not-enforced (both sites) all KILLED.
cycle-any-node first SURVIVED: my test's first edge put a cycle node first;
the test now lists d's edge first.

## Review round 3 (slice 2): fix delta since round 2, 4 lenses, verified
Workflow wf_bb333460-894 (semantics, concurrency, tests, docs).

**Major, all four lenses (SEM3-1 = CON3-1 = TES3-1 = DOC3-1), reproduced:**
round 2's refusal also refused reruns within one Runner call: an enclosing
native workflow's retry (ADK restarts the retried workflow's run ids, so the
child reruns at the same path) and a caller reusing a run id after a failure.
Both run natively; before round 3 they ran. Root cause: "events at this path
in this invocation" cannot tell a later Runner call from the same one. Fix:
`NetNodeBase` records the paths it started, per `Session` object (weak,
identity keys; ADK gives each Runner call its own Session object); a rerun on
the same object is served, only a later call is checked. Tests:
`an_enclosing_workflows_retry_runs_the_child_again_as_natively` (events equal
native), and the difference it exposes, pinned:
`on_an_enclosing_retry_a_node_without_output_runs_again` (same dynamic-child
mechanism; outputs match, the no-output body runs twice). The `failed == null`
guard (TES3-5) is subsumed and dropped.

**Minor/nit:** SEM3-2 (a finished invocation whose workflow left no output is
rerun by ADK and refused, with an error event, where native writes nothing):
documented and pinned, `resuming_a_finished_turn_without_output_by_id_is_refused`.
TES3-2 (own-path branch untested): `resuming_a_turn_with_events_only_at_the_workflows_path_is_refused`.
TES3-3 (weaker `returnsTo` survived): the off-cycle node gets a successor.
TES3-4 (problem order unpinned): `.inOrder()`. CON3-2, DOC3-2..5: docs (thread
wording; bench measured before the per-turn scan; ADR 0002 adds Event/NodeInfo
members; summaries carry the refusal's condition; guarantees scope).
`Session.events()` (deprecated for reads) replaced by `immutableEvents()`.

**Mutants:** no-in-call-exemption, no-own-path, cycle-first-with-successor,
exempt-always all KILLED.

**Proportion:** round 4 reviews only this delta (the in-call exemption, its
tests, the docs) with two lenses (ADK contract + concurrency; tests + docs),
each verified: 4 agents instead of 8.

## Review round 4 (slice 2): fix delta since round 3, 2 lenses, verified
Workflow wf_bc9fa5b9-a90 (contract + concurrency; tests + docs).

**Major (CON4-1 = TES4-1), reproduced:** round 3's exemption recorded the path
before the refusal check, so a refused resume was served on the next attempt
in the same call (an enclosing retry, a caller's `onErrorResumeNext` with the
reused run id): the record meant "attempted here", but was read as "served
here". Fix: the verdict is decided on the call's first entry at a path and
kept per (Session object, path) (`resumes`, `computeIfAbsent`). Tests:
`a_resume_by_id_under_an_enclosing_retry_is_refused_on_every_attempt` and,
for the run-id half of the exemption (CON4-2 = TES4-5),
`a_caller_reusing_a_run_id_runs_the_child_again_as_natively`. Mutants
record-before-check and no-exemption KILLED.

**Minor/nit, fixed:** TES4-2 (the retry difference is narrower: only a
no-output node that sent an event is replayed natively; a silent one reruns
in both); TES4-3 (summaries carry the session-service assumption); TES4-4
(ADR 0002 lists the members main code calls, `runNode` dropped, and the
Runner/InMemorySessionService behaviour relied on); TES4-6 (bench: "not
expected to show it").

**Checked and fine (contract lens):** Session identity holds across a call
(Runner passes one object; `InvocationContext.toBuilder`, sub-branch and
retry-attempt contexts share it); weak keys collectable (values hold only
path strings); `computeIfAbsent` atomic; no concurrent first entries at one
path in a call.

## Review round 5 (slice 2): fix delta since round 4, 2 lenses, verified
Workflow wf_d61b040e-a05. **No critical or major finding: the loop stops
here** (round 5 of 5). Every lens and verifier returned.

**Minor, fixed (CON5-1 = TES5-1), reproduced:** the sticky verdict was keyed
by (Session object, path) but computed from the invocation id too. On a
session service that hands back one shared object, a refused resume cached
"refused" for the path and refused every later fresh turn. Fix: the key is
invocation id + path. Test `SharedSessionResumeTest` (a caching service, a
restart, a refused resume, then two fresh turns served); mutant
key-without-invocation KILLED. This fix landed after round 5's review; it
is a one-line key change, pinned by its test and mutant, and the full gate
runs on it.

**Nits, fixed:** CON5-2 = TES5-2 (the narrowed retry difference carried to
ADR 0014 decision 7, the consequences, the parity test's javadoc,
`NetNodeBase` and the CHANGELOG); TES5-4 (rewrapped the CHANGELOG entry and
the `PetriWorkflow` javadoc); TES5-5 (pre-existing: ADR 0002 lists
`flows.llmflows.FileUris`).

**Noted, not fixed (TES5-3, nit):** the path half of the key is unpinned (a
constant path survives the suite). Pinning it needs a resume where the
original invocation ran the child at one path and the resume enters it
first at another; no such ADK shape is reached by today's compiled
workflows. Reopen when routes or dynamic run ids land.

## Benchmarks (slice 2), WorkflowTurnBench, 3 forks x 5 x 2 s, -prof gc
Results: /tmp/claude-1000/s/982475130815/scratchpad/bench3/result.json. Load
average 7.6 to 9.9 throughout (others' rustc, a VM): times not reportable
(compiled diamond ten-turn 3293 ± 5599 µs). A first run (bench2) was spoiled
by my own Maven runs alongside it. Allocation per op (load-independent, KB):
linear native 58.1 / 723.5, compiled 179.8 / 982.0 (tracer: 180.4 / 989.8);
diamond native 87.7 / 1107.4, compiled 275.8 / 1532.4. Later turn: linear
73.9 vs 89.1, diamond 113.3 vs 139.6. Written into ADR 0014. Timing rerun on
a quiet machine: done on fcc0141 (bench4/result.json, load 1.1 at start,
3.3 at end, error bars within 5%). Later turn: linear 44 vs 64 µs, diamond
66 vs 85 µs. Allocations within 1% of the first run, so the resume check
costs nothing measurable at ten turns. Stage timing (scratch
`exp/java`, `TurnStages`, 27,000 turns, twice): the gap is four thread
hand-offs of about 4 to 6 µs each (inject wakes the orchestrator; each
node's result wakes it again; `observeOn` back to ADK's scheduler), not
firings (about 2 µs each end). Platform vs virtual orchestrator: same.
A first reading ("per turn, not per node") was wrong: there is about 6 µs
per node in sequence. Written into ADR 0014.

- [ ] Review rounds to a clean review of the fixed revision; commit
- [ ] Next slice: routes and back edges with `backEdgeBudget` on `ChildRuns`

---

# ADK Python 2.16.1 floor, ADK Java 2.0.0, Java PetriWorkflow tracer slice

Plan: ~/.claude/plans/let-s-close-open-prs-robust-meteor-of-41735de5-f0ea-4fa4-8e17-5d43eaa457f9.md

## Contract (builders and reviewers get this block verbatim)

### Inventory
- **Python pin.** Writers: `python/pyproject.toml:26`. Statements of the
  current pin: `CLAUDE.md:54`, `README.md:143`, `README.md:344`,
  `python/README.md:28`, ADR 0006 lines 6 and 122, ADR 0009 line 9.
  Historical (leave): CHANGELOG `Python 2.0.0`/`2.1.0` sections.
- **Java ADK surface (17 main files import ADK).** Classes used:
  `events.Event` (10), `events.EventActions`, `tools.BaseTool`/`ToolContext`,
  `models.BaseLlm`/`LlmRequest`/`LlmResponse`/`BaseLlmConnection`,
  `sessions.Session`/`BaseSessionService`, `agents.BaseAgent`/
  `InvocationContext`/`RunConfig`/`LiveRequestQueue`; genai `Content`,
  `Part`, `FunctionCall`, `FunctionResponse`, `LiveServerMessage`,
  `GenerateContentConfig`. Boundary: `runner/PetriAgent.java` (BaseAgent
  adapter), `runner/BidiPetriAgent.java` (live), `bridge/*` (event egress).
  Test-side surface: demos (`SyncGeminiLlm`, `VadTapGemini`,
  `SyncGeminiLiveConnection`, `InMemoryRunner`), foils
  (`TransferUnknownTargetAdkFoilTest`, `VoiceVadEdgeAdkFoilTest`).
- **Java ADK version statements.** `java/pom.xml:42`, `README.md`,
  `java/README.md` (incl. "ADK Java 1.15.0 behaviour the argument relies
  on"), `docs/guarantees.md`, `CLAUDE.md` (ADK version bumps section).
  Historical (leave): ADR 0011, ADR 0012, CHANGELOG released sections.
- **Transitive floors.** ADK 2.0.0 pom: google-genai 2.7.0, protobuf-java
  4.33.5 (unchanged from 1.15.0, our floor stays).
- **Slice (Java PetriWorkflow).** New: `workflow/` package
  (`WorkflowCompiler`, `PetriWorkflow`), `runner/NetNodeBase`. ADK 2.0 seams:
  `workflow.BaseNode` (8-arg ctor, `rerunOnResume=true`), `Node.runNode(Context,
  Object)`, `agents.Context.runNode(node, input)`, `Workflow.edges()`,
  `Edge` record, `Start.INSTANCE`, `Node.requiresAllPredecessors()`,
  `Workflow.maxConcurrency()`, `NodeConfig.retryConfig()`, `apps.App.rootNode`,
  `runner.Runner`. Names from `python/src/adk_libpetri/workflow/compiler.py`
  (`wf/N/trigger`, `wf/N/idle`, `Wf_N_Run`, `Wf_Start`, `Wf_EndTurn*`).
  Boundaries: session (registry key = SessionKey + net fingerprint), turn
  (`TurnGate`, one turn per session), thread (libpetri executor thread to
  RxJava `Context.runNode`).

### Non-goals
- No release (Java or Python). No libpetri bump.
- Slice: no routes, joins, cycles/back-edge budgets, retries, timeouts,
  `requestInput`, agent nodes, parallel workers, blueprints, CLI, dev UI,
  README rework. Each unsupported construct is refused, not approximated.
- No change to `PetriAgent`'s public API or turn semantics.

### Must-change tests
- Python suite green on google-adk 2.16.1 (installed version asserted).
- Java: full suite green on ADK 2.0.0; `AdkSeamsTest` (new) pins each 2.0
  seam the slice uses; `PetriWorkflowParityTest` (new): same linear
  workflow native vs compiled, outputs + event authors/paths over two turns
  of one session; refusal tests per unsupported construct; Z3 proof of the
  compiled net (deadlock-free, one terminal output per turn).

### Must-stay-untouched tests
- `PetriAgent*Test`, `BidiPetriAgentTest`, `TurnGateTest`, `TurnEndsTest`,
  `SessionExecutorRegistry*Test`, both `*AdkFoilTest`s, `MultiAgentDemoTest`,
  `VoiceSessionDemoTest`, `StockSubnetProofsTest`, `SpecFixturesTest` and
  `ReadmeDiagramsTest` goldens (no regenerated fixture or DOT drift),
  Python public-API golden, Python conformance.

## Contract amendments
- `VoiceVadEdgeAdkFoilTest` moves from must-stay to must-change: ADK 2.0
  added a third argument to the reflected `convertToServerResponse`. The
  foil's claim and assertions stay as they were.
- genai 2 (a transitive major bump) adds `SyncGeminiLlm` and
  `SyncGeminiLiveConnection` (plus `demos/GeminiBackend`) to the bump's
  inventory.
- Slice gate D1: no `SessionKey` change. Each node owns a private
  `strongOwned()` registry keyed by the plain `SessionKey` (no fingerprint
  yet: a node never shares runners). Shared registries and a key scope move
  to the registry-parity slice. D2: no abort family, no `wf/parked`. D3:
  resumable apps refused. D4: `NetNodeBase extends BaseNode`. D5: no
  `PetriAgent` change for the slice.
- Round 1 fix (security class A) changes two must-stay surfaces on purpose:
  `BidiPetriAgent.bridge` takes the `InvocationContext` instead of its
  `LiveRequestQueue` (`@Experimental`, breaking, in the CHANGELOG), and
  `PetriAgent` refuses a `FileUriPolicy` with `checkAllContent()`.
  `BidiPetriAgentTest` and `PetriAgentTurnsTest` gain tests; no existing
  assertion changed (the bridge fixture builds an `InvocationContext`).

## Static analysis (bump)
- lizard -C 10: no warnings; max CCN of changed functions 3.
- javac -Xlint:all on changed files: 0 warnings.
- PMD (bestpractices, errorprone, multithreading), before vs after, 6 new.
  All are declined:
  - DoNotUseThreads x3, in the bench: a J2EE rule, not applicable.
  - AvoidDuplicateLiterals in `SyncGeminiLlmTest`: the model name repeats
    in test code.
  - AvoidUsingHardCodedIP: the loopback test server, the same pattern the
    file already uses.
  - AvoidAccessibilityAlteration: the foil's reflection is its purpose.

## Benchmarks (bump), PetriAgentTurnBench, 2 forks x 5 x 2 s, -prof gc
Rerun after bump round 2: the 1.15 baseline from the pre-bump revision (a
worktree at `aa26437` with the bench and the JMH pom bits), since
`PetriAgent` now calls 2.0-only API.
| op | 1.15.0 (aa26437) | 2.0.0 (this change) |
|---|---|---|
| oneTurnSession | 181 ± 34 µs, 314.8 KB | 184 ± 39 µs, 314.6 KB |
| tenTurnSession | 511 ± 119 µs, 721.3 KB | 492 ± 102 µs, 741.1 KB |
Time: the 99.9% intervals (19-23% of the score) overlap and are wider than
the 10% bar, so no change of that size is shown or ruled out. Allocation:
first turn equal, each later turn +2.2 KB on 2.0.

## Review round 1 (bump): 4 lenses, each verified; classified by root cause
- A. ADK 2.0 caller-content checks missing on our bypass paths (major,
  security). Live: `BidiPetriAgent.bridge` sent caller content unchecked
  (F1). Same class at a second site found while fixing: a
  `checkAllContent()` policy is applied inside `BaseLlmFlow`, which a net's
  model calls bypass. Fix: the bridge takes the `InvocationContext` and runs
  `sendLiveContent`'s two checks; `PetriAgent` refuses a check-all-content
  policy. Tests: 4 in `BidiPetriAgentTest` (3 fail with the check removed),
  1 in `PetriAgentTurnsTest`.
- B. FileUriPolicy default misdocumented (placeholder, not failure) and
  `allowPrefixes` cannot admit Files API names. Docs fixed; the turn path
  pinned by `user_in_receives_the_message_as_the_runners_file_uri_policy_admitted_it`.
- C. Stale version and scope statements: genai row, python/README foil
  verdicts, ADR counts (28 imported, 15 changed), "2.0 adds workflows" (it
  stabilises them), the dangling ADR 0014 link, the fan-out claim
  (`ParallelWorkers.parallelNode`), N2.
- D. Exemplars drift from ADK's `Gemini` request rules: part metadata on
  Vertex AI. `GeminiApiVersion` became `GeminiBackend` with both rules; tests
  on both backends (fail with the rule removed); copy guidance; ADR 0002
  step 5 re-check.
- E. Exemplar tests read `GOOGLE_GENAI_*`: clients built `vertexAI(false)`,
  default-version tests assume `GOOGLE_GENAI_API_VERSION` unset.
- F. Benchmark: unbounded session store, irreproducible command, overclaimed
  reading. Sessions deleted, `@Fork(2)`, exact commands, rerun, reworded.
- Declined: CHANGELOG fold (verifier: not real, the first bullet is the
  history of an earlier bump); the foil-contract note is recorded under
  Contract amendments already.

## Review round 2 (bump): diff since round 1 + the bridge path; 3 lenses, verified
No critical or major after verification (F1's major and the security lens's
were downgraded to minor). The minors are real and fixed by class:
- A. The live bridge's caller-content checks overclaimed ADK parity, and the
  check-all refusal sat only in `PetriAgent`. Fix: shared
  `runner/CallerContent` (`refusedPolicy`, `admit`), used by
  `PetriAgent.runAsyncImpl`/`runLiveImpl` and by `BidiPetriAgent.bridge`
  itself. The docs (java/README, CHANGELOG, ADR 0013, bridge javadoc,
  guarantees LlmStep row) name the two checks mirrored and say what is not
  run: plugin and agent before-model callbacks, the live user-turn append,
  plugin callbacks on a net's own model calls. Tests: bridge check-all
  (`a_policy_that_checks_all_content_fails_the_bridge`), DROP
  (`a_message_the_policy_empties_is_not_sent`), the exact placeholder text,
  live refusal (`live_refuses_a_file_uri_policy_that_checks_all_content`:
  no connection, no runner).
- D. `GeminiBackend` "same rules" overclaim: the javadoc, java/README and
  ADR 0002 step 5 say it mirrors two rules and list what ADK 2.0's
  `GeminiLlmConnection` also does (Gemini 3.x realtime split, tool-response
  routing, history filtering) for a copy to add if it needs them.
- C (returning). Docs: fan-out wording (partial results exist; no typed
  collector, no completion predicate), BIDI figure signature (Java `ctx`,
  Python `inbound`), the beta note's second break, ADR 0013 import counts
  (1.15 set, plus 3 2.0-only classes) and "stabilises rootNode and agent
  modes", the abridged listing's left-out refusal.
- F (returning). The 1.15 baseline ran the bump's own `PetriAgent`, which
  now calls a 2.0-only method. Fix: baseline from the pre-bump revision in a
  worktree, the bench class and JMH pom bits copied in; command documented.
- Tests T6 (dangling javadoc) fixed; T1 narrowed: the frame builder is
  pinned for a turn and for history (no `turnComplete`); driving the two
  send methods needs a genai `AsyncSession`, whose constructor is
  package-private. Declined: T4 (streaming-branch nit: same `contentsFor`
  call, visible in review), F8, F9 (verifier: not real).

## Review round 1 (slice): 4 lenses, each verified; classified by root cause
- G. Teardown from the failure callback (major, C1/tests F1): `discard` ran
  on the orchestrator thread that `shutdown` joins, so a failing transition
  hung the turn forever. Same class: a late failure could discard a
  successor (C2), a turn queued behind it met a dead runner (C3), and the
  discard's own egress completion raced the failure. Fix: one mechanism in
  `NetNodeBase.turn`: on failure stop the egress listener, discard on a
  virtual thread with an identity-checked `SessionExecutorRegistry.discard
  (key, runner)`, end the turn after; a turn admitted onto a runner the
  session no longer maps reruns on the next; a refused inject fails the
  turn at once. Tests: `NetNodeBaseTest` (4 tests, timeouts on every wait).
- H. Null node input (major, F1/C4): `inject` refuses null. Fix: `INPUT` is
  `Place<WfToken>` and `NetNodeBase.inject(runner, input)` is the
  subclass's. Test: `a_child_workflow_runs_on_a_null_input_as_natively`.
- I. Resume refusal keyed on `isResumable()` only (F2, minor): ADK 2.0
  resumes node roots on any app. Fix: also refuse non-empty
  `resumeInputs()`. Test: `answering_an_input_request_is_refused`.
- J. Input rejection moves the error event to the workflow's path (F3,
  minor). No public seam (ADK decodes in the caller through package-private
  `childInput`). Documented in ADR 0014 and the javadoc, pinned by
  `a_rejected_input_fails_as_natively_with_the_error_at_the_workflows_path`.
- K. Unpinned mechanisms and seams (C5, tests F2/F4/F5/F6, proof lens):
  failure parity now compares error events and runs a next turn; the
  null-output path is compared with native; proof mutants show each claim
  catches the net that breaks it; the racy seam test lost its sleep; seams
  added for output delegation and `Runner.close`. The scheduler hop is
  pinned by the earlier `no-observeOn` mutant kill.
- L. Docs and static: `verify(k)` documents the `k >= 2` floor and which
  claims are structural; `chain()` split (CCN 11 → under 10); workflow
  retry and `parallelNode` refusal tests; the Z3 tests close their
  executor; `TurnScope.end()` lets go of the turn's context.
- Mutation check of the fixes (scratch copy, one at a time): 10 of 11
  killed. `no-rerun-on-stale` first survived: one ADK `Runner` serialises a
  session's runs itself, so the waiting turn never queued at our gate; the
  test now sends it through a second `Runner`. `discard-without-identity`
  survives: its path (a `close(key)` draining the runner, a transition
  failing in the drain, a second `Runner`'s turn installing a successor as
  the close ends) is a three-way race no test makes deterministic; the
  guard stays, with that path in its javadoc.
- Declined: F8 (two-runner test sleeps 100 ms: the gate is pinned by the
  `gate` mutant kill and by `NetNodeBaseTest`); the `no-terminal-token`
  mutant (equivalent: ADK carries the output on the terminal node's
  `useAsOutput` event, so `Wf_EndTurnEmpty` ending the turn instead is not
  observable; the place stays for Python name parity, ADR 0014 item 4).

## Review of the fixed revision (bump round 3, slice round 2): 4 lenses, verified
No critical or major after verification: the stop rule is met. The minors
are real and fixed by class:
- M. Turn end ordering in `NetNodeBase` (C1, C2, C4, C5, C8, D6, D9). The
  rerun after admission fired after a session-end `close` too, starting a
  net nobody closes; the outcome read rode the subscription, so a disposed
  turn could clear the next turn's context; the failed turn waited for the
  full shutdown; the release ran on the orchestrator thread. Fix: a
  `failed` set marks runners a transition failure ended, and only those
  rerun; `settled = ended.handle(outcome)` reads the outcome on every path
  before the release; the release runs on a virtual thread;
  `discard(key, runner)` returns once the key is free, shuts down in the
  background and touches no checkpoint unless it discards (C7). Tests:
  `a_turn_waiting_behind_a_close_fails_and_starts_no_net` (kills the old
  rule), the failing-turn test (kills `no-rerun`).
- N. Bridge entry refusals left the caller's connection open (C3, P2, D2),
  a refused message did not stop later sends, and the role default was
  missing (P4, D7). Fix: both entry refusals close the connection and fail
  the stream; a refusal thrown from the pump ends it (as ADK's send loop
  ends) and closes the connection; `CallerContent.admit` gives a role-less,
  non-tool message the user role. Tests: the check-all test asserts the
  close; `a_message_without_a_role_is_sent_as_the_users`; the function-call
  test sends a message after the refused one.
- P. Resume by invocation id (P1). Probed against native: resuming a
  failed turn reruns the net, ADK replays the finished nodes, and the
  events match; resuming a finished turn writes one extra output event at
  `wf@1` (ADK, for a non-`Workflow` node root, without calling the node: no
  seam). Not refused; both pinned
  (`resuming_a_failed_turn_by_id_matches_native`,
  `resuming_a_finished_turn_by_id_writes_one_more_output_event`) and
  documented as the second known event difference.
- O. Test hygiene (C6, T2, T3, T6): every blocking wait bounded; gates
  released in `tearDown`; the disposed-turn test never opens its gate and
  asserts the body was interrupted (pins ADK's cancellation); one runner
  across three turns asserted.
- D. Docs (D1, D3, D4, D5, D8, D10, D11, and the resume wording): WF-009's
  state-read gap stated (Java cannot see into a node body); readings fixed;
  guarantees and both source layouts name `workflow/`, `NetNodeBase`,
  `CallerContent`; ADR 0013's test count set from the bump commit.
- Static: lizard -C 10 flags `SessionExecutorRegistry.end` at CCN 11 (10
  at HEAD): the identity check adds one condition to the CAS loop over the
  slot states. The teardown moved into `tearDown`; splitting the loop
  itself would spread one compare-and-set protocol over helpers, so 11
  stays. PMD: nothing new.
- Declined: T1 (the ended-after-discard order is now guarded twice: the
  turn ends after the key is freed, and a turn admitted onto a `failed`
  runner reruns; a mutant swapping the order only narrows to a
  non-blocking drain plus a map removal); T5 (`TurnScope.end` clearing the
  context and the inject catch have no observable behaviour beyond memory
  and an impossible throw); P3 (verifier: not real, no `NetNodeBase`
  subclass sends model requests yet; a later slice that adds one applies
  `CallerContent`); T4 reworded only.

## Review of the last fix delta (round 4): 2 lenses, verified
One MAJOR, so the loop goes on:
- Q. Failure attribution by subscription timing (R4C-1 major, R4C-2,
  R4C-4, D2, D5). A failure after a turn's end marker, while that turn's
  per-turn subscription was still live, marked the runner failed before it
  left the slot: the waiting turn reran onto the same runner and spun
  (probe: 7 of 15 runs livelocked on one carrier). A failure during a
  close's drain made the waiting turn start a net after the close; a
  failure between turns reached nobody, and the next turn ran on the
  untrusted marking. The class: the failure channel was per turn. Fix:
  one watch per runner for its whole life (`NetNodeBase.Watch`). The first
  failure records the discard; the turn open then fails with it once the
  slot is free; a turn that opens after it waits for the discard and
  reruns only if the discard freed the slot, else fails as closed. Which
  turn a post-marker failure fails is the open one: a net cannot tell them
  apart, now the documented contract. Tests:
  `a_failure_between_turns_discards_the_net` and
  `a_failure_while_the_session_closes_starts_no_net` fail on the old code;
  `a_failure_fails_the_turn_open_when_it_comes` pins the contract.
  Mutants: always-rerun and rerun-without-waiting fail the close test.
- R. Untracked background shutdown (R4C-5). `closeAll` now waits for the
  shutdowns of runners discarded by identity (a mutant without the join
  fails the open-turn test, which checks `close()` waits for the old net).
- S. Vacuous role test (R4C-3, D11). `Content.fromParts` sets the user
  role itself; the test now builds a role-less message, and one that
  answers a tool, which keeps no role (both role mutants fail). The sleep
  after the function-call refusal went: the queue delivers synchronously.
- D. Docs (D1, D6, D7, D10, D4/R4C-6 bounded wait, D3 bench rerun): the
  Evidence row names the four mutants; the mechanism cell marks the
  terminal-conflict place as Python's; "three checks" everywhere; the
  CLAUDE.md overview names Java's slice; ADR 0014's bench numbers rerun on
  this revision. Declined: D8, D9 (verifier: not defects).
- Static: lizard as before (`end` CCN 11, reason above). PMD on
  `NetNodeBase`: only `CompareObjectsWithEquals` on the intended identity
  check in `Watch.leave`.

## Review of the fixed revision (round 5): 2 lenses, verified
No critical or major: the stop rule is met. Minors fixed by class:
- R again (R5L-1, TD-1): `closeAll` could still miss a background
  shutdown registered after settle freed the key. The class: the shutdown
  must be visible before the key is. It is now registered before settle.
- Q again (R5L-3): a `close(key)` after a discard freed the key, before
  the waiting turn reran, let the rerun start a net nobody closes. Same
  class as R4C-2 at a new site, so the mechanism moved: `close(key)` and
  `close()` mark the session's watches closed, and a rerun checks the mark
  and gets its runner under one lock. Test:
  `a_close_while_a_turn_waits_to_rerun_starts_no_net` (holds the failed
  turn in `outcome`, which runs before the gate's release; the no-mark
  mutant fails it).
  First cut scanned every watch in the runner-keyed WeakHashMap on each
  `close(key)`: the bench showed it (compiled one-turn sessions 180 to
  300 µs against about 115, ten-turn unchanged, so per session). The mark
  now sits on the session's latest watch (`latest`, one entry per session),
  constant-time.
- R5L-4: the rerun releases the old gate once it has queued on the next
  net (`doOnSubscribe`), so a turn behind it cannot overtake it.
- R5L-5: an input a discard's drain refuses leaves the turn's end to the
  failure handler, so the turn fails with the failure, not "closed".
  Mutant survives (a microsecond window, no deterministic test); kept,
  recorded here.
- R5L-2: a failure before `watchFailures` subscribes is lost. Not
  reachable for `PetriWorkflow` (nothing fires before an input); documented
  on `newRunner` and in ADR 0014 as a subclass contract instead of a guard.
- TD-2: the listening dispose is pinned only on one carrier, so surefire
  runs `NetNodeBaseTest` a second time with
  `-Djdk.virtualThreadScheduler.parallelism=1` (the no-dispose mutant
  fails there). TD-3 (orphan javadoc), TD-4 (bounded close), TD-5 (wording,
  reflow) fixed.

## Benchmarks on the committed revision (WorkflowTurnBench)
native 40.9 ± 1.3 µs / 437 ± 12 µs; compiled 118 ± 11 µs / 655 ± 27 µs
(ten-turn compiled from a 3-fork rerun: one fork of the full run sat at 1
to 2.5 ms on a busy machine). Per later turn +16 µs (10 to 21), +14 KB.
Numbers and readings in ADR 0014. Raw: scratchpad bench6-wf, bench7-wf.

## CI on 2f7046d: red, two timing classes
- java: `PetriWorkflowParityTest` read the net's marking as the turn
  ended; `PetriRunner_DrainEventOut` takes the end marker in a firing of
  its own, so the snapshot could still hold `eventOut` (reproduced on one
  CPU: old test failed 3 of 4 runs). `isQuiescent` is an unsynchronised
  hint and was not enough (the quiescence-only fix still failed 3 of 4).
  Every marking read in the class now goes through `restingMarking`, which
  waits for the drain itself (an empty `EVENT_OUT`, nothing in flight);
  any other leftover stays visible. 6 of 6 on one CPU. The PetriAgent
  tests already poll and leave out `EVENT_OUT`.
- python 3.14: the Pattern A foil's "fast wins" had a 100 ms margin (20 ms
  against 120 ms) that a loaded runner overran. Not this push's change (the
  pin resolved to 2.16.1 on the previous green run too). The race triple
  is now 0.02 / 0.40 / 0.80 in the foil, the demo and the YAML race agent.
- The one-carrier surefire run moved into a profile active when `test` is
  unset, so `-Dtest=X` runs only X again.

## CI on 4aea107: tests green, Javadoc red
`WorkflowCompiler`'s class javadoc linked `Context#runNode` without an
import; CI's `./mvnw -B -q javadoc:javadoc` step runs after verify, so the
earlier red run never reached it. The link is qualified now, and CI's
javadoc command passes locally. Lesson: run every step of the CI job
locally before a push, not only `verify`.

## Checklist
- [x] Memory updated (working mode)
- [x] PRs #2-#8 closed (as `debe`, with the engineer's permission; gh switched back)
- [x] Python 2.16.1 floor + re-check (lane A: 1643 passed, 1 xfailed; ruff/format/pyright clean; no seam moved)
- [x] Python: review rounds + commit
- [x] Java 2.0.0 bump: diff read (lane B), foil reflection, FileUriPolicy docs, genai-2 v1beta fix in both exemplars (found by me, not lane B), ADR 0013, foil glob, verify 359/0 skipped
- [x] Java bump: review rounds + commit
- [x] Slice: ADR 0014, AdkSeamsTest, NetNodeBase, WorkflowCompiler, PetriWorkflow, tests, bench + review rounds + commit
- [x] Push, CI on the exact head SHA (3b6f264: all six jobs green)


---

# Previous: budget_places and release 0.2.2 (done)

Plan: ~/.claude/plans/serialized-sniffing-key-of-501cc5b7-904e-4d93-9dc7-225288be1e43.md

### 1. `budget_places` end to end
- [x] Loader (`_options`: a non-empty list of known places, no duplicates), `ProofOptions`
  with `over()`, `_nu_kwargs` (extracted from `_run`) and `_budget` (NU-040 gate).
- [x] Tests: Unknown → Proven → Violated control, the copier gate, no `match:`, names not
  declared, a split mint node, the per-claim override, parse and schema refusals.
- [x] Docs: AUTHORING.md (`prove:` block, Budgets bullet, children through the parent),
  SKILL.md step 5, schema, ADR 0008, NET-011, CHANGELOG Unreleased `### Python`.
- [x] Static analysis: ruff, format, pyright clean. Ad hoc: strict pyright on proofs.py
  fixed 4 untyped sets; 2 private-helper imports reported, not changed.
- [x] Complexity (C901): `_run` 21 → 19, `_nu_kwargs` 6, `_budget` 5, `_options` 6 → 9,
  `names` 47 (slice 2). `names()` 0.06 ms, 14 calls per 3-claim verify: no cache.
- [x] Mutation check: 7 guards, each caught by a test.
- [ ] Review/fix rounds (Workflow).
  - [x] A round: a join that takes a key place with `all`/`at_least` keeps the budget
    out (`_drains`); docs say a budget sends a truncated quiescence claim to Route A
    outside `always`/`bounded` (corrected in the next round: Route A may still answer
    unknown, so not "decided"); tests pin `_by_name`'s Route B half, the no-budget
    guard of the fallback and the fallback's note.
  - [x] A round: the env-name note says a budget decides a safety claim name-blind;
    under `always`/`bounded` a quiescence claim gets no budget (its truncation reason
    kept, with a note); docs say a `relay:` join gives no budget back (NU-053) and that
    Route A may still answer unknown; the vacuous spinner test is gone; the two-mints
    test pins the name-coloured route; `claim_options` docstring names the fallback.
  - [x] Round 4: a budgeted safety claim left unknown is decided again without the
    budget (`_BUDGET_UNKNOWN`); a confirmed name-blind violated run that fires no join
    stands (`_stands`); a budget place no transition takes is not passed; docs scope
    the name-blind case to "the name-coloured encoding does not apply", not only
    `always`/`bounded`, and list the undeclared-names refusal; tests pin the rerun's
    unknown (Spin), the reset-arc and env-name violations and the bounded half of the
    quiescence guard. `_verify` 4, `_stands` 3, `_budget` 6.
  - [x] Round 5: `_stands` reads a flat `<join>_b<i>` (an xor or timeout outcome) as
    the join (`_unflat`); the note and docs say "confirmed" where a run stands; docs
    state the second `verify()` per budgeted claim and that `verify_options` apply to
    each call, and list where the name-coloured encoding does not apply as examples;
    tests pin the unconfirmed guard, the rerun's proven and the both-unknown branch.
  - [x] Simplified on the engineer's decision: the fires-no-join rule (round 4's
    confirmed name-blind run that stands) and `_unflat` (round 5) are removed. A
    budgeted verdict stands only when proven, violated by name (`_by_name`), or an
    unknown quiescence claim; every other violated is decided again without the
    budget (`_NAME_BLIND`), so a true name-blind violation may come back unknown.
    Tests: `joins_fired`, the `_b<i>` and both unconfirmed tests are gone; the
    env-name, relay, reset-arc and two-mints tests pin the rerun, with a
    `spy_verify` helper for the calls made.

### 2. Complexity: split `names()` (behaviour-preserving)
- [x] Split into a `_Graph` and 13 phases: `names` 47 → 4, the largest phase `_reach` 11.
- [x] Golden: `repr(names(bp))` over tests/net, tests/demos, tests/readme_diagrams, 38 nets
  with names (36 more are `None`), identical before and after the split and after the
  review round's fixes (typed `_mint_verdict`, slimmer `_Graph`, `_nearest_key(g, o)`).
- [x] One review round (equivalence, readability): 3 confirmed, fixed.

### 3. Release 0.2.2 and reply
- [x] Dating commit `2fc257b`, dry run, real run (gh `debe`, then back): PyPI, tag
  `python/v0.2.2`, GitHub release.
- [x] Replied to the peer (m68fad6820dd1).

# ν-joins in YAML blueprints

Plan: ~/.claude/plans/serialized-sniffing-key-of-501cc5b7-904e-4d93-9dc7-225288be1e43.md

## Plan (tracer bullet first)

### 1. Tracer: parse + run one join (check in after this)
- [x] `blueprint.py`: add `match`, `relay`, `mint` to `_TRANSITION_KEYS`.
  - `_match(path, d, spec, places)` builds `Match`.
  - `_projection(path, place, field)`:
    - `self` needs a `str` place.
    - Otherwise a dotted field path, checked against dataclass `fields()` or
      pydantic `model_fields` with `_suggest` did-you-mean, and the field must be `str`.
    - The projection is `attrgetter`.
  - Errors, each a `BlueprintError` at `transitions.T.match.<place>`:
    - a key place that is not an `in` arc (a read gets the NU-020 hint);
    - a unit place;
    - fewer than 2 keys;
    - `relay` without `match`;
    - a relay target that is not an output of the transition.
  - Attach `match=` in `TransitionSpec(...)` at L1319.
- [x] `mint:` is parsed into `ActionPlan.mints` as `(place, field | None)`. Each target
  must be an output place, and a unit place is an error. `_plan_action`/`_node_action`
  call `ctx.fresh_name()` once per firing and write the name into each target value
  before `ctx.output`:
  - a str place: the token is the name;
  - a dataclass: `dataclasses.replace`;
  - pydantic: `model_copy(update=)`.
  Check that mounted subnets rename the mint places (`_renamed`, L2072) the way
  `rename_spec` renames match places.
- [x] Fixture `tests/net/blueprints/bp_nu_join/`, the peer's motif in small:
  - `T_Start` mints `workItem.turn` and `pending.turn`.
  - A node turns workItem into `result` (copying `turn`).
  - A deadline transition retires the pending token as a `retired` name.
  - `T_DropLate` (priority 10) joins `result` with `retired` by name and discards it.
  - The on-time path joins `result` with `pending` and emits.
- [x] Tests:
  - `ERRORS` entries in `test_blueprint_parse.py` (L251) for each refusal above;
  - a run test like `test_yaml_nets.py:57`: on-time answers, late result discarded;
  - a test that two firings mint two different names.

- [x] Review/fix rounds 1-3 (Workflow): 21, 8, 6 confirmed findings, all fixed but one
  (a test for a runtime error YAML cannot reach). Round 3 was the cap, so the rounds
  stopped without a dry one.
- [x] Mounted subnet: `mount.yaml` mounts `pair.yaml` twice; the keys are renamed and each
  instance joins its own name.
- [x] The late-reply test releases the slow answer itself after the escalation's answer
  (a `threading.Event`), instead of racing a sleep against the timer.

### 2. Proofs
- [x] `net/proofs.py`: `names(bp)` derives the ν declarations for a net with a `match:`:
  - `mint_transitions`: each `mint:` transition that mints into every name-carrying place
    it marks (else a note says why it is not declared, and the verdict stays unknown);
    under two ordered turns a split node's mint is its `complete:T:run`.
  - `carrier_places`: places a name flows into (from a mint target, key or relay target)
    from which a key can be reached; `fragment_mode="extended"` always.
  - Relay nodes (a node taking a name-carrying place) are not split by `turn_spec`:
    libpetri refuses to split a run that carries a name (VER-004). A whole run is a split
    run whose completion follows its start at once, and `turn:next` tests none of a
    relay's outputs, so the turn order and reachable markings are unchanged. NU-051 keeps
    inhibitors and resets off its coloured outputs; for another output libpetri's own
    split (VER-004) refuses, so the verdict is Unknown. A note names the relay contract the
    node must keep (NU-051).
  - A transition with no `mint:` that starts the tokens a join keys gets a note naming
    the `mint:` to add (libpetri's own reason names the relay nodes too).
  - `assume_atomic_firing` is not needed (checked against the fixture).
  - No `prove.options.carriers` override: the derivation covered every case tried.
- [x] Claim kind `joined_or_dead_lettered: place` (loader, schema, `_property`,
  counterexample text). It is a quiescence claim: turns and environment as `deadlock_free`
  (two turns, exact arrivals, no `turnAbort`), no sinks.
- [x] Tests (`test_nu_join.py`, `@requires_z3`): the fixture proves all three claims over
  one turn and two, by Route B; without `Nu_DropLate` the reply claim is `Violated` with a
  counterexample; a mint that skips a key proves nothing; a net without `match:` passes no
  names. Parse and schema refusals for the claim.
- [x] The late-reply fixture's prove section: `sinks: [eventOut, dropped]`.

### 3. Schema, docs, guide
- [x] `schema.json`: `match`, `relay`, `mint` (slice 1) and the claim (slice 2).
- [x] `AUTHORING.md`: the format (match/relay/mint), Actions (what mint writes, the
  witness rule, a node copies the name), the `### Late work: discard it by name` motif
  with its `agent.py` (`test_authoring.py` now writes the guide's `# file: agent.py`
  python blocks and stubs only the refs they leave out), `prove:` (the claim, names,
  env-borne names), the default turns in the loop.
- [x] `SKILL.md`: the motif (`adk-libpetri guide "late work"`, run by `test_cli.py`).
- [x] Regenerate `spec/api/python.txt` (ActionPlan gained `keys`/`relays`; ClaimKind
  does not show).
- [x] `CHANGELOG.md` Unreleased `### Python`.
- [x] Other surfaces: `python/README.md` (format, `prove:`), `README.md` (turn defaults),
  `spec/08-blueprints.md` (NET-002, NET-005, NET-011), ADR 0008 (names, `prove:`).
  The CLI help names no claim kinds.
- [x] A name from an `env:` place: every claim is unknown (safety too, VER-006). The
  "add mint:" note no longer advises a mint there; a note of its own says so (test).

### 4. Release and reply (only on the engineer's word)
- [x] Released 0.2.1 (dating commit `aa71fbe`, dry run, then the real run): on PyPI, tag
  `python/v0.2.1`, GitHub release.
- [x] Replied to the peer (mc9294ae2741e) with the release and the design differences.
- [x] Synchronous function action: dropped (the peer agreed, mf345e3a5cf83). Asked why it was needed (med53e4982770):
  a sync action blocks the session's net while it runs, its deposit is invisible to the rest
  of its firing pass (EXEC-003), and a seeded accumulator proves the store fold today
  (place_bound(store, 1) proven, the inhibitor shape violated).

Out of scope: drawing match arcs in `graph.py` (a UI change needs ADR 0009's
real-browser check), and the workflow compiler's match-free over-approximation
(its names come from the environment).

## Risks
- The carrier derivation is the part most likely to be unsound. It gets a `Violated`
  control test, and an explicit override if derivation falls short.
- A node that fails to copy the name breaks the verifier's drain assumption (EXTENDED
  reads a one-in transition as name-preserving), and libpetri checks only relays. Document it.
  A runtime check is a possible follow-up.

## Verification
```bash
cd python && . .venv/bin/activate
pytest tests/net -k "nu or match or mint" && REQUIRE_Z3=1 pytest
ruff check . && ruff format --check . && pyright
adk-libpetri check tests/net/blueprints/bp_nu_join/root.yaml
adk-libpetri verify tests/net/blueprints/bp_nu_join/root.yaml
adk-libpetri guide "late work"
```
The CI `python-wheel` job (`scripts/test-python-wheel.sh`) runs again before the release.

# Dependency bump, 2026-11-27 (branch `deps/bump-2026-11`)

## Java: done
- [x] libpetri 10.0.0 -> 11.1.0, google-adk 1.13.0 -> 1.15.0, mockito 5.25.0,
      otel-sdk-testing 1.68.0, compiler 3.16.0, surefire 3.6.1,
      central-publishing 0.12.0, Maven wrapper 3.10.2
- [x] `VoiceVadEdgeAdkFoilTest`: ADK 1.15's `convertToServerResponse(msg, PendingText)`
- [x] `LlmStepSubnet`: defer `generateContent` so a synchronous throw reaches `OnModelError` (test first)
- [x] ADR 0012, CHANGELOG, README / java/README / CLAUDE.md version mentions and anchor
- [x] `./mvnw verify` (312 tests, z3, 0 skipped) + javadoc

## Tooling: done
- [x] CI `setup-java@v6`, `setup-python@v7`
- [x] docs/diagrams: libpetri 10.1, tsx 4.23, TypeScript 7 (DOT output unchanged)

## Python: google-adk ~=2.15.1, libpetri >=8.1 (decision: drop ADK's removed builder)
- [x] pyproject pins, rebuild `.venv`
- [x] compiler parity, ADK 2.14 join-in-loop: a join on a cycle keeps arrivals from
      predecessors it cannot reach again (read, not consume); test from probe
- [x] compiler parity, ADK 2.14 parallel-worker retry: `_with_attempt` must not clear the
      wrapped node's `retry_config`; test from probe
- [x] web/: remove builder_guard, canvas_view, drafts, staging, builder assistant,
      loader's `__` assistant branch, server's builder wiring, and proof_view (only the
      builder linked its pictures); keep graph_view, loader
- [x] builder assistant -> packaged Agent Skill (`SKILL.md`) over `adk-libpetri check/verify/guide/schema`
- [x] re-vendor ADK workflow samples at v2.15.1 if they changed
- [x] ADR 0006 / 0009, READMEs, CLAUDE.md, CHANGELOG; regenerate spec/api/python.txt
- [x] `REQUIRE_Z3=1 pytest`, ruff, ruff format, pyright; real-browser check of `adk-libpetri web`

## Review
- Java: `./mvnw verify` 312 tests (z3, 0 skipped), javadoc clean. No libpetri 11.x
  workaround to remove; one real defect fixed (sync-throwing `BaseLlm`).
- Python: `REQUIRE_Z3=1 pytest` 1104 passed, 1 xfailed; ruff, format, pyright clean;
  readme_diagrams, conformance and public-API goldens green. Browser check of
  `adk-libpetri web` on 2.15.1 passed (graph panel, drill-down, turn highlighting).
- New parity tests fail on the old compiler (9 of 13 in test_adk_2_14_parity.py);
  test_adk_2_15_parity.py's native side was probed: 2.13 runs the target twice, 2.15.1 once.
- Seam pins: added `_delegates_item_retry`, `Node._inner_node`; dropped the orphaned
  `NestedAgentLoader._validate_agent_name`.
- Open: `net/counterexample.py` has no caller in src since the builder went (delete,
  or add `verify --svg DIR`). ADK warns `LlmAgentConfig` deprecated from inside its own
  loader, and Starlette 1.10 suggests `httpx2` for TestClient: neither is ours to migrate.
- Not done: Java `from_workflow` / blueprints (separate project, needs its own ADR).

## Slice 2 retrospective: checks to apply upfront in the next slice
Majors per round: several (1), 1 (2), 1 (3), 1 (4), 0 (5); the fix delta
shrank from a class rewrite to a one-line key. Rounds 2-5 all hit one
mechanism, the resume refusal, each time on an input its decision ignored.
Checks to run before review, for any guard or cached decision:
- list every input the decision is computed from (invocation, path,
  session object, attempt) and key or scope it by each, or say why not;
- record a decision only after it is made: never mark "seen" before the
  check that could refuse;
- for each exemption, write the test that the exempted path is served and
  the test that the refused path stays refused on every later attempt;
- run the mutants in scratch `mutr1/run.py` (drop a key part, swap record
  and check, drop the exemption) before the first review round.

## Review round 1 (4 lenses, each verified; all findings confirmed)

Classified by root cause, fixed by class:

- **A, major (N3, NET-1, C1, F1): a terminal re-run with no output erased
  its earlier output** (`Wf_T_Run` reset the place), so ADK's two-terminal
  error became a success. ADK keeps a node's latest output
  (`Scheduler.java:362`). Fix: a terminal that may run again writes
  `wf/T/newOutput`; `Wf_NewOutput_T` (40, work) resets and replaces. Same
  class as the restore bug in `ChildRuns` (found by the "no restore"
  mutant before the review): both treated "a run with no output" as "no
  output". Tests: `a_terminal_rerun_with_no_output_still_counts_toward_a_conflict`,
  `a_terminal_that_may_run_twice_replaces_its_output_only_with_a_new_one`,
  the mutant now on `Wf_NewOutput_p`.
- **B, major (N1, N2, NET-2, NET-3, F2): join refusal too narrow.** ADK's
  barrier skips a completion while the predecessor's next trigger is
  queued, and reruns on each completion of a kept predecessor. Fix:
  `refuseJoin` refuses a kept arrival that repeats, and a single taken
  repeating arrival unless it comes once per join run (`onceEachRun`: the
  join on a cycle, the predecessor not repeating without the join's edges
  out, nor in the join's reach without its edges in). `Wf_J_Latest_P`
  removed (dead), the latest-of-two parity test (which needed a 300 ms
  sleep to dodge the divergence) replaced by refusal tests.
- **C, major (N4): a join got null for a predecessor whose rerun had no
  output**; ADK passes the latest output this turn. Fix: `TurnRuns`
  records each node's latest output per turn, the join's input falls back
  to it (fills the input only; topology unchanged). Test:
  `a_join_takes_a_predecessors_earlier_output_when_its_rerun_has_none`.
- **D, minor/major (N5, NET-5, C2): budget exhaustion did not cancel runs
  in flight.** Fix: `TurnRuns.failTurn()` (shared with `Run.fail`), called
  by the exhausted action. Test: `an_exhausted_budget_cancels_the_runs_in_flight`.
- **E, minor (N6, NET-4): `unbudgetedCycles()` could miss a cycle closing
  through a cross edge.** Fix: DFS cycles of the graph without budgeted
  edges (empty exactly when every cycle crosses a budget). Python's
  `_check_cycles` has the same flaw: Python follow-up, out of this slice.
- C3 nit (null budget NPE): refused before the graph is built.
- Docs F3-F6: package-info, ADR 0014 arcs differences (terminal ends),
  coverage matrix WF-003, spec WF-008 gap, README tree, javadoc.

Regression mutants (one per fix, each run alone): all 7 killed by the new
tests. The 16 slice mutants rerun on the fixed tree.

## Review round 2 (last fix first; 4 lenses, each verified)

No critical or major finding: the stop rule is met on the round-1 fixed
revision. 11 minor and 2 nit confirmed, 1 refuted (R2-PN-3: the per-turn
latest-output record is ADK scheduler state that fills an input, not a
store the net reads; documented in ADR 0014 decision 5). Fixed anyway:

- Join refusal conservative, wording overstated (NAT-R2-1, NAT-R2-2,
  R2-PN-1, D2): exact shapes refused (a loop sending both join arrivals
  round again, an if/else with DEFAULT merging before a join, a loop
  through two joins). Kept the sound refusal (lifting it is the roadmap's
  status-based join model); refusal messages, ADR 0014, spec 07 and the
  CHANGELOG now say what is checked and that it is conservative; build note
  5 corrected.
- `onceEachRun`'s two conditions untested (T1): two refusal shapes, one per
  condition; each mutant killed.
- Budget test never looped in turn two (T2): turn two now loops once within
  its re-seeded budget.
- Latest outputs per turn untested (T3): the earlier-output test runs two
  turns; a static map mutant is killed.
- `TurnScope.end()` kept the ended turn's `TurnRuns` and its outputs
  (CON-R2-1): reset at the end; outputs recorded only for nodes that feed a
  join.
- ADR 0002 still said four reflective members (CON-R2-2): five, named,
  with the delegation semantics the restore relies on, and the conflict
  message and barrier the compiler rests on.
- ADR 0014 stale claim scope and test list (R2-PN-2, D1); javadoc gaps
  (N1, R2-PN-4).

A small round 3 reviews this diff (2 lenses) while the full gate runs.

## Review round 3 (the round-2 fix diff; 2 lenses, each verified)

No critical or major finding. 7 minor, all fixed: the refusal summaries in
CHANGELOG, spec 07 and the ADR roadmap now say what `refuseJoin` checks (a
P6 join's kept arrival comes once while the join runs twice, and compiles);
the two-taken-arrivals message no longer reads as allowing the refused case;
the `Wf_Again` arc is written over any destination (a budgeted edge's
place too); a `TurnScope` test pins the end-of-turn reset (its mutant is
killed); `WorkflowTranslationException`'s javadoc lists slice 3's order and
constructs; ADR 0002 lists `Graph.nodesTriggeredBy`, `GraphValidation`,
`Scheduler`'s `nodeOutputs` and barrier among what the compiler rests on.

## Result

- Gate: `./mvnw -B -o verify`: 487 + 9 tests, BUILD SUCCESS (z3 on PATH).
- Mutants: 16 slice mutants, 7 round-1, 4 round-2 and 1 round-3
  regression mutants, each killed by the test that pins it (two slice
  mutants have nothing to mutate any more: `Wf_J_Latest_P` and the old
  join refusal are gone, their classes covered by the round-1 mutants).
- PMD design rules: `run` cognitive 16 (28 at HEAD), everything else under
  the thresholds.
- Declined: none open. Out of scope, recorded: Python's `_check_cycles`
  gap (roadmap); the conservative join refusal (roadmap: a status-based
  join model).
