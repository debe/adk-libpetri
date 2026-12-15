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
- [ ] Python: review rounds + commit
- [x] Java 2.0.0 bump: diff read (lane B), foil reflection, FileUriPolicy docs, genai-2 v1beta fix in both exemplars (found by me, not lane B), ADR 0013, foil glob, verify 359/0 skipped
- [ ] Java bump: review rounds + commit
- [ ] Slice: ADR 0014, AdkSeamsTest, NetNodeBase, WorkflowCompiler, PetriWorkflow, tests, bench + review rounds + commit
- [ ] Push, CI on the exact head SHA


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
