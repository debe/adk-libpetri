# Upstream PR draft: google/adk-java

Status: draft for review. Not opened, filed or posted anywhere. Every line
reference is to the ADK Java 2.0.0 sources jar (`com/google/adk/...`), the
version this repository builds against (`java/pom.xml`). Re-check them
against upstream `main` before opening anything, and open the parts as
separate PRs (or one issue with four checkboxes first, if the maintainers
prefer to agree on the API before code).

The ADK Python counterpart is
[adk-python-child-run-seams.md](adk-python-child-run-seams.md). Part 2
supersedes the earlier, unfiled issue draft "Context.runNode: expose the
routes a child node selected", which asked for the routes only.

## Title

Public seams for nodes that run child nodes with their own scheduling:
retry decision, child run result, single attempts, output candidates

## Summary

A custom `Node` can run other nodes through `Context.runNode`. That is
enough to call a child. It is not enough to schedule children the way
`Workflow`'s `Scheduler` does, because the scheduler uses package-private
and private members of `NodeRunner`, `NodeExecutionState` and
`RetryConfig` that a node in another package cannot reach.

We propose four small, additive changes, each reviewable on its own:

1. **Part 1.** Make `RetryConfig.shouldRetry(Exception, int)` and
   `RetryConfig.delayFor(int, Random)` public, and add
   `RetryConfig.delayFor(int)`, the delay with no random offset.
2. **Part 2.** Let a caller reserve a child run id and get a child run's
   result: output, selected routes, run id, branch.
3. **Part 3.** Let a caller run exactly one attempt of a child, with a
   given attempt number and the same run id as the failed attempt before
   it, carrying that attempt's child-run state.
4. **Part 4.** Let a node that is not a `Workflow` run several children
   whose outputs are candidates for its own output, and then take one of
   them as its output, as `Scheduler.finalizeRun` does.

None of them changes the behaviour of existing code.

## Motivation

We maintain a runtime that compiles an ADK 2 graph `Workflow` into a
Petri net and runs it as one custom node (`PetriWorkflow extends
BaseNode`). Each net transition runs one graph node through ADK's own
child-run path, so ADK still owns event stamping, paths, schemas,
timeouts and error events. The net owns the scheduling: which node runs
next, how many may run at once, joins, routes, loop budgets, and now
retries.

Retries are a good example of why the net needs more than `runNode`. In
the net, a retry is topology: a failed attempt puts down a token, a timed
transition waits the backoff, and the next attempt consumes that token and
runs the node again. That keeps the retry visible to the net's
verifier (a turn cannot end while a retry is pending, a sibling's failure
cancels a pending retry). To do it, each attempt must be one child run,
under the same run id as the attempt before it, with the right attempt
number. Today only `NodeRunner.runAttempts` can do that, and it runs all
attempts itself, with its own timer.

Several terminal nodes are the second example. `Scheduler` runs every
terminal with `useAsOutput` and no claim, so terminals overlap, and it
writes the workflow's output at the end (`Scheduler.finalizeRun`). A
custom node cannot: `runNode` with `useAsOutput` claims the caller's
output and refuses a second claim. Without reflection our compiled
terminals must take turns, which changes event order and, when one fails,
which error the turn reports.

Any node that schedules children itself has these needs: a Petri-net
runtime like ours, a custom planner node, a test harness that replays a
graph step by step. Today we meet them through reflection on private
members (listed at the end). That works on 2.0.0 but breaks on any
refactor, and one of the writes is to a `private final` field, which
JEP 500 will refuse in a later JDK.

## Part 1: a public retry decision

### Proposed API

`RetryConfig` already has public getters for every field. Its two
decision methods are package-private:

- `boolean shouldRetry(Exception failure, int attempt)`
  (`workflow/RetryConfig.java:103-114`)
- `Duration delayFor(int attempt, Random random)`
  (`workflow/RetryConfig.java:120-131`)

We propose to make both public and to add one overload that draws no
random offset (the cap still divides by `1 + jitter`):

```java
public abstract class RetryConfig {
  /**
   * Returns whether a node that failed with failure on attempt attempt,
   * counting from 1, has an attempt left and failed with a type this
   * config retries. WorkflowConfigurationException is never retried.
   */
  public boolean shouldRetry(Exception failure, int attempt);

  /**
   * Returns how long to wait after the failed attempt attempt, counting
   * from 1, before the next one, drawing the jitter from random.
   */
  public Duration delayFor(int attempt, Random random);

  /**
   * Returns the wait delayFor(attempt, random) gives when the jitter draws
   * no offset: the backoff capped at maxDelay / (1 + jitter).
   */
  public Duration delayFor(int attempt);
}
```

`delayFor(int)` is the value `delayFor(int, Random)` returns for a
`Random` whose `nextDouble()` is 0.5. A caller that schedules the backoff
on its own clock needs a deterministic value; today it must either fake a
`Random` or copy the formula.

### Behaviour and compatibility

No behaviour change. `NodeRunner.Activation.retries`
(`workflow/NodeRunner.java:1087-1094`) and `NodeRunner.backoff`
(`workflow/NodeRunner.java:940-947`) keep calling the same methods.
Widening visibility is source and binary compatible. The new overload adds
one method.

### Tests to add upstream

- `shouldRetry` is public and agrees with `NodeRunner`'s own retries for:
  attempts left and none left, an empty policy, `exceptions` by simple
  name, `exceptionClasses` by `isInstance`, an anonymous class (full name),
  and `WorkflowConfigurationException`.
- `delayFor(k)` equals `delayFor(k, r)` for an `r` whose `nextDouble()`
  is 0.5, for k = 1..5, with and without jitter, and at the cap.

### Alternatives considered

- Copy the two methods from the public getters. A copy drifts silently
  when ADK changes the rule, so we call ADK's own through reflection
  instead.
- A `RetryPolicy` interface. More flexible, but larger than needed.

## Part 2: a child run's result, under a reserved run id

### Proposed API

`Context.runNode` (`agents/Context.java:484`) returns the child's output
only. A scheduler also needs the routes the child selected, its branch,
and its run id. ADK keeps all of them on the child's `NodeExecutionState`
(`selectedRoutes()` is public, `workflow/NodeExecutionState.java:286`),
but no public API returns the child's state or context: the shared run is
kept in the package-private `NodeExecutionState.childRuns()`
(`:527`), and its result in the private `NodeRunner.SharedChildRun.result`
(`workflow/NodeRunner.java:1338`).

A scheduler also needs the run id before the run starts, to name the
retry's token. `RunNodeConfig.Builder.build()` refuses a run id of digits
only (`workflow/RunNodeConfig.java:121-124`), so a caller cannot use the
ids ADK generates. ADK's own handoffs and `Scheduler.start`
(`workflow/Scheduler.java:234`) reserve one with the package-private
`NodeExecutionState.nextChildRunId(String)`
(`workflow/NodeExecutionState.java:475-477`).

We propose:

```java
public final class Context {
  /**
   * Reserves the next run id for a child named nodeName of this run, as
   * the scheduler does for a graph node. The id is ADK's own (digits), so
   * it never collides with an id runNode would generate.
   */
  public ChildRunId reserveChildRunId(String nodeName);

  /**
   * Runs node as runNode(node, nodeInput, config) does and emits the
   * child's result once it finished without a failure or a wait. Fails as
   * runNode fails.
   */
  public Single<NodeRunResult> runNodeForResult(
      Node node, @Nullable Object nodeInput, RunNodeConfig config);
}

/** A run id reserved by Context.reserveChildRunId, for one child name. */
public final class ChildRunId {
  public String nodeName();
  public String value();
}

public abstract class RunNodeConfig {
  public abstract Optional<ChildRunId> reservedRunId();

  public abstract static class Builder {
    /**
     * Runs the child under a run id reserved by the caller. Exclusive with
     * runId(String). The child's name must be the reserved name.
     */
    public abstract Builder reservedRunId(@Nullable ChildRunId runId);
  }
}

/** The result of a child run, as the scheduler sees it. */
public record NodeRunResult(
    Optional<Object> output,
    Optional<ImmutableList<Route>> routes,
    String runId,
    Optional<String> branch) {}
```

`routes` keeps the scheduler's distinction: `Optional.empty()` is no
routing decision, an empty list is a decision that selects no route
(`NodeExecutionState.selectedRoutes`).

### Behaviour and compatibility

- `runNodeForResult` is `runNode` with a different result: the same
  checks, events, wait, cancel and failure semantics
  (`NodeRunner.startChild`, `workflow/NodeRunner.java:262-316`). The only
  new code reads the shared run's context once it succeeded.
- `reservedRunId` uses the same path `NodeRunner.runChild(..., String
  runId)` (`workflow/NodeRunner.java:251-260`) already takes for handoffs.
  The typed `ChildRunId` keeps the digit rule meaningful: only ADK's
  counter hands out digit ids.
- Reusing a reserved id keeps today's rules: after a success the run is
  shared (`NodeRunner.keepsItsRun`, `:725-735`); after a failure it runs
  again (`sharedChildRun` removes a failed run, `:367-374`, and
  `ResumeScan.intercept` reruns a child that failed this turn). Part 3
  builds on the second rule, so this part should pin it with a test.
- Additive only. `runNode`'s signature and result do not change.

### Tests to add upstream

- A child that selects routes reports them; one that selects none reports
  `Optional.empty()`; `ctx.routes(List.of())` reports an empty list.
- `branch` is `<branch>.<name>@<runId>` with `useSubBranch`, the override
  with `overrideBranch`, the caller's otherwise.
- `reserveChildRunId("a")` twice gives `"1"` then `"2"`; a `runNode` call
  without an id after them gets `"3"`.
- A reserved id for `"a"` used with a node named `"b"` is refused.
- A second call with the same reserved id after a success shares the run;
  after a failure it runs the child again under the same path.

### Alternatives considered

- Read the route from the session's events after `runNode` completes, by
  node path. Depends on the session service updating the `Session` object
  and on event processing order.
- An App plugin that collects route events. Every App must remember to
  register it, and the node cannot check that it is there.
- Wrap each child in a node that reads `ctx.routes()` after the inner run.
  That changes the child's type, so `childInput`'s schema checks and the
  `BaseAgent`/`Workflow` special cases in `NodeRunner` no longer apply.
- Return the child's `Context`. Simpler, but exposes a mutable context
  whose run has ended.


## Part 3: run exactly one attempt

### Proposed API

`NodeRunner.runAttempts` (`workflow/NodeRunner.java:869-911`) runs every
attempt of a node: `Flowable.range(1, maxAttempts)`, a backoff before
each retry on the invocation's scheduler (`backoff`, `:940-947`), and a
new `NodeExecutionState` per attempt built from the previous one
(`newContext`, `:949-968`). Building from the previous attempt does two
things:

- the attempt number: `attemptCount = previousAttempt == null ? 1 :
  previousAttempt.attemptCount + 1`
  (`workflow/NodeExecutionState.java:145-146`), read by
  `Context.attemptCount()` (`agents/Context.java:385-387`);
- the child-run state: a node that is not a `Workflow` shares
  `childRunCounts` and `childRuns` with its previous attempt
  (`workflow/NodeExecutionState.java:168-171`), so a body that calls
  `ctx.runNode` gets new run ids in the next attempt.

A caller that wants to own the backoff can already turn ADK's retries off
with public API (`FunctionNode.toBuilder()`,
`workflow/FunctionNode.java:150-164`, and
`NodeConfig.Builder.retryConfig(null)`, `workflow/NodeConfig.java:63`).
Then each `runNode` is one attempt. But every attempt is attempt 1, and
every attempt starts with fresh child-run counters, so a retried body sees
`attemptCount() == 1` and its own children restart at `@1`, where they
might replay the failed attempt's outputs.

We propose one config option:

```java
public abstract class RunNodeConfig {
  /** The attempt to run, counting from 1, or empty to run every attempt. */
  public abstract Optional<Integer> attempt();

  public abstract static class Builder {
    /**
     * Runs exactly one attempt of the child, numbered attempt, with no
     * backoff and no retry, whatever the node's retry policy. Attempt 1
     * starts a run. Attempt n > 1 continues the run whose attempt n - 1
     * failed under the same run id: the child's attemptCount() is n, and a
     * child that is not a Workflow continues that attempt's child runs.
     * Needs a reserved or explicit run id.
     */
    public abstract Builder attempt(@Nullable Integer attempt);
  }
}
```

The caller then decides between attempts with Part 1's
`shouldRetry(failure, n)` and waits `delayFor(n)` on its own clock. A
failure passed on from the child's own `runNode` children is not retried
natively (`Activation.childFailed`, `workflow/NodeRunner.java:1124-1128`);
the caller can apply the same rule by comparing
`DynamicNodeFailedException.errorNodePath()` (public) with the child's
path.

### Behaviour and compatibility

- Implementation sketch: when the shared run of a child fails,
  `sharedChildRun` (`workflow/NodeRunner.java:324-376`) records the failed
  attempt's `NodeExecutionState` on the parent under the child's key before
  it removes the run. `runOrReplayChild` (`:383-435`) passes it to the
  runner, and `runAttempts` with `attempt(n)` runs one attempt with
  `previousAttempt` set to it. The existing
  `NodeExecutionState.Builder.previousAttempt` (`:881-884`) does the rest.
  The record is dropped when a run under that key succeeds, and with the
  parent's attempt.
- `attempt(n)` with n > 1 and no recorded failed attempt n - 1 under that
  run id fails the call with `IllegalStateException` before the child
  starts. So a caller cannot invent attempt numbers.
- Unset, nothing changes: `runAttempts` runs as today.
- Events: each attempt sends what a native attempt sends: the same path
  (`name@runId`), the same error event per failed attempt
  (`Activation.fail`), its own span, and the node's timeout per attempt
  (`Activation.withTimeout`, `:1097-1116`).
- One difference stays with the caller, not ADK: `startChild` checks the
  child's input in the caller (`asBaseNode(node).childInput(...)`,
  `:299-307`) and throws a raw `NodeInputValidationException`, with no
  error event at the child's path. Natively the graph runs the check inside
  each attempt (`BaseNode.run` with `checkInput`). We do not propose to
  change that here; it may deserve its own issue.

### Tests to add upstream

- Attempts 1, 2, 3 of a failing node under one run id: `attemptCount()`
  reads 1, 2, 3; the events equal those of the same node retried natively
  by `runAttempts`, except for the backoff, which the test leaves out.
- A body that calls `ctx.runNode(child)` in each attempt: attempt 2's child
  is `child@2`, as natively.
- `attempt(2)` with no failed attempt 1, after a successful attempt 1, or
  with a different run id: refused, and no child starts.
- `attempt(1)` on a node with a retry policy runs once and fails without a
  retry.
- A node timeout applies to each single attempt.

### Alternatives considered

- Set `NodeExecutionState.attemptCount` reflectively inside a body
  wrapper, and copy `childRunCounts` and `childRuns` from the previous
  attempt. This is our current workaround. It writes a `private final`
  field, which JEP 500 (JDK 26+) warns about and will later refuse without
  `--enable-final-field-mutation`.
- Let ADK keep the retries (`runAttempts`). That is what we did first. The
  backoff then sleeps inside one transition, invisible to the net: a turn
  could not tell a node in backoff from one running, terminals held their
  output claim through the backoff, and every attempt reused one input
  object. Four review rounds kept finding differences that came from it.
- A callback `RetryConfig` hook (`beforeAttempt(n)`). It keeps the timer in
  ADK, which is the part a scheduler needs to own.

## Part 4: output candidates for a node that is not a `Workflow`

### Proposed API

`NodeRunner.startChild` decides
`delegatesOutput = config.useAsOutput() && !(parentState.node()
instanceof Workflow)` (`workflow/NodeRunner.java:280`) and then claims
the caller's output (`:289-291`). `NodeExecutionState.claimOutputDelegation`
(`workflow/NodeExecutionState.java:667-680`) throws unless the caller has
no output and no delegate. So a custom node can delegate its output to one
child per run.

`Scheduler` does not claim. It runs each terminal with `useAsOutput`
through `NodeRunner.builder()` directly (`workflow/Scheduler.java:239`,
`:286-297`). The terminal's output event names the workflow in its
`outputFor` (`workflow/NodeExecutionState.java:113`, `:125-133`), so it
is also the workflow's output event. At the end, `Scheduler.finalizeRun`
(`workflow/Scheduler.java:505-566`) fails on two terminal outputs, or
records the one output with public `produceOutput` and package-private
`markOutputEmitted` (`:529-532`), so the workflow sends no second event.

We propose the same pair for any node:

```java
public abstract class RunNodeConfig {
  /** Whether the child's output is a candidate for the caller's output. */
  public abstract boolean outputCandidate();

  public abstract static class Builder {
    /**
     * Runs the child as Workflow runs a terminal node: its output event
     * also names the caller (outputFor), and the caller's output stays
     * undecided until the caller takes one with Context.takeOutput.
     * Several candidates of one caller may run at once. Exclusive with
     * useAsOutput.
     */
    public abstract Builder outputCandidate(boolean outputCandidate);
  }
}

public final class Context {
  /**
   * Makes result's output this run's output, as Workflow does with its
   * terminal node's output: no event is sent when the candidate's event
   * already carried it, else this run's final event carries it.
   *
   * @throws IllegalArgumentException if result is not of an output
   *     candidate of this run, or has no output
   * @throws IllegalStateException if this run already has an output
   */
  public void takeOutput(NodeRunResult result);
}
```

### Behaviour and compatibility

- `outputCandidate` sets the child's `outputParent` as `useAsOutput` does
  and skips `claimOutputDelegation` and `releaseOutputDelegation`. That is
  the path `Scheduler` already takes for terminals, so the event shape is
  the native one by construction.
- `takeOutput` is `finalizeRun`'s branch for a workflow without an output
  schema: `produceOutput(output)` and `markOutputEmitted()`, except when the
  candidate's output was replayed, no event carried it, and the caller
  delegates its output to a node above (`isDelegatedToANode()`). Then it
  leaves the output unmarked so the run's own event sends it (`Scheduler`'s
  `outputsNotCarried` rule, `:530-531`). `NodeRunResult` would carry a
  package-private flag for that.
- A candidate's emitted output already reaches the caller's delegating
  ancestors through `markOutputEmitted`'s walk
  (`workflow/NodeExecutionState.java:620-646`), as a native terminal's does.
- `useAsOutput` keeps its meaning and its single-claim check. Nothing
  changes for existing callers.
- Conflicts stay the caller's job, as in `finalizeRun`: a caller with two
  candidate outputs decides whether that is an error.

### Tests to add upstream

- Two candidates of a custom node run at once; each output event's
  `outputFor` is `[child, caller, ...]`; `takeOutput` of one sends no
  further event, and the caller's `output()` is that value.
- The same graph as a `Workflow` with two terminals gives the same events
  as a custom node that runs both as candidates and takes the one with an
  output.
- `takeOutput` of a result that is not a candidate of this run, or has no
  output, is refused; a second `takeOutput` is refused.
- A candidate under a delegating ancestor: the ancestor sees the output
  once, as with a nested `Workflow`'s terminal.
- `outputCandidate(true)` together with `useAsOutput(true)` is refused by
  `build()`.

### Alternatives considered

- Reset the caller's private `outputState` to `NO_OUTPUT` before each
  terminal claims, under a lock, and write the final output ourselves with
  reflective `markOutputEmitted`. This is our current workaround. It
  depends on private state and on the exact transitions of
  `OutputStatus`. The lock orders only our own claims. When a sibling
  terminal's attempt fails, ADK's `releaseOutputDelegation`
  (`NodeExecutionState.java:683-685`, a compare-and-set against the one
  `DELEGATED_OUTPUT` value) withdraws whichever claim is current, off our
  lock, and a sibling's emitted output is recorded on the caller off it
  too (`recordDelegatedOutput`). A replayed terminal whose claim was
  withdrawn or filled that way fails `adoptReplayedOutput` (`:693-700`).
  We recover by taking the replayed output anyway, since we write the
  output ourselves. Separately, ADK decodes the child's input as it
  claims, on the thread that starts the child; ours is the net's one
  orchestrator thread, so a slow decoding holds up every run of the
  session, under our lock or not, and it runs before the child's timeout
  starts. Neither has a workaround on our side. Part 4 has no claim to
  withdraw.
- Run terminals without `useAsOutput` and send the output from the caller.
  The output event then no longer names the terminal's path as the
  native one does.
- Serialize terminals behind one claim. That is what our first build did
  on ADK 2.0.0 (never released): terminals no longer overlap, and the
  turn's error can differ from the native one when a terminal fails.

## Current workaround in adk-libpetri

The workaround is on `main` and unreleased: the Java workflow package
has not shipped in a release yet. All reflection serves two
package-private classes,
`java/src/main/java/org/libpetri/adk/workflow/ChildRuns.java` (child runs
and the output) and
`java/src/main/java/org/libpetri/adk/workflow/NodeAttempts.java`
(retries), through one resolver,
`java/src/main/java/org/libpetri/adk/workflow/AdkMembers.java`, which
checks each member's parameter, return and field types and makes it
accessible. Each class resolves its members once. `ChildRuns.check()` fails with
the member's name when an ADK release moves one, for every compile;
`NodeAttempts.check()` does the same only for a workflow with a node that
retries. A write that fails inside an attempt fails the attempt with a
`WorkflowConfigurationException` naming the member, which no retry policy
retries.
`java/src/test/java/org/libpetri/adk/workflow/AdkSeamsTest.java` pins the
members and the behaviour they give. ADR 0014 decision 7
(`docs/adr/0014-java-node-architecture.md`) records the decision, and
ADR 0002 the re-check on every ADK bump.

`ChildRuns` reads:

| Member (2.0.0) | Visibility | Used for | Replaced by |
|---|---|---|---|
| `NodeExecutionState.nextChildRunId(String)` (`NodeExecutionState.java:475`) | package-private | reserve a child's run id | Part 2 |
| `NodeRunner.startChild(Context, Node, Object, RunNodeConfig, String)` (`NodeRunner.java:262`) | private | run a child under that id; claim eagerly under a lock, subscribe outside it | Parts 2 and 4 |
| `NodeExecutionState.childRuns()` (`NodeExecutionState.java:527`) | package-private | find the finished child run | Part 2 |
| `NodeRunner.SharedChildRun.result` (`NodeRunner.java:1338`) | private field | the child's `Context`: routes, branch | Part 2 |
| `NodeExecutionState.outputState`, `NO_OUTPUT` (`NodeExecutionState.java:87`, `:60`), and `NO_OUTPUT`'s type, the private nested `NodeExecutionState.OutputState` (by binary name) | private | clear the caller's output before each terminal attempt claims it | Part 4 |
| `NodeExecutionState.outputEmitted()` (`NodeExecutionState.java:609`) | package-private | whether an event carried a terminal's output (false for a replay) | Part 4 |
| `NodeExecutionState.markOutputEmitted()` (`NodeExecutionState.java:620`) | package-private | write the turn's output as `finalizeRun` does | Part 4 |
| `NodeExecutionState.isDelegatedToANode()` (`NodeExecutionState.java:444`) | package-private | leave a replayed output unmarked for a delegating caller, as `finalizeRun` does | Part 4 |

`NodeAttempts` reads, for a node with a retry policy:

| Member (2.0.0) | Visibility | Used for | Replaced by |
|---|---|---|---|
| `RetryConfig.shouldRetry(Exception, int)` (`RetryConfig.java:103`) | package-private | the retry decision | Part 1 |
| `RetryConfig.delayFor(int, Random)` (`RetryConfig.java:120`) | package-private | the backoff, its draw fixed at 0.5 | Part 1 |
| `FunctionNode.body` (`FunctionNode.java:121`) | private final | wrap the body of a no-retry copy | Part 3 |
| `NodeExecutionState.attemptCount` (`NodeExecutionState.java:71`) | private final, written | `ctx.attemptCount()` per attempt | Part 3 |
| `NodeExecutionState.childRunCounts`, `childRuns` (`NodeExecutionState.java:78-79`) | private | carry a failed attempt's child runs | Part 3 |

No compiled workflow reaches the last row yet. A body can run children
only through `ctx.runNode`, which needs a caller that reruns on resume
(`NodeRunner.startChild`, `:271-275`), and the compiler refuses such
nodes. `AdkSeamsTest` pins the carry at seam level for the nodes that
will reach it.

ADR 0014 decision 7 is the authoritative list. Public API it already
uses: `FunctionNode.toBuilder()`, `NodeConfig.Builder.retryConfig(null)`,
the `RetryConfig` getters, `DynamicNodeFailedException.error()` and
`errorNodePath()`, `NodeExecutionState.produceOutput`, `output()`,
`selectedRoutes`, `nodePath`.

With Parts 1 to 4 merged, `ChildRuns`, `NodeAttempts` and every row
above go away.
