# google/adk-java

Unsubmitted drafts. Open the issue first. The two changes are independent.

## Issue: Let custom nodes schedule child runs without reflection

### Is your feature request related to a specific problem?

`Context.runNode` returns the output or raises a failure, but does not expose the selected routes. A custom scheduler also has to copy ADK's retry policy or call it through reflection.

### Describe the Solution You'd Like

1. Expose `RetryConfig.shouldRetry(Exception, int)` and `delayFor(int, Random)`; add `delayWithoutJitter(int)` for deterministic clocks.
2. Add `Context.runNodeForResult(Node, Object, RunNodeConfig)` and `RunNodeConfig.Builder.runNumber(Integer)` for a caller that tracks run IDs across turns.
3. Later: `RunNodeConfig.Builder.attempt(int)` to run one attempt under the same ID, retaining child runs.
4. Later: `outputCandidate(true)` and `Context.takeOutput(NodeRunResult)` so terminal nodes can overlap.
5. Later: report waits as results. This needs rules for withholding subsequent output and routes and replaying them in order.

### Impact on your work

[adk-libpetri](https://github.com/debe/adk-libpetri) schedules workflow nodes on a Petri net while ADK handles events and child execution. The first two changes would remove reflective reads of retry policy and child outcomes.

### Willingness to contribute

Yes, starting with 1 and 2 separately.

## Part 1: feat: expose workflow retry decisions and deterministic delays

### Link to Issue or Description of Change

**Problem:** A custom scheduler cannot use the retry decision or compute the delay before jitter without copying ADK's logic.

**Solution:** Make `RetryConfig.shouldRetry` and `delayFor` public and add `delayWithoutJitter` using the same capped backoff. Attempts below 1 count as 1, as in adk-python.

### Testing Plan

`./mvnw -B -ntp -pl core test-compile surefire:test@default-test -Dtest=RetryConfigTest,WorkflowRetryTest` (67 passed).

## Part 2: feat: return child run results from Context

### Link to Issue or Description of Change

**Problem:** A scheduler needs the selected routes and run identity alongside the output. Today it also has to catch `DynamicNodeFailedException` to get the failure path.

**Solution:** `runNodeForResult` returns output, routes, branch, run ID, path and any child error with its path. On failure it reports only output an event carried and releases its own output claim only if no event carried output for the caller. Interrupts and `raiseOnWait` follow `runNode`. Both calls accept a positive `runNumber`; the next generated number for that child stays above it.

### Testing Plan

`./mvnw -B -ntp -pl core test-compile surefire:test@default-test '-Dtest=DynamicWorkflowTest,RunNodeConfigTest,DynamicDispatchTest,RootAgentNodeTest#resumedPeerHandoffContinuesRunNumbersPastMaxInt+peerThatRanEarlierInTheInvocation_runsAgainWhenAResumedAgentHandsBack,NodeRunnerTest#run_messageAsOutputEvent_makesItsContentTheOutputWithoutAnotherEvent+run_messageAsOutputEventWithAnOutputField_dropsTheField+run_partialMessageAsOutputEvent_isNotTheOutput,SchedulerTest#aDelegatedWorkflow_sendsItsCheckedOutputBeforeItsEnd+aDelegatedWorkflowOutput_isTheCheckedValueAfterAnInTurnRetry+aCheckedWorkflowInsideACheckedOne_sendsOnlyTheOuterCheckedOutput'` (98 passed).
