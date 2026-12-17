# google/adk-python

Unsubmitted drafts. Agree on the public API in the issue first. The two changes are independent.

## Issue: Let custom nodes schedule child runs without private APIs

### Is your feature request related to a specific problem?

`Context.run_node` returns the output or raises a failure, but does not expose the selected route. A scheduler with its own clock can call `RetryConfig.should_retry` but cannot request the delay before jitter.

### Describe the Solution You'd Like

1. Add `randomize` to `RetryConfig.get_retry_delay(attempt_count, *, randomize=True)`; pass `False` to skip the random draw.
2. Add `Context.run_node_for_result(...)` and accept positive integers for `run_id` so callers can number runs across turns.
3. Later: `attempt=n` to run one attempt under the same ID with ADK's child-counter rewind and event ordering.
4. Later: `output_candidate=True` and `Context.take_output(result)` so terminal nodes can overlap.
5. Later: report waits as results. This needs rules for withholding subsequent output and routes and replaying them in order.

### Impact on your work

[adk-libpetri](https://github.com/debe/adk-libpetri) schedules nodes on a Petri net. With these two changes we could use ADK's backoff and inspect completed and failed runs without a private child context. Waiting runs would still need it for interrupt IDs.

### Willingness to contribute

Yes, starting with 1 and 2 separately.

## Part 1: feat: allow deterministic workflow retry delays

### Link to Issue or Description of Change

**Problem:** A scheduler with its own clock needs the capped retry delay without a random offset. Setting `jitter=0` changes the cap.

**Solution:** `RetryConfig.get_retry_delay(attempt_count, randomize=False)` returns the delay before jitter without drawing a random number. Existing calls are unchanged.

### Scope & API Impact

New optional keyword on `RetryConfig.get_retry_delay`.

### Testing Plan

`python -m pytest -q tests/unittests/workflow/utils/test_retry_utils.py` (48 passed).

## Part 2: feat: return child run results from Context

### Link to Issue or Description of Change

**Problem:** A scheduler needs the selected route and run identity alongside the output. Today it also has to catch `DynamicNodeFailError` to get the failure path.

**Solution:** `run_node_for_result` returns output, route, branch, run ID, path and any child error with its path. On failure it reports only output an event carried and releases its own output claim only if no event carried output for the caller. Interrupts and `raise_on_wait` follow `run_node`. As today, a caller's own output can reach its successor after a delegate publishes and fails.

### Scope & API Impact

Adds `Context.run_node_for_result` and `workflow.NodeRunResult`. Both calls accept a positive integer `run_id` and advance the workflow's counter for that child without lowering it. Ordinary `run_node` still raises on failure.

### Testing Plan

`python -m pytest -q -rx tests/unittests/workflow/{test_dynamic_node_executor,test_dynamic_node_scheduler,test_dynamic_use_as_output,test_workflow_dynamic_nodes,test_node_runner_ctx,test_node_runner_failure,test_node_runner_utils,test_node_runner_integration,test_workflow_failures,test_workflow_hitl}.py tests/unittests/workflow/utils/{test_rehydration_utils,test_replay_interceptor,test_replay_manager}.py` (625 passed, 1 xfailed).

`python -m pytest -q tests/unittests/test_runners.py -k 'event_callback or queued_event'` (17 passed).
