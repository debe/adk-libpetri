# Upstream PR draft: google/adk-python

Status: draft for review. Not opened, filed or posted anywhere. Every line
reference is to the google-adk 2.16.1 wheel (`google/adk/...`), the version
this repository pins (`google-adk~=2.16.1`). Re-check them against
upstream `main` before opening anything, and open the parts as separate
PRs (or one issue with four checkboxes first, if the maintainers prefer to
agree on the API before code).

The ADK Java counterpart is
[adk-java-child-run-seams.md](adk-java-child-run-seams.md). The two ask
for the same four seams, shaped to each codebase.

## Title

Public seams for nodes that run child nodes with their own scheduling:
retry decision, child run result, single attempts, output candidates

## Summary

A custom node can run other nodes with `Context.run_node`. That is enough
to call a child. It is not enough to schedule children the way `Workflow`
does, because `Workflow` uses `Context._run_node_internal` with arguments
`run_node` does not offer, and private state on `Context`, `NodeRunner`
and `DynamicNodeState`.

We propose four small, additive changes, each reviewable on its own:

1. **Part 1.** `RetryConfig.should_retry(error, attempt)` and
   `RetryConfig.retry_delay(attempt, *, jitter=True)`, public wrappers of
   `_should_retry_node` and `_get_retry_delay`.
2. **Part 2.** `Context.reserve_child_run_id(name)` and
   `Context.run_node_for_result(...)`, which returns the child's output,
   route, branch, run id, error and interrupts without raising.
3. **Part 3.** A `run_node` option that runs exactly one attempt of a
   child, with a given attempt number, under the run id of the failed
   attempt before it, with the counter rewind and the event barrier ADK's
   own retry loop applies.
4. **Part 4.** A `run_node` option that makes a child's output a candidate
   for the caller's output, as `Workflow` runs its terminal nodes, so
   several can run at once, and `Context.take_output(result)` to adopt one.

None of them changes the behaviour of existing code.

## Motivation

We maintain a runtime that compiles an ADK 2 graph `Workflow` into a Petri
net and runs it as one custom node (`PetriWorkflow(BaseNode)`). Each net
transition runs one graph node through ADK's own child-run path, so ADK
still owns event stamping, node paths, schemas, timeouts, error events and
replay. The net owns the scheduling: which node runs next, how many may
run at once, joins, routes, loop budgets and retries.

In the net a retry is topology. A failed attempt puts down a token, a
timed transition waits the backoff, and the next attempt consumes that
token and runs the node again. The verifier can then prove that a turn
never ends while a retry is pending, and a sibling's failure cancels a
pending retry. For that, each attempt must be one child run, under the
same run id as the attempt before it, with the right `attempt_count`.
Today only `NodeRunner.run`'s loop (`workflow/_node_runner.py:150-229`)
does that, and it runs every attempt itself, with its own
`asyncio.sleep`.

Terminal nodes are the second need. `Workflow` runs each terminal with
`use_as_output=True` and no claim on its own context
(`workflow/_workflow.py:855-867`, and `_dynamic_node_scheduler.py:807-808`
skips the claim when the caller is a `Workflow`), so terminals overlap;
at the end it sets the output (`_workflow.py:424-427`, `_finalize`,
`:1107-1136`). A custom node gets one delegate per run: a second
`use_as_output` child raises "already has a use_as_output delegate"
(`_dynamic_node_scheduler.py:807-813`).

Any node that schedules children itself has these needs: a Petri-net
runtime like ours, a custom planner node, a step-by-step graph replayer.
Today we meet them through private members (listed at the end), pinned by
a test that fails on every ADK bump that renames one.

## Part 1: a public retry decision

### Proposed API

The decision lives in two private functions:

- `_should_retry_node(exception, retry_config, node_state)`
  (`workflow/utils/_retry_utils.py:31-67`)
- `_get_retry_delay(retry_config, node_state)`
  (`workflow/utils/_retry_utils.py:161-203`)

Both take a whole `NodeState` (`workflow/_node_state.py`) only to read
`attempt_count`. We propose two methods on the public `RetryConfig`
(exported from `google.adk.workflow`):

```python
class RetryConfig(BaseModel):
    def should_retry(self, error: BaseException, attempt: int) -> bool:
        """Whether a node that failed with ``error`` on ``attempt`` (1-based)
        has an attempt left and failed with an exception this config
        retries. WorkflowConfigurationError and WorkflowInvariantError are
        never retried."""

    def retry_delay(self, attempt: int, *, jitter: bool = True) -> float:
        """Seconds to wait after the failed ``attempt`` (1-based) before the
        next one. With ``jitter=False``, the delay with no random offset:
        the backoff capped at ``max_delay / (1 + jitter)``."""
```

The private functions become thin calls to these, so `NodeRunner` keeps
one rule.

### Behaviour and compatibility

No behaviour change. `NodeRunner._attempt_retry`
(`workflow/_node_runner.py:292-306`) keeps the same decision and delay.
`retry_delay(jitter=False)` is the value `_get_retry_delay` returns when
the random offset is 0 (`_retry_utils.py:192-203`, the offset is drawn at `:198`). A caller that runs the
backoff on its own clock needs that value; today it must copy the formula.

### Tests to add upstream

- `should_retry` agrees with `_should_retry_node` for: attempts left and
  none, `max_attempts=None` (5), `exceptions` matched over the MRO, and the
  two never-retried errors.
- `retry_delay(k, jitter=False)` for k = 1..5, at the cap, and with
  `jitter=0`; `retry_delay(k)` stays within `[d(1 - j), min(d(1 + j),
  max_delay)]`.

### Alternatives considered

- Import `_should_retry_node` and build a `NodeState(attempt_count=a)`, as
  we do now. Works, but private.
- Copy the rules. A copy drifts silently when ADK changes them.

## Part 2: a child run's result, under a reserved run id

### Proposed API

`run_node` (`agents/context.py:435-495`) returns the child's output and
raises on a failure (`DynamicNodeFailError`) or a wait
(`NodeInterruptedError`, after adding the ids to the caller's own
`_interrupt_ids`, `_dynamic_node_scheduler.py:856-866`). A scheduler needs
the child's route as well, and needs to decide itself what a failure or a
wait means for the caller. `Workflow` gets all of it from
`_run_node_internal(..., return_ctx=True)` (`agents/context.py:497-535`,
`_workflow.py:855-867`).

A scheduler also numbers runs as `Workflow` does: `node@1`, `node@2`. But
inside a workflow `run_node` refuses an explicit run id of digits only
(`_dynamic_node_scheduler.py:815-821`) unless the private
`skip_run_id_validation=True` is passed, which is what `Workflow` passes
for its own graph nodes (`_workflow.py:866`).

We propose:

```python
@dataclass(frozen=True)
class ReservedRunId:
    """A run id handed out by ``Context.reserve_child_run_id`` for one child name."""
    node_name: str
    value: str


@dataclass(frozen=True)
class NodeRunResult:
    output: Any
    route: RouteValue | list[RouteValue] | None
    branch: str | None
    run_id: str
    node_path: str
    error: Exception | None
    error_node_path: str
    interrupt_ids: frozenset[str]


class Context:
    def reserve_child_run_id(self, node_name: str) -> ReservedRunId:
        """The next run id of a child named ``node_name`` of this node, from
        the counters ``run_node`` itself uses, so it never collides with a
        generated id."""

    async def run_node_for_result(
        self,
        node: NodeLike,
        node_input: Any = None,
        *,
        use_as_output: bool = False,
        run_id: str | ReservedRunId | None = None,
        use_sub_branch: bool = False,
        override_branch: str | None = None,
        override_isolation_scope: str | None = None,
    ) -> NodeRunResult:
        """Runs ``node`` as ``run_node`` does and returns its result. A
        failure or a wait is reported in the result, not raised, and leaves
        this context unchanged."""
```

`run_node(run_id=...)` would also accept a `ReservedRunId`.

### Behaviour and compatibility

- `run_node_for_result` is `_run_node_internal(..., return_ctx=True)` with
  a frozen result instead of the child's live `Context`. Validation,
  events, replay and deduplication are those of `run_node`.
- A `ReservedRunId` comes from `DynamicNodeState.next_run_id`
  (`_dynamic_node_scheduler.py:158-162`) under the caller's path, so the
  digit rule keeps its purpose. Passing one where the node's name differs
  raises `ValueError`.
- Reusing a run id keeps today's rules: a completed run is replayed, a run
  that failed this turn runs again (`utils/_replay_interceptor.py:83-87`).
  Part 3 builds on the second rule, so this part should pin it with a test.
- Additive only. `run_node` and `_run_node_internal` keep their signatures.

### Tests to add upstream

- The result carries the route set with `ctx.route = ...`, the branch with
  `use_sub_branch` and with `override_branch`, and the run id.
- A failing child gives `error` and `error_node_path` (its own path, or a
  grandchild's for a `DynamicNodeFailError`) and nothing raised; a waiting
  child gives `interrupt_ids` and the caller's `interrupt_ids` stay empty.
- `reserve_child_run_id("a")` twice gives `"1"`, `"2"`; a later
  `run_node(a)` without an id gets `"3"`.
- A plain digit string is still refused inside a workflow; a reserved id
  is accepted.

### Alternatives considered

- Make `return_ctx` and `skip_run_id_validation` public. Smallest diff, but
  it hands out a mutable child `Context` and a switch that turns the
  collision check off rather than one that keeps it.
- Read the route back from session events. Depends on event processing
  order.

Open question for review: our runtime keeps its own per-node counters
across a resume of the same run, as `Workflow`'s `_LoopState.run_counters`
do. We have not checked that `DynamicNodeState`'s counters under the
caller's path give the same numbers after a resume in a new invocation.
If they do not, the alternative above (a public way to pass a numeric id,
as `Workflow` does) is the safer seam.

## Part 3: run exactly one attempt

### Proposed API

`NodeRunner.run` (`workflow/_node_runner.py:150-229`) loops over attempts:
it starts at `attempt_count = 1` (`:161`), builds a fresh child `Context`
per attempt with that count (`_create_child_context`, `:308-345`), snapshots
the dynamic children's run counters at the start of each attempt (`:168`),
rewinds them only after a `DynamicNodeFailError` (`:189-200`), sleeps the
backoff (`_attempt_retry`, `:292-306`), and waits until every queued event
is in the session before the next attempt (`_wait_for_enqueued_events`,
`:229-251`).

A caller that owns the backoff can turn ADK's loop off with public API
(`node.model_copy(update={"retry_config": None})`). Each `run_node` is
then one attempt, but always attempt 1, with no rewind and no barrier.

We propose one option on `run_node` and `run_node_for_result`:

```python
async def run_node_for_result(
    self,
    node: NodeLike,
    node_input: Any = None,
    *,
    ...,
    attempt: int | None = None,
) -> NodeRunResult:
    """...
    attempt: Run exactly one attempt of ``node``, numbered ``attempt``,
      with no retry and no backoff, whatever its retry_config. Attempt 1
      starts a run. Attempt n > 1 continues the run whose attempt n - 1
      failed this turn under the same ``run_id``: ``ctx.attempt_count`` is
      n, the dynamic children's counters are rewound as NodeRunner rewinds
      them when that attempt failed in a child, and the attempt starts after
      every event queued so far is in the session. Needs ``run_id``.
    """
```

The caller then decides between attempts with Part 1's
`should_retry(error, n)` and waits `retry_delay(n, jitter=False)` on its
own clock.

### Behaviour and compatibility

- Implementation sketch: `DynamicNodeRun` records, for a failed run, the
  attempt number, the counter snapshot taken when it began and whether the
  error came from a dynamic child (`error_node_path != node_path`). With
  `attempt=n`, `NodeRunner` runs its loop body once with
  `attempt_count=n`. For n > 1 it first applies
  `DynamicNodeState.reset_for_retry` (`_dynamic_node_scheduler.py:201-215`)
  with the recorded snapshot when the failure came from a child, and awaits
  `_wait_for_enqueued_events`.
- `attempt=n` with n > 1 and no failed attempt n - 1 recorded under that
  run id raises `ValueError` before the child starts.
- Unset, nothing changes.
- Events: each attempt sends what a native attempt sends: the same path,
  the same error event for a failed attempt (`_node_runner.py:201-216`), its
  own span, and the node's timeout per attempt (`_run_node_loop_with_timeout`,
  `:446`).
- A node whose retries ADK delegates elsewhere (a parallel worker,
  `_delegates_item_retry`) keeps them: `attempt` only stops the node's own
  loop.

### Tests to add upstream

- Attempts 1, 2, 3 of a failing node under one run id: `ctx.attempt_count`
  reads 1, 2, 3; the events equal those of the same node retried by
  `NodeRunner`'s loop.
- A body that calls `ctx.run_node(child)`: after its own error, attempt 2
  runs `child@2`; after the child's error, attempt 2 replays the children
  attempt 1 completed and runs the failed one again, as the native loop
  does.
- `attempt=2` with no failed attempt 1, after a completed attempt 1, or
  with another run id: `ValueError`, no child started.
- `attempt=1` on a node with a retry_config runs once.
- A sibling's event queued just before the failure is in the session
  before attempt 2 rescans.

### Alternatives considered

- Set `ctx._attempt_count` in a wrapped `_run_impl` and call
  `snapshot_counters`/`reset_for_retry` ourselves. This is our current
  workaround. Anything ADK does before `_run_impl` (the span, for one)
  still sees attempt 1, and we have no barrier.
- Leave the retries with ADK. The backoff then sleeps inside one net
  transition, invisible to the net and to its proofs.

## Part 4: output candidates for a node that is not a `Workflow`

### Proposed API

`use_as_output=True` does two things today. It puts the caller's path in
the child's `_output_for_ancestors` (`agents/context.py:227-233`), so the
child's output event names the caller in `output_for`. And, unless the
caller is a `Workflow`, it claims the caller's single delegate slot
(`_dynamic_node_scheduler.py:807-813`). A third effect follows from the
first: `_explicit_output_claimer` (`workflow/_node_runner.py:59-87`) treats
a caller that is not a `Workflow` as an explicit claimer, so the child's
output event is published on the caller's branch (`:592-599`), where under
a `Workflow` a fan-out lane keeps its event on its sub-branch.

We propose to separate the graph-data-flow meaning from the claim:

```python
async def run_node_for_result(
    self,
    node: NodeLike,
    node_input: Any = None,
    *,
    ...,
    output_candidate: bool = False,
) -> NodeRunResult:
    """...
    output_candidate: Run the child as Workflow runs a terminal node: its
      output event also names this node in ``output_for``, it stays on the
      child's own branch, and this node's output stays undecided until it
      calls ``take_output``. Several candidates may run at once. Exclusive
      with ``use_as_output``.
    """


class Context:
    def take_output(self, result: NodeRunResult) -> None:
        """Make ``result.output`` this node's output, as Workflow does with
        its terminal node's: the candidate's event already carried it, so
        this node sends no output event of its own.

        Raises ValueError if ``result`` is not of an output candidate of
        this node or has no output, or if this node already has an output.
        """
```

### Behaviour and compatibility

- `output_candidate=True` sets `_output_for_ancestors` as `use_as_output`
  does, skips the claim, and makes `_explicit_output_claimer` walk through
  the caller as it walks through a `Workflow`. That is the path `Workflow`
  already takes for its terminals.
- `take_output` does what `Workflow._run_impl` and `_finalize` do: set the
  output and mark it delegated (`_workflow.py:424-427`, `:1128-1129`), so
  `NodeRunner._enqueue_event` and `_flush_output_and_deltas` send no second
  output event (`_node_runner.py:493-498`, `:519`).
- `use_as_output` keeps its meaning and its single-delegate check.
- Conflicts stay the caller's job, as in `_finalize`.

### Tests to add upstream

- Two candidates of a custom node run at once; each output event's
  `output_for` is `[child, caller, ...]`; `take_output` of one sends no
  further event and the caller's output is that value.
- A custom node that runs a graph's terminals as candidates gives the same
  events as the `Workflow` with that graph, including a fan-out lane's
  output on its sub-branch.
- `take_output` of a non-candidate's result, of one with no output, or a
  second `take_output`: `ValueError`.
- `output_candidate=True` with `use_as_output=True`: `ValueError`.

### Alternatives considered

- Reset `ctx._output_delegated = False` before each terminal run and set it
  back with `ctx.output` at the end. This is our current workaround. It does
  not change the claimer rule, so a terminal's output on a sub-branch is
  published on our node's branch, not the lane's. We found that rule while
  writing this draft and have not yet checked whether our parity tests
  cover it.
- Run terminals without `use_as_output` and send the output ourselves.
  The output event then no longer names the terminal's path as the native
  one does.

## Current workaround in adk-libpetri

Every private google-adk name the port reads is listed, with the reason,
in `python/tests/test_adk_seams.py`, which fails first on a bump that
renames one; ADR 0006 (`docs/adr/0006-python-port-and-adk-python-compat.md`)
records the policy. The members these four parts would retire:

| Private member (2.16.1) | Where we use it | For | Replaced by |
|---|---|---|---|
| `_should_retry_node` (`workflow/utils/_retry_utils.py:31`), `NodeState` (`workflow/_node_state.py`) | `python/src/adk_libpetri/workflow/compiler.py`, `_should_retry` | the retry decision | Part 1 |
| `Context._run_node_internal(..., return_ctx=True, skip_run_id_validation=True)` (`agents/context.py:497`) | `compiler.py`, `_run_attempt`; `net/node.py` (answers) | run under our numeric run id, get the child's route, error, interrupts | Part 2 |
| `child._invocation_context.branch` | `compiler.py`, `_run_attempt` | the child's branch | none needed: public `Context.branch` (`agents/context.py:260`); we will switch |
| `Context._attempt_count` (`agents/context.py:212`), `BaseNode._run_impl` wrapped | `compiler.py`, `_with_attempt` | `ctx.attempt_count` per attempt | Part 3 |
| `Context._workflow_scheduler`, `DynamicNodeScheduler._state`, `DynamicNodeState.snapshot_counters`/`reset_for_retry` (`_dynamic_node_scheduler.py:194`, `:201`) | `compiler.py`, `_dynamic_state` and `_run_node` | the counter rewind after a child's failure | Part 3 |
| `Context._output_delegated` (`agents/context.py:213`) | `compiler.py`, `_run_node` (reset); `_net_node.py`, `_settle` and `net/node.py` (set) | several terminals per run; mark the turn's output delegated | Part 4 |

Other private members in `test_adk_seams.py` (the abort signal, the tool
node's confirmation, the parallel worker and its `_delegates_item_retry`,
which `compiler.py` reads to leave an item's retries with ADK, the dev-UI
loader, a failed turn's `_error`/`_error_node_path`) are outside this
proposal.
