# ADR 0007: Back-edge budgets in compiled workflows

- **Status:** Accepted
- **Date:** 2026-10-06
- **Scope:** Python `0.1.0`, `from_workflow` (stable since `1.0.0`). Amends
  design commitment 6. Java follows it since ADR 0014's slice 3
  (`PetriWorkflow.Builder.backEdgeBudget`, `LoopBudgetExhaustedException`).
  The credit accounting below is shared by both ports since ADR 0014's
  slice 5; only Python supports request-input resume.

## Context

Design commitment 6 reserves the budget-place pattern (a `Place<Void>` of
permits, a consuming transition, and a priority-and-inhibitor exhaustion
fallback) for one job: bounding the autonomous LLM-and-tool loop inside
`LlmAgentSubnet`. It is "not a generic loop bound", because a budget that
bounds the wrong thing is worse than none: it hides the design question of
*why* a loop runs.

ADK 2's `Workflow` allows cycles through routed edges: a node may route back
to an earlier node. ADK bounds nothing; a cycle runs as long as its routes
say. Compiling such a workflow into a net keeps the cycle, and Z3 can still
check safety bounds and deadlock freedom without requiring the turn to
terminate.

## Decision

`compile_workflow(..., back_edge_budget={(a, b): K})` routes the edge `a -> b`
through `wf/edge/a->b`. The initial marking contains `K` individual credit
tokens in `wf/budget/a->b` and none in `wf/spent/a->b`:

- `Wf_Edge_a_b` takes the edge token, one remaining credit and `wf/quiet`.
  It routes the arrival onward, puts the credit in `wf/spent/a->b`, and
  returns `wf/quiet`.
- `Wf_Edge_a_b_Exhausted` requires an empty budget and fails the run with
  `LoopBudgetExhausted` (`LoopBudgetExhaustedException` in Java). ADK
  records the error as for a failing `Workflow`.
- `Wf_Refund_a_b` reads a queued fresh input (`userIn`) and takes one spent
  credit and `turnPermit`; it returns the credit to the budget and releases
  the permit. `Wf_Start` is inhibited by spent credits, so a fresh run
  cannot start until every refund has landed.

Start, end and abort do not reset either credit place. Remaining and spent
credits may rest between turns. A Python run that waits on `RequestInput`
keeps its remaining allowance when resumed, since a resume is not a fresh
input. Budgets are opt-in per edge; an unbudgeted cycle can still compile
and can run indefinitely.

Commitment 6 is amended to read: budget places bound autonomous loops
structurally: the LLM-and-tool loop in `LlmAgentSubnet`, and, in compiled
workflows, a back edge the caller explicitly budgets. Each budget names the
loop it bounds.

## Consequences

- The budget is the caller's statement about their workflow (a counter that
  should reach 3 gets a budget of, say, 5), not a default the library picks.
- Proofs count actual credits, not whole budget seeds. Traversal and refund
  move credits between the two places; neither creates a fresh allowance.
  Spent credits also mean the runner no longer rests at its initial marking,
  which matters for [Python's idle sweep](../guarantees.md#session-lifetime).
- The verifier found that an end could fire while bookkeeping still held a
  token in flight. Live bookkeeping (including budgeted edges and Python's
  resume match) holds `wf/quiet`, which ends and abort read. Neither port's
  retry backoff takes `wf/quiet`: it already holds the node's idle token to
  block ordinary ends, and sharing `wf/quiet` could restart its backoff
  clock (libpetri TIME-012). An accepted abort can drop the pending retry
  without waiting out that clock (ADR 0014 decisions 4 and 5).
