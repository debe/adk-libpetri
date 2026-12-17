# adk-libpetri for Python

A Coloured Time Petri Net orchestration core for
[Google ADK Python](https://github.com/google/adk-python) 2.x, built on
[libpetri](https://github.com/debe/libpetri). It replaces ADK's graph
`Workflow` (and the deprecated `SequentialAgent` / `ParallelAgent` /
`LoopAgent`) with a net that Z3 can prove properties of, and runs under the
stock ADK `Runner`.

The design, the commitments and the Java port live in the
[repository README](https://github.com/debe/adk-libpetri/blob/main/README.md). This page covers what is Python-specific.

> **Semver.** The turn-based path, `PetriNet` blueprints with the
> `adk-libpetri` CLI, and compiled workflows (`from_workflow`) are stable.
> A breaking change requires a major release. SSE, BIDI/live, checkpoints,
> and `adk-libpetri web` with its `MarkingTraces` are `@experimental` and may
> change in any release.

## Install

```bash
pip install 'adk-libpetri==2.1.0'
```

Versioning follows semver from 1.0 (see the
[CHANGELOG](https://github.com/debe/adk-libpetri/blob/main/CHANGELOG.md)).

Python 3.11+. Pulls `google-adk~=2.16.1` and `libpetri>=8.3.1,<9`. Proofs need
a `z3` binary (4.8+) on `PATH` or named by `LIBPETRI_Z3`; the runtime does not.

## Three ways in

### 1. Compile an existing ADK `Workflow` (`from_workflow`)

```python
from google.adk.runners import InMemoryRunner
from google.adk.workflow import DEFAULT_ROUTE, FunctionNode, Workflow

from adk_libpetri import OrchestratorLoop
from adk_libpetri.workflow import PetriWorkflow, compile_workflow, verify_workflow

classify = FunctionNode(func=classify_fn, name="classify")
workflow = Workflow(
    name="support",
    edges=[
        ("START", classify),
        (classify, {"bug": bug_handler, DEFAULT_ROUTE: general_handler}),
    ],
)

compiled = compile_workflow(workflow)
print(compiled.report)  # what was kept, approximated, rejected
for proof in verify_workflow(compiled, k=2):  # Z3, one verify() per claim
    print(proof.result.verdict, proof.label)

loop = OrchestratorLoop()  # one per process; close() at shutdown
runner = InMemoryRunner(
    node=PetriWorkflow.from_compiled(compiled, orchestrator=loop), app_name="support"
)
```

Or declare it in ADK's own YAML agent config, so `adk web` and `adk run`
serve the compiled net:

```yaml
# root_agent.yaml
agent_class: adk_libpetri.workflow.PetriWorkflow
name: root_agent
state: legacy_read                       # compile options, as for compile_workflow
back_edge_budget: [[route_headline, generate_headline, 3]]
edges:                                   # exactly a Workflow's edges
  - [START, .agent.process_input, generate_headline.yaml, evaluate_headline.yaml, .agent.route_headline]
  - [.agent.route_headline, {unrelated: generate_headline.yaml}]
```

ADK's loader resolves the edges (code references, nested YAML files, route
maps) as for `agent_class: Workflow`; the node compiles itself and serves
on `OrchestratorLoop.shared()` (closed at exit) unless `serve_on(loop)` gives
it another. `PetriWorkflow.from_config(path, ...)` loads
either kind of YAML: an `agent_class: Workflow` file is compiled with the
options you pass.

`PetriWorkflow` is a drop-in for `Runner(node=workflow)`, and nests where a
`Workflow` does (inside another workflow, or as an agent's tool: it carries
the workflow's `input_schema` and `output_schema`). Each ADK node still runs
through ADK's own node runner, inside the invocation (with its own
`timeout`), so session events, node paths, plugins and tracing are
unchanged. The compiled node adds no events of its own: the
terminal node's event is the workflow's output event, and a failing node
fails the run as it fails a `Workflow` (`Runner.run_async` raises). What
moves into the net is the scheduling, and with it the claims Z3 can prove:

| Claim | Property |
|---|---|
| one turn at a time | `place_bound(wf/turnActive, 1)` |
| the permit never doubles | `place_bound(turnPermit, 1)` |
| each terminal node keeps one output (its last, as ADK) | `place_bound(wf/<node>/terminalOutput, 1)` |
| can ordinary finalization find two retained outputs? (ADK raises) | check `unreachable(wf/terminalConflict)`; may be violated |
| every node runs serially | `place_bound(wf/<node>/idle, 1)` |
| turns stay separate, no work is lost or starts too late, and the right end fires | turn-model observations stay unreachable |
| work waits for its inputs and stays within the resource bounds | turn-model readiness and bound checks |
| each firing consumes its prerequisites and delivers its complete outcome | turn-model firing check |
| no work is stranded at rest | `deadlock_free` with an abort only for a cancelled run |
| recovers from an abort | `deadlock_free` with arbitrary aborts |
| outcome total at rest matches requests sent | count end markers and aborts that end a turn at quiescence |
| route coverage, a lint (ADK logs a warning and ends the branch) | `unreachable(wf/<node>/unmatched)` |

Each proof has a `kind`: `"safety"`, `"turn"`, `"deadlock"` or `"route coverage"`.
Route coverage is a lint, not a safety claim: ADK's own loop samples exit
through a route with no edge, so a violation there is expected. A
`WorkflowProof` reads as a blueprint's `NetProof` does (`proven`,
`violated`, `scope`, `notes`), and `PetriWorkflow.verify(k=...)` runs
`verify_workflow` on a loaded node. `k=None`, the default in both, is each
one's own default: two user inputs for a workflow (so "one turn at a time"
can fail), the claims' turns for a blueprint. The safety checks and route
lint fold retries and allow independent arrivals of up to `k` inputs,
`k` aborts and, when supported, `k` resumes. The turn and deadlock checks
keep retries intact. Their client sends `k` fresh inputs and, for
interruptible workflows, up to `k` resume batches. It waits for the previous
answer or taken abort before sending another request. Accounting counts all
end markers and turn-ending aborts at rest, not stray aborts dropped after
an ordinary end. An unused resume opportunity does
not require an outcome. `deadlock=False` skips both deadlock checks and the
accounting check. Each proof's `scope` names its arrival assumptions.
For queues fed by an unbudgeted cycle, `notes` says when the verifier
tracks empty versus nonempty. This covers arbitrary lengths, but a
counterexample may need checking against the concrete queue.
The join FIFO proofs retain the producer of each arrival but permit
reordering between producers. They do not prove FIFO order.
A resume can only match the node that parked.

Translation, in short:

- **Routes** become XOR branches, with `DEFAULT_ROUTE` as the no-match branch.
- **`JoinNode`** uses one slot per predecessor. START's arrival goes straight
  to its slot; another arrival takes a missing-slot token while it installs
  its value. Competing predecessors share a FIFO in order of arrival at the
  join. A budgeted edge enqueues only after it spends a credit, so arrival
  order need not be completion order. A repeat can replace its
  slot while the set is incomplete; once ready, later arrivals queue for the
  next firing. A firing consumes arrivals except those kept across firings:
  START and, on a cycle, predecessors the loop cannot reach again. A join
  with no fresh arrivals to consume keeps none, so it cannot fire forever.
  Normal and waiting ends require at least one missing slot per join;
  failure and abort need not wait for a ready join.
- **Terminal nodes** run with `use_as_output`. Each keeps its latest run's
  output, if any. Two retained outputs fail ordinary finalization, as in
  ADK. A waiting turn reports its requests and clears those outputs instead.
  Unlike ADK, the net does not replay them on resume, so it can miss a
  conflict with output from before the wait.
- **`retry_config`** on a `Workflow` applies to static children without
  their own policy. A child's policy replaces the inherited one. Both YAML
  spellings and programmatic compilation use ADK's effective graph. For an
  ordinary static child the retry loop is in the net: a failed attempt `i`
  lands on `wf/<node>/retry<i>`. A `delayed` backoff transition moves it to
  `wf/<node>/again` after ADK's delay for attempt `i`, and `Wf_<node>_Retry`
  runs the next attempt as the same ADK run (same node path, the next
  `ctx.attempt_count`). Whether to retry is ADK's own `_should_retry_node`.
  The node stays busy through the backoff, as under ADK's retry loop. Jitter
  is dropped: a firing window would be the TPN reading, but libpetri
  force-disables a window transition that misses its latest bound. The
  safety and route checks fold each retry loop into its run
  (`CompiledWorkflow.verification_spec`): a retry token stands for the run
  still in flight. The turn and deadlock checks keep the full loop,
  including its backoff and cleanup. When a dynamic child's error (`ctx.run_node`)
  propagates out of the node, a retry rewinds the children's run counters,
  as ADK's does for its `DynamicNodeFailError`: the next attempt replays the
  children the failed one completed and runs the failed child again under
  the same path. After an error the node raises itself, also one it raises
  on catching a child's, the counters stay and its children run anew, also
  as in ADK. Native nested workflows and parallel workers keep
  their policies with ADK: their static children or items retry within the
  transition. A nested `PetriWorkflow` or `PetriNet` also leaves retries of
  its own raised errors to ADK. A nested `PetriWorkflow` without a policy of
  its own takes its parent's, as a nested `Workflow` does: ADK hands it down
  by copying the node with the policy, and that copy compiles its net anew
  so its static children inherit it (`node(petri_workflow,
  retry_config=...)` works the same way). `from_compiled` puts the source
  workflow's policy on the wrapper, so it counts as the wrapper's own.
  Agents that can transfer leave retries with ADK too: the target's failure
  cannot spend a source agent's policy. An exhausted or non-matching child
  error fails the workflow without restarting it. Assigning `retry_config`
  to a wrapper in place does not rebuild its net. This matches static-child
  retries, not ADK event replay.
- **`timeout`** stays on each child, including native nested workflows:
  ADK's node runner enforces it per attempt. `from_compiled` does not copy a
  source root `Workflow`'s timeout onto the compiled wrapper.
- **`max_concurrency`** becomes a permit place.
- **`RequestInput`** parks the node until the next turn's function response
  (pass `interruptible=["node"]`); the resumed run keeps its run id. If it
  fails, it retries under its policy like any other run: same run id, same
  answer, attempts counting from 1 again, as ADK does on a resume. Nodes
  that interrupt by construction (`auth_config`, a tool with
  `require_confirmation`) are compiled interruptible without being named.
- **Run ids** restart at `@1` with each workflow run, as ADK allocates them.
- **Conditional cycles** are kept. `back_edge_budget={("a", "b"): K}`
  allows `K` traversals of that edge and fails with `LoopBudgetExhausted`
  on one more. A fresh input restores spent credits before starting; a
  resume keeps the remaining allowance
  ([ADR 0007](https://github.com/debe/adk-libpetri/blob/main/docs/adr/0007-compiled-workflow-back-edge-budgets.md)).

`deadlock_free` means no work is stranded at a reachable resting marking;
it and the outcome count do not prove that a turn eventually ends.
"Recovers from an abort" checks deadlock freedom with arbitrary aborts
of the current request. Once the abort is pending, no new turn work starts;
bookkeeping already in flight can finish before the abort is taken. A
compiled workflow waits for an accepted abort to be taken before admitting
another turn; a close drains instead of aborting a live turn. A resume
checks every parked run against its batch before it can wait again. Without
`rerun_on_resume`, replies accumulate in response order until all arrive.
With it, a partial reply or a correction to an earlier answer reruns the
node. It must ask again for answers it still needs. Asking again invalidates
any earlier answer to that id. Pending groups and partial joins survive a
waiting end, not failure, abort or a fresh input.
The proofs cover both outcomes of the interrupt-id lookup, not the action's
comparison of the ids.

What cannot be compiled faithfully is rejected:

- a node that reads session state, unless you pass `state="legacy_read"`: a
  `FunctionNode` parameter bound from state, a `ctx.state` read in its body,
  or an `{key}` placeholder in an agent's instruction (looked for inside
  parallel workers and nested workflows too);
- a `mode='task'` or `mode='chat'` agent node. Under `Workflow` it waits for
  the user across turns inside one workflow run, which the net does not
  model; run it as a `PetriAgent`, or use `mode='single_turn'`.

What is approximated is listed in the report: fan-out completion order
(siblings run concurrently and finish in scheduling order), branch scoping,
event replay, a node that takes `ctx` (children it runs through
`ctx.run_node` are invisible to the proofs), and `wait_for_output` across
turns.

`tests/workflow/adk_samples` runs ADK's own workflow samples (google/adk-python
v2.15.1, `contributing/samples`) natively and compiled, with scripted models,
and compares outputs, authors, node paths, texts, state and raised
exceptions. Of the 24 runnable samples, 22 match (10 need `state="legacy_read"`)
and 2 are rejected for their `mode='task'` agents; the Antigravity sample needs
an external SDK and is not vendored. Open gap: in a resumable app the compiled
node emits none of `Workflow`'s `agent_state` checkpoints (a strict xfail in
`node_as_tool`). `tests/workflow/test_runtime_parity.py` adds small
hand-written cases (retry, a budgeted loop, `RequestInput` resume).

### 2. Write the net yourself (`PetriAgent`)

```python
from google.adk.runners import InMemoryRunner

from adk_libpetri import OrchestratorLoop
from adk_libpetri import colours as C
from adk_libpetri.runner import PetriAgent, PetriRunner, SessionExecutorRegistry
from adk_libpetri.subnet import llm_agent

loop = OrchestratorLoop()
config = llm_agent.Config(name="assistant", model="gemini-2.5-flash", tools={"get_weather": tool})


def start(key):  # one runner per session
    return (
        PetriRunner.builder(llm_agent.DEF, llm_agent.action_bindings(llm, config))
        .environment_place(C.USER_IN)
        .orchestrator(loop)
        .astart()
    )


registry = SessionExecutorRegistry.strong_owned()
agent = PetriAgent.builder("assistant", registry, start).build()
runner = InMemoryRunner(agent=agent, app_name="app")
# from your session-end hook: await registry.aclose(key)
```

Stock subnets are `NetSpec`s: frozen, stateless definitions under the same
transition and place names as Java (`LlmAgent_BuildPrompt`, `userIn`, ...).
Compose your own with `NetSpec.compose(...)`. `NetSpec.build(actions)`
rejects a missing, unknown or doubly bound action, and every stock subnet's
structure is golden-checked against the Java net (`spec/fixtures/nets`).

### 3. Write the net in YAML (`PetriNet`)

`agent_class: adk_libpetri.net.PetriNet` writes the net itself in ADK's YAML
agent config, for what a `Workflow` cannot say (races, quorums, permits,
inhibitors, timed transitions). ADK's loader builds it, so `adk web` and
`adk run` serve it; `PetriNet.from_config(path, orchestrator=loop)` loads one
in Python. The design is
[ADR 0008](https://github.com/debe/adk-libpetri/blob/main/docs/adr/0008-petri-net-blueprints.md) and the requirements are
[spec/08-blueprints.md](https://github.com/debe/adk-libpetri/blob/main/spec/08-blueprints.md).

```yaml
# root_agent.yaml
agent_class: adk_libpetri.net.PetriNet
name: triage
nodes:                               # ADK node refs, resolved by ADK's loader
  - [.agent.classify]
  - [.agent.answer]
places:
  question: {type: str}              # userIn and eventOut need no declaration
  answered: {type: str}
  failed: {type: NodeError}
transitions:
  Triage_Read:     {in: [userIn], out: question, node: classify}
  Triage_Answer:   {in: [question], out: {xor: {default: answered, error: failed}}, node: answer}
  Triage_Emit:     {in: [answered], out: eventOut, action: emit}
  Triage_Fallback: {in: [failed], out: eventOut, action: emit}
prove:
  claims: [deadlock_free, {place_bound: {place: eventOut, bound: 1}}]
```

The format, in short:

- **`nodes:`** lists the ADK nodes the net runs, each entry a list
  (`- [.agent.fn]`, `- [child.yaml]`, or an inline `{agent_class: ...}`).
  The field is typed `list[EdgeItem]` on purpose: it is the only field ADK's
  loader resolves code and file references for, relative to the YAML file.
  Transitions name nodes by node name.
- **`places:`** `name: {type, seed}`. No type is a unit place. A type is an
  alias (`str`, `int`, `Content`, `Event`, `NodeError`, ...), a dotted name, or
  `.module.Name` relative to the YAML file's package (a `PetriNet` built in
  Python has no file and needs dotted names). The catalog places (`userIn`,
  `eventOut`, `turnPermit`, `turnAbort`, ...) need no declaration.
- **`transitions:`** `in` (`p`, `{place, count}`, `{place, at_least}`,
  `{place, all: true}`), `out` (`p`, `{and: [...]}`, `{xor: [...]}`,
  `{xor: {label: out, ...}}` with `default` and `error`, `{timeout: ms, child:
  out}`), `read`, `inhibit`, `reset`, `priority`, `timing` (`{delayed: ms}`,
  `{deadline: ms}`, `{exact: ms}`, `{window: [a, b]}`), and at most one action:
  - none, or `action: move`: forward the one coloured value to the coloured
    outputs, signal the unit ones;
  - `action: emit`: the same, with the value turned into an `Event`;
  - `node: name`: run the ADK node inside the invocation. Its output goes on
    the branch its route picks (`default` when none matches); a failure takes
    the `error` branch as a `NodeError`, or, with no `error` branch, fails
    the turn as it fails a `Workflow`. An xor with no node is rejected.
- **Names.** `match: {p: field, q: self}` joins a transition's inputs by name
  (a `str` field, or a `str` token itself), `relay: {r: field}` says output
  r carries the joined name in that field (the action puts it there; a
  firing that does not fails), and `mint: [p, q.field]` puts one fresh name
  per firing on the outputs. They go with any action. A `self` input of one
  token is left out of the action's value when another matched input
  carries the name, so `action: emit` on a join emits the other token: a
  late reply joins its own turn's name and is dropped, never another
  turn's.
- **The turn** is `PetriAgent`'s: the input lands on `userIn`, the first
  non-partial `eventOut` token ends the turn (an `Event` is yielded, any other
  value becomes the node's output), and `env:` adds environment places, filled
  with `PetriNet.inject(session, place, value)` during a turn. The invocation
  stays open until the turn's node runs finish, so a race's loser runs to the
  end inside it. A session's net serves one turn at a time, and a node
  transition that fires between turns runs in the next turn's invocation. A
  `PetriNet` node cannot interrupt (`RequestInput`).
- **`ports:` and `subnets:`** compose blueprints. A child is a node ref
  (`- [race.yaml]`) mounted as `first: {net: speculative_race, bind: {userIn:
  question, eventOut: answer}}`: bound ports fuse with the parent's places,
  everything else is prefixed `first/`. `stock: llm_agent`, `llm_step`,
  `tool_dispatch` or `router` mounts a stock subnet configured from an ADK
  `LlmAgent` named in `from:`. Each mount keeps its own `first/turnAbort`
  (`bind: {turnAbort: turnAbort}` means the same, unless the net puts
  down `turnAbort` itself: then it is that place, as in 1.0); the runner signals every
  abort place when a turn is aborted or fails, and on a failure also the
  `turnFailed` of the part that failed (a stock agent's
  `first/turnFailed`, which cannot be bound).
- **`prove:`** `{options, claims, on_load}`: `deadlock_free`, `place_bound`,
  `unreachable`, `mutual_exclusion`, `joined_or_dead_lettered` (no token
  left on a place at rest), `quiescent_count` (a total across places at rest),
  `terminates_at_sink` (a listed sink is marked at rest), `name_aligned`
  and `quiescent_name_aligned` (at most one distinct name across places).
  These use `verify()` on the composed net. On a net with `match:` the
  proofs follow each name from its `mint:`. `contract` uses `verify_open_net()`
  on the raw net, with separate arrival and result assumptions.
  `on_load: true` fails the load when a claim is not proven.

Every load error names the file, the YAML key path and a fix:

```text
root_agent.yaml: transitions.Triage_Answer.out.xor.default: unknown place 'answerd'. Fix: did you mean 'answered'?
```

The JSON Schema is `adk_libpetri/net/schema.json`, and
`adk_libpetri/net/AUTHORING.md` is a short guide with the motifs (permit race,
quorum, budget with an inhibitor fallback, optimistic commit, timed
escalation, late work, search and recommendations) as YAML.

```bash
adk-libpetri check root_agent.yaml                     # parse and build, no Z3
adk-libpetri verify root_agent.yaml --k 2 --recursive  # run prove:, children's too
```

#### Proof reports

`verify` prints each claim's verdict and exits nonzero on a violated or
unknown claim. `verify --json` uses `"format": 1`: each claim includes its
verdict, scope and notes. `report` and `reason` are empty when unavailable.
For ordinary claims, `fires` and `markings` hold the counterexample, or are
empty arrays if there is none. Two claim kinds add fields:

- Only `quiescent_count` has `count_range: [min, max]` (`null` maximum for
  infinity) and `waived_by` (waivers affect the minimum only).
- Only a contract claim has `contract`, preserving the native verification
  route, graph status and all violations. `contract.witness` is the zero-based
  index of the first confirmed ordered violation, or `null`. The claim's
  `fires` and `markings` are empty when there is no such witness.

Both commands take a `PetriWorkflow` YAML too: `check` compiles it, `verify`
runs `verify_workflow`. If `prove.on_load: true` rejects a file, set
`prove.on_load: false` temporarily for the named net and run
`adk-libpetri verify` (`--recursive` for a mounted inline net). For an
unmounted inline net, call `verify(include_contracts=True)` on the loaded
child if it has a contract; call `verify()` for ordinary claims only.
`adk-libpetri --version` prints the adk-libpetri, google-adk and libpetri
versions.
`PetriNet.verify(k=2)` returns ordinary verdicts in Python. The proofs are on the net's
structure, untimed, with every xor a free choice, so a claim holds whatever
the nodes return, except that on a net with `match:` a node that takes a name
must copy it into its output, in the same field: a run that breaks this fails
as the node's error (`RelayContractError`, or a `NodeError` on its `error:`
branch), and a mounted child's relay that the child's own names do not cover
is assumed, with a note. The next turn normally waits for the previous answer
and the turn's node runs; with `turn.release` it waits for the release instead.
`deadlock_free` and `joined_or_dead_lettered` cover two turns by default, other
ordinary claims one; `--k` sets that number. In the answer-gated model,
`place_bound: {place: eventOut, bound: 1}` bounds answers per turn. With
`turn.release`, it bounds accumulated answers. Each verdict prints its scope
(`under: the first turn only`). Safety claims also let every `env:` place and
every `turnAbort` and `turnFailed` arrive (the net's own and each mount's
`inst/turnAbort` and `inst/turnFailed`);
claims about rest cover runs where nothing fails. Count, sink and quiescent
alignment claims check the final rest of that modeled run, not every turn
boundary, and do not prove the net eventually comes to rest.
The loader refuses the setups that would make a claim hold by
construction: an `arrivals` or `bounded` maximum of 0, an `initial_marking`
that closes an `env:` place with 0 tokens, an `environment` that leaves out
an `env:` place, and `k` below 1. A net whose turn can never start still
proves every safety claim; `deadlock_free` catches it, since the input stays
on `userIn`.

`contract: default` derives one arrival per consumed input port (except
runner abort and failure inputs) and one answer in total across the
output ports. It also checks for stranded tokens and requires termination.
It uses the blueprint's seeds but no ordered turn driver. Write `arrive`
and `expect` groups to override these defaults; `--k` has no effect. See
`adk-libpetri guide "open-net contracts"`.
Use `PetriNet.verify(include_contracts=True)` (or
`verify_blueprint(bp, include_contracts=True)`) for a blueprint declaring
contracts. Each contract's result is a native `libpetri.OpenNetResult`,
while ordinary results are still `libpetri.VerificationResult`.
Ordinary verifier keywords are rejected when every claim is a contract.
For ordinary claims, declare names with `match:`, `mint:` and `relay:` and
budgets under `prove.options.budget_places`. The blueprint validates these
declarations; `mint_transitions`, `fragment_mode`, `carrier_places` and
`budget_places` are no longer accepted as Python verifier options.
For a standalone check, use `adk_libpetri.net.verify_contract(bp, contract)`
with a `libpetri.OpenNetContract` on a net without `match:`. For `match:`
nets, use a YAML `contract` or omit `contract` to derive the default;
the native binding does not expose supplied environment transitions for
name checks. The derived default is independent of the YAML claims.

### In ADK's web UI

```bash
adk-libpetri web agents/        # ADK dev UI: http://127.0.0.1:8000/dev-ui/
```

This is ADK's own dev UI, used as you use it today; nothing in it is
patched. The server answers the UI's own request for an app's drawing
with Petri-aware data:

- **The graph panel** (Info, and the fullscreen "Agent Structure") draws
  the net as a Petri net in the UI's light or dark theme: places with their
  seed tokens, transitions with what they run, inhibitor and read arcs. Mounted
  blueprints are clusters and a stock subnet is one node; in a net of more
  than 15 places each mounted blueprint is one node too, and clicking it in
  "Agent Structure" opens it (a stock subnet opens as a compact drawing).
  Run a turn and each `node:` transition lights up as its node answers,
  with the path back to `userIn`; select the net's answer and the
  transition that answered lights with the branch that won (the answer is
  emitted under that transition, `race@1/Race_Commit@1`, and shows as a
  message, not as JSON); a failed turn lights the transition or subnet that
  failed. A place nothing in the net produces is dotted. A function node in a mounted blueprint runs as
  `<mount>·<node>` (`second·fast`), so each mount lights for its own runs.

Stock `adk web` serves the same blueprints; its graph view draws the net's
places and transitions as plain boxes, each `node:` transition beside the
ADK node it runs.

ADK's dev UI is the only UI. google-adk 2.15 removed its Visual Agent
Builder, and with it the Petri builder assistant `adk-libpetri web` used to
serve there. Write a net in your editor, or have a coding agent write it,
and check it with `adk-libpetri check`/`verify`. `adk-libpetri skill`
prints a coding-agent skill ([Agent Skills](https://agentskills.io) format)
that teaches that loop and points at `adk-libpetri guide [section]` and
`adk-libpetri schema`; install it where your agent reads skills, for
example
`mkdir -p .claude/skills/adk-libpetri-blueprint && adk-libpetri skill > .claude/skills/adk-libpetri-blueprint/SKILL.md`.
See
[ADR 0009](https://github.com/debe/adk-libpetri/blob/main/docs/adr/0009-web-ui-and-builder-assistant.md).

## Sessions at run time

What the three adapters (`PetriAgent`, `PetriWorkflow`, `PetriNet`) do with a
session's net while a server runs:

- **A session's turns wait for each other.** One invocation per session at
  a time, in arrival order. ADK lets two run on one session at once; they
  used to take each other's answers.
- **An aborted or cancelled invocation aborts its turn** (ADK's server sets
  `abort_signal` and cancels the task when the client presses stop or goes
  away), and the session keeps serving. `PetriWorkflow` waits for the net
  to take an accepted abort before admitting the next turn. With a queued
  input or resume and no active turn, it starts that turn and then aborts
  it before any node runs. Stock `PetriAgent` signaling is unchanged:
  the stock `LlmAgent` withdraws queued input on abort
  (`LlmAgent_WithdrawQueued`), or cancels an active turn's
  in-flight model call or tool round, as ADK does, keeps the permit until
  it lands, drops that late result, then hands the permit on
  ([G1](https://github.com/debe/adk-libpetri/blob/main/docs/guarantees.md#g1-one-turn-at-a-time-and-no-stranded-turn)).
  A `PetriNet` cancels the aborted turn's node runs, bounds the wait for
  them, and fails the turn rather than hang.
- **Failures.** A transition failure fails the turn, and the runner signals
  every abort place, then `turnFailed` (`TURN_FAILED`) for the part of the
  net that failed: a mounted instance's own `inst/turnFailed` for its
  transitions, the net's `turnFailed` for the rest (in a flat
  `NetSpec.compose` whose `turnFailed` a composed part consumes, only when
  that part failed: another part's failure only aborts; two parts that
  consume it are refused, so mount or instantiate them). The
  stock agents end a failed turn at once (`FailTurn`, `FailAborted`).
- **A stream partial that cannot be sent is dropped** (logged, via
  `LlmStreamingStep_unsentPartial`), and the stream goes on.
- **Idle sessions are closed.** ADK has no session-end hook.
  `SessionExecutorRegistry.strong_owned(idle_timeout=...)` (or
  `finalizer_owned`) runs a sweeper that closes a runner no turn has used
  for that long, once it rests at the marking it started from
  (`PetriRunner.rests_as_started()`); the session's next turn starts a fresh
  one. A runner whose marking holds state (one resumed from a checkpoint
  always does) is checkpointed if the registry has a checkpoint store, and
  otherwise kept, with one warning. A runner with an action in flight is not
  idle. An idle run is saved as it rests and then ended, not drained, since
  a pending timer never lets it drain; a timer that comes due in between
  fires again after the session resumes (at least once, as for any
  checkpoint). The registry a `PetriWorkflow` or `PetriNet` node makes for
  itself uses 15 minutes; pass your own registry to choose. A workflow with
  spent edge credits no longer rests at its initial marking, so without a
  checkpoint store this policy keeps its runner rather than evicting it.
  `registry.using(...)` holds a runner for a turn, so a runner in use is
  never idle, and `registry.get(key)` counts as a use.
- **Closing is bounded.** `PetriRunner.close(timeout=30 s)` drains and kills
  a run that does not end in time, with a warning. It returns whether the
  run ended: `False` only if even the kill does not end it within a second
  (a blocked synchronous action). The registry's close uses it.
- **`eventOut` does not grow.** A runner built from a `NetSpec` adds
  `PetriRunner_DrainEventOut`, which consumes each `eventOut` token once its
  event is sent, unless the net itself reads `eventOut`. The proofs check
  the net without the drain, where answers only pile up, so a bound proved
  on `eventOut` holds for the running net.

Known limit: answers are matched to turns by order, not by identity. If an
aborted turn's in-flight work later fails, that failure is reported to the
session's next turn.

## What is different from Java

- **Actions run on libpetri's Tokio threads, with no asyncio loop.** Await ADK
  coroutines through `adk_libpetri.on_loop(coro)`; the stock subnets do.
- **One orchestrator loop per process.** libpetri captures one asyncio loop for
  running executors, so every session runner starts on a caller-owned
  `OrchestratorLoop`, never on whatever loop a request arrived on.
- **Owner-bound lifetime is `finalizer_owned()`** (`weakref.finalize`), the
  counterpart of Java's `cleanerOwned()`. `strong_owned()` stays the default.
- **ADK Python keeps the voice-activity edges** that ADK Java (2.0.0 too) drops, so
  there is no `VadTapGemini` counterpart. The `GenaiLiveConnection` exemplar
  stays as the full-control route (see below).
- **libpetri-py may re-enter an async transition** while an earlier firing is
  in flight. Java's executor never does. Ordering-sensitive actions are
  therefore sync (`EmitChunk`), and `PersistState` serialises its appends.

See [ADR 0006](https://github.com/debe/adk-libpetri/blob/main/docs/adr/0006-python-port-and-adk-python-compat.md) for
the spikes behind these points, and for the procedure for bumping ADK.

## ADK Python 2.16 behaviour the foils lock in

The ADK-only foils (`pytest -k foil`) run stock google-adk 2.16 with no net
and assert what it does today. If an ADK release changes one of these, its
foil goes red and the claim here gets updated. Where the Java foil does not
carry over, the Python foil says so and asserts the Python behaviour.

**Unknown transfer target**
(`tests/demos/test_transfer_unknown_target_adk_foil.py`).
`find_agent` / `find_sub_agent` return `None` for an unknown name, and the
`transfer_to_agent` tool records any string unvalidated (the `enum` that
`TransferToAgentTool` adds to the declaration is a hint to the model, not a
check). At run time the dynamic node scheduler raises a bare
`ValueError("Transfer target agent '<name>' not found.")`. It escapes
`Runner.run_async` and ends the invocation: no error `Event` reaches the
caller, and the session keeps the transfer the model asked for. It is loud,
not a silent no-op, but untyped and fatal. The net's `TransferRouter` turns
the same input into a typed error `Event` and ends the turn normally.

**Fan-out and join in `Workflow`**
(`tests/demos/patterns/test_pattern_{a,b,c}_adk_only_foil.py`).

- `JoinNode` waits for every predecessor to complete. There is no first-of or
  K-of-N barrier, and no field sets a cardinality.
- A plain successor fires once per completed predecessor, so a commit node fed
  by N branches commits N times, and the workflow's output is the last commit.
- Losers are not cancelled. `Workflow._run_loop` returns only when every
  pending task is done; the only cancelling paths are a node error and the
  invocation-wide abort, and both discard the winner's result too.
- Nothing under `google/adk/workflow/` reads `event.actions.escalate`.
- The deprecated `ParallelAgent` is first-wins, but only when a branch
  escalates: that ends the merge and cancels the other branches. No proof says
  the commit happens at most once.
- Conditional fallback works through routes (`Event(route=...)` with
  `DEFAULT_ROUTE`), but sequentially: the slow path starts only after the
  cheap one fails. `RetryConfig` reruns the same node and has no fallback
  target.

**Voice-activity edges**
(`tests/demos/test_voice_vad_edge_adk_foil.py`). The verdict is the reverse of
Java's. ADK Java 2.0.0's `GeminiLlmConnection` drops the VAD speech-activity
edges; ADK Python 2.16's `GeminiLlmConnection.receive` yields
`LlmResponse(voice_activity=...)` for a VAD frame, and the live flow copies it
onto `Event.voice_activity` for the `Runner.run_live` caller. The foil runs
ADK's real `GeminiLlmConnection` over a fake genai session. Python therefore
has no `VadTapGemini`. `GenaiLiveConnection`
(`tests/demos/voice/genai_live_connection.py`) is the exemplar for raw frames
and one stream across turns, not a workaround.

## Development

```bash
cd python
python3.12 -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
ruff check . && ruff format --check . && pyright
REQUIRE_Z3=1 pytest
```
