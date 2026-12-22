# adk-libpetri

[![CI](https://github.com/debe/adk-libpetri/actions/workflows/ci.yml/badge.svg)](https://github.com/debe/adk-libpetri/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/adk-libpetri)](https://pypi.org/project/adk-libpetri/)
[![Maven Central](https://img.shields.io/maven-central/v/org.libpetri/adk-libpetri)](https://central.sonatype.com/artifact/org.libpetri/adk-libpetri)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)

You build the agent with [Google ADK](https://google.github.io/adk-docs/).
adk-libpetri lets you prove how it is orchestrated before it runs. It turns
the agent's control flow (its races, joins, retries, cancellations and loop
bounds) into a Coloured Time Petri net, checks claims about that net with Z3,
and runs the net on [libpetri](https://github.com/debe/libpetri) under ADK's
own `Runner`, `adk run` and `adk web`. Nothing in ADK is forked or patched.

<p align="center"><a href="https://adk.libpetri.org/#race_naive"><img src="docs/diagrams/svg/hero.svg" alt="A Petri-net blueprint in ADK YAML and two nets side by side: the obvious guard, where won inhibits the commit, is deadlock-free but the verifier finds a run where a second commit starts while the first is in flight, so two answers leave; the fix, where each commit consumes the one permit, proves both claims" width="980"></a></p>

*Left, a complete blueprint. Middle, the obvious way to let only the first
branch answer: commit only while nobody has won (`inhibit: [won]`). It is
deadlock-free, and the verifier still finds a run in which a second commit
starts while the first is in flight, so two answers leave. Right, the fix:
each commit consumes the one `permit`, and both claims are proven. Every panel
is generated from the two YAML files.
[Replay the counterexample in your browser](https://adk.libpetri.org/#race_naive),
or [fire the nets yourself](https://adk.libpetri.org/#race/play).*

## Start from what you have

ADK Python 2 already describes an agent as a graph: a `Workflow` of nodes and edges
took over from nested sequential, parallel and loop agents. adk-libpetri
builds on that graph and on ADK's agent-config YAML. There are three ways in,
and each one hands you more of the net.

### Compile a Workflow

You have a `Workflow`. `compile_workflow` turns the graph into a net, Z3
proves claims about it, and `PetriWorkflow` serves the net wherever
`Runner(node=workflow)` served the graph:

```python
from google.adk.runners import InMemoryRunner
from adk_libpetri import OrchestratorLoop
from adk_libpetri.workflow import PetriWorkflow, compile_workflow, verify_workflow

compiled = compile_workflow(workflow)            # report: kept, approximated, rejected
for proof in verify_workflow(compiled, k=2):     # one Z3 verify() per claim
    print(proof.result.verdict, proof.label)

loop = OrchestratorLoop()                        # one per process
runner = InMemoryRunner(node=PetriWorkflow.from_compiled(compiled, orchestrator=loop),
                        app_name="app")          # in place of InMemoryRunner(node=workflow)
```

`agent_class: adk_libpetri.workflow.PetriWorkflow` does the same from
`root_agent.yaml`. The net schedules the work (triggers, routes, joins,
retries, concurrency, interrupts, the turn), and each ADK node still runs
through ADK's own node runner inside the invocation. The verifier checks
one turn at a time per session, serialized nodes, at most one retained output
per terminal at a time, and no stranded work at rest, including after an abort and in
an interruptible workflow. Python also checks for two retained terminal
outputs at ordinary finalization, which would fail the run. `back_edge_budget` limits
traversals of a chosen edge; these checks do not prove termination
([ADR 0007](docs/adr/0007-compiled-workflow-back-edge-budgets.md)).

The 24 runnable samples under `contributing/samples` in google/adk-python
v2.15.1 run both natively and compiled, compared event by event. 22 compile
and match; the other 2 use `mode='task'` agents, which the compiler rejects
rather than approximate. Details are in
[`python/README.md`](python/README.md).

### Write the net in YAML or JSON

You need what a graph does not say: one winner among racing branches, K of
N, a permit, a fallback held off by an inhibitor. A `PetriNet` blueprint
writes the net itself, in the agent-config format people and coding agents
already write for ADK. The figure above shows a complete one.

- **It is an ADK agent.** `agent_class: adk_libpetri.net.PetriNet`, so
  `adk run` and `adk web` serve it. A `node:` transition runs an ADK node
  inside the invocation, and its route picks an xor branch.
- **Composition is a file reference.** Blueprints mount each other by YAML
  ref, with bound ports fused, so one blueprint can be mounted twice.
  `stock: llm_agent` mounts a stock subnet configured from an ADK `LlmAgent`.
- **Built for coding agents.** `adk-libpetri check` validates without Z3,
  and `adk-libpetri verify` runs the `prove:` claims and prints any
  counterexample. Each error names the key path and a fix. A JSON
  [schema](python/src/adk_libpetri/net/schema.json), an
  [authoring guide](python/src/adk_libpetri/net/AUTHORING.md) and an
  [Agent Skill](python/src/adk_libpetri/net/SKILL.md) (`adk-libpetri skill`)
  cover the write, check, verify, fix loop.

The YAML twins of the three commit patterns
([`demos/patterns/yaml`](python/tests/demos/patterns/yaml)) build the same
nets as the hand-written demos and pass the same tests and proofs. The proofs
are structural and untimed, and they treat every xor as a free choice, so a
claim holds whatever a node returns. On a net that joins tokens by name
(`match:`), a node that takes a name must copy it into its output, in the
same field: a run that breaks this fails as the node's error
(`RelayContractError`). Each verdict prints its scope. The design
is [ADR 0008](docs/adr/0008-petri-net-blueprints.md); the format is in
[`python/README.md`](python/README.md#3-write-the-net-in-yaml-petrinet).
Java reads part of the format, experimentally
([`java/README.md`](java/README.md#write-the-net-in-yaml)).

### Compose it in code

You want every arc. Compose stock subnets (`LlmAgent`, `ToolDispatch`,
`Router`, ...) and run the result as a `PetriAgent`, an ordinary `BaseAgent`
that also runs as a `Workflow` node. Subnets declare typed ports, and
composition fuses places by name and type, so a type clash fails when the
net is built.
One `LlmAgent` subnet (prompt, model call, routing, tool dispatch, a bounded
re-ask loop) under stock `InMemoryRunner`:

```python
from google.adk.runners import InMemoryRunner
from adk_libpetri import OrchestratorLoop
from adk_libpetri import colours as C
from adk_libpetri.runner import PetriAgent, PetriRunner, SessionExecutorRegistry, SessionKey
from adk_libpetri.subnet import llm_agent

loop = OrchestratorLoop()
config = llm_agent.Config(name="my_agent", model="gemini-2.5-flash",
                          system_instruction="Be helpful.", reask_budget=3)

def start(key):  # one runner per session; builder rejects missing or unknown actions
    return (PetriRunner.builder(llm_agent.DEF, llm_agent.action_bindings(your_model(), config))
            .environment_place(C.USER_IN).orchestrator(loop).astart())

registry = SessionExecutorRegistry.strong_owned()
runner = InMemoryRunner(agent=PetriAgent.builder("my_agent", registry, start).build(),
                        app_name="app")
# session-end hook: await registry.aclose(SessionKey.of(session))
```

CI proves this subnet serves one turn at a time, recovers from an abort at
any point, and its re-ask budget never stacks
([G1](docs/guarantees.md#g1-one-turn-at-a-time-and-no-stranded-turn),
[G2](docs/guarantees.md#g2-bounded-autonomous-loops-reask-budget)).

## Quick start

```bash
pip install 'adk-libpetri==2.2.0'
```

Python 3.11+, `google-adk~=2.16.1`, `libpetri>=8.3.1,<9`. Proofs need a `z3`
binary (4.8+) on `PATH`; the runtime does not. From a clone, verify the
figure's naive race:

```console
$ cd python/tests/readme_diagrams && adk-libpetri verify hero/race_naive.yaml
VIOLATED one answer per turn  [place_bound]
  under: userIn: the 1 token(s) initial_marking seeds, no further turn
  fires: Race_Start -> Race_RunA -> Race_Commit -> Race_RunB -> Race_Commit -> complete:Race_Commit -> complete:Race_Commit
  markings:
    …
    5: {inflight:Race_Commit: 2}
    …
    7: {eventOut: 2, won: 2}
PROVEN   deadlock_free  [deadlock_free]
1 proven, 1 violated, 0 unknown
```

`adk-libpetri web python/tests/demos/patterns/yaml` opens the three commit
patterns in ADK's own dev UI, served unpatched, with the Petri net in its
graph panel. Select an event and the panel lights the transitions that
produced it ([ADR 0009](docs/adr/0009-web-ui-and-builder-assistant.md)).
[`python/README.md`](python/README.md) is the full reference.

<p align="center"><img src="docs/assets/adk-web.png" alt="ADK's dev UI serving the Pattern A race blueprint: the chat shows the question and the three branches' answers, the fast one's as the agent's reply, and the graph panel draws the Petri net with the path from userIn through Race_RunBranchA to Race_CommitA lit for the selected event" width="900"></p>

## What is proved

| Guarantee | How the net holds it | In ADK today | Status |
|---|---|---|---|
| [One turn in flight per session](docs/guarantees.md#g1-one-turn-at-a-time-and-no-stranded-turn) | A seeded turn permit | Python's `Workflow` does not model it; Java's `Runner` does not serialise a session | Proven |
| [Every input gets one outcome; an abort or a failure at any step is recovered](docs/guarantees.md#g1-one-turn-at-a-time-and-no-stranded-turn) | An aborted turn keeps the permit until its late work is dropped; a failed one returns it at once | Not modelled | Proven |
| [The re-ask budget never stacks](docs/guarantees.md#g2-bounded-autonomous-loops-reask-budget) | Priority plus an inhibitor on the budget | `max_llm_calls` ends the invocation | Proven |
| [An unknown transfer target becomes a typed error](docs/guarantees.md#g3-typed-fallbacks-no-dead-letters) | An xor with an `_unknown` branch | Python: a `ValueError`; Java: a no-op | Proven, ADK side pinned by a test |
| [One commit per turn: race, quorum, optimistic commit](docs/guarantees.md#g4-at-most-one-commit-per-turn-race-optimistic-commit-quorum) | A consumed permit, `exactly: 3`, an xor verdict | Python: a join waits for every branch, and losers are not cancelled; Java: the first escalation wins | Proven, ADK side pinned by a test |
| [Silence escalation ladder](docs/guarantees.md#g5-escalation-ladders-timed-recovery-as-places) | Delayed rungs under an inhibitor | Not modelled | Tested on a virtual clock |
| [Voice composition is deadlock-free](docs/guarantees.md#g6-full-duplex-vad-barge-in-chunk-drop-ordering-experimental) | Environment places modelled `bounded(1)` | Not modelled | Proven |
| [Compiled workflow safety](#compile-a-workflow) | Turn permit, an idle place per node, explicit turn ends | Terminal conflicts checked at runtime | Checked in both ports for their supported graphs ([proof scope](docs/guarantees.md#g1-one-turn-at-a-time-and-no-stranded-turn)) |
| [Blueprint claims](#write-the-net-in-yaml-or-json) | The claims in `prove:` | Not modelled | Proven per claim |

Each claim's scope, mechanism and test are in
[`docs/guarantees.md`](docs/guarantees.md), with what is not guaranteed yet.
"ADK side pinned by a test" means a test runs stock ADK and fixes the
behaviour the column describes, so a change in ADK shows up.

## Why a Petri net

ADK Python 2 moved from a tree of sequences to a graph `Workflow`, because a
concurrent process does not fit nested sequential and parallel shapes. A
Coloured Time Petri net takes the same road one step further:

- Transitions with disjoint inputs fire concurrently.
- A loop is a cycle, a join is one transition with several inputs, and a
  branch is an xor output, so the drawing shows the behaviour.
- Inhibitor, read and reset arcs and timings say "fire only while X is
  empty", "read without consuming", "fire after 3 s of silence" and "clear
  this region" in the net itself.
- The marking is the state. Tokens carry typed colours (`LlmRequest`,
  `Content`, `ToolCalls`), so no shared state object races against itself.

A graph runtime learns its state while it runs; a net's properties can be
proved before it runs. For a linear flow a plain graph is simpler to write.
Where ordering, exclusion or cancellation matter, the net gives you a model
to check, and it still runs under ADK.

ADK brings what libpetri alone lacks: sessions and session services, the
`Content`/`Event` protocol shared with the Gemini API, `BaseTool` and its MCP
adapters, and the dev UI.

## How it runs under ADK

- **One net per session**, built at session start and alive until the
  session ends. A user message is `inject(USER_IN, content)` into the running
  net.
- **One way in, one way out.** Every outside signal enters on its own typed
  environment place; output leaves on `eventOut` as ADK `Event`s, and an
  `EventStore` decorator chain observes every firing (`OtelEventStore` turns
  them into OpenTelemetry spans).

  <img src="docs/assets/ingress-egress.svg" alt="Ingress and egress: typed env places (userIn, turnAbort, chunk, scrollIn, voice-activity edges, your own typed place) feed one net per session; eventOut feeds the event-store bridge, which emits ADK events to the agent adapter and the ADK Runner, signals failures that abort the turn, and passes every net event down a decorator chain of event stores" width="760">
- **A session's turns wait for each other.** The adapters admit one turn per
  session at a time, in arrival order. An invocation that goes away before
  its answer (ADK's stop button, a client gone, a disposed Java `Flowable`)
  aborts its turn, and the session keeps serving
  ([G1](docs/guarantees.md#g1-one-turn-at-a-time-and-no-stranded-turn)).
- **Three seams, no patches.** `PetriWorkflow` and `PetriNet` are ADK
  `BaseNode`s, so they serve as a root and nest inside another `Workflow`.
  `PetriAgent` is a `BaseAgent`. `BidiPetriAgent.bridge` *(experimental)*
  pumps Live frames into a `LiveConnection` and lets the net author every
  outbound `Event`, so a barge-in can drop queued chunks structurally
  ([the two halves of a live session](docs/guarantees.md#livebidi-the-two-halves-of-a-live-session)).
- **Session lifetime is yours.** `SessionExecutorRegistry.strong_owned()`
  keeps a session's runner until your session-end hook closes it; a forgotten
  close shows up as a growing `size()`. `finalizer_owned()` (Java:
  `cleanerOwned()`) tears it down when an owner you name is collected; with
  `InMemorySessionService`, `ctx.session()` returns copies and is not such an
  owner. A registry with a `SessionCheckpointStore` *(experimental)* saves
  each session's final marking at teardown, and `resume_from` starts from it.
  ADK has no session-end hook, so in Python a registry with `idle_timeout`
  closes a session no turn has used for that long once its net rests as it
  started; the registry a `PetriWorkflow` or `PetriNet` node makes for itself
  uses 15 minutes ([session lifetime](docs/guarantees.md#session-lifetime)).
- **Executors.** Python actions run on libpetri's Tokio threads without an
  asyncio loop and await ADK coroutines through `on_loop(coro)`, with one
  `OrchestratorLoop` per process. libpetri-py may start a transition again
  while an earlier firing is in flight, so ordering-sensitive actions are
  synchronous ([ADR 0006](docs/adr/0006-python-port-and-adk-python-compat.md)).
  Java takes an explicit `orchestratorExecutor`.

<p align="center"><img src="docs/assets/runner-seam.svg" alt="PetriAgent runner seam: the ADK Runner calls runAsync; PetriAgent gets or creates the session's PetriRunner from the registry, subscribes to its egress and failure signal, injects USER_IN and returns the event stream at once; transitions fire and the EventStore chain carries each EVENT_OUT event, stamped with the invocation id, to the Runner; a transition failure or timeout fails the turn and signals TURN_ABORT; the session-end hook calls close" width="860"></p>

**Runs where ADK runs.** Models are ADK's (Gemini through ADK's model layer),
tools are ADK `BaseTool`s, and the net is an ordinary ADK agent or node.
MCP tools, ADK's evaluator and the deploy targets behind an agent (Vertex AI
Agent Engine, Cloud Run, A2A) should work as they do for any ADK agent,
though no test here exercises them yet. A project that needs none of ADK can
drive libpetri directly.

## Design commitments

Each one rules out a class of bug by construction.

1. **Interaction is env-place injection only.** A user message, a scroll
   event, a webhook or an audio frame enters through `inject` on its own
   typed place. No method calls into transitions, no side channels.
2. **The marking is the state.** External stores (`Session.state`, a
   database) are write-only bridges, never read inside the net. Read arcs on
   typed in-net places replace them.
3. **Typed colours per domain concept.** Never one `Place<Map<String,
   Object>>` bag. The single bag-shaped colour, `LegacySessionWrite`, serves
   only the Session export bridge.
4. **Zero forks.** ADK plugs in through `PetriAgent`, `PetriWorkflow` and,
   in Python, `PetriNet`. Where a defect lives in ADK's wrapper over genai,
   thin user code wraps or bypasses it.
5. **Observability is an `EventStore` decorator chain.** `OtelEventStore`,
   `EventStore.logging()` and your own stores wrap each other.
   `failures()` is control flow: it ends a turn and never carries net
   state.
6. **Autonomous loops are bounded structurally**: the LLM-and-tool loop
   uses a [reask budget](docs/guarantees.md#g2-bounded-autonomous-loops-reask-budget),
   and a compiled workflow can budget a [specific back edge](docs/adr/0007-compiled-workflow-back-edge-budgets.md).
   Other loops need bounds of their own.
7. **The framework is the composition primitives**: `NetSpec.compose` and
   blueprints in Python, `compose` and `SubnetDef.fromNet` in Java. Stock
   subnets are starting points ([catalog](docs/guarantees.md#stock-subnets)).
8. **Per-session runner lifetime is caller-owned.** Every registry mode has a
   teardown route; the library holds no shared executor.

## Java port

The Java port runs the same nets behind the same `PetriAgent` on ADK Java
2.0.0, in place of `SequentialAgent`, `ParallelAgent`, `LoopAgent`,
`BaseLlmFlow` and `AgentTransfer`.

```xml
<dependency>
    <groupId>org.libpetri</groupId>
    <artifactId>adk-libpetri</artifactId>
    <version>1.0.0</version>
</dependency>
```

On Maven Central from 1.0.0; `cd java && ./mvnw install` builds it. Java 25,
ADK Java 2.0.0, libpetri 11.1.0. Read the
[protobuf version floor](java/README.md#protobuf-version-floor) before you pin
protobuf yourself. The same agent as above:

```java
var config = LlmAgentSubnet.Config.builder("my_agent", "gemini-2.5-flash")
        .systemInstruction("Be helpful.").reaskBudget(3)
        .dispatchExecutor(Executors.newVirtualThreadPerTaskExecutor())
        .build();
var net = SubnetActions.bindComposed(               // rejects missing, unknown or doubly bound
        PetriNet.builder("hello").compose(LlmAgentSubnet.DEF).build(),
        LlmAgentSubnet.actionBindings(yourModel(), config));

var registry = SessionExecutorRegistry.strongOwned();
var agent = PetriAgent.builder("my_agent", registry,
                key -> PetriRunner.builder(net)
                        .environmentPlace(AdkColours.USER_IN)
                        .orchestratorExecutor(Executors.newVirtualThreadPerTaskExecutor())
                        .start())
        .build();
var runner = new InMemoryRunner(agent);             // stock ADK
// session-end hook: registry.close(SessionKey.from(session));
```

[`java/README.md`](java/README.md) has the full program, SSE streaming,
Live/BIDI and the two end-to-end demos. It also covers Java's experimental
`PetriWorkflow`, including single-turn agents as nodes
and opt-in waits for the user, and its first, experimental YAML blueprints.

## Project status

Python follows semver: the turn-based path (`PetriAgent`, the non-streaming
subnets, `SessionExecutorRegistry`), blueprints with the `adk-libpetri` CLI,
and compiled workflows are stable. A breaking change requires a major release.
Experimental, and marked so in source: SSE, BIDI/live, checkpoints, and
`adk-libpetri web` with its `MarkingTraces`.

Java follows semver too, from 1.0.0: the turn-based path is stable. Experimental,
and marked `@Experimental` in source: SSE, BIDI/live, checkpoints, compiled
workflows and blueprints.

| Port | ADK (source) | libpetri (source) | Release |
|---|---|---|---|
| **Python** ([`python/`](python/)) | ADK Python 2.16 (`google-adk~=2.16.1`) | `libpetri>=8.3.1,<9` (PyPI, over the Rust runtime) | 2.2.0 |
| **Java** ([`java/`](java/)) | ADK Java 2.0.0 | `org.libpetri:libpetri:11.1.0` | 1.0.0 |
| TypeScript, Rust | reserved | | |

Each port has its own version and tags (`python/v…`, `java/v…`).

## Development

<p align="center"><img src="docs/assets/repo-layout.svg" alt="Repository layout: python/ and java/ golden-check the stock subnet fixtures in spec/, which java/ writes; TypeScript and Rust ports are planned and have no directory yet" width="860"></p>

```bash
cd python && python3.12 -m venv .venv && . .venv/bin/activate && pip install -e '.[dev]'
REQUIRE_Z3=1 pytest && ruff check . && ruff format --check . && pyright

cd java && ./mvnw verify          # the SMT tests need z3 4.8+ on PATH or LIBPETRI_Z3
```

- **Fixtures.** Java writes `spec/fixtures/nets` and both ports golden-check
  it, so a stock subnet changes in both ports or neither:
  `cd java && ./mvnw test -Dtest=SpecFixturesTest -Dspec.fixtures.write=true`.
- **Diagrams.** `ReadmeDiagramsTest` (Java) and `tests/readme_diagrams`
  (Python) export DOT from the nets the tests run, and fail on a drifted file;
  `docs/diagrams/src/index.ts` writes the sketches; `npm run build` renders
  all of them to SVG ([`docs/diagrams/`](docs/diagrams/)). Only rendering
  needs Node.js 20+ and graphviz.
- **adk.libpetri.org** is `docs/index.html`. `python/tests/play` exports the
  showcase nets to `docs/play/nets`, and `npm run play` in `docs/diagrams`
  builds the page; `npm run play:test` checks its firing rule against
  libpetri's.
- **ADK bumps** follow a recorded re-check:
  [ADR 0006](docs/adr/0006-python-port-and-adk-python-compat.md) for Python,
  [ADR 0002](docs/adr/0002-adk-version-compat.md) for Java.

adk-libpetri is a sibling project of [libpetri](https://github.com/debe/libpetri),
and each port uses the matching libpetri port. Python's libpetri is a
binding over the Rust runtime. The design principles (env-place interaction,
typed colours, marking as state, `EventStore` observability) come from
libpetri.

## License

Apache 2.0. See [`LICENSE`](LICENSE).
