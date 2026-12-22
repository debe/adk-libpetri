# ADR 0008: Petri-net blueprints in ADK's YAML

- **Status:** Accepted
- **Date:** 2026-10-06
- **Scope:** Python `0.1.0`, `adk_libpetri.net` (stable since `1.0.0`).
  At the decision: google-adk `~=2.13.0` (first written against `2.11.0`),
  libpetri-py `>=7.3,<8`. See [`python/pyproject.toml`](../../python/pyproject.toml)
  for current support.

## Context

`from_workflow` compiles an ADK 2 graph `Workflow` into a net, but a
`Workflow` cannot say what a net says: a race with one winner, a quorum, a
permit, an inhibitor fallback, a timed transition. Until now the only way to
write such a net was Python (`NetSpec`, `PetriAgent`).

People and agents both write ADK's YAML agent config. At the decision, ADK
shipped an Agent Builder Assistant that wrote `root_agent.yaml`. If a net can be
written in that format, an agent can propose a net, have Z3 check it, and
read a counterexample or a key-path error to fix it, before anything runs.

Two facts about ADK 2.11's loader (`google.adk.agents.config_agent_utils`)
shape the design:

- `from_config` accepts any fully qualified `BaseNode` subclass as
  `agent_class` and maps the YAML keys onto its pydantic fields. `adk web`
  and `adk run` load `root_agent.yaml` through it. (The web UI's *upload*
  builder rejects an `agent_class` outside the app package; loading from disk
  works.)
- Only a field annotated `list[EdgeItem]` gets path-aware node resolution:
  `.agent.fn` (leading dot = the YAML file's package), `other.yaml` relative
  to the file, and inline `{agent_class: ...}` nodes. A plain `BaseNode`
  field gets no YAML path. `PetriWorkflow.edges` already relies on this.

## Decision

### The format

`agent_class: adk_libpetri.net.PetriNet` is a `BaseNode` whose YAML holds a
net:

```yaml
agent_class: adk_libpetri.net.PetriNet
name: speculative_race
nodes:                                # ADK node refs, resolved by ADK's loader
  - [.agent.fast]
  - [.agent.slow]
places:
  triggerA: {}                        # no type: a unit (Void) place
  triggerB: {}
  branchADone: {type: str}
  branchBDone: {type: str}
  racePermit: {}
  raceWon: {}
  raceDiscarded: {type: str}
transitions:
  Race_Start:      {in: [userIn], out: {and: [triggerA, triggerB, racePermit]}, reset: [racePermit, raceWon]}
  Race_RunBranchA: {in: [triggerA], out: branchADone, inhibit: [raceWon], node: fast}
  Race_CommitA:    {in: [branchADone, racePermit], out: {and: [eventOut, raceWon]}, priority: 10, action: emit}
  Race_DiscardA:   {in: [branchADone], out: raceDiscarded, read: [raceWon], priority: -10}
  # ... the B branch is the same
prove:
  options:
    initial_marking: {userIn: 1}
    sinks: [eventOut, raceWon, raceDiscarded]
    sinks_when: {raceWon: [triggerA, triggerB]}   # the loser's trigger stays
  claims:
    - deadlock_free
    - place_bound: {place: raceWon, bound: 1}
```

The top-level keys are `nodes`, `places`, `transitions`, `env`, `ports`,
`subnets`, `turn`, `prove` and `blueprint_version`, plus any `BaseNode` field (`name`, `description`,
`input_schema`, ...). Any other key is a load error with a did-you-mean
hint. No key is named `args`, at any depth (ADK's web UI blocks the
file): a place, transition, port, subnet or route label named `args` is a
load error.

- **Version.** `blueprint_version: 1` is optional and 1 is the only
  version. A later release that changes what a key means bumps it and
  reads both; this one rejects any other value with a `BlueprintError`
  naming the version it reads, so a file written for a newer format fails
  at load, not at run time. The JSON Schema's `$id` is the `main` branch's
  raw copy; `adk-libpetri schema` prints the one that matches the installed
  release.
- **Places.** `name: {type: T, seed: S}`. `T` is an alias (`str`, `int`,
  `Content`, `Event`, `NodeError`, ...), a dotted name resolved by ADK's
  `resolve_fully_qualified_name`, or `.module.Name` relative to the YAML's
  package. `S` is a count for a unit place or a list of tokens. The catalog
  places (`userIn`, `eventOut`, `turnPermit`, `turnAbort`, `llmRequest`, ...)
  may be used undeclared with their catalog types; any other undeclared place
  is an error.
- **Arcs.** `in` items are `p`, `{place, count}`, `{place, at_least}` or
  `{place, all: true}`. `out` is `p`, `{and: [...]}`, `{xor: [...]}`,
  `{xor: {label: out, ...}}` (route-labelled, `default` and `error` reserved)
  or `{timeout: ms, child: out}`. Also `read`, `inhibit`, `reset`, `priority`,
  and `timing` (`{delayed|deadline|exact: ms}` or `{window: [a, b]}`).
- **Names.** `match: {place: field | self}` joins two or more inputs by a
  `str` name (libpetri's `match_spec`, NU-020), `relay: {output: field}`
  names the outputs the joined name goes to (NU-054), and `mint: [place,
  place.field]` writes one `fresh_name()` per firing into the listed outputs
  after the action (NU-010). A node never sees libpetri's transition
  context, where `fresh_name()` lives, hence a declared `mint:` rather
  than a call inside the node. A `self`-keyed input of one token holds only
  the name, so it is left out of the action's value (for `move`, `emit` and
  a node's input) when another matched input carries the name (in a field,
  or as the tokens of a `count:` of two or more, an `at_least:` or an `all:`
  input); when every matched input is a one-token `self` input, the first of
  them in `in:` stays and the rest are left out.
- **Actions**, at most one per transition:
  - none, or `action: move`: consume the inputs, put the one coloured value on
    every coloured output, signal the unit outputs (with no coloured output,
    the value is discarded);
  - `action: emit`: as move, the value turned into an `Event` first;
  - `node: <name>`: run that ADK node through ADK's dynamic node runner, inside
    the turn's invocation. Its input is the consumed and read values (one as
    itself, several as `{place: value}`); its output goes on the chosen
    branch, checked against each place's type (on an `Event` place it becomes
    an `Event`, as `emit` makes it); its route picks a labelled xor branch,
    else `default`; a failure takes the `error` branch with a `NodeError`
    token, or, with no `error` branch, fails the turn as a failing node fails
    a `Workflow`.
  - An xor with more than one choosable branch and no `node` is rejected:
    nothing would choose its branch.

The YAML normalises to one flat `NetSpec`, the same IR as the cross-language
fixtures (`spec/fixtures/nets`), so a YAML net's `spec.fingerprint()` can be
compared with a hand-written one; the Pattern A twin is.

### The turn protocol

A `PetriNet` turn follows `PetriAgent`'s protocol, so the pattern nets carry
over unchanged:

- the invocation's input (the node input, else the user's message) is
  injected on `userIn`, a `str` made a user `Content` when `userIn` takes
  one, any other value checked against `userIn`'s type;
- the first non-partial token on `eventOut` ends the turn: an `Event` is
  yielded as this node's event, any other value becomes `ctx.output`;
- `env: [...]` declares further environment places, filled with
  `PetriNet.inject(session, place, value)`; a `turnPermit` place is seeded
  with one token; when a turn is aborted (ADK's stop, a client gone) or a
  transition fails, the runner signals `turnAbort` and each mounted child's
  own `inst/turnAbort`, and on a failure then the `turnFailed` of the part
  that failed; the next turn is admitted once the net has taken them;
- a session's net serves one turn at a time (a second invocation waits;
  [ADR 0010](0010-turn-release.md) lets it start at a declared release), and
  no transition may consume, read or inhibit `eventOut`, which keeps every
  turn's answer.

The per-session runner, the registry and the mapping of a turn's result onto
ADK's context are shared with `PetriWorkflow` (`adk_libpetri/_net_node.py`).
Runners are keyed by the node's name and a digest of its net, so two nodes
of one name in one registry keep their own. A `PetriWorkflow` with a retry
policy, its own or one ADK 2.16 hands down from a parent, is keyed by that
policy too: a policy only a nested `Workflow` takes leaves the net, and so
its digest, as it was. A node with its own registry
(the default, and every node ADK's loader builds) closes its runners when it
is collected, and since Python 1.1.0 closes a session idle for 15 minutes
once its net rests at the marking it started from (one that holds state is
checkpointed if the registry has a store, else kept with a warning). A
caller that passes a registry closes sessions itself, or gives the registry
an `idle_timeout`.

### Why `nodes` is a `list[EdgeItem]` field

The ADK nodes a net runs are declared in `nodes:`, typed `list[EdgeItem]`, and
transitions name them. That type is the only one ADK's loader resolves code
and file references for, relative to the YAML file, so `- [.agent.fast]`,
`- [child.yaml]` and inline nodes all work, as they do in a `Workflow`'s
`edges`. Each entry is written as a list (`- [x.yaml]`); a bare string is not
resolved. A field typed `BaseNode` or `dict` would need a loader of our own,
which would drift from ADK's.

### Composition by YAML ref

A child blueprint is another node ref. ADK resolves `- [race.yaml]` relative
to the parent file into a `PetriNet`, whose own `nodes:` resolve relative to
its own file. ADK refuses a ref that leaves the parent's directory
(`../x.yaml`), and a leading dot means the YAML file's directory name as a
package, so a file below the agent's own folder needs fully qualified refs
and types (`app.sub.agent.fn`) under `adk web`. The parent mounts it:

```yaml
subnets:
  first:  {net: two_way_race, bind: {question: q1, answer: r1}}
  second: {net: two_way_race, bind: {question: q2, answer: r2}}
```

- `ports: {name: {place, direction: in|out|inout}}` is a blueprint's
  interface; with none, it is `userIn` (in) and `eventOut` (out).
- A bound port's place fuses with the parent place, whose type must equal the
  port's; an undeclared parent place takes the port's type.
- Every other child place and transition is renamed `inst/<name>`, so one
  blueprint mounts twice; nesting gives `outer/inner/...`. Seeds, unbound env
  places and actions carry over under the prefix. A function node the child
  runs runs as `inst·<name>` (`outer·inner·<name>` nested; `blueprint.run_name`),
  so its event path tells the mounts apart (ADR 0009); agents, nets and
  workflows keep their own names.
- An unknown port, an unbound in-port, a type conflict and a ref cycle
  (`a.yaml -> b.yaml -> a.yaml`) are load errors.
- The result is one flat `NetSpec`, so the parent's `prove:` checks the
  composed net.

### Stock subnets

`stock: llm_agent | llm_step | tool_dispatch | router` mounts a stock subnet
under its existing port names, configured from an ADK `LlmAgent` node named
in `from:` (its model, through `LLMRegistry` for a string; its instruction;
its tools). The mounted `llm_agent` is fingerprint-equal to `llm_agent.DEF`
under its prefix. Every mount keeps its own `inst/turnAbort`, which the runner
signals with the net's own (Python 1.1.0; a shared place went to whichever
instance took it first, an idle one included, so a busy agent never heard its
abort). `bind: {turnAbort: turnAbort}` still means the instance's own; bound
to another place, `turnAbort` is the blueprint's own abort signal. A net
that puts down `turnAbort` itself (its own transition, or a mounted child's
out-port bound to it), or declares a port on it, keeps 1.0's wiring: a
mount's `turnAbort` left unbound or bound to it, with a port for it or not,
and every abort place nested in a mount, is the net's `turnAbort`, so the
net's own abort reaches it. A stock
agent's `turnFailed` port cannot be bound: the runner signals
`inst/turnFailed` for that instance's own failures only. Toolsets and
instruction providers are rejected.

### `prove:`

`prove: {options, claims, on_load}`. Ordinary claims are `deadlock_free`,
`place_bound`, `unreachable`, `mutual_exclusion`, `joined_or_dead_lettered`,
`quiescent_count`, `terminates_at_sink`, `name_aligned` and
`quiescent_name_aligned`, each one libpetri `verify()` call. The caller's
verify options, such as `total_budget_ms`, apply to each ordinary call; a
claim's `options` are laid over the shared ones key by key. Both ordinary
claims and `contract` take an optional `label`. Ordinary options
are `initial_marking`, `environment` (`always`, `arrivals`, `bounded`; one
mode for all places), `sinks`, `sinks_when`, `assume_atomic_firing`,
`assume_atomic_nodes`, `nu_max_classes` and `enumeration_max_classes`
(libpetri's class limits, passed as they are; a caller's verify option of the
same name wins) and `budget_places` (libpetri's NU-040 budget, passed
only when the names are declared, and not when a transition takes a budget
token and puts down a name it neither took nor mints as a declared mint (a
`mint:` verify leaves out over an error branch or timeout counts as none),
since libpetri reads that name as fresh; a budget place no transition takes is
still passed (it marks no mint); under an `always` or `bounded` environment
it is not passed for claims at rest; libpetri settles a name-blind verdict
itself, NU-050, and since 8.3 tries the name-aware graph once on a budgeted
unknown). With no `environment`, the
inputs come as a session's turns do: `userIn` holds one input, and the next
arrives only after an answer is on `eventOut` and no node run is in flight
(a verification-only `turn:next`; each node transition is split into its
start and a `complete:T:run` deposit, in the shape of libpetri's own
completion step, which VER-004 never splits again; each start holds a
`turn:quiet:T` token of its own, so the runs of different nodes stay
independent for VER-024's partial-order reduction). `deadlock_free` and
`joined_or_dead_lettered` cover two turns by default, other ordinary claims
one, and `k` sets that number. On a net with `match:`, mint transitions,
places that carry a name to a key and libpetri's extended fragment are derived from
`match:`, `relay:` and `mint:` (NU-051); a net that breaks the contract
libpetri's name-aware route rests on declares no names and stays unknown,
with a note. The `env:` places get
at most `k` arrivals (exactly `k` for claims about rest). Safety claims also
let every `turnAbort` and `turnFailed` arrive (the net's own and each mount's
`inst/turnAbort` and `inst/turnFailed`). `initial_marking` keeps this
model, except that it closes each environment place it seeds. An explicit `environment` drops the
turn order and must list every `env:` place. `assume_atomic_firing` on a net
with nodes or stock subnets needs `assume_atomic_nodes: true` as well. The
default `deadlock_free` sinks are `eventOut`, `turnPermit` and each mounted
subnet's unbound `eventOut`, `turnPermit` and `transfer`. Each verdict says
what it assumed (`NetProof.scope`, `notes`; the CLI's `under:` line). The proofs run from `PetriNet.verify(k=...)`, from the CLI
(`adk-libpetri verify FILE [--k N] [--recursive]`; `adk-libpetri check FILE`
validates without Z3), or at load with `on_load: true`, where a claim not
proven fails the load. Set `prove.on_load: false` temporarily for the named net,
then run `adk-libpetri verify` on that file (`--recursive` for a mounted inline
net). For an unmounted inline net, call `verify()` on the loaded child, or
`verify(include_contracts=True)` if it declares a contract.

Python callers cannot set `mint_transitions`, `fragment_mode`, `carrier_places`
or `budget_places` directly. Their values, including when to omit them, come
from the validated blueprint. Solver class limits remain overridable.

Count and sink claims are about the final marking at rest: the count is
across the named places (`waived_by` waives only the lower bound); the
sink claim needs at least one token on its own listed sinks. Unlike
`deadlock_free`, the sink claim can fail on a completely drained marking.
Alignment means at most one distinct name across the places, everywhere
or only at rest. The loader checks every writer and the name field each
reader projects; the verifier only decides alignment by name.

`contract` checks an isolated net with native `verify_open_net()` rather
than adding a turn driver. The default derives one arrival per distinct
consumed input port (excluding runner abort/failure inputs) and expects a
total of one token across output ports at rest. It seeds the blueprint,
checks stranding and requires termination. Explicit `arrive` and `expect`
replace their respective defaults, not ordinary proof options. Python
callers can supply a native `OpenNetContract` with its own marking and
assumptions on nets without `match:`. The binding does not expose the
supplied contract's environment transitions, so their name fields cannot
be validated. YAML contracts and `verify_contract(bp)` support base name
mints but not ν carrier/relay declarations. Mixed `verify` calls require
`include_contracts=True` to retain both native result types without
widening ordinary callers.
The CLI and `on_load` include contracts automatically. Reports retain
native details even when no confirmed sequence can be replayed.

**Soundness.** The proofs are about the net's structure; no action runs.
Colours are abstracted to counts, except the names a `match:` joins, which
the proofs follow from their `mint:` (NU-051). Every xor is a free choice, so
a `node:` transition's route is covered whichever branch the node picks. A
claim proven on the blueprint therefore holds for every value and route the
nodes produce, with one assumption on a net with `match:`: a node that takes
a name puts it, in the same field, into every output that carries one (the
relay contract, NU-051). It is checked at run time for the blueprint's own
nodes and for a mounted child's that the child's own names cover (a run that
breaks it fails as the node's error: `RelayContractError`, or a `NodeError`
on its `error:` branch), and assumed, with a note under the verdict, for any
other mounted relay. `move` and `emit` are
synchronous, so `assume_atomic_firing` is exact for a claim that only needs
them to be atomic (the race permit); a `node:` action is asynchronous, so the
loader refuses the option on a net with nodes unless
`assume_atomic_nodes: true` records that judgement.

**Limits.**

- The verifier is untimed: `timing:` and timeout outputs are proof structure,
  not proved latencies. A `delayed` transition is verified as immediate (the
  same untimed claim, which state-space enumeration can then decide).
- `deadlock_free` and `joined_or_dead_lettered` cover two turns by default;
  other ordinary claims cover one. `--k N` covers N for ordinary claims.
- In the answer-gated model, `place_bound: {place: eventOut, bound: 1}` is
  a per-turn statement for the turns covered (the first only, by default):
  `turn:next` moves the earlier answer away while at run time `eventOut`
  keeps every turn's answer (hence no arc may test it). With `turn.release`,
  `turn:next` consumes the release instead and `eventOut` can accumulate
  answers. The answer-gated model lets the next input arrive once the node
  runs are done, even if other transitions are still enabled, which
  over-approximates the runtime.
- Count, sink and quiescent alignment constrain only the rest of the whole
  modeled run, not earlier turn boundaries or whether it reaches rest.
  Claims about rest omit implicit abort and failure arrivals; safety
  claims allow them at any time.
- Each verdict's scope says how far it reaches ("the first turn only", "the
  first 2 turns only, ..."). Claims over every turn of a session that never
  ends need the verifier to start the next turn only at rest (nothing else
  enabled, nothing in flight): without that, the untimed model lets a
  transition left enabled at the end of a turn fire in the next one, which
  the eager executor never does. adk-libpetri models such a session
  (`turn_spec(session=True)`), behind `SESSION_PROOFS`, off until libpetri
  offers that schedule.
- The loader refuses the setups that would make a claim hold by
  construction: an `arrivals` or `bounded` maximum of 0, an
  `initial_marking` that closes an `env:` place with 0 tokens, an explicit
  `environment` that leaves out an `env:` place, and `k` below 1. It does
  not refuse a net whose turn can never start: every safety claim holds
  there, but `deadlock_free` catches the stranded input on `userIn`.
- The relay contract the ν proofs assume (NU-051: a `node:` that takes a name
  puts it into each name-carrying place it marks, in the same field) is
  checked at run time for the blueprint's own nodes: a run that breaks it
  fails as the node's error (`RelayContractError`, or a `NodeError` on its
  `error:` branch). A mounted child's relay is checked against the child's
  own names; where those do not cover it, it is assumed, with a note.
- A turn ends on `eventOut` only, so a turn that ends elsewhere (a stock
  `llm_agent`'s `transfer`) fails once the net rests, or hangs if a token on
  an `env:` place could still move it; `deadlock_free` over two turns reports
  it.
- A mounted child's own `prove:` does not run with the parent; `verify
  --recursive` runs it on the child alone.
- `k` rewrites only `arrivals` bounds; `bounded` and `always` ignore it.
- Budgets are stated in seeds, as elsewhere: libpetri models a K-token seed
  as one token.

### Deviations from the first design

- **Leading-dot place types.** `type: .agent.Draft` resolves against the
  package of the YAML file being loaded, with ADK's rule (the file's
  directory name). The node finds that file on ADK's loader frames (the
  `abs_path` of `from_config`, or the mapper's for an inline node), and stops
  at an import boundary. A `PetriNet` built in Python has no file and needs
  fully qualified names. Ref cycles are caught the same way, before ADK would
  recurse.
- **The invocation stays open until in-flight node runs finish.** The answer
  event is yielded as soon as it exists, but the invocation waits for every
  node run the turn started (a race's loser runs inside it). Without that, a
  loser's ADK node run on an ended invocation never returned and hung the
  runner's drain. A node failure after the answer does not fail the turn. A
  run is finished once the egress tap has seen its firing end, its deposit
  made; an untimed node transition that deposit enables starts in the
  executor's same pass, so the turn takes a snapshot and stays open while
  the marking enables one (a chained tail runs in the turn). A node
  transition that fires with no turn open (a seeded one, a timed one after
  the answer) keeps its tokens in flight and runs in the next turn's
  invocation; if the session's net closes first, it fails. Turns of one
  session are served one at a time.
- **No interrupts.** A node that requests input (`RequestInput`, tool
  confirmation) takes the `error` branch or fails the turn, and
  `ctx.resume_inputs` raise `NetRunError`. `PetriNet` sets
  `rerun_on_resume=True` only because ADK requires it to schedule child
  nodes dynamically.

## Consequences

- An agent or a person can write a net in the same file format as the rest
  of an ADK app, served by `adk web` and `adk run`, and check it before it
  runs. Errors name the YAML key path (`transitions.Race_Commit.out.xor[1]`)
  and a fix.
- Node runs share the invocation's branch, as sequential `Workflow` nodes do,
  so two concurrent `LlmAgent` nodes in one net see each other's events. A
  per-transition sub-branch option may be needed.
- **Resolved in libpetri-py 7.3.1 (the floor then moved to 8.0): timeout
  outputs did not run.** Through 7.3.0, a timeout output put down a unit
  `()` token, which `MarkingView` could not decode ("Expected python.object
  token, found ()"). `tests/net/test_timeout_marking.py` pins the fix.

## Next steps

- A Java loader for the same format: the YAML normalises to the fixture IR
  that both ports already golden-check, so it can follow.
- The remaining stock subnets as `stock:` blocks (`persist_state`,
  `transfer_router`, the streaming pair).
- Exporting a compiled workflow (`from_workflow`) to blueprint YAML, so a
  compiled `Workflow` can be read and edited as a net.
