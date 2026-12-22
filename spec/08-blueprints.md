# Net blueprints (NET)

`agent_class: adk_libpetri.net.PetriNet` writes a net in ADK's YAML agent
config; ADK's loader builds it and the node serves it under the stock
`Runner` ([ADR 0008](../docs/adr/0008-petri-net-blueprints.md)).

The requirements describe Python. Java's `org.libpetri.adk.net.PetriNet`
(experimental) reads part of the same format and refuses the rest by name;
[ADR 0015](../docs/adr/0015-java-blueprints.md) lists both and where Java
differs. `fixtures/blueprints/` holds the net and the verdicts both ports'
files must give.

- **NET-001** A blueprint loads through ADK's own loader (`from_config`, so
  `adk web` and `adk run`) and through `PetriNet.from_config`. `nodes:` is a
  `list[EdgeItem]` field, so ADK resolves its refs (`.agent.fn`, `x.yaml`,
  inline nodes) relative to the YAML file; transitions name nodes by node
  name.
- **NET-002** Every arc, output and timing form parses to the matching
  `NetSpec` element: `in` (`one`, `exactly`, `at_least`, `all`), `read`,
  `inhibit`, `reset`, `priority`; `out` as a place, `and`, `xor`,
  route-labelled `xor` and `timeout`; `timing` as `delayed`, `deadline`,
  `exact` and `window`; `match` and `relay` as the transition's `Match`, each
  place keyed by a `str` field path or by its `str` token (`self`).
- **NET-003** A place's type is an alias, a dotted name, or a leading-dot name
  relative to the YAML file's package; a place with no type is a unit place.
  Catalog places may be used undeclared with their catalog types; any other
  undeclared place is an error. `seed:` seeds the session's net, and a
  `turnPermit` place is seeded with one token.
- **NET-004** A blueprint normalises to one flat `NetSpec`: a YAML twin of a
  hand-written net has the same `spec.fingerprint()`.
- **NET-005** Actions: `move` (the default) forwards the one coloured value to
  the coloured outputs and signals the unit ones; `emit` turns it into an
  `Event`; `node:` runs the ADK node inside the turn's invocation, its route
  picking a labelled xor branch (`default` the fallback). An xor with more
  than one choosable branch and no node is rejected. `mint:` writes one
  `fresh_name()` per firing into each listed output place or `str` field
  after the action. On a `match:`, a `self`-keyed `str` input of one token is
  left out of the action's value when another matched input carries the name
  (in a field, or as the tokens of a `count:` of two or more, an `at_least:`
  or an `all:` input); when every matched input is a one-token `self` input,
  the first of them in `in:` stays and the rest are left out.
- **NET-006** A failing node takes its transition's `error` branch with a
  `NodeError` token; with no `error` branch the turn fails as a failing node
  fails a `Workflow`: ADK's error event is recorded and `run_async` raises the
  node's exception.
- **NET-007** The turn: the input is injected on `userIn`; the first
  non-partial `eventOut` token ends the turn, an `Event` yielded as the node's
  event and any other value becoming its output. A net at rest without an
  answer fails the turn (`NetRunError`), unless an `env:` place other than
  `userIn` that a transition takes or reads could still move it, or the turn
  is already released. The invocation stays open
  until the turn's in-flight node runs finish. A session's net serves one turn
  at a time; a node transition that fires with no turn open runs in the next
  turn's invocation. A `str` input becomes a user `Content` on a
  `Content`-typed `userIn`; any other mismatch with `userIn`'s type is a
  `NetRunError`. A node's output must be of each coloured place's type; on an
  `Event` place it becomes an `Event`. Interrupts are not supported.
- **NET-008** Every load error is a `BlueprintError` naming the YAML key path,
  the file and a fix; an unknown top-level key gets a did-you-mean hint. A
  bare `nodes:` entry, a key named `args` at any depth and an arc that tests
  `eventOut` are load errors, as is a seed on it; `adk-libpetri check` prints a pydantic error as
  one line per field.
- **NET-009** `subnets:` mounts a child blueprint (`net:`) or a stock subnet
  (`stock:` `llm_agent`, `llm_step`, `tool_dispatch`, `router`, configured
  from an ADK `LlmAgent` named in `from:`). Bound ports fuse with parent
  places of the same type; every other child place and transition is
  prefixed `inst/`, so a blueprint mounts twice; seeds, env places and
  actions carry over under the prefix. Each mount keeps its own
  `inst/turnAbort` (a bind to `turnAbort` means the same; bound to another
  place, it is that place), and the runner signals every abort place on an
  abort or failure. In a net that puts down `turnAbort` itself (its own
  transition, or a mounted child's out-port bound to it) or declares a port
  on it, a mount's `turnAbort` left unbound or bound to it, port or not, is
  the net's `turnAbort`, and so is every abort place nested in a mount
  (1.0's wiring). Binding a `turnFailed` port is a load error: the runner
  signals `inst/turnFailed` for the instance's own failures. A mounted
  `llm_agent` is fingerprint-equal to `llm_agent.DEF` under its prefix.
  Session runners are keyed by node name and net digest; a node's own
  registry closes a session idle for 15 minutes once its net rests as it
  started, and its runners when the node is collected.
- **NET-010** An unknown port, an unbound in-port, a type conflict across a
  binding and a ref cycle are load errors; a cycle error names its chain.
- **NET-011** `prove:` runs one `verify()` per ordinary claim (`deadlock_free`,
  `place_bound`, `unreachable`, `mutual_exclusion`, `joined_or_dead_lettered`,
  `quiescent_count`, `terminates_at_sink`, `name_aligned`,
  `quiescent_name_aligned`) on the composed net, with shared options and
  per-claim options laid over them. The caller's verify options apply to
  ordinary claims and win over the blueprint's own `nu_max_classes` and
  `enumeration_max_classes` (a caller's
  `None` keeps the blueprint's), which go to libpetri as they are. `verify(k=N)`
  replaces the `arrivals` bounds and the number of turns; `k` below 1 is a
  `ValueError`, and a `priority_semantics` verify option other than the
  default a `TypeError`. The caller cannot supply `mint_transitions`,
  `fragment_mode`, `carrier_places` or `budget_places`: only the validated
  blueprint determines those inputs to libpetri.
  With no `environment` the inputs come turn by turn (the next after an answer
  and the turn's node runs, or after `turn.release` when set): the first two
  turns for `deadlock_free` and `joined_or_dead_lettered`, the first for
  other ordinary claims. `deadlock_free` needs an answer (and the release, when
  set) of its own from every one of these turns; an `environment` or a seeded
  `userIn` replaces the turn order, and this check with it. The ordered-turn proof refuses to reuse an authored
  name for its generated bookkeeping. Each verdict states its scope. Every
  `env:` place, and for a safety claim
  every `turnAbort` and `turnFailed` (the net's own and each mount's
  `inst/turnAbort` and `inst/turnFailed`), arrives; the claims about the net
  at rest leave them out.
  Load errors refuse the setups that would make a claim hold by
  construction (an explicit `environment` that leaves out an `env:` place,
  an `arrivals` or `bounded` maximum of 0, an `initial_marking` that closes
  an `env:` place with 0 tokens) and one that would not hold at run time
  (`assume_atomic_firing` on a net with nodes without `assume_atomic_nodes`).
  A net whose turn can never start is not refused: its safety claims hold,
  and `deadlock_free` catches it.
  A `node:` that takes a name and relays it (NU-051) is checked at run time
  when the net's names are declared:
  an output that does not hold the name its input held, in the same field,
  fails as the node's error (`RelayContractError`, or a `NodeError` on its
  `error:` branch). A mounted child's relay is checked against the child's
  own names; where those do not cover it, it is assumed, and its note says
  so. `budget_places` is passed to libpetri
  only on a net with `match:` whose names are declared, and only when every
  transition with an input arc on a budget place that puts down a name
  without taking one is a declared mint. Under an `always` or `bounded`
  environment it is not passed for claims about rest, with a note.
  A budget place no transition takes is still passed, with a note.
  A budgeted proven or violated is kept as
  libpetri returns it (libpetri's NU-050 settles a name-blind one), and so is
  a budgeted unknown (since libpetri 8.3 it tries the name-aware graph once
  itself). `on_load: true` fails the load on a claim not proven and tells the
  author to disable the gate temporarily to inspect the verdict. Without the
  gate a violated claim is reported as violated, not as a load error.
  `quiescent_count` constrains the total on its listed places at rest;
  `max: inf` is unbounded and a token on a `waived_by` place waives only the
  minimum. `terminates_at_sink` uses only its own sinks and requires one
  of them to be marked at rest. Name alignment requires at most one
  distinct name across places: at every marking for `name_aligned`, at
  rest for `quiescent_name_aligned`. The loader checks fields and name
  writers, and alignment is decided only on the name-aware route. Count,
  sink and quiescent alignment constrain the final rest of the modeled
  run, not intermediate boundaries or whether the run ever rests.
  `contract` runs one `verify_open_net()` on the raw net, without turn
  ordering or implicit arrivals. The default uses the blueprint's seeds,
  one arrival per consumed in-port place (excluding abort and failure
  inputs), and one token in total across the out-port places at rest.
  Explicit `arrive` and `expect` replace their own sides. Contracts also
  check stranding and termination; ordinary options and `k` do not change
  them. Contract-only proofs reject ordinary verifier keywords. The
  standalone `verify_contract` also accepts a native contract with its own
  assumptions on nets without `match:`. On `match:` nets, name projections
  must be checked and supplied native contracts do not expose their
  environment's joins. `verify_blueprint` and `PetriNet.verify` need
  `include_contracts=True` when any claim is a contract; `on_load` opts in.
- **NET-012** The CLI: `adk-libpetri check FILE` validates and builds a
  blueprint without a solver unless `on_load` requests one;
  `adk-libpetri verify FILE [--k N] [--recursive]`
  prints each claim's verdict in declaration order, exits nonzero on a
  violated or unknown claim, and with `--recursive` also checks each
  mounted child's own `prove:`. Both take a `PetriWorkflow` YAML too
  (`check` compiles it, `verify` runs `verify_workflow`). Every `--json`
  payload carries `"format": 1`. `verify` adds `count_range` and `waived_by`
  only for `quiescent_count` (`null` max means infinity), and `contract`
  only for a contract claim (native route, graph status and all violations).
  `contract.witness` indexes the first confirmed ordered violation, or is
  `null`; a contract claim's `fires` and `markings` are empty without that
  witness. See [CLI proof reports](../python/README.md#proof-reports).
  `--version` prints the adk-libpetri, google-adk and libpetri versions.
- **NET-013** `adk_libpetri/net/schema.json` is a JSON Schema for the format,
  and every sample blueprint validates against it. `AUTHORING.md` is
  packaged with the library.
- **NET-014** The YAML twins of Patterns A, B and C have their Python nets'
  fingerprints, the same runtime behaviour (winner, latency bound, discards)
  and the same proofs, stated in `prove:`.
- **NET-015** `blueprint_version` is optional and defaults to 1, the only
  format version; any other value is a `BlueprintError` at load naming the
  supported version.
