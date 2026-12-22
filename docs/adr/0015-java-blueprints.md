# ADR 0015: Petri-net blueprints in Java

- **Status:** Accepted (slice 1: the speculative race, end to end)
- **Date:** 2026-12-22
- **Scope:** Java, unreleased, `@Experimental`, on google-adk 2.0.0 and
  libpetri 11.1.0. Adds the package `net/` (`PetriNet`, `NetProof`,
  `BlueprintException`) and hooks in `runner/NetNodeBase` for a turn that
  answers before its work is done. Python's blueprints are unchanged.

## Context

A net can be written in Python's agent config
([ADR 0008](0008-petri-net-blueprints.md)): one YAML file with the net, the
code its transitions run and the claims it is proved by. Java had only nets
built in code and nets compiled from an ADK `Workflow`
([ADR 0014](0014-java-node-architecture.md)).

## Decision

1. **One file per net, in Python's format.** Same keys, defaults and error
   style. Only the names in it are Java's: `agent_class:
   org.libpetri.adk.net.PetriNet`, nodes (`.Race.fast`) and place types
   (`.Race.BranchResult`). A neutral net file with a second file per language
   was considered and turned down: the net and the code it runs are read
   together.
2. **Names.** `.Class.member` is a public static member of a class in the
   package of the file's directory on the classpath, as a leading dot means the
   file's package in Python. A static method becomes a `FunctionNode` of its
   name; a static field holds one. A name in ADK's `ComponentRegistry` works
   too. A file outside the classpath writes full names. An inherited member counts
   if the class that declares it is public.
3. **Our own loader.** ADK Java's `ConfigAgentUtils.fromConfig` builds only
   `BaseAgent`s and drops the keys of a class it does not know. A net is a
   `BaseNode`, so `PetriNet.builder(Class, String)` reads the file. ADK's web
   server does not find a net by its YAML file; give it the built node. The YAML
   is read by SnakeYAML's safe loader, which reads aliases, merge keys and
   scalars as Python's does, and refuses a second
   document. It also refuses a repeated key, where Python keeps the last.
4. **What is not read is refused.** A key of the format that Java does not read
   yet is a load error that names it, so a file never runs as another net than
   the one it describes. See the table.
5. **The answer leaves first.** The first token on `eventOut` is sent as the
   output of a child node named after its transition. The turn then lasts until
   the net is at rest, because a race's losing runs are child runs of it. ADK
   cancels child runs when their node ends. A later token on `eventOut` in the
   same turn is not sent; `place_bound: {place: eventOut, bound: 1}` proves
   there is none. A net at rest without an answer fails the turn. (Python's
   turn waits on.)
6. **Failure and disposal.** A transition that fails discards the session's
   net, and the next turn starts on a new one. Before the answer the turn fails
   with the node's own error; after it the turn keeps its answer and still lasts
   until the other runs end. An input the net cannot take fails the turn and
   leaves the net as it was. A node that asks for the user's input fails the
   turn even after the answer: ADK has then marked the net's node as waiting,
   and a workflow around it would stall. A disposed
   turn's runs are cancelled by ADK, which fails their transitions, so it ends
   the same way. `turnAbort`, which lets the net clean up and live on, comes in
   a later slice.
7. **Claims are checked on the net that runs**, one libpetri `verify()` each.
   Inputs come as in Python: as many as `initial_marking` puts on `userIn`, or as
   `environment` lets arrive, or else turn by turn, each after the previous
   answer (`TurnOrder`, Python's `turn_spec`): two turns for `deadlock_free`, the
   first for `place_bound`. One difference: in Java the last turn too must have
   its answer on `eventOut`. Python excuses it with an earlier turn's answer, so it
   proves a net whose second turn gets none. A session keeps its net, so a claim about one turn
   does not cover what that turn leaves for the next: the race file proves both.
   `PetriNetRaceTest` removes each arc of the race in turn and requires a
   verdict to change, of the file's claims or of the probe claims the test adds.
8. **One fixture, two ports.** `spec/fixtures/blueprints/race.json` holds the
   net, the same net turn by turn, and the verdicts. Each port loads its own race file through its public
   calls and must give exactly that. libpetri's own net is the structure
   compared, so there is no separate net description in Java.

## What Java reads

| | Read | Refused by name for now |
|---|---|---|
| File | `name`, `description`, `blueprint_version`, `nodes`, `places`, `transitions`, `prove` | `env`, `ports`, `subnets`, `turn`, `rerun_on_resume`, `wait_for_output`, `retry_config`, `timeout`, the schemas, ADK's `<field>_code` form |
| Nodes | function nodes | agents, inline nodes, nodes from a YAML file |
| Places | unit places, `str`, `object`, `Content`, `Event`, a Java class; `userIn`, `eventOut` | `seed`, numbers, `bool`, `dict`, `list`, the other catalog places, `turnFailed`, another type for `userIn` or `eventOut` |
| Transitions | `in`, `out` (a place or `and`), `read`, `inhibit`, `reset`, `priority`, `node`, `action` | `count`, `at_least`, `all`, `xor`, `timeout`, `timing`, `match`, `relay`, `mint` |
| Claims | `deadlock_free`, `place_bound` | the other kinds, `on_load` |
| `verify` arguments | none | Python's `k` and verifier keywords |
| Claim options | `initial_marking`, `environment` (`arrivals`, for `userIn`), `sinks`, `sinks_when`, `assume_atomic_firing`, `assume_atomic_nodes` | `always`, `bounded`, `budget_places`, the two class limits |

## Consequences

- A Python file needs its `agent_class` and its code names changed to run in
  Java, and nothing else, as long as it uses the left column. Java also refuses
  a net that never takes `userIn` or never marks `eventOut`, and a `name` with
  other characters than ASCII letters, digits and `_`.
- A new key is read in one place, `BlueprintParser`, and moves from its
  refused list to its read list. `BlueprintParserTest` has a case per refused key.
- `NetNodeBase` has two kinds of turn. `PetriWorkflow` keeps the default, where
  the end marker is the turn's last work. A blueprint's turn is watched until
  rest by a virtual thread that asks for a snapshot at most every 250 ms before
  the answer and every 20 ms after it.

## Later slices

xor and routes; timing; seeds; `env`; ports and subnets; `turnAbort` and turn
release; `match`, `mint` and `relay`; the remaining claims and contracts;
agents as nodes; a CLI; the dev-UI graph.
