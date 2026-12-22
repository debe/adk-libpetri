# Authoring net blueprints

A guide for an agent (or a person) writing a Petri net as an ADK YAML file,
`agent_class: adk_libpetri.net.PetriNet`. `adk web` and `adk run` load it like
any `root_agent.yaml`. The JSON Schema next to this file
(`adk-libpetri schema`) gives the exact shape. For completion in an editor
with the YAML language server, start the file with
`# yaml-language-server: $schema=<url or path>`: the schema's `$id` (the
`main` branch's copy on raw.githubusercontent.com), or a local copy from
`adk-libpetri schema > petri-net.schema.json` that matches the installed
release.

## The loop

1. Write the YAML, starting from a motif below.
2. `adk-libpetri check FILE`. It loads the file through ADK's loader, builds
   the net and prints `OK ...`, or one `ERROR <file>: <key path>: <message>.
   Fix: <hint>` line. Fix the key the path names, then run it again.
3. `adk-libpetri verify FILE`. It proves each `prove:` claim and prints one
   `PROVEN`, `VIOLATED` or `UNKNOWN` line per claim, then an `under:` line
   naming the run the claim covers (`the first turn only`, `the first 2
   turns only, ...`). With aborts arriving, a turn after an aborted (or
   failed) one is not modelled (`no turn after an aborted one`): the model's
   next input follows an answer. With a release place the next input follows
   the release, also of a turn aborted after it. A violated claim also prints its counterexample: the
   transitions that fire, in order, and the marking after each step.
4. Fix from the counterexample: find the step where the bad marking appears.
   That transition's arcs are the bug. Re-run `verify`. Exit code 0 means
   every claim is proven.

`adk-libpetri skill` prints this loop as a coding-agent skill (`SKILL.md`).
`adk-libpetri guide SECTION` prints one section of this guide (`guide
quorum`). Under `adk-libpetri web`, ADK's graph panel draws the net.
`check --json` and `verify --json` print the results as data.

`verify --k 3` checks every claim over three turns instead of the default
(one turn for a safety claim, two for `deadlock_free` and
`joined_or_dead_lettered`). `verify --recursive` also proves each mounted
child blueprint's own `prove:` on the child alone. `check` needs no Z3.
`verify` needs the `z3` binary for claims that state-space enumeration
cannot close.

## The format

- **`nodes:`** lists the ADK nodes the transitions run. Write each entry as
  a list: `- [helper.yaml]`, `- [.agent.my_fn]` (a function in
  `agent.py` next to the YAML, named `my_fn`), `- [.agent.a, .agent.b]`,
  or an inline `- [{agent_class: LlmAgent, name: helper, ...}]`. A bare
  entry (`- x.yaml`, `- {agent_class: ...}`) is a load error.
  - A leading dot means the YAML file's own directory name as a package
    (ADK's rule). It works for a file directly inside the agent's folder,
    which `adk web` imports. A YAML one directory deeper needs fully
    qualified refs (`my_app.sub.agent.fn`); so does a place type there.
  - ADK resolves `x.yaml` relative to the file and refuses `../x.yaml`: a
    parent can mount children in its directory or below it, not a sibling
    package's file.
- **`places:`** maps a name to `{type: T, seed: S}`.
  - With no type, the place is a unit place (black tokens), written `{}`.
  - T is an alias (`str`, `int`, `float`, `bool`, `dict`, `list`, `object`,
    `Content`, `Event`, `NodeError`, ...), a dotted name, or `.agent.MyType`.
  - `seed` is a count for a unit place, or a list of values for a coloured
    one.
  - `userIn` (Content) and `eventOut` (Event) need no declaration. Nor do
    the other catalog places (`turnPermit`, `turnAbort`, `llmRequest`, ...).
- **`transitions:`** maps a name (`Net_Verb`, no `/`) to arcs, timing and
  one action.
  - `in`: `p`, `{place: p, count: n}`, `{place: p, at_least: n}` or
    `{place: p, all: true}`.
  - `out`: `p`, `{and: [...]}`, `{xor: {label: out, ...}}` or `{xor: [p, q]}`.
  - `read: [p]` needs a token on p and leaves it there. `inhibit: [p]` is
    enabled only while p is empty. `reset: [p]` empties p when the
    transition fires.
  - `priority: n` decides which fires first among transitions enabled at
    the same time. The motifs use +10 for commits and -10 for discards.
  - `timing`: `{delayed: ms}`, `{deadline: ms}`, `{exact: ms}` or
    `{window: [a, b]}`.
  - `match: {p: field, q: self}` fires only on tokens that hold the same
    name: the `field` of p's token (a dotted path to a `str` or
    `str | None` field of a dataclass or pydantic model; a step on the
    path may be `| None` too) and q's token itself (`self`, a `str`
    place). It keys two or more `in` places, never a read. A token whose
    path reaches a `None` has no name and joins nothing. See the late-work
    motif.
  - `relay: {r: field}` says the join puts its name on output r, in that
    field; a firing that does not fails. It needs a `match:`. `verify`
    follows a name past a join only through its `relay:`, so relay the name
    on any output that reaches a later join's key.
  - `mint: [p, q.field]` puts one fresh name per firing on its output
    places: as p's token itself (a `str` place), or into q's token's field
    (a `str` field). Mint in the net, where a turn starts: `verify` cannot
    assume a name from an `env:` place is fresh, so libpetri decides no
    claim on the net by name (**Budgets** under `prove:` says what
    `budget_places:` decides there).
- **`env: [p]`** adds environment places: an approval, a webhook, a
  sensor. Fill one with `PetriNet.inject(session, place, value)` while a
  turn runs. A turn blocks until `eventOut`, so the value comes from another
  task. `adk web` and `adk run` cannot fill an env place. `userIn` is always
  an environment place.
- **`ports:`**, **`subnets:`** and **`prove:`** are covered below.
- **`blueprint_version: 1`** is optional. 1 is the only format version;
  another value is a load error naming the version this release reads.

Unknown keys, unknown places and unknown nodes are load errors with a
did-you-mean hint. No key may be named `args` at any depth (no place,
transition, port, subnet or route label): `adk web` refuses the file.

## The turn

- The invocation's input goes onto `userIn`: the node input, else the
  user's message (a `Content`). A `str` input becomes a user `Content`
  when `userIn` takes one; any other input must be of `userIn`'s type
  (declare `userIn: {type: str}` for a net inside a `Workflow`).
- The first token on `eventOut` ends the turn. An `Event` token is yielded
  as the node's event. Any other value (declare `eventOut: {type: int}`)
  becomes the node's output. A turn ends on `eventOut` only: a net that can
  end a turn elsewhere (a stock `llm_agent`'s `transfer`) must answer it
  too, or the turn fails.
- A net that comes to rest without an answer fails the turn with a
  `NetRunError` and signals `turnAbort`, as an abort does (below). Two nets
  wait instead: one with a transition that takes or reads an `env:` place other
  than `userIn` (a token may still come), and one whose turn is already
  released (`turn:` below: the next input may bring the answer).
- After the answer, the invocation stays open until every node run started
  this turn has finished. A race's loser still completes.
- Without `turn:` (below), a session's net serves one turn at a time; a
  second invocation of the session waits.
- An invocation that is aborted or cancelled (ADK's stop button, a client
  gone) aborts its turn: the runner signals `turnAbort` and each mount's own
  `inst/turnAbort`, cancels the turn's node runs, and the session keeps
  serving. A transition failure fails the turn and signals the same, then
  `turnFailed` for the part that failed.
- A node transition that fires between turns (a seeded one, a timed one
  after the answer) keeps its tokens and runs in the next turn's
  invocation.
- A session's net lives across turns: a token left on a place is still
  there next turn (`eventOut` aside: the runner consumes each answer once it
  is sent, and the proofs check the net without that drain). Reset per-turn
  places in the transition that starts the turn. No transition may consume,
  read or inhibit `eventOut`, and it cannot be seeded: mark a place of your
  own next to it.
- `turn: {release: turnReleased}` names a unit place that marks where the
  turn's admission ends (ADR 0010). When a token lands on it during a turn,
  the turn yields an event with `custom_metadata: {adk_libpetri: released}`,
  and the next invocation of the session may start while this turn's tail
  still runs. Answers go to the turns in order; put an id in the token if
  a turn's tail can answer after the next turn's. No transition may
  consume, read, inhibit or reset that place. The proofs then let the next
  input arrive after the release.
- Prove `place_bound: {place: eventOut, bound: 1}`: a turn answers once, in
  the turns the proof covers (the first only, by default; the verdict's
  `under:` line names them).
- A session's net lives until its registry closes it. A net built by ADK's
  loader keeps its own registry: it closes a session no turn has used for 15
  minutes once its net rests at the marking it started from (a net that
  holds state is kept, with one warning), and every runner when the node is
  collected (an agent reloaded by `adk web`). Pass a registry to
  `PetriNet.from_config` or `serve_on` to choose (`idle_timeout`, a
  checkpoint store), or close sessions from a session-end hook.

## Actions

Each transition has at most one action.

- **No action (move).** Consumes its inputs. If an output is coloured, the
  transition must consume exactly one token of exactly one coloured place,
  of a type the outputs accept. That value goes to every coloured output.
  Unit outputs get a black token. A coloured input with no coloured output
  is dropped, which is how a discard is written.
- **`action: emit`.** Like move, but the value becomes an `Event` first. A
  `str` becomes model text and `Content` becomes content, each also the
  event's `output`; anything else becomes `Event(output=value)`. Write it
  on the transition that puts the answer on `eventOut`.
- **`node: name`.** Runs the ADK node inside the turn's invocation.
  - Its input is the coloured values the transition consumes or reads. One
    value is passed as itself, several as `{place: value}`, and a
    `count`/`at_least`/`all` arc as a list.
  - Its output goes on every coloured place of the chosen branch, and must
    be of the place's type. On an `Event` place (`eventOut`) it becomes an
    `Event` as `emit` makes it, so a node can answer the turn at once. A
    node that returns a `types.Content` gives no output (ADK hands on its
    content only): return `Event(output=content)`.
  - On an xor, the node's route picks the branch: return
    `Event(output=v, actions=EventActions(route="label"))`. `default`
    catches any other route. In a plain list `{xor: [p, q]}` each branch
    that is one place is routed by its place name; prefer labels.
  - If the node fails, the `error` branch is taken with a `NodeError`
    token. Declare its coloured places `type: NodeError`. With no `error`
    branch, the turn fails as a Workflow node fails.
- **`mint:`** goes with any action, or none. It writes the firing's fresh
  name after the action, into each listed place and field the firing marks
  (on an xor, only those on the branch the node takes). A node never sees
  the name: it is written into the node's output on the way out. A node
  that takes a name must copy it into each token it puts down that carries
  the name on to a key, in the same field (the late-work motif's `ask`
  keeps `turn`). `verify` follows a name by its field, so a name copied
  into another field is lost and every claim is unknown.
- **On a `match:`**, a `self`-keyed `str` input of one token holds only the
  name, so it is left out of the action's value when another matched input
  carries the name (in a field, or as the tokens of a `count:` of two or
  more, an `at_least:` or an `all:` input). That is why `action: emit` on a
  join emits the other token. When every matched input is a one-token
  `self` input, the first of them in `in:` stays and the rest are left out.
- A transition takes `node:` or `action:`, not both. To emit a node's
  output, put it on a place and add `{in: [p], out: eventOut, action: emit}`.
- An xor with no node is an error, because nothing would choose the branch.

## Motifs

Every block below is a complete file, checked and proven by the test
suite. The `.agent.*` refs are functions in `agent.py` next to the YAML.

### Permit race: the first result wins, once

The start puts one permit down. A commit consumes it, so a second commit
cannot fire. The inhibitor on `won` is not what makes the race safe.
`inhibit: [won]` on the runs cancels the loser if it has not started yet.
The discards drain a late result.

```yaml
# file: race.yaml
agent_class: adk_libpetri.net.PetriNet
name: race
nodes:
  - [.agent.fast, .agent.slow]
places:
  goA: {}
  goB: {}
  doneA: {type: str}
  doneB: {type: str}
  permit: {}
  won: {}
  late: {type: str}
transitions:
  Race_Start:
    in: [userIn]
    out: {and: [goA, goB, permit]}
    reset: [permit, won, goA, goB, doneA, doneB, late]
  Race_RunA: {in: [goA], out: doneA, inhibit: [won], node: fast}
  Race_RunB: {in: [goB], out: doneB, inhibit: [won], node: slow}
  Race_CommitA: {in: [doneA, permit], out: {and: [eventOut, won]}, priority: 10, action: emit}
  Race_CommitB: {in: [doneB, permit], out: {and: [eventOut, won]}, priority: 10, action: emit}
  Race_DiscardA: {in: [doneA], out: late, read: [won], priority: -10}
  Race_DiscardB: {in: [doneB], out: late, read: [won], priority: -10}
prove:
  options:
    sinks: [eventOut, won, late]
    sinks_when: {won: [goA, goB]}
  claims:
    - deadlock_free
    - place_bound: {place: won, bound: 1}
      label: one winner
    - place_bound: {place: eventOut, bound: 1}
```

Writing the commits as `inhibit: [won]` with no permit looks equivalent,
but it is not. Two results that are ready at the same time both commit,
and `verify` prints that firing sequence.

### Quorum: answer at exactly k of n

`count: 2` puts k in the arc. The tally fires once two votes are there and
gets them as a list. The `met` place stops a second tally, and late votes
drain to `late`.

```yaml
# file: quorum.yaml
agent_class: adk_libpetri.net.PetriNet
name: quorum
nodes:
  - [.agent.voter_a, .agent.voter_b, .agent.voter_c]
  - [.agent.tally]
places:
  question: {type: Content}
  go1: {}
  go2: {}
  go3: {}
  vote: {type: str}
  verdict: {type: str}
  met: {}
  late: {type: str}
transitions:
  Quorum_Start:
    in: [userIn]
    out: {and: [question, go1, go2, go3]}
    reset: [question, go1, go2, go3, vote, met, late]
  Quorum_Vote1: {in: [go1], read: [question], out: vote, node: voter_a}
  Quorum_Vote2: {in: [go2], read: [question], out: vote, node: voter_b}
  Quorum_Vote3: {in: [go3], read: [question], out: vote, node: voter_c}
  Quorum_Tally:
    in: [{place: vote, count: 2}]
    out: {and: [verdict, met]}
    inhibit: [met]
    priority: 10
    node: tally
  Quorum_Answer: {in: [verdict], out: eventOut, action: emit}
  Quorum_Late: {in: [vote], out: late, read: [met], priority: -10}
prove:
  options:
    sinks: [eventOut, met, late, vote, question]
  claims:
    - deadlock_free
    - place_bound: {place: met, bound: 1}
    - place_bound: {place: eventOut, bound: 1}
```

### Budget: retry, then an inhibitor fallback

`budget` holds the retries left. A retry consumes one. Once it is empty,
the inhibitor enables the fallback. The question sits on a read arc, so
each attempt sees it again. Here the start refills one retry per turn. For
a budget per session, give the place `seed: 3` and leave it out of the
start.

```yaml
# file: retry.yaml
agent_class: adk_libpetri.net.PetriNet
name: retry
nodes:
  - [.agent.flaky, .agent.apologise]
places:
  question: {type: Content}
  attempt: {}
  budget: {}
  answer: {type: str}
  failed: {type: NodeError}
transitions:
  Retry_Start:
    in: [userIn]
    out: {and: [question, attempt, budget]}
    reset: [question, budget, failed]
  Retry_Try:
    in: [attempt]
    read: [question]
    out: {xor: {ok: answer, error: failed}}
    node: flaky
  Retry_Again: {in: [failed, budget], out: attempt}
  Retry_GiveUp:
    in: [failed]
    inhibit: [budget]
    out: answer
    priority: -10
    node: apologise
  Retry_Answer: {in: [answer], out: eventOut, action: emit}
prove:
  options:
    sinks: [eventOut, question, budget]
  claims:
    - deadlock_free
    - place_bound: {place: eventOut, bound: 1}
    - place_bound: {place: budget, bound: 1}
```

### Optimistic commit: a cheap answer, validated, else the slow one

The validator node routes `passed` or `failed`. It returns
`Event(output=draft, route="passed")`. The xor makes the two verdicts
exclusive. The slow path commits only on `failed`, and is discarded once
something committed.

```yaml
# file: optimistic.yaml
agent_class: adk_libpetri.net.PetriNet
name: optimistic
nodes:
  - [.agent.cheap, .agent.slow, .agent.validate]
places:
  question: {type: Content}
  goCheap: {}
  goSlow: {}
  cheapDone: {type: str}
  slowDone: {type: str}
  draft: {type: str}
  passed: {}
  failed: {}
  committed: {}
  late: {type: str}
transitions:
  Opt_Start:
    in: [userIn]
    out: {and: [question, goCheap, goSlow]}
    reset: [question, goCheap, goSlow, cheapDone, slowDone, draft, passed, failed, committed, late]
  Opt_RunCheap: {in: [goCheap], read: [question], out: cheapDone, node: cheap}
  Opt_RunSlow: {in: [goSlow], read: [question], out: slowDone, inhibit: [committed], node: slow}
  Opt_Validate:
    in: [cheapDone]
    out: {xor: {passed: {and: [passed, draft]}, failed: failed}}
    node: validate
  Opt_CommitCheap:
    in: [passed, draft]
    out: {and: [eventOut, committed]}
    inhibit: [committed]
    priority: 10
    action: emit
  Opt_CommitSlow:
    in: [slowDone]
    read: [failed]
    out: {and: [eventOut, committed]}
    inhibit: [committed]
    priority: 10
    action: emit
  Opt_DiscardSlow: {in: [slowDone], out: late, read: [committed], priority: -10}
prove:
  options:
    sinks: [eventOut, committed, late, failed, question]
    sinks_when: {committed: [goSlow]}
  claims:
    - deadlock_free
    - place_bound: {place: committed, bound: 1}
    - mutual_exclusion: [passed, failed]
```

### Timed escalation: no answer in time, then a fallback

`waiting` is the clock. The reply consumes it, and so does the delayed
escalation, which can fire only once `waiting` has been marked for 5000 ms.
Exactly one of them wins. A reply that comes after the escalation drains
to `late`. The proofs are untimed: `inhibit: [asked]` says what the clock
already ensures, that the specialist was asked before the escalation, so a
proof over two turns does not see an ask from the first turn answer the
second.

```yaml
# file: escalate.yaml
agent_class: adk_libpetri.net.PetriNet
name: escalate
nodes:
  - [.agent.specialist, .agent.canned_reply]
places:
  asked: {type: Content}
  waiting: {}
  reply: {type: str}
  due: {}
  fallback: {type: str}
  escalated: {}
  late: {type: str}
transitions:
  Esc_Start:
    in: [userIn]
    out: {and: [asked, waiting]}
    reset: [asked, waiting, reply, due, fallback, escalated, late]
  Esc_Ask: {in: [asked], out: reply, node: specialist}
  Esc_Reply: {in: [reply, waiting], out: eventOut, priority: 10, action: emit}
  Esc_Escalate:
    in: [waiting]
    inhibit: [asked]
    out: {and: [due, escalated]}
    timing: {delayed: 5000}
  Esc_Fallback: {in: [due], out: fallback, node: canned_reply}
  Esc_FallbackEmit: {in: [fallback], out: eventOut, action: emit}
  Esc_Late: {in: [reply], out: late, read: [escalated], priority: -10}
prove:
  options:
    sinks: [eventOut, escalated, late]
  claims:
    - deadlock_free
    - place_bound: {place: eventOut, bound: 1}
```

A `{timeout: ms, child: out}` output has one timeout per transition, and its
child holds no xor. No two xor branches may put tokens on the same set of
places, and a transition may not take an input arc and a read arc on one
place: `check` rejects all of these.

### Late work: discard it by name

This is the timed escalation motif (`adk-libpetri guide "timed escalation"`)
with names in place of its `reset:` and `inhibit:`. `Late_Start` mints one
fresh name per turn (`mint:`) into the work's `turn` field and onto
`waiting`. A reply joins the `waiting` token that holds its own name
(`match:`), so a reply from an earlier turn can never answer this one. If
the escalation fires first, it moves the name to `retired`, and the late
reply joins it there and is dropped. `joined_or_dead_lettered` proves that
no reply and no retired name is left behind.

```yaml
# file: late_work.yaml
agent_class: adk_libpetri.net.PetriNet
name: late_work
nodes:
  - [.agent.open_work, .agent.ask, .agent.canned_reply]
places:
  work: {type: .agent.Work}
  waiting: {type: str}
  reply: {type: .agent.Work}
  retired: {type: str}
  due: {}
  fallback: {type: str}
transitions:
  Late_Start:
    in: [userIn]
    out: {and: [work, waiting]}
    node: open_work
    mint: [work.turn, waiting]
  Late_Ask: {in: [work], out: reply, node: ask}
  Late_Reply:
    in: [reply, waiting]
    match: {reply: turn, waiting: self}
    out: eventOut
    priority: 10
    action: emit
  Late_Escalate:
    in: [waiting]
    out: {and: [retired, due]}
    timing: {delayed: 5000}
  Late_Fallback: {in: [due], out: fallback, node: canned_reply}
  Late_FallbackEmit: {in: [fallback], out: eventOut, action: emit}
  Late_Drop:
    in: [reply, retired]
    match: {reply: turn, retired: self}
prove:
  claims:
    - deadlock_free
    - place_bound: {place: eventOut, bound: 1}
    - joined_or_dead_lettered: reply
    - joined_or_dead_lettered: retired
```

`ask` must put the name it was given back on its reply: the join reads
`reply.turn`, and `verify` cannot see into a node, so each proof notes that
it assumes this. It must not raise either. A raised error fails the turn and
leaves its name on `waiting`, whose escalation then answers the next turn.
So `ask` catches the failure and replies with it. An `error:` branch does
not help: its `NodeError` holds no turn name, so the retired name would
never be joined, and `verify` reports `joined_or_dead_lettered(retired)`
violated.

```python
# file: agent.py
from dataclasses import dataclass, replace

from google.genai import types


@dataclass(frozen=True)
class Work:
    text: str
    turn: str = ""  # the turn's name: mint: writes it


def open_work(node_input: types.Content) -> Work:
    return Work("".join(p.text or "" for p in node_input.parts or []))


async def ask(node_input: Work) -> Work:
    try:
        answer = f"answer to {node_input.text}"  # the specialist's call goes here
    except Exception as err:  # a raise would fail the turn and strand its name
        answer = f"the specialist failed: {err}"
    return replace(node_input, text=answer)  # keeps turn, so the reply joins


def canned_reply(node_input: None = None) -> str:  # due has no type: no input
    return "a specialist will follow up"
```

### Search and recommendations: assemble only matching replies

`Search_Start` puts the same fresh search key on both requests. Each node
copies that key into its reply. `Search_Combine` waits for both replies to
the *same* search, not just for two occupied places. The join owns
correlation; the `combine_catalog` action owns the answer's text. The
proofs check the reply places for orphans and count exactly one answer at
rest in the one-turn model. They cannot check what the answer says: run
both functions and their join with real input to check the payload.

```yaml
# file: catalog.yaml
agent_class: adk_libpetri.net.PetriNet
name: catalog
nodes:
  - [.agent.prepare_catalog, .agent.search_catalog, .agent.recommend_catalog, .agent.combine_catalog]
places:
  searchRequest: {type: .agent.CatalogQuery}
  recommendationRequest: {type: .agent.CatalogQuery}
  searchDone: {type: .agent.CatalogReply}
  recommendationDone: {type: .agent.CatalogReply}
transitions:
  Search_Start:
    in: [userIn]
    out: {and: [searchRequest, recommendationRequest]}
    node: prepare_catalog
    mint: [searchRequest.key, recommendationRequest.key]
  Search_Lookup: {in: [searchRequest], out: searchDone, node: search_catalog}
  Search_Recommend: {in: [recommendationRequest], out: recommendationDone, node: recommend_catalog}
  Search_Combine:
    in: [searchDone, recommendationDone]
    match: {searchDone: key, recommendationDone: key}
    node: combine_catalog
    out: eventOut
prove:
  claims:
    - deadlock_free
    - joined_or_dead_lettered: searchDone
    - joined_or_dead_lettered: recommendationDone
    - quiescent_count: {places: [eventOut], min: 1, max: 1}
```

```python
# file: agent.py
from dataclasses import dataclass

from google.genai import types


@dataclass(frozen=True)
class CatalogQuery:
    text: str
    key: str = ""  # assigned by mint:


@dataclass(frozen=True)
class CatalogReply:
    items: tuple[str, ...]
    key: str


CATALOG = ("linen shirt", "linen trousers", "wool sweater", "canvas belt", "silk scarf")
PAIRINGS = {"linen": ("canvas belt",), "wool": ("silk scarf",)}


def prepare_catalog(node_input: types.Content) -> CatalogQuery:
    query = "".join(p.text or "" for p in node_input.parts or [])
    return CatalogQuery(query.strip().casefold())


def search_catalog(node_input: CatalogQuery) -> CatalogReply:
    matches = tuple(item for item in CATALOG if node_input.text and node_input.text in item)
    return CatalogReply(matches, node_input.key)


def recommend_catalog(node_input: CatalogQuery) -> CatalogReply:
    return CatalogReply(PAIRINGS.get(node_input.text, ()), node_input.key)


def combine_catalog(node_input: dict[str, CatalogReply]) -> str:
    matches = ", ".join(node_input["searchDone"].items) or "none"
    recommendations = ", ".join(node_input["recommendationDone"].items) or "none"
    return f"Matches: {matches}. Recommendations: {recommendations}."
```

## Ports and subnets

A blueprint can be mounted inside another. The child declares its
interface under `ports:`. With no `ports:`, its ports are `userIn` (in) and
`eventOut` (out). The parent lists the child YAML under `nodes:` and mounts
it under `subnets:`, binding each port to a parent place.

- The child's other places and transitions are renamed `<inst>/<name>`.
  The same file can be mounted twice, and claims can name `inst/won`.
- A function node the child runs runs as `<inst>·<name>` (`second·fast`;
  nested, `outer·inner·fast`): its events' node path says which mount ran
  it. Agents, nets and workflows keep their own names.
- Every `in` port must be bound.
- A bound place takes the port's type. An undeclared parent place is
  created with it.

```yaml
# file: answer_race.yaml
agent_class: adk_libpetri.net.PetriNet
name: answer_race
nodes:
  - [.agent.fast, .agent.slow]
places:
  question: {type: str}
  answer: {type: str}
  goA: {type: str}
  goB: {type: str}
  doneA: {type: str}
  doneB: {type: str}
  permit: {}
  won: {}
ports:
  question: {direction: in}
  answer: {direction: out}
transitions:
  Race_Start:
    in: [question]
    out: {and: [goA, goB, permit]}
    reset: [permit, won]
  Race_RunA: {in: [goA], out: doneA, inhibit: [won], node: fast}
  Race_RunB: {in: [goB], out: doneB, inhibit: [won], node: slow}
  Race_CommitA: {in: [doneA, permit], out: {and: [answer, won]}, priority: 10}
  Race_CommitB: {in: [doneB, permit], out: {and: [answer, won]}, priority: 10}
  Race_DiscardA: {in: [doneA], read: [won], priority: -10}
  Race_DiscardB: {in: [doneB], read: [won], priority: -10}
prove:
  options:
    environment: {question: {arrivals: 1}}
  claims:
    - place_bound: {place: won, bound: 1}
```

The parent below mounts it twice. The `split` and `join` nodes convert
the user's message to `str` and merge the two answers. A transition with
several coloured inputs hands its node `{place: value}`, here
`{a1: ..., a2: ...}`.

```yaml
# file: two_races.yaml
agent_class: adk_libpetri.net.PetriNet
name: two_races
nodes:
  - [answer_race.yaml]
  - [.agent.split, .agent.join]
places:
  q1: {type: str}
  q2: {type: str}
  joined: {type: str}
subnets:
  first: {net: answer_race, bind: {question: q1, answer: a1}}
  second: {net: answer_race, bind: {question: q2, answer: a2}}
transitions:
  Two_Split: {in: [userIn], out: {and: [q1, q2]}, node: split}
  Two_Join: {in: [a1, a2], out: joined, node: join}
  Two_Answer: {in: [joined], out: eventOut, action: emit}
prove:
  claims:
    - place_bound: {place: first/won, bound: 1}
    - place_bound: {place: second/won, bound: 1}
    - place_bound: {place: eventOut, bound: 1}
```

`adk-libpetri verify two_races.yaml --recursive` proves the parent's
claims, then `answer_race`'s own claims on the child alone.

### Stock subnets

`stock:` mounts a built-in subnet configured from an ADK node named by
`from:`. The kinds and their ports:

| stock | ports (direction) | `from:` |
|---|---|---|
| `llm_agent` | `userIn` (in), `turnAbort` (in), `turnFailed` (in), `eventOut` (out), `transfer` (out) | an `LlmAgent`, required |
| `llm_step` | `llmRequest` (in), `llmResponse` (out) | an `LlmAgent`, required |
| `tool_dispatch` | `toolCalls` (in), `toolResults` (out) | an `LlmAgent` whose tools run (optional) |
| `router` | `llmResponse` (in), `toolCalls`, `transfer`, `eventOut` (out) | optional; names the author |

`llm_agent` takes the agent's `model`, its `instruction` (a string) and
its `tools`. Toolsets and instruction providers are rejected.
Each mount keeps its own `turnAbort` (`llm/turnAbort`), as does any
mounted child: the runner signals it when the turn is aborted or a
transition fails, so the subnet ends the turn instead of hanging. Leave it
unbound (`turnAbort: turnAbort` means the same); bound to another place, it
is that place, and your net decides when to abort. If your net puts down
`turnAbort` itself (its own transition, or a child's out-port bound to it),
or declares a port on it, the mounts' `turnAbort` (unbound or bound to it,
port or not, and those of agents nested in a mounted child) is that place,
as in 1.0, so your abort reaches them; with two such
mounts, one abort reaches only one of them, so give each its own place. Never bind `turnFailed`:
the loader refuses it, and the runner signals `llm/turnFailed` when the
agent's own transitions fail.
A turn the model ends with a transfer puts nothing on `eventOut`: bind
`transfer` and answer it, as below.

```yaml
# file: helper.yaml
agent_class: LlmAgent
name: helper
model: gemini-2.5-flash
instruction: You answer weather questions briefly.
```

```yaml
# file: assistant.yaml
agent_class: adk_libpetri.net.PetriNet
name: assistant
nodes:
  - [helper.yaml]
subnets:
  llm:
    stock: llm_agent
    from: helper
    bind: {userIn: userIn, eventOut: eventOut, transfer: transfer}
transitions:
  Assistant_Handoff: {in: [transfer], out: eventOut, action: emit}
prove:
  claims:
    - place_bound: {place: llm/LlmAgent_turnActive, bound: 1}
```

## `prove:`

```text
prove:
  options:            # shared by the ordinary claims, not by contract
    initial_marking:  {place: n}            # laid over the seeds
    environment:      {place: always | {arrivals: k} | {arrivals: [lo, hi]} | {bounded: k}}
    sinks:            [place]               # deadlock_free: where tokens may rest
    sinks_when:       {marker: [place]}     # ...and these, while marker is marked
    assume_atomic_firing: true
    assume_atomic_nodes: true               # needed with the line above on a net with nodes
    budget_places:    [place]               # match: nets: places whose tokens bound the names
    nu_max_classes:   n                     # match: nets: name-aware graph limit (100000)
    enumeration_max_classes: n              # other nets: enumeration limit (50000)
  claims:
    - deadlock_free
    - place_bound: {place: p, bound: n}
    - unreachable: [p, q]                   # never all marked at once
    - mutual_exclusion: [p, q]              # never two marked at once
    - joined_or_dead_lettered: p            # no token left on p at rest
    - quiescent_count: {places: [p, q], min: 1, max: 1, waived_by: [halt]}
    - terminates_at_sink: [done]           # a listed place is marked at every rest
    - name_aligned: [p, q]                # at most one distinct name, at every marking
    - quiescent_name_aligned: [p, q]      # same predicate, at rest only
    - contract: default                  # native open-net proof of a ports boundary
    - place_bound: {place: p, bound: 1}
      label: my name for the verdict line
      options: {...}                        # laid over the shared options
  on_load: true                             # prove when the file loads; fail if not proven
```

- **Turns.** With no `environment`, the user's inputs come turn by turn.
  The next input waits for an answer on `eventOut` and the turn's node runs,
  or for the release signal if `turn.release` is set. `deadlock_free` needs
  an answer (and the release) of its own from every one of these turns, also
  with `--k 1`. With an `environment` or a seeded `userIn` there are no turns
  to tell apart, and it only checks where tokens rest. It and
  `joined_or_dead_lettered` cover two turns by default; other ordinary
  claims cover one. `--k N` sets N turns for ordinary claims. In the
  answer-gated model, `place_bound: {place: eventOut, bound: 1}` bounds each
  turn's answers; with `turn.release`, it counts accumulated answers.
  The `under:` line says which turns are covered.
- **Environment places.** Every `env:` place gets at most k arrivals
  (exactly k for claims about the net at rest). Safety claims also let
  every `turnAbort` and `turnFailed` arrive (the net's own and each
  mount's `inst/turnAbort` and `inst/turnFailed`), since the runner sends
  them on a failure or abort. The claims at rest omit these implicit
  arrivals: they cover runs where nothing fails.
- **Refused setups.** The loader refuses a run that would make a claim hold
  by construction: an `arrivals` or `bounded` maximum of 0, an
  `initial_marking` that closes an `env:` place with 0 tokens, an
  `environment` that leaves out an `env:` place, and `--k` below 1. A net
  whose turn can never start (a missing seed, say) is not refused: every
  safety claim holds there, but `deadlock_free` catches the stranded input.
- `initial_marking` keeps all of that. An environment place it seeds is
  closed: `initial_marking: {userIn: 1}` covers that one input and no
  further turn.
- `environment` replaces the turn order: the places it lists arrive in any
  order, `userIn` among them. It must list every `env:` place the
  `initial_marking` does not seed. Every place takes the same mode
  (libpetri's rule). `{arrivals: k}` means at most k, so possibly none;
  `{arrivals: [k, k]}` means exactly k. An optional input such as an
  approval or a webhook then arrives under the same mode as `userIn`.
- `sinks` defaults to `eventOut`, `turnPermit`, and each mounted subnet's
  unbound `eventOut`, `turnPermit` and `transfer` (`assistant/turnPermit`).
  Any other place a turn leaves a token on must be a sink, or
  `deadlock_free` reports it. The `turn.release` place is a sink even when
  `sinks` is given.
- `sinks_when` excuses a place only while a marker is marked: for example
  a loser's trigger that the winner's `won` inhibits.
- **Rest counts and sinks.** `quiescent_count` counts tokens across the
  listed places at rest. `max: inf` omits the upper bound; a token on any
  `waived_by` place waives only the minimum. `terminates_at_sink` requires
  at least one token on its own listed sinks at every rest, so an empty
  marking can pass `deadlock_free` but fail this claim. The `sinks` and
  `sinks_when` options do not add any places to it. None of these claims
  proves that the net eventually rests. Under an `always` or `bounded`
  environment it may never rest, and a proven claim can be vacuous.
- **Alignment.** `name_aligned` checks every reachable marking;
  `quiescent_name_aligned` checks at rest only. Across all the listed
  places there is at most one distinct correlation name. Empty places
  are allowed. List only name-carrying places of the `match:` fragment:
  keys, relay destinations and places forwarding a name toward a key.
  All writers must preserve or mint the name in the checked field; an
  unvalidated writer is a load error. If mounted outputs bind to one place,
  every output must satisfy that place's name projection. If libpetri's
  name-aware route cannot decide the claim, the verdict is unknown, never
  a count-only proof.
- Count, sink and quiescent alignment claims check rest of the **whole
  modeled run**, not every turn boundary. With `--k 2`, a leftover token
  from the first turn can count at rest. In the answer-gated model,
  `turn:next` moves earlier answers off `eventOut`; with `turn.release`, it
  consumes the release instead, so answers can accumulate.
- **Names.** On a net with `match:`, `verify` follows each name from its
  `mint:` to the joins that key it and proves name by name: a reply that
  joins one turn's name is never counted against another's.
  `joined_or_dead_lettered: p` says no run leaves a token on p at rest:
  every name that reaches p is joined, or dropped by a join that discards
  it (the late-work motif's `Late_Drop`). A node that takes a name must
  copy it, in the same field: checked at run time, where a break fails as
  the node's error (`RelayContractError`, or a `NodeError` on its `error:`
  branch). A mounted child's relay is checked against the child's own
  names; where those do not cover it, it is assumed, with a note.
  When the names cannot be followed, libpetri decides no claim by name, and
  a note names the transition where the name is lost and why. That
  happens, for example, when a key reads a different field from the one the
  name was minted into, when an emit or a node's error branch sits between a
  mint and a key, when a join passes its token on toward a later join's key
  without a `relay:` for that output, when a join mints into a place that
  carries a name a later join keys (mint in a plain transition after the
  join instead), or when a `mint:` is missing. For a missing `mint:` or
  `relay:` the note also suggests a line to add; run `check` after adding
  it, and if the place it names cannot hold a name, put the `mint:` on the
  first transition that writes a `str` place or a `str` field instead.
  `verify` also cannot assume a name from an `env:` place is fresh, so on
  such a name libpetri decides no claim by name: mint the name in the net
  and carry the outside value in another field. **Budgets** below says what
  `budget_places:` decides where names are not followed, and the budget's
  own notes say what it decided. A child blueprint that takes names on
  its ports is proven through its parent: `verify --recursive` checks it
  alone, with those names arriving from outside.
- **Budgets.** On a `match:` net `verify` follows names through a
  name-aware graph that stops at `nu_max_classes:` classes (a
  `prove.options` or claim option, 100000 by default). Its reason then
  says the graph was truncated and the live correlation pool is not
  bounded, but any place that grows without bound truncates it, for
  example a sink under an `always` environment, even when the names are
  bounded. When the graph is large but bounded, raising `nu_max_classes:`
  can close it, at the cost of time and memory; when a place grows without
  bound, no limit does. A budget place bounds the names: seed it with k
  tokens, let each transition that mints take one and the join or drop
  that retires the name give it back,
  and name it under `budget_places:`. A join that passes the name on under
  `relay:` gives nothing back: the token it freed could mint a name past
  the k live ones (NU-053). The declaration tells `verify` the names are
  bounded, so safety claims such as `place_bound` skip the name-aware
  graph. `verify` passes the budget unless a transition takes a budget
  token and puts down a name it neither took nor mints as a declared
  mint, since libpetri would read that name as fresh; a note then names
  the transition. A `mint:` that verify leaves out (an error branch or
  timeout that marks a place a join keys) counts as none, and its own
  note says why. Nor does it pass the budget when the names are not declared (the
  notes then say which contract the net breaks). A budget place no
  transition in the net takes is still passed: a child net that takes its
  names on ports can prove with its parent's budget declared. Under
  `arrivals: k` or the default turns the budget decides such bounds by
  name, through libpetri's name-coloured encoding, where that encoding
  applies. It does not apply, for example, to a name from an `env:`
  place, a reset, read, inhibitor or `all` arc on a place that carries a
  name, a seeded place that carries a name, an input arc with a count
  other than 1 on such a place, or a transition without `match:` that
  takes two such places. There, and always under an `always` or `bounded`
  environment, libpetri decides the claim name-blind (NU-050). A violated
  run found that way may join two different names, so libpetri hands it to
  the name-aware graph, whose verdict wins; when that graph cannot decide,
  the violation stands only if the run fires no `match:` transition, and
  the claim is unknown otherwise. A proven stands, except where a `match:`
  transition takes a key place with `all` or `at_least`: name-blind, that
  arc drains every name's tokens there, not only the matched name's, so
  libpetri answers unknown and its reason names the join. When the budget
  leaves a safety claim unknown, libpetri tries the name-aware graph once
  itself. A budgeted run may take several times `timeout_ms`, because
  libpetri grants that timeout afresh to each solver phase.
  `total_budget_ms`, passed to `PetriNet.verify`, caps each claim's run.
  Ordinary claims about rest still go through the name-aware graph first.
  If that graph is truncated, a declared budget can hand quiescence to
  libpetri's name-coloured encoding (under `arrivals: k` or the default
  turns, not under an `always` or `bounded` environment); name alignment
  itself always needs the name-aware route.
  The encoding can still answer unknown. Its reason is often
  libpetri's name-blind quiescence guard ("cannot decide it soundly",
  NU-050), which does not say that the graph was truncated or why the
  budget did not help. `result.report` (Python API) lists the routes
  libpetri tried. To see the name-aware graph's own reason (for example,
  truncated: raise `nu_max_classes:`), remove `prove.options.budget_places`
  and verify again.
  Under an `always` or `bounded` environment `verify` does not pass the
  budget for claims at rest, so the name-aware graph decides the claim
  alone, and a note says so. Under such an environment the net may never
  come to rest, so prefer `{arrivals: k}` for claims about the net at rest.
- Proofs check the structure only and never run an action. A node with an
  xor may take any branch. They are untimed: a `delayed` transition may
  fire as soon as it is enabled, so state what a delay ensures with an arc
  (the escalation motif's `inhibit: [asked]`).
- `assume_atomic_firing` reads every firing as one step. A node runs while
  other transitions fire, so on a net with nodes the loader refuses it
  unless `assume_atomic_nodes: true` says that the claim's counterexample
  needs only move and emit transitions to be atomic. `verify` prints the
  assumption under the verdict.
- `unknown` is not a proof. Read the notes under the verdict first: on a net
  with `match:` they say where a name is lost, and for a missing `mint:` or
  `relay:` they suggest a line to add (run `check` after adding it).
  Otherwise the usual cause is a state space too large to close. Bound the
  environment, declare the budget place that bounds the names
  (`budget_places:`, see Budgets above), raise the class limit a truncated graph
  stopped at (`nu_max_classes:` on a net with `match:`,
  `enumeration_max_classes:` on one without; `verify` passes them to
  libpetri as they are, and a larger limit costs time and memory; libpetri
  skips the enumeration under an `always` or `bounded` environment and on a net that
  keeps a `deadline`, `exact` or `window` timing or a delay on a transition
  with no input, so there the limit does nothing), or check a smaller
  net. `PetriNet.verify(nu_max_classes=...)` from Python wins over the
  blueprint's own limit; `None` there keeps the blueprint's.
- Name-model inputs cannot be supplied as Python verifier options. Write
  `match:`, `mint:` and `relay:` on the transitions and `budget_places:` under
  proof options, so the blueprint can check the projections and writers.
- If `on_load: true` refuses the file, set `prove.on_load: false` temporarily
  for the named net and run `adk-libpetri verify` (`--recursive` for a mounted
  inline net). For an unmounted inline net, call `verify(include_contracts=True)`
  on the loaded child.

### Open-net contracts

`contract: default` checks an isolated blueprint, with its seeds and ports
but without the ordered turn driver or implicit environment and failure
arrivals. It supplies one arrival per distinct consumed `in` place other
than the runner's abort and failure places, and expects exactly one token
in total across the distinct `out` places at rest. Inferred outputs must
not be seeded. Undeclared arrivals on `env:` and read-only or inhibit-only
input places are not assumed: seed those places or write `arrive:`. The
proof also checks for stranded work and requires termination. Non-port
protocol rest places may still hold tokens.

To replace those assumptions, write a claim like this under `prove.claims`:

```text
- label: consume one request and produce one outcome
  contract:
    arrive: [{places: [request, retry], min: 1, max: 1}]
    expect:
      outcome: {places: [answer, rejection], min: 1, max: 1}
    max_classes: 50000
    smt: true
```

Each arrival lands on one of its group's places. If a side is supplied it
replaces that side's defaults; `arrive: []` means no arrivals and
`expect: {}` means no named count predicates. `inout` or overlapping port
roles require both sides explicitly. An expectation may use `max: inf`;
arrival maxima must be finite and positive. `max_classes: 0` skips
enumeration; `smt: false` disables the fallback. If enumeration cannot
finish and neither route settles the claim, it stays unknown.

`--k` and ordinary proof options do not change contracts. On `match:` nets,
use a YAML `contract` or `verify_contract(bp)` on the native base name
fragment (no carrier places or relays). The Python binding does not expose
the environment transitions of a supplied `OpenNetContract`, so its joins
cannot be checked against the blueprint's name fields. Verifying a contract
needs a libpetri wheel built with Z3 support; `check` does not run the proof
unless `on_load: true`.

## Reading a counterexample

```text
VIOLATED place_bound(raceWon, 1)  [place_bound]
  fires: Race_CommitA -> Race_CommitB -> complete:Race_CommitA -> complete:Race_CommitB
  markings:
    0: {branchADone: 1, branchBDone: 1}
    ...
    4: {eventOut: 2, raceWon: 2}
```

The names below describe entries generated by the verifier. A transition you
named `complete:T` is not the completion of `T` just because it has that
spelling. Likewise, an authored `inflight:T` place is still an authored place.

- `complete:T` is the completion step of transition T. The verifier
  splits a firing into a start, which consumes, and a completion, which
  deposits. Other transitions fire in between, as they do at run time.
- `inflight:T` in a marking is T's start without its completion yet.
- `complete:T_b<i>` is T completing into xor branch i (counted from 0).
- `env:arrive[i]:P` and `env:arrive?[i]:P` are a mandatory and an optional
  arrival on environment place P; `env:decline[i]` is an optional arrival
  that never comes. `env:optional[i]` and `env:arrivals[i]` in a marking
  hold the arrivals still to come.
- `turn:next` puts the next input on `userIn`. In the answer-gated model it
  moves the answer to `turn:answered`; with `turn.release` it consumes the
  release instead and records it on `turn:released`. For `deadlock_free`,
  `turn:answer` takes each answer off `eventOut` for the turn that waits:
  a `turn:waiting` left at rest is a turn without an answer, and a
  `turn:unreleased` one without its release. `turn:drop:answer` and
  `turn:drop:release` take a surplus one. `turn:remaining` holds
  the turns to come. In an answer-gated multi-turn proof a split node T
  marks `inflight:T:run` on start and deposits its output at `complete:T:run`.
  T's `turn:quiet:T` token keeps `turn:next` out while its start is in flight.
- Here both commits started before either deposited `raceWon`, so the
  inhibitor never saw it. The fix is a consumed permit: see the permit
  race.
- Contract violations can include a cycle or a verifier finding without a
  confirmed replay. Read the native violation text when there are no ordered
  `fires:` and `markings:`. A quiescent count violation is about the final
  marking; a missing token is not a highlighted token.
