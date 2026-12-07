---
name: adk-libpetri-blueprint
description: "Write, fix and prove a Petri-net blueprint for adk-libpetri, an ADK YAML agent config with `agent_class: adk_libpetri.net.PetriNet` (or a compiled workflow, `adk_libpetri.workflow.PetriWorkflow`). Use when asked to model an ADK agent flow as a Petri net, to write or edit a `root_agent.yaml` that is a PetriNet, or to fix one that fails `adk-libpetri check` or `adk-libpetri verify`."
compatibility: "Needs the adk-libpetri Python package (its `adk-libpetri` command) installed with google-adk. `adk-libpetri verify` needs the `z3` binary (on PATH or in LIBPETRI_Z3) for claims that state-space enumeration cannot close."
---

# Petri-net blueprints for adk-libpetri

A blueprint is an ADK agent config whose `agent_class` is
`adk_libpetri.net.PetriNet`. `adk web` and `adk run` load it like any
`root_agent.yaml`. Its `prove:` section states properties that Z3 proves
before the net runs.

## When a net is the right tool

Write a net when the flow needs what ADK's workflow agents cannot state: a
race where only the first result counts, a quorum (answer at k of n), a
permit or a budget, an inhibitor fallback, a timeout, or work joined back by
name so that a late reply is dropped, never mistaken for another turn's. For
a plain sequence, loop or fan-out, keep ADK's own agents.

## Read first

- `adk-libpetri guide "the loop"`, then `adk-libpetri guide "the format"`
  and `adk-libpetri guide "the turn"`.
- Start from the closest motif: `adk-libpetri guide "permit race"`,
  `"quorum"`, `"budget"`, `"optimistic commit"`, `"timed escalation"`,
  `"late work"`, `"search and recommendations"`, `"ports and subnets"`,
  `"stock subnets"`. Each is a complete, proven file.
- `adk-libpetri guide "prove:"` for the claims, and
  `adk-libpetri guide "reading a counterexample"` before fixing one.
- `adk-libpetri schema` prints the exact YAML shape (JSON Schema).
- `adk-libpetri guide` with no section prints the whole guide.

Do not guess the format from memory: read the section, then write.

## The loop

Writing a net is a loop. A net is not done while any claim is violated or
unknown.

1. Write the YAML (and the `agent.py` functions its `.agent.*` refs name).
2. Run `adk-libpetri check FILE`. It prints `OK ...` or one
   `ERROR <file>: <key path>: <message>. Fix: <hint>` line. Fix the key the
   path names and run it again until it prints `OK`.
3. Put the properties the net must have under `prove:`: at least
   `deadlock_free`. For answer-gated turns, use `place_bound: {place: eventOut,
   bound: 1}` for at most one answer per turn (first turn only unless `--k N`).
   With `turn.release`, answers accumulate instead. Use `quiescent_count` for
   exactly one answer at rest, or `terminates_at_sink` for a marked sink.
   These claims check only the whole run's final rest; they do not prove that rest is
   reached. Use `name_aligned` or `quiescent_name_aligned` for at most one
   name across name-carrying places. For an isolated boundary use
   `contract` (see `adk-libpetri guide "open-net contracts"`), not turn
   options. Run `adk-libpetri verify FILE`. It prints one `PROVEN`,
   `VIOLATED` or `UNKNOWN` line per claim, with an `under:` line naming its
   scope. Exit code 0 means every claim is proven. Keep `deadlock_free`: a
   net whose turn can never start passes every safety claim but can strand
   its input. Add `--recursive` for a net with mounted child blueprints.
4. Read the violated claim's evidence: the transitions that fire (`fires:`)
   and the marking after each step (`markings:`), or the verifier's native
   finding if a contract violation has no confirmed replay. For a replay,
   find where the bad marking appears and which transition allows it.
   Fix the net, or ask the user when the claim itself may be wrong, then run
   `verify` again.
5. An unknown claim is not a proof. Read the `note:` lines under its verdict
   first: on a net with `match:` they say where a name is lost (a transition,
   or an `env:` place), and for a missing `mint:` or `relay:` they suggest a
   line to add; run `check` after adding it. Otherwise the usual cause is a
   state space too large to close: bound the environment
   (`prove: options: environment:`), declare the budget place
   that bounds the names (`budget_places:`, `adk-libpetri guide "prove:"`),
   which takes safety claims off the name-aware graph (libpetri tries that
   graph once more when the budget leaves one unknown; outside an `always`
   or `bounded` environment, truncated claims about rest can try the
   name-coloured encoding and still be unknown; alignment claims need the
   name-aware graph). Raise the class limit a truncated graph
   stopped at (`nu_max_classes:` on a net with `match:`, or
   `enumeration_max_classes:` on a net without `match:` whose environment
   is closed or takes arrivals and that is untimed once `verify` reads
   `delayed` as immediate (a `deadline`, `exact` or `window` timing, or a
   delay on a transition with no input, keeps it timed); elsewhere libpetri
   skips the enumeration and the limit does nothing), or prove a smaller
   net. Check that `z3` is installed.

## Report

End every reply in which you wrote or verified a net with its state, taken
from the command output, not from memory:

- the net: its name and size (the `check` line);
- each claim and its verdict exactly as `verify` printed it. Say proven only
  for a claim `verify` proved. For a violated one, quote the two or three
  steps that matter and say which transition you will change.

## Conventions

- Transition names are `<Name>_<Verb>` (`Race_Commit`).
- Never name a key `args`, at any depth: `adk web` refuses the file.
- A budget or permit is a place with seed tokens, not a counter in a node.
- The turn's input is on `userIn`; the first token on `eventOut` is the
  answer.

To see the net drawn, run `adk-libpetri web <agents dir>` and open the app
in ADK's dev UI: its graph panel draws the net and lights what ran.
