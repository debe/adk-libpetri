# budget_places and release 0.2.2

Plan: ~/.claude/plans/serialized-sniffing-key-of-501cc5b7-904e-4d93-9dc7-225288be1e43.md

### 1. `budget_places` end to end
- [x] Loader (`_options`: a non-empty list of known places, no duplicates), `ProofOptions`
  with `over()`, `_nu_kwargs` (extracted from `_run`) and `_budget` (NU-040 gate).
- [x] Tests: Unknown → Proven → Violated control, the copier gate, no `match:`, names not
  declared, a split mint node, the per-claim override, parse and schema refusals.
- [x] Docs: AUTHORING.md (`prove:` block, Budgets bullet, children through the parent),
  SKILL.md step 5, schema, ADR 0008, NET-011, CHANGELOG Unreleased `### Python`.
- [x] Static analysis: ruff, format, pyright clean. Ad hoc: strict pyright on proofs.py
  fixed 4 untyped sets; 2 private-helper imports reported, not changed.
- [x] Complexity (C901): `_run` 21 → 19, `_nu_kwargs` 6, `_budget` 5, `_options` 6 → 9,
  `names` 47 (slice 2). `names()` 0.06 ms, 14 calls per 3-claim verify: no cache.
- [x] Mutation check: 7 guards, each caught by a test.
- [ ] Review/fix rounds (Workflow).
  - [x] A round: a join that takes a key place with `all`/`at_least` keeps the budget
    out (`_drains`); docs say a budget sends a truncated quiescence claim to Route A
    outside `always`/`bounded` (corrected in the next round: Route A may still answer
    unknown, so not "decided"); tests pin `_by_name`'s Route B half, the no-budget
    guard of the fallback and the fallback's note.
  - [x] A round: the env-name note says a budget decides a safety claim name-blind;
    under `always`/`bounded` a quiescence claim gets no budget (its truncation reason
    kept, with a note); docs say a `relay:` join gives no budget back (NU-053) and that
    Route A may still answer unknown; the vacuous spinner test is gone; the two-mints
    test pins the name-coloured route; `claim_options` docstring names the fallback.
  - [x] Round 4: a budgeted safety claim left unknown is decided again without the
    budget (`_BUDGET_UNKNOWN`); a confirmed name-blind violated run that fires no join
    stands (`_stands`); a budget place no transition takes is not passed; docs scope
    the name-blind case to "the name-coloured encoding does not apply", not only
    `always`/`bounded`, and list the undeclared-names refusal; tests pin the rerun's
    unknown (Spin), the reset-arc and env-name violations and the bounded half of the
    quiescence guard. `_verify` 4, `_stands` 3, `_budget` 6.
  - [x] Round 5: `_stands` reads a flat `<join>_b<i>` (an xor or timeout outcome) as
    the join (`_unflat`); the note and docs say "confirmed" where a run stands; docs
    state the second `verify()` per budgeted claim and that `verify_options` apply to
    each call, and list where the name-coloured encoding does not apply as examples;
    tests pin the unconfirmed guard, the rerun's proven and the both-unknown branch.
  - [x] Simplified on the engineer's decision: the fires-no-join rule (round 4's
    confirmed name-blind run that stands) and `_unflat` (round 5) are removed. A
    budgeted verdict stands only when proven, violated by name (`_by_name`), or an
    unknown quiescence claim; every other violated is decided again without the
    budget (`_NAME_BLIND`), so a true name-blind violation may come back unknown.
    Tests: `joins_fired`, the `_b<i>` and both unconfirmed tests are gone; the
    env-name, relay, reset-arc and two-mints tests pin the rerun, with a
    `spy_verify` helper for the calls made.

### 2. Complexity: split `names()` (behaviour-preserving)
- [x] Split into a `_Graph` and 13 phases: `names` 47 → 4, the largest phase `_reach` 11.
- [x] Golden: `repr(names(bp))` over tests/net, tests/demos, tests/readme_diagrams, 38 nets
  with names (36 more are `None`), identical before and after the split and after the
  review round's fixes (typed `_mint_verdict`, slimmer `_Graph`, `_nearest_key(g, o)`).
- [x] One review round (equivalence, readability): 3 confirmed, fixed.

### 3. Release 0.2.2 and reply
- [x] Dating commit `2fc257b`, dry run, real run (gh `debe`, then back): PyPI, tag
  `python/v0.2.2`, GitHub release.
- [x] Replied to the peer (m68fad6820dd1).

# ν-joins in YAML blueprints

Plan: ~/.claude/plans/serialized-sniffing-key-of-501cc5b7-904e-4d93-9dc7-225288be1e43.md

## Plan (tracer bullet first)

### 1. Tracer: parse + run one join (check in after this)
- [x] `blueprint.py`: add `match`, `relay`, `mint` to `_TRANSITION_KEYS`.
  - `_match(path, d, spec, places)` builds `Match`.
  - `_projection(path, place, field)`:
    - `self` needs a `str` place.
    - Otherwise a dotted field path, checked against dataclass `fields()` or
      pydantic `model_fields` with `_suggest` did-you-mean, and the field must be `str`.
    - The projection is `attrgetter`.
  - Errors, each a `BlueprintError` at `transitions.T.match.<place>`:
    - a key place that is not an `in` arc (a read gets the NU-020 hint);
    - a unit place;
    - fewer than 2 keys;
    - `relay` without `match`;
    - a relay target that is not an output of the transition.
  - Attach `match=` in `TransitionSpec(...)` at L1319.
- [x] `mint:` is parsed into `ActionPlan.mints` as `(place, field | None)`. Each target
  must be an output place, and a unit place is an error. `_plan_action`/`_node_action`
  call `ctx.fresh_name()` once per firing and write the name into each target value
  before `ctx.output`:
  - a str place: the token is the name;
  - a dataclass: `dataclasses.replace`;
  - pydantic: `model_copy(update=)`.
  Check that mounted subnets rename the mint places (`_renamed`, L2072) the way
  `rename_spec` renames match places.
- [x] Fixture `tests/net/blueprints/bp_nu_join/`, the peer's motif in small:
  - `T_Start` mints `workItem.turn` and `pending.turn`.
  - A node turns workItem into `result` (copying `turn`).
  - A deadline transition retires the pending token as a `retired` name.
  - `T_DropLate` (priority 10) joins `result` with `retired` by name and discards it.
  - The on-time path joins `result` with `pending` and emits.
- [x] Tests:
  - `ERRORS` entries in `test_blueprint_parse.py` (L251) for each refusal above;
  - a run test like `test_yaml_nets.py:57`: on-time answers, late result discarded;
  - a test that two firings mint two different names.

- [x] Review/fix rounds 1-3 (Workflow): 21, 8, 6 confirmed findings, all fixed but one
  (a test for a runtime error YAML cannot reach). Round 3 was the cap, so the rounds
  stopped without a dry one.
- [x] Mounted subnet: `mount.yaml` mounts `pair.yaml` twice; the keys are renamed and each
  instance joins its own name.
- [x] The late-reply test releases the slow answer itself after the escalation's answer
  (a `threading.Event`), instead of racing a sleep against the timer.

### 2. Proofs
- [x] `net/proofs.py`: `names(bp)` derives the ν declarations for a net with a `match:`:
  - `mint_transitions`: each `mint:` transition that mints into every name-carrying place
    it marks (else a note says why it is not declared, and the verdict stays unknown);
    under two ordered turns a split node's mint is its `complete:T:run`.
  - `carrier_places`: places a name flows into (from a mint target, key or relay target)
    from which a key can be reached; `fragment_mode="extended"` always.
  - Relay nodes (a node taking a name-carrying place) are not split by `turn_spec`:
    libpetri refuses to split a run that carries a name (VER-004). A whole run is a split
    run whose completion follows its start at once, and `turn:next` tests none of a
    relay's outputs, so the turn order and reachable markings are unchanged. NU-051 keeps
    inhibitors and resets off its coloured outputs; for another output libpetri's own
    split (VER-004) refuses, so the verdict is Unknown. A note names the relay contract the
    node must keep (NU-051).
  - A transition with no `mint:` that starts the tokens a join keys gets a note naming
    the `mint:` to add (libpetri's own reason names the relay nodes too).
  - `assume_atomic_firing` is not needed (checked against the fixture).
  - No `prove.options.carriers` override: the derivation covered every case tried.
- [x] Claim kind `joined_or_dead_lettered: place` (loader, schema, `_property`,
  counterexample text). It is a quiescence claim: turns and environment as `deadlock_free`
  (two turns, exact arrivals, no `turnAbort`), no sinks.
- [x] Tests (`test_nu_join.py`, `@requires_z3`): the fixture proves all three claims over
  one turn and two, by Route B; without `Nu_DropLate` the reply claim is `Violated` with a
  counterexample; a mint that skips a key proves nothing; a net without `match:` passes no
  names. Parse and schema refusals for the claim.
- [x] The late-reply fixture's prove section: `sinks: [eventOut, dropped]`.

### 3. Schema, docs, guide
- [x] `schema.json`: `match`, `relay`, `mint` (slice 1) and the claim (slice 2).
- [x] `AUTHORING.md`: the format (match/relay/mint), Actions (what mint writes, the
  witness rule, a node copies the name), the `### Late work: discard it by name` motif
  with its `agent.py` (`test_authoring.py` now writes the guide's `# file: agent.py`
  python blocks and stubs only the refs they leave out), `prove:` (the claim, names,
  env-borne names), the default turns in the loop.
- [x] `SKILL.md`: the motif (`adk-libpetri guide "late work"`, run by `test_cli.py`).
- [x] Regenerate `spec/api/python.txt` (ActionPlan gained `keys`/`relays`; ClaimKind
  does not show).
- [x] `CHANGELOG.md` Unreleased `### Python`.
- [x] Other surfaces: `python/README.md` (format, `prove:`), `README.md` (turn defaults),
  `spec/08-blueprints.md` (NET-002, NET-005, NET-011), ADR 0008 (names, `prove:`).
  The CLI help names no claim kinds.
- [x] A name from an `env:` place: every claim is unknown (safety too, VER-006). The
  "add mint:" note no longer advises a mint there; a note of its own says so (test).

### 4. Release and reply (only on the engineer's word)
- [x] Released 0.2.1 (dating commit `aa71fbe`, dry run, then the real run): on PyPI, tag
  `python/v0.2.1`, GitHub release.
- [x] Replied to the peer (mc9294ae2741e) with the release and the design differences.
- [x] Synchronous function action: dropped (the peer agreed, mf345e3a5cf83). Asked why it was needed (med53e4982770):
  a sync action blocks the session's net while it runs, its deposit is invisible to the rest
  of its firing pass (EXEC-003), and a seeded accumulator proves the store fold today
  (place_bound(store, 1) proven, the inhibitor shape violated).

Out of scope: drawing match arcs in `graph.py` (a UI change needs ADR 0009's
real-browser check), and the workflow compiler's match-free over-approximation
(its names come from the environment).

## Risks
- The carrier derivation is the part most likely to be unsound. It gets a `Violated`
  control test, and an explicit override if derivation falls short.
- A node that fails to copy the name breaks the verifier's drain assumption (EXTENDED
  reads a one-in transition as name-preserving), and libpetri checks only relays. Document it.
  A runtime check is a possible follow-up.

## Verification
```bash
cd python && . .venv/bin/activate
pytest tests/net -k "nu or match or mint" && REQUIRE_Z3=1 pytest
ruff check . && ruff format --check . && pyright
adk-libpetri check tests/net/blueprints/bp_nu_join/root.yaml
adk-libpetri verify tests/net/blueprints/bp_nu_join/root.yaml
adk-libpetri guide "late work"
```
The CI `python-wheel` job (`scripts/test-python-wheel.sh`) runs again before the release.

# Dependency bump, 2026-11-27 (branch `deps/bump-2026-11`)

## Java: done
- [x] libpetri 10.0.0 -> 11.1.0, google-adk 1.13.0 -> 1.15.0, mockito 5.25.0,
      otel-sdk-testing 1.68.0, compiler 3.16.0, surefire 3.6.1,
      central-publishing 0.12.0, Maven wrapper 3.10.2
- [x] `VoiceVadEdgeAdkFoilTest`: ADK 1.15's `convertToServerResponse(msg, PendingText)`
- [x] `LlmStepSubnet`: defer `generateContent` so a synchronous throw reaches `OnModelError` (test first)
- [x] ADR 0012, CHANGELOG, README / java/README / CLAUDE.md version mentions and anchor
- [x] `./mvnw verify` (312 tests, z3, 0 skipped) + javadoc

## Tooling: done
- [x] CI `setup-java@v6`, `setup-python@v7`
- [x] docs/diagrams: libpetri 10.1, tsx 4.23, TypeScript 7 (DOT output unchanged)

## Python: google-adk ~=2.15.1, libpetri >=8.1 (decision: drop ADK's removed builder)
- [x] pyproject pins, rebuild `.venv`
- [x] compiler parity, ADK 2.14 join-in-loop: a join on a cycle keeps arrivals from
      predecessors it cannot reach again (read, not consume); test from probe
- [x] compiler parity, ADK 2.14 parallel-worker retry: `_with_attempt` must not clear the
      wrapped node's `retry_config`; test from probe
- [x] web/: remove builder_guard, canvas_view, drafts, staging, builder assistant,
      loader's `__` assistant branch, server's builder wiring, and proof_view (only the
      builder linked its pictures); keep graph_view, loader
- [x] builder assistant -> packaged Agent Skill (`SKILL.md`) over `adk-libpetri check/verify/guide/schema`
- [x] re-vendor ADK workflow samples at v2.15.1 if they changed
- [x] ADR 0006 / 0009, READMEs, CLAUDE.md, CHANGELOG; regenerate spec/api/python.txt
- [x] `REQUIRE_Z3=1 pytest`, ruff, ruff format, pyright; real-browser check of `adk-libpetri web`

## Review
- Java: `./mvnw verify` 312 tests (z3, 0 skipped), javadoc clean. No libpetri 11.x
  workaround to remove; one real defect fixed (sync-throwing `BaseLlm`).
- Python: `REQUIRE_Z3=1 pytest` 1104 passed, 1 xfailed; ruff, format, pyright clean;
  readme_diagrams, conformance and public-API goldens green. Browser check of
  `adk-libpetri web` on 2.15.1 passed (graph panel, drill-down, turn highlighting).
- New parity tests fail on the old compiler (9 of 13 in test_adk_2_14_parity.py);
  test_adk_2_15_parity.py's native side was probed: 2.13 runs the target twice, 2.15.1 once.
- Seam pins: added `_delegates_item_retry`, `Node._inner_node`; dropped the orphaned
  `NestedAgentLoader._validate_agent_name`.
- Open: `net/counterexample.py` has no caller in src since the builder went (delete,
  or add `verify --svg DIR`). ADK warns `LlmAgentConfig` deprecated from inside its own
  loader, and Starlette 1.10 suggests `httpx2` for TestClient: neither is ours to migrate.
- Not done: Java `from_workflow` / blueprints (separate project, needs its own ADR).
