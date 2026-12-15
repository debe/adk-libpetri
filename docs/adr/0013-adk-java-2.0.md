# ADR 0013: ADK Java 2.0.0

- **Status:** Accepted
- **Date:** 2026-12-15
- **Scope:** Java, unreleased. Bumps google-adk `1.15.0` -> `2.0.0`
  (spanning 1.16.0). genai moves `1.77.0` -> `2.7.0` with it; protobuf
  stays `4.33.5` (ADK 2.0.0 pins the same), libpetri `11.1.0`, rxjava
  `3.1.12`.

## Context

ADK Java 2.0 makes its graph workflow API stable (`Workflow`,
`ParallelWorkers` and the node classes drop `@Experimental`), stabilises
`App.rootNode` and agent modes (adding the `CHAT` and `TASK` modes to 1.15's
`SINGLE_TURN`) on the same RxJava stack, and tightens four security
defaults: file URIs reaching the model, `ContainerCodeExecutor`'s sandbox,
YAML `config_path`, and the dev server's source-dir confinement. Agent-rooted
apps otherwise run unchanged, and ADK merges 1.x fixes only on request, so
1.16.0 was skipped as a target.

[ADR 0002](0002-adk-version-compat.md)'s re-check procedure, run against
2.0.0. Of the 28 ADK classes the 1.15 code imports, 15 changed (6 of the 14
in main code). A `javap -public` diff over all 28 shows no removed member.
The bump's fixes import three classes new in 2.0: `flows.llmflows.FileUris`
in main code, `models.FileUriPolicy` and `models.DisallowedFileUriException`
in tests. The full build passes on 2.0.0 (374 tests, z3 proofs included,
none skipped) with the changes below.

The three bytecode claims in
[java/README.md](../../java/README.md#adk-java-200-behaviour-the-argument-relies-on)
still hold. `ParallelAgent.runAsyncImpl` is still
`Flowable.merge(Iterable).takeUntil(Predicate)`, and only a direct
sub-agent's escalation counts. `endInvocation` is still a private,
non-volatile `boolean`, read only in `BaseAgent.runWithCallbacks`,
`BaseLlmFlow.runOneStep` and `BaseLlmFlow.runLive`; nothing in `workflow/`
reads it. `Functions` still uses `concatMapEager`/`concatMapMaybe` and never
reads it.

## What moved under us

- **`GeminiLlmConnection.convertToServerResponse` takes a third argument**
  (2.0), the connection's `PendingTranscriptions` buffer, built with
  whether input transcriptions arrive in full. `VoiceVadEdgeAdkFoilTest`
  reflects on it and now passes a fresh buffer built with `false`. A
  VAD-only frame reads neither buffer and still falls through to the
  unknown-message error, so the foil stays green and `VadTapGemini` and
  `SyncGeminiLiveConnection` stay.
- **The `Runner` filters the caller's message before the agent sees it**
  (2.0). `Runner.runAsync` passes the new message through
  `FileUris.filterCallerContent` under the app's `FileUriPolicy`, then hands
  the result to the agent as `userContent()`. The default denies every file
  URI except the session's own artifacts and replaces each refused part with
  a text placeholder, so the agent still runs; only a policy built with
  `onDisallowed(DROP)` (no part left) or `onDisallowed(REJECT)` fails the
  message first. `PetriAgent` injects the filtered message on `USER_IN`,
  which `PetriAgentTurnsTest` now pins. The java/README and `PetriAgent`'s
  javadoc say how to admit trusted URIs.
- **`Runner.runLive` runs plugin callbacks around the agent** (2.0):
  `beforeRun`, `onEvent` through `processEvent`, the persist barrier, and an
  `afterRun` that also runs on cancel. Nothing of ours drives `runLive`
  through a plugin.
- **`SequentialAgent` and `LoopAgent` start the next sub-agent only after
  the previous one's last event is persisted** (1.16). The
  `Pattern{A,B,C}_AdkOnlyFoilTest`s still hold under `InMemoryRunner`. ADR
  0002's foil step named only `*AdkFoil*`, which misses them; it now runs
  `*AdkFoil*,*AdkOnlyFoil*`.

## Defects the bump surfaced, fixed with it

- **The live path skipped 2.0's caller-content checks.** ADK's own live flow
  (`BaseLlmFlow.sendLiveContent`) refuses a caller message with a function
  call and passes the rest through `FileUris.filterCallerContent`.
  `BidiPetriAgent.bridge` sent the caller's content straight to the
  connection, so a `gs://` URI from a client reached the model, which
  fetches it with the agent's credentials. The bridge now takes the
  `InvocationContext` instead of its `LiveRequestQueue` (a breaking change
  of an `@Experimental` API), reads the queue from it and runs three of
  `sendLiveContent`'s checks: the function-call refusal, the file-URI
  policy, and the user role for a message with no role and no function
  response. It refuses a policy that checks all content (below). A refusal
  at entry (a policy that checks all content, a context without a
  `LiveRequestQueue`) closes the caller's connection with the error and
  returns an error stream. `BidiPetriAgentTest` pins the placeholder, an
  admitted URI, `REJECT`, a function call, the user role (and none for a
  message that answers a tool), and the closed connection on a refused
  policy and on a context without a queue. It does not run the rest of
  `sendLiveContent`: the plugins' and the agent's before-model callbacks on
  the caller's content (`screenLiveInput`), and appending the user's turn to
  the session. A net's own model calls (`LlmStepSubnet`) run no plugin model
  callbacks either, as before the bump, so a guardrail written as a
  before-model callback sees neither the live caller's input nor a net's
  model traffic.
- **A policy that checks all content was silently not applied.**
  `FileUriPolicy.builder().checkAllContent()` asks ADK to check every model
  request inside `BaseLlmFlow`, history and tool output included. A net
  builds and sends its own model requests, so ADK never sees them.
  `PetriAgent` now fails the invocation under such a policy, on the turn and
  the live path, instead of running without the check. Honouring it inside
  a net would mean reimplementing ADK's package-private request filter; a
  caller checks URIs in its own tools and model instead.

- **genai 2 moved the exemplars off `v1beta`.** genai 2.0 defaults a Gemini
  Developer API client to `v1`, where the Live API, context caching, the
  `-latest` aliases and some preview models do not exist. ADK 2.0's `Gemini`
  compensates per request (`requestApiVersion`, set when the client is not
  Vertex AI and has the default version), but `SyncGeminiLlm` and
  `SyncGeminiLiveConnection` call genai directly. A plainly built client
  would have sent every live connection to `v1` and failed. Both now apply
  ADK's rule through `demos/GeminiBackend`; a version set on the client,
  and Vertex AI, are left alone. `SyncGeminiLlmTest` and
  `SyncGeminiLiveConnectionTest` pin the request path each one sends.
- **Part metadata failed every Vertex AI call of the exemplars.** genai
  refuses a part's `partMetadata` on Vertex AI before sending (parts
  converted from A2A carry it), and ADK 2.0's `Gemini` and
  `GeminiLlmConnection` clear it there. `GeminiBackend.contentsFor` now does
  the same for both exemplars, history frames included; the same two tests
  pin it on both backends.

## Inert for us

- `Event`'s `partial`, `turnComplete` and `finalResponse` are unchanged;
  2.0 only drops `@Experimental` annotations.
- `BaseLlmFlow`'s loop exit tests `endOfAgent()` where it tested
  `endInvocation()`; `EventActions.endInvocation()` is a deprecated alias of
  `endOfAgent` in both versions.
- `BaseAgent.createInvocationContext` renamed `keepBranch` to `asNode`; a
  root agent with no node path behaves as before. The `Runner` refuses only
  an `LlmAgent` in the tree that sets a mode; `PetriAgent` has none.
- `AgentTransfer` restricts `agent_name` to an `enum` only on the node path.
  On the classic path it still records any string and `BaseLlmFlow` still
  throws "Agent not found", so `TransferUnknownTargetAdkFoilTest` stands.
- `InvocationContext` only adds fields (`fileUriPolicy`, `isolationScope`,
  `nodeContext`, a step counter). `ToolContext` adds an optional state
  schema. `EventActions.deepMerge` keeps nested nulls; we never merge.
  `LiveRequestQueue` buffers unboundedly instead of rejecting.
- `Gemini.connect` merges `GenerateContentConfig` tools and safety settings
  into the live config. The protected `connectLiveTransport` seam that
  `VadTapGemini` wraps is unchanged.
- The `ContainerCodeExecutor` sandbox, YAML `config_path` confinement and the
  dev server's `confine-to-source-dir` default: nothing of ours uses them.

## Workarounds that stay

- `SyncGeminiLlm`: `Gemini.sendRequest` still ends in `thenApplyAsync` with
  no executor.
- `VadTapGemini` and `SyncGeminiLiveConnection`: there is still no
  `voiceActivity` handling anywhere in 2.0.0.

## Benchmarks

`PetriAgentTurnBench` (hand-run JMH, `src/test/java/org/libpetri/adk/bench`;
its javadoc has the exact commands) drives a `PetriAgent` with a constant fake
model through `InMemoryRunner`. Each operation opens a session, runs one or
ten turns, closes the session's runner and deletes the session. `PetriAgent`
itself now calls ADK 2.0 API, so the 1.15.0 baseline ran from the last 1.15
revision (`aa26437`) with the same bench class; both ran one after the other
on the same quiet machine: 2 forks of 5 x 2 s measurements, `-prof gc`.

| Operation | ADK 1.15.0 | ADK 2.0.0 | Change |
|---|---|---|---|
| one-turn session, time | 181 ± 34 µs | 184 ± 39 µs | not resolvable |
| one-turn session, allocated | 314.8 KB | 314.6 KB | none |
| ten-turn session, time | 511 ± 119 µs | 492 ± 102 µs | not resolvable |
| ten-turn session, allocated | 721.3 KB | 741.1 KB | +2.7% |

The time error bars (99.9%) are 19 to 23% of the score, wider than the 10%
bar this bump set. The means differ by under 4%, in opposite directions for
the two operations, so the time numbers neither show nor rule out a change
of 10%. Allocation is precise to under 1%: a session's first turn
allocates the same on both versions, and 2.0 allocates 20.0 KB more over
the nine later turns (2.2 KB each). The bump does not trace the cause.

## What 2.0 opens

ADK Java's graph API mirrors ADK Python 2's: `Workflow.edges()` lists public
`Edge` records, and a custom node is a `BaseNode` whose `runNode` can run
child nodes through `Context.runNode`. [ADR 0011](0011-adk-java-1.13.md)
already judged the 1.13 API enough for a Java `from_workflow` and left it as
future work; 2.0 makes that API non-experimental, so a compiler can depend on
it under semver. [ADR 0014](0014-java-node-architecture.md) starts that
port: the Java node architecture and its first slice, a compiled linear
workflow.

## Next-bump procedure

[ADR 0002](0002-adk-version-compat.md#next-bump-re-check-procedure), with the
foil step's second glob and step 5's check of the request rules
`demos/GeminiBackend` mirrors and of the live ones it does not (its javadoc
lists them). Also re-read
`BaseLlmFlow.sendLiveContent` against `BidiPetriAgent.bridge`'s caller-content
checks, and `FileUris`/`FileUriPolicy` for a check that a net's own model
requests would have to carry.
