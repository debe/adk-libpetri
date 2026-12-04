# Stock subnets (SUB)

Each stock subnet's structure is fixed by `fixtures/nets/<name>.json`.

- **SUB-001** `LlmStep`: BeforeModel (continue or short-circuit), LlmCall
  (success or typed `LlmError`), AfterModel, OnModelError (fails the
  transition without a recovery callback).
- **SUB-002** `Router`: transfer beats tool calls beats answer; exactly one
  branch per response.
- **SUB-003** `ToolDispatch`: one batch in, one results batch out; a per-call
  failure or unknown tool becomes that call's `{error, exceptionType}`
  response; an empty batch fails the transition.
- **SUB-004** `TransferRouter`: a known name lands on its own place, anything
  else on `_unknown`, which emits a typed error event.
- **SUB-005** `PersistState`: the single consumer of `legacySessionWrite`;
  each `append_event` is bounded by an action timeout (default 5 s), and
  appends are serialised.
- **SUB-006** `LlmAgent`: one turn at a time under `turnPermit`; every turn
  ends through EmitAnswer, EmitTransfer, ReleaseAborted, FailTurn or
  FailAborted, each returning the permit. AbortTurn (priority 30) marks
  `LlmAgent_aborted`, and the permit stays with the aborted turn until its
  in-flight result lands and DropLate_<q> drops it; then ReleaseAborted
  returns it. FailTurn and FailAborted take `turnFailed` and return the
  permit at once. An abort that finds an input queued and no turn in flight
  is that input's own: WithdrawQueued (priority 31, inhibited by
  `LlmAgent_turnActive`) drops both. DropAbort drops an abort that finds
  neither, DropAbortWhileAborting one that arrives while a turn is aborting,
  DropFailed a failure signal with no turn to end.
- **SUB-007** `LlmAgent` reask budget: BuildPrompt seeds N; ReAsk (priority
  10) consumes one; the inhibitor-guarded fallback (priority -10) answers when
  none is left; the turn's end resets the budget.
- **SUB-008** `LlmAgent` conversation: every re-ask carries the whole
  invocation, the model's call turn verbatim before its response turn.
- **SUB-009** `LlmStreamingStep`: each chunk is injected as it arrives, then
  one merged terminal response; EmitChunk (priority 20) emits partials in
  arrival order. A partial whose event cannot be built goes to
  `LlmStreamingStep_unsentPartial`, which DropUnsent drops, and the stream
  goes on.
- **SUB-010** `StreamingLlmAgent`: the `LlmAgent` shell over
  `LlmStreamingStep`. EmitChunk reads `LlmAgent_turnActive`, so a chunk
  queued in the abort's firing pass does not stream; DropLateChunk takes it.
