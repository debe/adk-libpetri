# ADK adapter (AGT)

- **AGT-001** `PetriAgent` keeps one runner per session, created on the
  session's first invocation.
- **AGT-002** A turn injects the user content on `userIn` and returns the
  first non-partial event; under SSE, every partial up to and including it.
- **AGT-003** Every returned event carries the ADK invocation id.
- **AGT-004** A transition failure during a turn fails that turn and
  signals `turnAbort`, then `turnFailed` (each where the runner declares
  it), once per failure, so the session serves the next turn. In Python
  every abort place is signalled (the net's and each `inst/turnAbort`), then
  the `turnFailed` of the part that failed: an instance's own for its
  transitions, the net's for the rest.
- **AGT-008** One turn per session at a time, in arrival order (Python:
  `PetriAgent`, `PetriWorkflow` and `PetriNet`). A turn whose invocation is
  aborted or cancelled (Python: `abort_signal`, a cancelled task) or whose
  `Flowable` is disposed (Java) before its answer signals `turnAbort`, and
  the session keeps serving. A turn's end admits the next turn only once
  the net has taken the turn-end signals it sent (bounded), so one turn's
  abort never meets the next turn's input. A turn that throws in setup, or
  is disposed while queued, releases the next.
- **AGT-005** With tracing, one `petri.invocation.<agent>` span per
  invocation parents the transition spans, ended when the next invocation of
  the session supersedes it.
- **AGT-006** Live: without a live config the agent returns the egress
  stream; with one, the bridge pumps the request queue into the connection,
  hands server frames to the decoder, authors no events itself, and closes
  the connection on every outcome.
- **AGT-007** (Python) As a node inside an ADK `Workflow`, the node input is
  the turn's user content and the terminal event is the node's output.
