# Runner (RUN)

- **RUN-001** Ingress is env-place injection only; injecting onto an
  undeclared place is an error; a drained runner refuses injects.
- **RUN-002** Egress is the hot `eventOut` stream; late subscribers miss
  earlier events.
- **RUN-003** A transition failure does not end the egress stream; it is
  published on a separate, non-terminating failure signal.
- **RUN-004** A net with `turnPermit` is seeded with one permit on a fresh
  start unless the initial marking names the place; a restore carries its own.
  A net with `turnAbort` or `turnFailed` (its own, or in Python an instance's
  `inst/turnAbort`, `inst/turnFailed`) has each declared as an env place.
- **RUN-005** An instantiated agent's prefixed permit must be seeded
  explicitly, or the start fails.
- **RUN-006** A checkpoint is the marking a drained run came to rest in,
  minus `eventOut` and the declared exclusions; any other ending has none.
- **RUN-007** Restore and initial marking are exclusive, except that a
  checkpoint found by `resume_from` supersedes the initial marking; a resumed
  run uses a fresh execution scope.
- **RUN-008** Action failures are logged, never silent.
- **RUN-009** The runner adds `PetriRunner_DrainEventOut`, which consumes
  each `eventOut` token once its event is sent, unless a transition of the
  net consumes, reads, inhibits or resets `eventOut` (Python: only for a net
  given as a `NetSpec`). Proofs check the net without it.
- **RUN-010** (Python) `close(timeout)` drains and waits up to `timeout`
  (default 30 s, `None` for no bound), then kills the run with a warning; it
  returns whether the run ended. `rests_as_started()` is `True` when no
  action is in flight and the marking, `eventOut` and the checkpoint
  exclusions aside, is the one the run started from.
