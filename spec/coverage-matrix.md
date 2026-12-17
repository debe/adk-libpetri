# Coverage matrix

Requirement -> the tests that cover it in each port. Paths are relative to
`java/src/test/java/org/libpetri/adk/` and `python/tests/`.

| Req | Java | Python |
|---|---|---|
| COL-001..004 | `subnet/*SubnetTest`, `demos/RawProviderPassthroughDemoTest` | `conformance/test_net_fixtures.py`, `demos/test_raw_provider_passthrough_demo.py` |
| COL-005 | (compile-time in Java) | `subnet/test_subnet_actions.py` (`NetSpec.compose` type check) |
| SUB-001 | `subnet/LlmStepSubnetTest` | `subnet/test_llm_step_subnet.py` |
| SUB-002 | `subnet/RouterSubnetTest` | `subnet/test_router_subnet.py` |
| SUB-003 | `subnet/ToolDispatchSubnetTest` | `subnet/test_tool_dispatch_subnet.py` |
| SUB-004 | `subnet/TransferRouterSubnetTest` | `subnet/test_transfer_router_subnet.py` |
| SUB-005 | `subnet/PersistStateSubnetTest` | `subnet/test_persist_state_subnet.py` |
| SUB-006..008 | `subnet/LlmAgentSubnetTest` | `subnet/test_llm_agent_subnet.py` |
| SUB-009..010 | `subnet/LlmStreamingStepSubnetTest`, `runner/PetriAgentSseTest` | `subnet/test_llm_streaming_step_subnet.py`, `runner/test_petri_agent_sse.py` |
| all SUB structure | `spec/SpecFixturesTest` | `conformance/test_net_fixtures.py` |
| RUN-001..008 | `runner/PetriRunnerTest`, `bridge/EventStoreToFlowableBridgeTest` | `runner/test_petri_runner.py`, `bridge/test_event_store_bridge.py`, `test_aio.py` |
| RUN-006..007 | `runner/SessionCheckpointTest` | `runner/test_session_checkpoint.py` |
| RUN-009 | `runner/PetriAgentTurnsTest` (`a_long_session_keeps_no_sent_events`) | `runner/test_petri_runner.py` (`test_a_specs_net_drains_event_out_unless_it_reads_it`), `runner/test_petri_agent_turns_live.py` |
| RUN-010 | (Python only) | `runner/test_session_idle.py` |
| AGT-001..004 | `runner/PetriAgentIntegrationTest` | `runner/test_petri_agent_integration.py`, `runner/test_failure_scope.py` (per-instance `turnFailed`) |
| AGT-002 (SSE) | `runner/PetriAgentSseTest` | `runner/test_petri_agent_sse.py` |
| AGT-005 | `bridge/OtelEventStoreTest`, `demos/MultiAgentDemoTest` | `bridge/test_otel_event_store.py`, `demos/test_multi_agent_demo.py` |
| AGT-006 | `runner/PetriAgentLiveTest`, `runner/BidiPetriAgentTest` | `runner/test_petri_agent_live.py`, `runner/test_bidi_petri_agent.py` |
| AGT-007 | (Python only) | `runner/test_petri_agent_integration.py` (Workflow node) |
| AGT-008 | `runner/PetriAgentTurnsTest`, `runner/TurnGateTest` | `runner/test_petri_agent_turns_live.py`, `workflow/test_turns_live.py`, `net/test_turns.py` |
| REG-001..006 | `runner/SessionExecutorRegistryTest`, `runner/SessionExecutorRegistryStrongOwnedTest`, `runner/SessionCheckpointTest` | `runner/test_session_registry_finalizer_owned.py`, `runner/test_session_registry_strong_owned.py`, `runner/test_session_checkpoint.py` |
| REG-007 | (Python only) | `runner/test_session_idle.py` |
| VER-001..006, 008 | `verify/StockSubnetProofsTest` | `verify/test_stock_subnet_proofs.py` |
| VER-007 | `verify/AdkNetInvariantsTest` | `verify/test_adk_net_invariants.py` |
| WF-001 | `workflow/PetriWorkflowParityTest` (linear: events, errors, null inputs, a child workflow, an enclosing workflow's retry (`an_enclosing_workflows_retry_runs_the_child_again_as_natively`); three known differences: a rejected input's error event sits at the workflow's path (under a node retry the net retries the rejection silently, each attempt reading the input again: an attempt it retries leaves no event, and a turn the rejection fails sends one error event at the workflow's path where natively each rejected attempt sends one at the node's path, `PetriWorkflowRetryParityTest.a_rejected_input_is_retried_by_the_net_with_its_events_at_the_workflows_path` and `a_rejected_attempt_the_net_retries_leaves_no_event`), resuming by id a finished turn that recorded an output writes one more output event at the workflow's path, and on an enclosing retry a node that finished with no output after sending an event runs again where natively it is replayed (`on_an_enclosing_retry_a_node_without_output_runs_again`); a replayed terminal output is sent for a delegating caller, as natively (`a_replayed_terminal_output_is_sent_for_a_delegating_caller_as_natively`), also when a sibling's retried failure withdraws the replayed terminal's claim before ADK adopts its output (`a_siblings_failure_between_a_replayed_claim_and_its_adoption_keeps_the_output`); a resume by invocation id of an invocation in which the node already ran is refused: a failed turn (`resuming_a_failed_turn_by_id_is_refused`), a finished turn with no output, where natively ADK writes nothing (`resuming_a_finished_turn_without_output_by_id_is_refused`), and a turn with events only at the workflow's own path (`resuming_a_turn_with_events_only_at_the_workflows_path_is_refused`), on every attempt in the call (`a_resume_by_id_under_an_enclosing_retry_is_refused_on_every_attempt`); reruns within one Runner call are served (`a_caller_reusing_a_run_id_runs_the_child_again_as_natively`), given a session service that returns a new `Session` per fetch; on a service that hands back one shared object a refused resume does not refuse the fresh turns after it, `workflow/SharedSessionResumeTest`), `workflow/PetriWorkflowDagParityTest` (fan-out, joins, branches, `maxConcurrency(2)` (two at once) and `maxConcurrency(1)` (native event order), a failure cancelling a blocked sibling), `workflow/PetriWorkflowRouteParityTest` (each route, DEFAULT, a selection that fires nothing, a routed `Event`, flag and number routes, two matched edges into one node, fan-in to a function node, two and three terminal outputs (ADK's error and count), a terminal with no output after one that answered (as a child node too), loops with and without a budget, an exhausted budget cancelling the runs in flight, a loop with no terminal, a join on a cycle, a join taking a predecessor's earlier output when its rerun has none, a terminal rerun with no output that still counts toward a conflict) | `workflow/test_runtime_parity.py`, `workflow/adk_samples/*` (ADK's own samples), `workflow/test_adk_2_16_parity.py` |
| WF-002, 008 | `workflow/WorkflowCompilerTest` and `workflow/WorkflowCompilerRoutesTest`: base bounds and turn proofs on linear, routed, fan-join, capped, multi-terminal and cyclic graphs; counterexamples for broken permits, join-arrival and terminal-output bounds, abort cleanup and credit accounting. `workflow/PetriWorkflowDagParityTest` and `workflow/AdkSeamsTest` check run ids; `workflow/PetriWorkflowParityTest` covers invocation-id refusal and enclosing-workflow reruns (WF-001). Java does not claim terminal conflict unreachable or support interruption. | `workflow/test_compile.py`, `workflow/test_runtime_parity.py` |
| WF-004 | `workflow/PetriWorkflowDagParityTest` (fan-join and native event order under a cap), `workflow/WorkflowCompilerTest` and `workflow/WorkflowCompilerRoutesTest` (arrival slots, kept arrivals and caps), `workflow/WorkflowTopologyProbeTest` (join readiness and slot rules) | `workflow/test_compile.py`, `workflow/test_adk_2_13_parity.py`, `workflow/test_adk_2_14_parity.py`, `workflow/test_topology_probe.py` |
| WF-007 | `workflow/PetriWorkflowRouteParityTest` (`a_budgeted_loop_within_its_budget_matches_native_over_two_turns`, `a_loop_past_its_budget_fails_the_turn_and_the_next_turn_is_budgeted_afresh`), `workflow/WorkflowCompilerRoutesTest` (arcs, unknown edge and budget range), `workflow/TurnModelTest` (spent-credit bounds) | `workflow/test_compile.py`, `workflow/test_runtime_parity.py`, `workflow/test_turn_claims.py` |
| WF-003 | `workflow/WorkflowCompilerRoutesTest` (`a_router_has_one_alternative_per_reachable_set_and_a_conflict_end_per_subset`, `a_selection_that_fires_nothing_lands_on_the_unmatched_place`), `workflow/PetriWorkflowRouteParityTest` (each route, DEFAULT, unmatched, an unconditional edge beside routes) | `workflow/test_compile.py`, `workflow/test_runtime_parity.py` |
| WF-009 | partial: `workflow/WorkflowCompilerTest` and `workflow/WorkflowCompilerRoutesTest` refuse every construct and option outside the Java scope (ADR 0014 decision 5), nodes on or after a cycle included (`a_node_on_or_after_a_cycle_is_checked`), but the compiler cannot see into a node's body, so it does not detect (or refuse) a node that reads session state | `workflow/test_compile.py`, `workflow/test_runtime_parity.py` |
| WF-005 | `workflow/WorkflowCompilerTest` (limits, refusal of workflow-level retry/timeout, retry arcs, concurrency ownership, the one-attempt fold and agreement of safety and turn verdicts on three shapes at `k=1,2`); `workflow/WorkflowTopologyProbeTest` (retry and cleanup on the unfolded run net); `workflow/PetriWorkflowRetryParityTest` (ADK retry decision, attempt events, timing differences for input decoding, terminal/join/cycle paths and sibling failure), `workflow/PetriWorkflowRetryClockTest` (backoff delays, failure and abort during backoff), `workflow/TurnRunsTest` (held, cancelled and failed attempts), `workflow/AdkSeamsTest` (ADK attempt state, decisions and delays, moved or unwritable members). An enclosing native retry of a compiled child is covered under WF-001. | `workflow/test_compile.py`, `workflow/test_runtime_parity.py` (with `test_a_retry_rewinds_dynamic_children_only_after_a_childs_failure`), `workflow/test_adk_2_16_parity.py` (inherited and overridden retries in code and YAML, nested `PetriWorkflow` against nested `Workflow`, `node(..., retry_config=...)`) |
| WF-011 | `workflow/PetriWorkflowAbortTest` (ADK event parity on disposal; end-marker race, stale snapshots, failed sends, queued and stray aborts), `workflow/PetriWorkflowRetryClockTest` (close during a live backoff serves the turn; after accepted abort it does not wait out that backoff), `runner/NetNodeBaseTest`, `workflow/PetriWorkflowParityTest` and `workflow/TurnRunsTest` (turn gate, refusal/close races, failed-runner discard and late callbacks). Java has no request-input resume. | `workflow/test_turns_live.py`, `workflow/test_abort_with_resume.py` |
| WF-012 | `workflow/TurnModelTest` (public proof verdicts and counterexamples), `spec/SpecFixturesTest` (turn models derived from Java run nets), `workflow/WorkflowTopologyProbeTest` (a violating witness per normalized compiler rule at `k=2`, including input/output arcs and XOR alternatives) | `workflow/test_turn_claims.py`, `workflow/test_turn_model_fixtures.py` (derive from the Java fixture run nets), `workflow/test_topology_probe.py` |
| WF-010 | (Python only) | `workflow/adk_samples/loop_config/test_petri_yaml.py` |
| WF-006 | (Python only) | `workflow/test_runtime_parity.py` (single, split and corrected replies, a correction alone finishing a parked run, retries after a resume), `workflow/test_adk_2_16_parity.py::test_a_resumed_child_retries_under_the_inherited_policy` |
| NET-001 | (Python only) | `net/test_yaml_nets.py` |
| NET-002..003 | (Python only) | `net/test_blueprint_parse.py`, `net/test_composition.py` (leading-dot types per file), `net/test_nu_join.py` (`match` and `relay` keys) |
| NET-004 | (Python only) | `net/test_yaml_nets.py`, `demos/patterns/yaml/*` |
| NET-005..007 | (Python only) | `net/test_yaml_nets.py`, `net/test_blueprint_parse.py` (action plans), `net/test_turns.py` (turns, inputs, node outputs), `net/test_nu_join.py` (`mint:`, the witness rule, late replies dropped by name) |
| NET-008 | (Python only) | `net/test_blueprint_parse.py`, `net/test_yaml_nets.py`, `net/test_loader_edges.py` |
| NET-009..010 | (Python only) | `net/test_composition.py`, `net/test_turns.py` (turnAbort, runner keys and teardown) |
| NET-011 | (Python only) | `net/test_prove.py`, `net/test_prove_scope.py`, `net/test_nu_join.py` (joins and relays), `net/test_honesty.py` (vacuity and scope), `net/test_prove_count.py`, `net/test_release.py` (total `eventOut` count at rest after 1–3 release-ordered turns; a drop violates the count but not deadlock freedom), `net/test_prove_alignment.py`, `net/test_prove_contract.py`, [native solver-input parity](../python/tests/conformance/test_smt_proof_parity.py), `demos/patterns/yaml/*` |
| NET-012 | (Python only) | `net/test_cli.py`, `net/test_prove_count.py` and `net/test_prove_contract.py` (format-1 claim fields, contract scopes and confirmed native witnesses) |
| NET-013 | (Python only) | `net/test_schema.py`, `net/test_authoring.py` |
| NET-014 | (Python only) | `demos/patterns/yaml/*` |
| NET-015 | (Python only) | `net/test_blueprint_parse.py`, `net/test_schema.py` |

## Demos and foils

| Demo | Java | Python |
|---|---|---|
| Multi-agent transfer | `demos/MultiAgentDemoTest` | `demos/test_multi_agent_demo.py` |
| Unknown transfer target (ADK foil) | `demos/TransferUnknownTargetAdkFoilTest` | `demos/test_transfer_unknown_target_adk_foil.py` (Python ADK raises `ValueError` instead) |
| Scroll-aware env place | `demos/ScrollAwareDemoTest` | `demos/test_scroll_aware_demo.py` |
| Checkpoint in ADK session history | `demos/AgentStateCheckpointStoreTest` | `demos/test_agent_state_checkpoint_store.py` |
| Direct model client | `demos/SyncGeminiLlmTest` | `demos/test_direct_genai_llm.py` (optional in Python) |
| Voice session | `demos/VoiceSessionDemoTest` | `demos/test_voice_session_demo.py` |
| VAD edges (ADK foil) | `demos/VoiceVadEdgeAdkFoilTest` | `demos/test_voice_vad_edge_adk_foil.py` (flipped: Python ADK keeps the edges) |
| Barge-in, VAD, Live recovery | `demos/voice/*SubnetTest` | `demos/voice/test_*_subnet.py` |
| Live connection exemplar | `demos/SyncGeminiLiveConnectionTest` | `demos/voice/test_genai_live_connection.py` |
| Patterns A/B/C | `demos/patterns/Pattern*DemoTest` | `demos/patterns/test_pattern_*_demo.py` |
| Patterns A/B/C as YAML blueprints | (Python only) | `demos/patterns/yaml/*` |
| Patterns A/B/C (ADK foils) | `demos/patterns/Pattern*_AdkOnlyFoilTest` | `demos/patterns/test_pattern_*_adk_only_foil.py` (against ADK 2 `Workflow`) |
