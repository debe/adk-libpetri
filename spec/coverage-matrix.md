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
| WF-001 | linear graphs only: `workflow/PetriWorkflowParityTest` (events, errors, null inputs, a child workflow, a failed turn resumed by id; two known differences: a rejected input's error event sits at the workflow's path, and resuming a finished turn by id writes one more output event at the workflow's path) | `workflow/test_runtime_parity.py`, `workflow/adk_samples/*` (ADK's own samples), `workflow/test_adk_2_16_parity.py` |
| WF-002, 008 | linear graphs only: `workflow/WorkflowCompilerTest`: arcs; every claim proven; four mutants (a second idle token, a minted permit, a start without the permit, an empty end that does not wait for idle nodes) each violate the claim their guard upholds; no run-id, resume or abort coverage yet | `workflow/test_compile.py`, `workflow/test_runtime_parity.py` |
| WF-003, 004, 007 | (Python only) | `workflow/test_compile.py`, `workflow/test_runtime_parity.py` |
| WF-009 | partial: `workflow/WorkflowCompilerTest` refuses every non-linear construct and option, but the compiler cannot see into a node's body, so it does not detect (or refuse) a node that reads session state | `workflow/test_compile.py`, `workflow/test_runtime_parity.py` |
| WF-005 | (Python only) | `workflow/test_compile.py`, `workflow/test_runtime_parity.py` (with `test_a_retry_rewinds_dynamic_children_only_after_a_childs_failure`), `workflow/test_adk_2_16_parity.py` (inherited and overridden retries in code and YAML, nested `PetriWorkflow` against nested `Workflow`, `node(..., retry_config=...)`) |
| WF-011 | partial (turn gate, a disposed turn drains, a failing net is discarded, also on a failure between turns, a failure fails the turn open when it comes, a turn waiting behind a close fails and starts no net, also when a transition fails during the close or comes between a discard and the rerun): `runner/NetNodeBaseTest`, `workflow/PetriWorkflowParityTest` | `workflow/test_turns_live.py`, `workflow/test_abort_queued_resume.py` |
| WF-010 | (Python only) | `workflow/adk_samples/loop_config/test_petri_yaml.py` |
| WF-006 | (Python only) | `workflow/test_runtime_parity.py::test_request_input_interrupts_and_resumes_like_adk`, the `test_*resumed_run*` cases there (retries after a resume), `workflow/test_adk_2_16_parity.py::test_a_resumed_child_retries_under_the_inherited_policy` |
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
