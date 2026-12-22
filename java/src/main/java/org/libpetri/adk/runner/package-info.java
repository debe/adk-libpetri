/**
 * Runner-facing ADK integration APIs.
 *
 * <p>The turn-based path built from {@code PetriAgent.builder},
 * {@code LlmAgentSubnet}, and
 * {@code SessionExecutorRegistry.strongOwned()}/
 * {@code SessionExecutorRegistry.cleanerOwned()} is stable: a breaking
 * change needs a major release. It preserves the contract that each
 * {@code runAsync} invocation emits one final event.
 *
 * <p>SSE streaming via {@code StreamingLlmAgentSubnet} with
 * {@code RunConfig.StreamingMode.SSE}, and BIDI/live via
 * {@code PetriAgent.Builder.live}, {@code BidiPetriAgent}, and
 * {@code LiveConnection}, are beta surfaces: they may change incompatibly in
 * any release.
 * {@code LiveConnection} is genai-transport-specific by design.
 */
package org.libpetri.adk.runner;
