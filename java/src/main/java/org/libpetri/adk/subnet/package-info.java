/**
 * Reusable ADK Petri subnet definitions.
 *
 * <p>The turn-based path built from {@code PetriAgent.builder},
 * {@code LlmAgentSubnet}, and
 * {@code SessionExecutorRegistry.strongOwned()}/
 * {@code SessionExecutorRegistry.cleanerOwned()} is stable: a breaking
 * change needs a major release. It preserves the contract that each invocation
 * emits one final event.
 *
 * <p>Construct each subnet's {@code Config} record (and
 * {@code LlmStepSubnet.Callbacks}) with its builder or static factory: that
 * is the stable construction path. Canonical constructors, and with them
 * record patterns over these types, may change in a minor release as components
 * are added.
 */
package org.libpetri.adk.subnet;
