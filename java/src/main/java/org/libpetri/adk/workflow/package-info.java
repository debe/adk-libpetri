/**
 * ADK 2 graph {@code Workflow}s compiled into libpetri nets, run as ADK nodes
 * ({@code PetriWorkflow}) and proved with Z3. The Java counterpart of the
 * Python port's {@code adk_libpetri.workflow} (ADR 0014).
 *
 * <p>Experimental: it compiles graphs of function nodes,
 * single-turn agents and joins, with
 * fan-out and fan-in, routed edges, several terminal nodes, cycles, node
 * timeouts, node retries as a loop in the net and opt-in waits for the user, and refuses everything
 * else ({@code WorkflowCompiler} lists both); it may change in any release.
 */
package org.libpetri.adk.workflow;
