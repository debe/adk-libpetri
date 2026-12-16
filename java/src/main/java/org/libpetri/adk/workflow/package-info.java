/**
 * ADK 2 graph {@code Workflow}s compiled into libpetri nets, run as ADK nodes
 * ({@code PetriWorkflow}) and proved with Z3. The Java counterpart of the
 * Python port's {@code adk_libpetri.workflow} (ADR 0014).
 *
 * <p>Experimental: it compiles route-free graphs of function nodes and
 * joins, with fan-in only through a {@code JoinNode} and one terminal node,
 * and refuses everything else; it may change in any release.
 */
package org.libpetri.adk.workflow;
