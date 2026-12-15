/**
 * ADK 2 graph {@code Workflow}s compiled into libpetri nets, run as ADK nodes
 * ({@code PetriWorkflow}) and proved with Z3. The Java counterpart of the
 * Python port's {@code adk_libpetri.workflow} (ADR 0014).
 *
 * <p>Experimental: this first slice compiles linear graphs of function nodes
 * and refuses everything else; it may change in any release.
 */
package org.libpetri.adk.workflow;
