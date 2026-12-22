/**
 * Petri-net blueprints: a net written in YAML or JSON, run as an ADK node
 * ({@code PetriNet}) and proved by its own {@code prove:} claims. The Java
 * counterpart of the Python port's {@code adk_libpetri.net}, with the same
 * file format (ADR 0008, ADR 0015).
 *
 * <p>Experimental: it reads part of the format so far, refuses the rest by
 * name, and may change in any release.
 */
package org.libpetri.adk.net;
