package org.libpetri.adk;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks API as <b>beta</b>: it may change incompatibly, or be removed, in any
 * release. That covers SSE streaming, BIDI/live, checkpoints, compiled
 * workflows and blueprints.
 *
 * <p>Everything else, such as the turn-based core ({@code PetriAgent.builder},
 * the stock non-streaming subnets, the registry), follows semantic versioning:
 * a breaking change needs a major release. The one exception is the canonical
 * constructors of the subnets' {@code Config} records, which may change in a
 * minor; build those with their builders.
 */
@Documented
@Retention(RetentionPolicy.CLASS)
// FIELD and RECORD_COMPONENT matter as much as TYPE here: the beta surface
// includes colour constants and the nested Places/Transitions holders, and
// leaving them out made marking one a compile error rather than an omission.
@Target({ElementType.TYPE, ElementType.METHOD, ElementType.FIELD,
        ElementType.RECORD_COMPONENT, ElementType.CONSTRUCTOR})
public @interface Experimental {}
