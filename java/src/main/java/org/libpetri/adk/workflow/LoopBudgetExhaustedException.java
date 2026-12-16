package org.libpetri.adk.workflow;

import org.libpetri.adk.Experimental;

/**
 * A compiled workflow's back edge was taken once more than its budget allows
 * in one turn (ADR 0007): the turn fails with this error, as the Python
 * port's {@code LoopBudgetExhausted} fails it, and the error event sits at the
 * workflow's own path.
 */
@Experimental
public final class LoopBudgetExhaustedException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final String from;
    private final String to;
    private final int budget;

    LoopBudgetExhaustedException(String from, String to, int budget) {
        super("back edge " + from + "->" + to + " exhausted its budget of " + budget);
        this.from = from;
        this.to = to;
        this.budget = budget;
    }

    /** The node the back edge leaves. */
    public String from() {
        return from;
    }

    /** The node the back edge enters. */
    public String to() {
        return to;
    }

    /** The traversals the edge allows per turn. */
    public int budget() {
        return budget;
    }
}
