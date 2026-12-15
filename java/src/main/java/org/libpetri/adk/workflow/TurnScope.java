package org.libpetri.adk.workflow;

import com.google.adk.agents.Context;
import java.util.Objects;
import java.util.Optional;

/**
 * One session's link between its long-lived net and the turn in flight: the
 * turn's node {@link Context}, which run actions run children on, and the
 * turn's failure. The turn gate admits one turn per session at a time, so
 * each field belongs to that turn.
 */
final class TurnScope {

    private volatile Context context;
    private volatile Throwable failure;

    void open(Context turn) {
        this.context = Objects.requireNonNull(turn, "turn");
        this.failure = null;
    }

    Context context() {
        Context turn = context;
        if (turn == null) {
            throw new IllegalStateException("no turn is open");
        }
        return turn;
    }

    void fail(Throwable error) {
        this.failure = error;
    }

    /**
     * Ends the turn: its failure, once, and the turn's context let go, so a
     * session's long-lived net does not hold the last invocation between turns.
     */
    Optional<Throwable> end() {
        Throwable error = failure;
        failure = null;
        context = null;
        return Optional.ofNullable(error);
    }
}
