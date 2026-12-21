package org.libpetri.adk.workflow;

import com.google.adk.agents.Context;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;

/**
 * One session's link between its long-lived net and the turn in flight: the
 * turn's node {@link Context}, which run actions run children on, the turn's
 * failure, and the turn's {@link TurnRuns}, new for each turn. The turn gate
 * admits one turn per session at a time, so each field belongs to that turn.
 */
final class TurnScope {

    private volatile Context context;
    private volatile Throwable failure;
    private volatile TurnRuns runs = new TurnRuns();

    void open(Context turn) {
        this.context = Objects.requireNonNull(turn, "turn");
        this.failure = null;
        this.runs = new TurnRuns();
    }

    Context context() {
        Context turn = context;
        if (turn == null) {
            throw new IllegalStateException("no turn is open");
        }
        return turn;
    }

    /**
     * The open turn's runs. A run action takes them as it fires, while its
     * turn is open: a turn ends only once every node is idle, so no action of
     * an ended turn is still to fire when the next opens.
     */
    TurnRuns runs() {
        return runs;
    }

    void fail(Throwable error) {
        this.failure = error;
    }

    /**
     * The turn is aborted ({@code Wf_AbortTurn}: its caller has gone): its
     * runs in flight are cancelled and no run of it starts after this, so
     * each hands back only its idle token, as ADK's cancel of a disposed
     * run sends nothing on. The turn's outcome is still read once.
     */
    void abort() {
        runs.failTurn();
    }

    /**
     * Gives the open turn's workflow node its output, or none, as the turn
     * ends ({@link ChildRuns#finishTurn}); with no turn open, nothing.
     */
    void output(@Nullable Object output, boolean carried) {
        Context turn = context;
        if (turn != null) {
            ChildRuns.finishTurn(turn, output, carried);
        }
    }

    /** Gives a terminal candidate to ADK only at the successful end of an interruptible workflow. */
    void complete(Object output) {
        context().requireNodeState().produceOutput(output);
    }

    /**
     * Ends the turn: its failure, once, and the turn's context and runs let
     * go, so a session's long-lived net does not hold the last invocation or
     * its outputs between turns. A late callback keeps its own turn's runs.
     */
    Optional<Throwable> end() {
        Throwable error = failure;
        failure = null;
        context = null;
        runs = new TurnRuns();
        return Optional.ofNullable(error);
    }
}
