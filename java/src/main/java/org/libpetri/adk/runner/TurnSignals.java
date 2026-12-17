package org.libpetri.adk.runner;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.libpetri.core.Place;

/**
 * Signals a turn's end places ({@link TurnEnds}) and waits for the net to
 * take them: what {@link PetriAgent} and {@link NetNodeBase} do when a turn
 * ends without its answer, so the session's next turn is admitted only once
 * the old turn can no longer reach it.
 */
final class TurnSignals {

    // The logger PetriAgent's turn-release warnings have always gone to.
    private static final System.Logger LOG = System.getLogger(PetriAgent.class.getName());

    /** How long a turn's end waits for the net to take its turn-end signals. */
    static final Duration SIGNAL_TAKEN_TIMEOUT = Duration.ofSeconds(5);

    private TurnSignals() {}

    /**
     * Signals every abort place the runner declares; the returned future
     * completes once each signal is deposited or refused.
     */
    static CompletableFuture<Void> signalAborts(PetriRunner runner) {
        // A closed runner refuses the token and completes the future too.
        return signal(runner, TurnEnds.abortPlaces(runner)).handle((deposited, error) -> null);
    }

    /**
     * Signals each place of {@code places}; the returned future completes
     * once each signal is deposited or refused, with whether any was
     * deposited. A closed or draining runner refuses them all. An exceptional
     * send is indeterminate: e.g. an event store may throw after the deposit.
     */
    static CompletableFuture<Boolean> signal(PetriRunner runner, List<Place<Void>> places) {
        List<CompletableFuture<Boolean>> signals;
        try {
            signals = places.stream().map(runner::signal).toList();
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
        return CompletableFuture.allOf(signals.toArray(CompletableFuture<?>[]::new)).thenApply(done ->
                signals.stream().anyMatch(CompletableFuture::join));
    }

    /**
     * The places of {@code places} that some transition of {@code runner}'s
     * net consumes: only those are waited on, since a signal nothing takes
     * would stay on its place for good.
     */
    static List<Place<Void>> consumed(PetriRunner runner, List<Place<Void>> places) {
        var taken = new HashSet<String>();
        for (var t : runner.net().transitions()) {
            for (var in : t.inputSpecs()) taken.add(in.place().name());
        }
        var consumed = new ArrayList<Place<Void>>();
        for (var place : places) {
            if (taken.contains(place.name())) consumed.add(place);
        }
        return consumed;
    }

    /**
     * Runs {@code release} once {@code deposited} has completed and every
     * place of {@code signals} reads empty in the runner's marking: the net
     * has taken the turn-end signals. Each stock consumer of them is a
     * priority 30 or 31 token mover, so this is quick; a net that leaves one
     * on its place is waited for at most {@link #SIGNAL_TAKEN_TIMEOUT}, then
     * released anyway. The wait runs on a virtual thread of its own:
     * {@code deposited} completes on the orchestrator thread, which must stay
     * free to take the signals.
     *
     * <p>With no signal to wait for, the release still hops and first takes
     * one snapshot, as {@code PetriAgent}'s release of an answered turn does:
     * a failed turn settles on the orchestrator thread inside the event
     * store's append of the failure, and releasing there would bind the next
     * turn's span before the failed firing's span is out.
     */
    static void releaseOnceTaken(PetriRunner runner, CompletableFuture<?> deposited,
                                 List<Place<Void>> signals, Runnable release) {
        deposited.whenComplete((accepted, error) -> Thread.ofVirtual()
                .name("petri-agent-turn-release")
                .start(() -> {
                    try {
                        awaitTaken(runner, signals);
                    } finally {
                        release.run();
                    }
                }));
    }

    /**
     * Waits until every place of {@code signals} reads empty in the runner's
     * marking, for at most {@link #SIGNAL_TAKEN_TIMEOUT}, or until the runner
     * can no longer be snapshotted.
     */
    static void awaitTaken(PetriRunner runner, List<? extends Place<?>> signals) {
        awaitTaken(runner, signals, true);
    }

    /** A node must not rebind its scope under the old turn, even on a slow executor. */
    static void awaitTaken(PetriRunner runner, List<? extends Place<?>> signals, boolean bounded) {
        long deadline = System.nanoTime() + SIGNAL_TAKEN_TIMEOUT.toNanos();
        try {
            while (!taken(runner, signals, !bounded)) {
                if (bounded && System.nanoTime() - deadline >= 0) {
                    LOG.log(System.Logger.Level.DEBUG,
                            "turn-end signals {0} still marked after {1}; admitting the next turn",
                            signals, SIGNAL_TAKEN_TIMEOUT);
                    return;
                }
                Thread.sleep(1);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            if (!bounded) throw new IllegalStateException("interrupted waiting for turn abort", e);
        } catch (RuntimeException e) {
            // Drain refuses snapshots but still processes queued signals. A
            // node must retire this runner rather than reuse its scope.
            if (!bounded) throw e;
            LOG.log(System.Logger.Level.DEBUG, "turn-end signals not observable; admitting the next turn", e);
        }
    }

    private static boolean taken(PetriRunner runner, List<? extends Place<?>> signals, boolean requireFresh) {
        var snapshot = runner.snapshot();
        // ENV-014: a timed-out request can return a publication from before
        // the deposit. It is always flagged as not a restore point.
        if (requireFresh && !snapshot.isRestorePoint()) return false;
        var marking = snapshot.marking();
        for (var place : signals) {
            var tokens = marking.get(place.name());
            if (tokens != null && !tokens.isEmpty()) return false;
        }
        return true;
    }
}
