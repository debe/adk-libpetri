package org.libpetri.adk.runner;

import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.subjects.CompletableSubject;
import java.util.ArrayDeque;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * One turn at a time per session, in arrival order ({@link PetriAgent}).
 *
 * <p>Two invocations can run on one session at once: ADK's {@code Runner}
 * sequences a session's runs per {@code Runner} instance only, and releases
 * the next run as soon as one is disposed, even one disposed while it was
 * still waiting. A session's net answers on one egress, and a turn takes the
 * first answer it sees there, so two turns listening at once would take each
 * other's answers. Each
 * {@link PetriRunner} holds one gate, and every turn on it runs through
 * {@link #admit}: a turn is admitted once the turn queued before it has
 * ended.
 *
 * <p>The queue is an explicit FIFO of entries under one lock. A released
 * gate admits the first entry still queued, skipping those disposed while
 * they waited, in a loop: a run of disposed turns never unwinds as nested
 * calls, however long it is. Disposed while queued, an entry is skipped; a
 * turn admitted and disposed before its body ran releases the gate itself.
 */
final class TurnGate {

    private static final int QUEUED = 0;
    private static final int RUNNING = 1;
    private static final int CANCELLED = 2;

    /** One turn's place in the queue. */
    private static final class Entry {
        final CompletableSubject admitted = CompletableSubject.create();
        // QUEUED, then RUNNING once its body runs or CANCELLED once disposed
        // before that; one CAS each way, so never both.
        final AtomicInteger state = new AtomicInteger(QUEUED);
        boolean granted;   // under lock: this entry holds the gate
    }

    private final Object lock = new Object();
    private final ArrayDeque<Entry> queue = new ArrayDeque<>();
    private boolean held;      // under lock: an admitted turn has not released yet
    private boolean pumping;   // under lock: some thread is admitting
    private boolean repump;    // under lock: admit again before stopping

    /**
     * The turns waiting for the gate, disposed ones not yet skipped included.
     * For tests, which wait on it rather than on a sleep.
     */
    int queued() {
        synchronized (lock) {
            return queue.size();
        }
    }

    /**
     * {@code turn}, run once every turn admitted before it has ended. The turn
     * is handed its release, which it must run exactly when it ends; the
     * subscription to the returned {@code Flowable} is what queues it, so a
     * turn nobody subscribes to never holds up the session. Disposed while
     * still queued, it leaves the queue without running. A {@code turn} that
     * throws instead of returning its {@code Flowable} is released at once,
     * and the returned {@code Flowable} fails with the throw.
     */
    <T> Flowable<T> admit(Function<Runnable, Flowable<T>> turn) {
        return Flowable.defer(() -> {
            var entry = new Entry();
            var released = new AtomicBoolean();
            Runnable release = () -> {
                if (released.compareAndSet(false, true)) releaseGate();
            };
            synchronized (lock) {
                queue.add(entry);
            }
            pump();
            return entry.admitted
                    .andThen(Flowable.defer(() -> {
                        if (!entry.state.compareAndSet(QUEUED, RUNNING)) return Flowable.<T>empty();
                        try {
                            return turn.apply(release);
                        } catch (Throwable t) {
                            // The turn never got a Flowable to end, so it never
                            // releases; the error alone runs no doOnCancel.
                            release.run();
                            throw t;
                        }
                    }))
                    .doOnCancel(() -> {
                        // Disposed before its body ran: skipped if still queued,
                        // and if the gate was already its own, handed on.
                        if (!entry.state.compareAndSet(QUEUED, CANCELLED)) return;
                        boolean granted;
                        synchronized (lock) {
                            granted = entry.granted;
                        }
                        if (granted) release.run();
                    });
        });
    }

    private void releaseGate() {
        synchronized (lock) {
            held = false;
        }
        pump();
    }

    /**
     * Admits the first live entry while the gate is free, iteratively. A
     * thread that finds another admitting leaves it a note to look again, so
     * a release from inside an admission (a turn that ends at once) loops
     * here instead of nesting.
     */
    private void pump() {
        synchronized (lock) {
            if (pumping) {
                repump = true;
                return;
            }
            pumping = true;
        }
        while (true) {
            Entry next = null;
            synchronized (lock) {
                repump = false;
                while (!held && !queue.isEmpty()) {
                    var entry = queue.poll();
                    if (entry.state.get() == CANCELLED) continue;
                    held = true;
                    entry.granted = true;
                    next = entry;
                }
                if (next == null) {
                    pumping = false;
                    return;
                }
            }
            next.admitted.onComplete();
        }
    }
}
