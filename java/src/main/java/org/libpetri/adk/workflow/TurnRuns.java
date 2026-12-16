package org.libpetri.adk.workflow;

import io.reactivex.rxjava3.disposables.Disposable;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import javax.annotation.Nullable;

/**
 * One turn's node runs in flight, and whether the turn is failing. The
 * turn's first failure cancels the runs in flight and lets no other start,
 * as ADK's scheduler does. A turn gets its own instance, which each of its
 * runs keeps: a callback that comes after its turn has ended (a cancelled
 * run's late error) touches only that ended turn, never the next one.
 *
 * <p>One lock, this instance's, guards the registry, the failing flag and
 * every run's subscription. Runs start on the net's orchestrator thread,
 * one at a time, but they settle, fail and cancel on whichever thread
 * their child ends on, and those take the lock. A run subscribes outside
 * it, so no foreign code runs under it: with an inline scheduler the
 * child's body runs inside {@code subscribe}, and a sibling's failure on
 * another thread is not held up behind that body. (With an inline
 * scheduler sibling bodies run one at a time on the orchestrator thread
 * either way, as they run one at a time natively.) No test pins this
 * choice. A cancel that lands while a run subscribes ends the run, and the
 * run disposes the child it started. The body may have begun by then, as
 * it may natively when a node starts just before its sibling's failure is
 * handled.
 */
final class TurnRuns {

    private final Set<Run> running = new LinkedHashSet<>();
    private final Map<String, Object> outputs = new ConcurrentHashMap<>();
    private boolean failing;

    /** A new run of this turn; {@code giveBack} hands its idle token (and permit) back. */
    Run run(Runnable giveBack) {
        return new Run(giveBack);
    }

    /**
     * Fails the turn: no run starts after this, and the runs in flight are
     * cancelled, as on a run's own failure.
     */
    void failTurn() {
        List<Run> cancels;
        synchronized (this) {
            failing = true;
            cancels = new ArrayList<>(running);
            running.clear();
        }
        cancels.forEach(Run::cancel);
    }

    /**
     * Records {@code node}'s latest output this turn, which a join takes for
     * it when a later run of it had none, as ADK's scheduler keeps each
     * node's latest output for a turn. It fills a join's input; it decides
     * nothing the net decides.
     */
    void recordOutput(String node, Object output) {
        outputs.put(node, output);
    }

    @Nullable Object latestOutput(String node) {
        return outputs.get(node);
    }

    /**
     * One node run's end, whichever comes first: the child settling, a
     * failure, or a cancel because a sibling failed. Only the first writes
     * outputs, and every end hands the idle token back.
     */
    final class Run {
        private final AtomicBoolean ended = new AtomicBoolean();
        private final CompletableFuture<Void> done = new CompletableFuture<>();
        private final Runnable giveBack;
        private @Nullable Disposable subscription;

        private Run(Runnable giveBack) {
            this.giveBack = giveBack;
        }

        /** Completes once the run has ended and written its outputs. */
        CompletableFuture<Void> done() {
            return done;
        }

        /**
         * Starts the child unless the turn is failing or the run has ended.
         * Returns false, and starts nothing, if so; the caller ends the run.
         */
        boolean start(Supplier<Disposable> subscribe) {
            synchronized (TurnRuns.this) {
                if (failing || ended.get()) {
                    return false;
                }
                running.add(this);
            }
            Disposable started = subscribe.get();
            synchronized (TurnRuns.this) {
                if (!ended.get()) {
                    subscription = started;
                    return true;
                }
            }
            started.dispose();  // settled, or cancelled, while it started
            return true;
        }

        /** Ends the run with {@code outputs}; false if it had already ended. */
        boolean end(Runnable outputs) {
            if (!ended.compareAndSet(false, true)) {
                return false;
            }
            finish(outputs);
            return true;
        }

        /**
         * Ends the run with a failure's {@code outputs}, then fails the turn:
         * no run starts after this, and the runs in flight are cancelled. A
         * run that had already ended (a cancelled run's late error) does nothing.
         */
        void fail(Runnable failure) {
            if (!ended.compareAndSet(false, true)) {
                return;
            }
            synchronized (TurnRuns.this) {
                failing = true;
            }
            finish(failure);
            failTurn();
        }

        /** Disposes the child's run and ends with no outputs. */
        private void cancel() {
            Disposable started;
            synchronized (TurnRuns.this) {
                if (!ended.compareAndSet(false, true)) {
                    return;
                }
                started = subscription;
            }
            if (started != null) {
                started.dispose();
            }
            finish(() -> { });
        }

        private void finish(Runnable outputs) {
            try {
                giveBack.run();
                outputs.run();
            } finally {
                synchronized (TurnRuns.this) {
                    running.remove(this);
                    subscription = null;
                }
                done.complete(null);
            }
        }
    }
}
