package org.libpetri.adk.workflow;

import com.google.adk.workflow.NodeExecutionState;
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
 * one at a time (an agent's child then hops to the invocation's scheduler),
 * but they settle, fail and cancel on whichever thread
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
    private final Map<String, NodeExecutionState> attempts = new ConcurrentHashMap<>();
    private final Object outputLock = new Object();
    private boolean failing;

    /**
     * A new run of this turn. Its outputs hand back what the run took;
     * {@code cancelled} puts it on the net's hand-back place instead, when
     * the run is cancelled or never starts, so the net, not the action,
     * decides when the node goes back.
     */
    Run run(Runnable cancelled) {
        return new Run(cancelled);
    }

    /**
     * Fails the turn: no run starts after this, and the runs in flight are
     * cancelled, as on a run's own failure. An abort ends the turn the same
     * way ({@code TurnScope.abort}).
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

    Map<String, Object> savedOutputs() {
        return Map.copyOf(outputs);
    }

    void restoreOutputs(Map<String, Object> previous) {
        outputs.putAll(previous);
    }

    /**
     * Records {@code state} as the latest attempt of the run at
     * {@code path}, and returns the attempt before it, if any: a retried
     * attempt continues that one's child runs, as ADK's attempts of a run
     * share them. It decides nothing the net decides.
     */
    @Nullable NodeExecutionState attempted(String path, NodeExecutionState state) {
        return attempts.put(path, state);
    }

    /**
     * The lock under which this turn's terminal runs clear and claim the
     * workflow node's output ({@link ChildRuns#run}): they run at the same
     * time, and each claim must find the output free. It orders only these
     * claims, not ADK's own writes of the output state. A function node's or
     * join's claim starts on the net's one orchestrator thread; an agent's
     * starts on the invocation's scheduler, so there the lock may be
     * contended. ADK decodes the child's input as it claims, so a function
     * node's slow decoding holds up the whole net ({@link ChildRuns#run}).
     */
    Object outputLock() {
        return outputLock;
    }

    /**
     * One node run's end, whichever comes first: the child settling, a
     * failure, a failure that the node's retry policy retries, or a cancel
     * because a sibling failed or the turn was aborted. Only the first
     * writes outputs: a cancel writes the hand-back token, every other end
     * the outputs it is given.
     */
    final class Run {
        private final AtomicBoolean ended = new AtomicBoolean();
        private final CompletableFuture<Void> done = new CompletableFuture<>();
        private final Runnable cancelled;
        private @Nullable Disposable subscription;

        private Run(Runnable cancelled) {
            this.cancelled = cancelled;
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
         * Ends the run with a retry's {@code outputs}, the retry token, which
         * holds what the run took: the turn goes on, as natively a node waiting
         * to retry cancels nothing. A run that had already ended (cancelled
         * by a sibling's failure) does nothing.
         */
        boolean hold(Runnable outputs) {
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
            finish(cancelled);
        }

        /**
         * Ends the run with the hand-back token: the child was cancelled, or
         * the run never started because the turn is failing. False if it had
         * already ended.
         */
        boolean cancelled() {
            if (!ended.compareAndSet(false, true)) {
                return false;
            }
            finish(cancelled);
            return true;
        }

        private void finish(Runnable outputs) {
            try {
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
