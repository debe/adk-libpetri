package org.libpetri.adk.subnet;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.CancellationException;
import org.libpetri.core.TransitionContext;
import org.libpetri.runtime.PetriNetExecutor;

/**
 * The work a stock agent's turn has in flight: its model call, its tool
 * round or its stream.
 *
 * <p>{@code AbortTurn} keeps the turn's permit until its step chain lands, so
 * a model call or tool that never returned would hold the session for good.
 * The step actions register a way to cancel their work with {@link #track},
 * and {@code AbortTurn} {@link #cancel}s it, as ADK cancels an aborted
 * invocation's work. The cancelled action then puts its token where it would
 * have gone (a model call on the step's error branch, a tool round as one
 * error result per call, a stream as an empty terminal chunk), and the agent's
 * {@code DropLate} transitions take it, so {@code ReleaseAborted} returns the
 * permit. Work that starts while the aborted turn is unwinding is cancelled
 * at once; the next {@code StartTurn} clears that with {@link #reset}.
 *
 * <p>One {@code InFlight} serves one agent's action bindings, which a net
 * bound once may share across many sessions' runs, and a bound definition
 * instantiated twice shares between its instances. So it keeps its state per
 * run and per instance: {@link #track}, {@link #cancel} and {@link #reset}
 * take the firing's context and act on that run's and that instance's work
 * only. The run is the
 * {@link PetriNetExecutor} {@code PetriRunner} puts in every firing's
 * execution context. A run without one (a bare libpetri executor, or a
 * custom executor factory that drops the runner's context provider) is told
 * apart by its orchestrator thread instead: libpetri's executors run every
 * action of a run inline on that thread.
 */
final class InFlight {

    /** The message of a step cancelled by an abort. */
    static final String ABORTED = "the turn was aborted";
    /** The exception type a step cancelled by an abort reports. */
    static final String ABORTED_TYPE = CancellationException.class.getName();

    private static final class Run {
        boolean aborted;
        final Set<Runnable> work = new LinkedHashSet<>();
    }

    // Per run, then per agent instance in it. Weak: an ended run (its
    // executor, or its thread) is not kept.
    private final Map<Object, Map<String, Run>> runs = new WeakHashMap<>();

    /** The run {@code ctx} fires in. */
    private static Object runOf(TransitionContext ctx) {
        return ctx.hasExecutionContext(PetriNetExecutor.class)
                ? ctx.executionContext(PetriNetExecutor.class)
                : Thread.currentThread();
    }

    /**
     * The agent instance {@code ctx}'s transition belongs to: its name up to
     * the last {@code '/'} ({@code DEF.instantiate(prefix)} names every
     * transition {@code prefix/...}), or {@code ""} for an agent composed
     * as is. Two instances of one bound definition in one net share this
     * {@code InFlight}, and an abort of one must not cancel the other's work.
     */
    private static String instanceOf(TransitionContext ctx) {
        var name = ctx.transitionName();
        int slash = name.lastIndexOf('/');
        return slash < 0 ? "" : name.substring(0, slash);
    }

    /** The calling run's and instance's state; call under the lock. */
    private Run runFor(TransitionContext ctx) {
        return runs.computeIfAbsent(runOf(ctx), k -> new java.util.HashMap<>())
                .computeIfAbsent(instanceOf(ctx), k -> new Run());
    }

    /**
     * Registers {@code cancel} as work of the calling run's turn, run once if
     * the turn is aborted. Returns the handle to run when the work has ended,
     * or {@code null} when the turn is aborted already: the caller then
     * cancels at once and starts nothing.
     */
    Runnable track(TransitionContext ctx, Runnable cancel) {
        synchronized (runs) {
            var run = runFor(ctx);
            if (run.aborted) return null;
            run.work.add(cancel);
            return () -> {
                synchronized (runs) {
                    run.work.remove(cancel);
                }
            };
        }
    }

    /**
     * Cancels the calling run's work in flight, and any that starts before
     * {@link #reset}. The cancellations run here, inside {@code AbortTurn}'s
     * action on the orchestrator thread: each puts its step's token in place
     * and completes the step's firing, so the orchestrator takes that token
     * before it fires anything else, and no transition that ends the turn
     * (a {@code FailAborted}) can clear the turn ahead of it and leave the
     * token to the next one.
     */
    void cancel(TransitionContext ctx) {
        List<Runnable> work;
        synchronized (runs) {
            var run = runFor(ctx);
            run.aborted = true;
            work = new ArrayList<>(run.work);
            run.work.clear();
        }
        for (var each : work) {
            try {
                each.run();
            } catch (RuntimeException e) {
                System.getLogger(InFlight.class.getName()).log(
                        System.Logger.Level.WARNING, "cancelling an aborted turn's work failed", e);
            }
        }
    }

    /** A new turn starts on the calling run: its work runs. */
    void reset(TransitionContext ctx) {
        synchronized (runs) {
            runFor(ctx).aborted = false;
        }
    }
}
