package org.libpetri.adk.runner;

import com.google.adk.events.Event;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.processors.PublishProcessor;
import java.lang.ref.SoftReference;
import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.WeakHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.libpetri.core.Arc;
import org.libpetri.core.EnvironmentPlace;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Token;
import org.libpetri.core.Transition;
import org.libpetri.event.EventStore;
import org.libpetri.adk.Experimental;
import org.libpetri.adk.bridge.EventStoreToFlowableBridge;
import org.libpetri.adk.bridge.TransitionFailure;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.runtime.BitmapNetExecutor;
import org.libpetri.runtime.CompiledNet;
import org.libpetri.runtime.ActionFailureHandler;
import org.libpetri.runtime.ExecutionContextProvider;
import org.libpetri.runtime.ExecutionEnvironment;
import org.libpetri.runtime.Marking;
import org.libpetri.runtime.PetriNetExecutor;
import org.libpetri.runtime.PrecompiledNetExecutor;
import org.libpetri.runtime.SnapshotResult;
import org.libpetri.runtime.TerminationReason;

/**
 * Per-session handle around a long-lived {@link PetriNetExecutor}.
 *
 * <p>One {@code PetriRunner} = one user's net = one orchestrator thread.
 * Built once at session start, kept alive across many user messages, and
 * shut down when the session ends.
 *
 * <h2>Where actions run</h2>
 * <p>libpetri calls {@code action.execute(ctx)} <i>inline</i>: it never
 * submits actions anywhere. Every transition action therefore runs on the
 * single thread hosting the orchestrator loop, the one taken from
 * {@link Builder#orchestratorExecutor(ExecutorService)}. Make that a
 * virtual-thread executor when actions block, since a blocking action holds
 * that thread and serialises the net for its duration. Fan-out needs an
 * explicit worker pool inside the action itself, the way
 * {@code ToolDispatchSubnet} takes a {@code dispatchExecutor}.
 * {@link Builder#actionExecutor(ExecutorService)}, despite its name, never
 * dispatched actions and is deprecated.
 *
 * <h2>Interaction model</h2>
 * <p>Two surfaces, deliberately asymmetric:
 * <ul>
 *   <li><b>Ingress (generic):</b> declare any number of typed env places
 *       via {@link Builder#environmentPlace(Place)} and inject tokens
 *       from any thread via {@link #inject(Place, Object)}. This is the
 *       <i>only</i> way external producers hand tokens to the net —
 *       chat content, scroll events, sensor readings, webhook payloads
 *       all go through this surface.</li>
 *   <li><b>Egress (narrow, ADK-specific):</b> {@link #adkEvents()} is a
 *       hot {@link Flowable} hard-wired to {@link AdkColours#EVENT_OUT}
 *       — it is the ADK {@code Runner} contract bridge, <i>not</i> a
 *       general observation API. For other egress paths, chain an
 *       {@link EventStore} decorator via {@link Builder#eventStore}
 *       (observability) or model the egress as an in-net transition
 *       action consuming a typed place (side effects).</li>
 * </ul>
 *
 * <h2>Executor impl is the caller's choice</h2>
 * <p>The underlying executor is typed against the
 * {@link PetriNetExecutor} interface, not a concrete impl. Choose
 * between {@link BitmapNetExecutor} (default, bitmap enablement
 * tracking) and {@link PrecompiledNetExecutor} (precompiles to
 * bytecode, typically faster for hot per-session nets) via
 * {@link Builder#executorFactory(ExecutorFactory)}, or supply your own
 * factory for debug-wrapped or other impls.
 *
 * <h2>Lifecycle</h2>
 * <ol>
 *   <li>{@link Builder#start()} builds the executor with the configured
 *       env places and event-store chain, then submits
 *       {@code executor.run()} to the caller-supplied orchestrator pool.</li>
 *   <li>{@link #inject(Place, Object)} (or {@link #envPlace(Place)} +
 *       {@code executor.inject(...)}) injects from any thread; returns
 *       a future that completes when the orchestrator has accepted
 *       the token.</li>
 *   <li>{@link #adkEvents()} returns the same hot Flowable on every
 *       call — late subscribers miss earlier events (PublishProcessor
 *       semantics).</li>
 *   <li>Teardown: choose by your caller-thread budget.
 *       {@link #drainAsync()} stops accepting new injects and returns
 *       immediately (fire-and-forget — right for {@code @OnClose} and
 *       other low-latency hooks). {@link #awaitTermination(Duration)}
 *       bounded-waits for the orchestrator to finish. {@link #shutdown()}
 *       composes them as drain-then-unbounded-wait — synchronous, blocks
 *       the calling thread.</li>
 * </ol>
 *
 * <h2>Skippable</h2>
 * <p>{@code PetriRunner} is convenience sugar over the
 * {@link PetriNetExecutor} interface for the ADK-integrated case.
 * Users who don't need the ADK egress bridge (libpetri-only demos,
 * tests) can construct a {@link PetriNetExecutor} directly via the
 * concrete builders — the interaction model (env-place inject +
 * EventStore observation) is the same.
 */
public final class PetriRunner implements AutoCloseable {

    private final PetriNet net;
    private final PetriNet structure;
    private final PetriNetExecutor executor;
    private final Map<Place<?>, EnvironmentPlace<?>> envPlaces;
    private final EventStoreToFlowableBridge bridge;
    private final Future<?> orchestratorTask;
    private final Set<String> checkpointExcludes;
    /** {@code PetriAgent}'s turns on this runner, admitted one at a time. */
    final TurnGate turnGate = new TurnGate();
    /**
     * {@code PetriAgent}'s turn-end signals for the latest transition failure,
     * complete once the net holds them: the failed turn waits for the net to
     * take them before it admits the next.
     */
    final AtomicReference<CompletableFuture<?>> failureSignals =
            new AtomicReference<>(CompletableFuture.completedFuture(null));
    /**
     * Set when {@code PetriAgent} signals a failure's turn-end places, cleared
     * by the next turn before its input goes in, which then waits for them to
     * be taken: a failure between turns has no turn of its own to wait.
     */
    final java.util.concurrent.atomic.AtomicBoolean failureSignalled =
            new java.util.concurrent.atomic.AtomicBoolean();
    /**
     * How many failures {@code PetriAgent} has signalled on this runner,
     * counted before each failure's aborts go out. A turn reads it right after
     * its input goes in, so a failure that ends the turn tells by its number
     * whether its abort went out before the input.
     */
    final java.util.concurrent.atomic.AtomicLong failuresSignalled =
            new java.util.concurrent.atomic.AtomicLong();
    /**
     * The number of the last failure whose turn-end signals are out. A turn
     * reads it before its input goes in: a failure numbered up to it came
     * before the turn, which waits for its signals to be taken and then goes
     * on past it.
     */
    final java.util.concurrent.atomic.AtomicLong failuresDone =
            new java.util.concurrent.atomic.AtomicLong();
    /**
     * Each failure once {@code PetriAgent} has signalled its turn-end places,
     * with its number; {@code null} while nothing handles this runner's
     * failures, and the turns then hear {@link #failures()} itself.
     */
    volatile PublishProcessor<HandledFailure> handledFailures;

    /** A failure whose turn-end signals are out, and its number. */
    record HandledFailure(TransitionFailure failure, long number) {}

    private PetriRunner(PetriNet net,
                        PetriNet structure,
                        PetriNetExecutor executor,
                        Map<Place<?>, EnvironmentPlace<?>> envPlaces,
                        EventStoreToFlowableBridge bridge,
                        Future<?> orchestratorTask,
                        Set<String> checkpointExcludes) {
        this.net = net;
        this.structure = structure;
        this.executor = executor;
        this.envPlaces = envPlaces;
        this.bridge = bridge;
        this.orchestratorTask = orchestratorTask;
        this.checkpointExcludes = checkpointExcludes;
    }

    /**
     * Type-safe lookup of a registered env-place handle. Throws
     * {@link IllegalArgumentException} if {@code place} was not
     * declared via {@link Builder#environmentPlace(Place)}.
     */
    @SuppressWarnings("unchecked")
    public <T> EnvironmentPlace<T> envPlace(Place<T> place) {
        Objects.requireNonNull(place, "place");
        EnvironmentPlace<?> env = envPlaces.get(place);
        if (env == null) {
            throw new IllegalArgumentException(
                    "Place " + place + " was not declared as an env place on this PetriRunner. "
                    + "Add .environmentPlace(" + place + ") to the builder.");
        }
        return (EnvironmentPlace<T>) env;
    }

    /** Whether {@code place} is declared as an env place on this runner. */
    public boolean declaresEnvironmentPlace(Place<?> place) {
        return envPlaces.containsKey(Objects.requireNonNull(place, "place"));
    }

    /**
     * Inject a token onto a registered env place. The returned future
     * completes when the orchestrator has accepted the token (not when
     * downstream actions are done — observe {@link #adkEvents()} or
     * an EventStore decorator for execution progress).
     */
    public <T> CompletableFuture<Boolean> inject(Place<T> place, T token) {
        Objects.requireNonNull(token, "token");
        return executor.inject(envPlace(place), token);
    }

    /**
     * Inject a pre-built {@link Token} onto a registered env place. Use this
     * overload for the unit token ({@link Token#unit()}) on a
     * {@link Place}{@code <Void>} signal place, which the value overload cannot
     * express (it rejects {@code null}). Prefer {@link #signal(Place)} for the
     * common void-signal case.
     */
    public <T> CompletableFuture<Boolean> inject(Place<T> place, Token<T> token) {
        Objects.requireNonNull(token, "token");
        return executor.inject(envPlace(place), token);
    }

    /**
     * Inject the unit token onto a {@link Place}{@code <Void>} signal place:
     * voice-activity edges, barge-in interrupts, {@link AdkColours#END_INVOCATION},
     * and every other control signal whose presence (not value) carries the
     * information. This is the void-shaped counterpart to
     * {@link #inject(Place, Object)}; both go through the same env-place surface,
     * so there is no reason to drop to {@link #executor()} for signals.
     */
    public CompletableFuture<Boolean> signal(Place<Void> place) {
        return executor.inject(envPlace(place), Token.unit());
    }

    /**
     * Hot {@link Flowable} of {@link Event} tokens produced into
     * {@link AdkColours#EVENT_OUT}. This is the ADK {@code Runner}
     * contract bridge — <b>not</b> a generic observation API. Multiple
     * subscribers share the upstream; late subscribers do not see past
     * events.
     */
    public Flowable<Event> adkEvents() {
        return bridge.asFlowable();
    }

    /**
     * Hot {@link Flowable} of transition failures on this net, one
     * {@code onNext} each, terminating only when the net does.
     *
     * <p>A failure does <b>not</b> terminate {@link #adkEvents()}. libpetri
     * contains an action failure to its own transition and keeps the
     * orchestrator running (EXEC-031); this runner keeps its egress alive to
     * match, so one failed tool call cannot end a session that is still
     * perfectly able to serve the next turn.
     *
     * <p>The cost is that a caller waiting for a turn's terminal event has to
     * decide for itself when a failure means that turn is over: merge this for
     * the life of the turn and drop it afterwards. {@code PetriAgent} does
     * exactly that. Without it, a transition that was going to produce the
     * turn's only {@code EVENT_OUT} would fail and the caller would wait
     * forever.
     *
     * <p>For observability rather than control flow, use the
     * {@link EventStore} decorator chain, which sees every failure whether or
     * not anyone subscribes here.
     */
    public Flowable<TransitionFailure> failures() {
        return bridge.transitionFailures();
    }

    /**
     * {@link #failures()} typed as {@code Throwable}.
     *
     * @deprecated Use {@link #failures()}, which keeps the
     *             {@link TransitionFailure} type.
     */
    @Deprecated
    public Flowable<Throwable> failureSignal() {
        return failures().cast(Throwable.class);
    }

    /**
     * Fire-and-forget drain — stops accepting new injects and lets
     * in-flight actions finish on the orchestrator thread. Returns
     * immediately; the orchestrator terminates and
     * {@link #adkEvents()} {@code onCompletes} on its own time. Use
     * this from latency-sensitive hooks ({@code @OnClose} etc.) where
     * blocking the caller is not acceptable.
     */
    public void drainAsync() {
        executor.drain();
    }

    /**
     * Wait up to {@code timeout} for the orchestrator to terminate.
     * Returns {@code true} if the orchestrator finished within the
     * budget, {@code false} on timeout. Call after {@link #drainAsync()}
     * (or any other path that triggers drain) when you need to confirm
     * teardown before proceeding. An interrupted wait returns
     * {@code false} with the interrupt status set again, so the caller can
     * tell it from a timeout with
     * {@code Thread.currentThread().isInterrupted()}.
     */
    public boolean awaitTermination(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        try {
            orchestratorTask.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
            return true;
        } catch (TimeoutException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (ExecutionException e) {
            // Orchestrator threw — task is done, just not happy. Counts
            // as terminated.
            return true;
        }
    }

    /**
     * Graceful synchronous shutdown — composes {@link #drainAsync()}
     * with an unbounded {@link #awaitTermination(Duration)}. Blocks
     * the calling thread until the orchestrator terminates and
     * {@link #adkEvents()} {@code onCompletes}. Use
     * {@link #drainAsync()} + {@link #awaitTermination(Duration)}
     * separately when caller-thread latency matters.
     */
    public void shutdown() {
        drainAsync();
        try {
            orchestratorTask.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException ignored) {
            // Orchestrator threw — task done.
        }
    }

    @Override
    public void close() {
        shutdown();
    }

    /** The net this runner runs (for the adapters' turn bookkeeping). */
    PetriNet net() {
        return net;
    }

    /**
     * The net as the caller built it, before the runner added its egress
     * drain. Unlike {@link #net()} it keeps the composition's subnet
     * membership ({@link PetriNet#subnetOf}), which the rebuilt net loses.
     */
    PetriNet structure() {
        return structure;
    }

    /** Direct access to the underlying executor for advanced uses. */
    public PetriNetExecutor executor() {
        return executor;
    }

    /**
     * Why the run ended, or {@link TerminationReason#RUNNING} while it is
     * still going: the executor's own state, read without reaching for
     * {@link #executor()}. Safe to read from any thread.
     */
    public TerminationReason terminationReason() {
        return executor.terminationReason();
    }

    /**
     * Whether the net is at rest: no transition is enabled and no action is
     * in flight. A long-lived net waiting on its environment places sits
     * here between inputs. libpetri does not synchronise this read with the
     * orchestrator thread, so from any other thread it is a hint: poll it
     * until it holds rather than act on a single read.
     */
    public boolean isQuiescent() {
        return executor.isQuiescent();
    }

    /**
     * The current marking of a running net, keyed by place name: libpetri's
     * {@code snapshot()}, the form {@link Builder#restore(Map)} takes back.
     * Only a result whose {@link SnapshotResult#isRestorePoint()} holds is
     * safe to restore from: while an action is in flight, the tokens it
     * consumed are in no place. A drained executor cannot be snapshotted.
     *
     * <p>A registry's session checkpoint is not taken this way: it drains
     * the runner first and saves the marking the run ended in (see
     * {@link SessionCheckpointStore}).
     */
    @Experimental
    public SnapshotResult snapshot() {
        return executor.snapshot();
    }

    /**
     * The marking a checkpoint saves, or empty when the run did not end in
     * one: the final marking of a run that drained to quiescence, minus the
     * places excluded from checkpoints (see
     * {@link Builder#excludeFromCheckpoint(Place...)}). Any other ending (a
     * run still going, stopped, interrupted, or ended at a terminal place)
     * has no marking to resume from.
     *
     * @throws IllegalArgumentException if the net declares two places with
     *         one name, which the name-keyed form cannot tell apart
     */
    Optional<Map<String, List<Token<?>>>> checkpointMarking() {
        if (terminationReason() != TerminationReason.QUIESCENT) {
            return Optional.empty();
        }
        Marking.resolveSnapshot(Map.of(), net.places());   // rejects shared names
        var marking = new LinkedHashMap<>(executor.marking().snapshot());
        marking.keySet().removeAll(checkpointExcludes);
        return Optional.of(marking);
    }

    /**
     * Start building a runner for {@code net}. The runner adds
     * {@link #DRAIN_EVENT_OUT}, which takes each {@code EVENT_OUT} token once
     * its event is sent, so a long session's marking does not grow, unless the
     * net touches {@code EVENT_OUT} itself.
     */
    public static Builder builder(PetriNet net) {
        return new Builder(net);
    }

    /**
     * Action-failure policy installed by the built-in {@link ExecutorFactory}
     * implementations.
     *
     * <p>Since libpetri 2.13 an unchecked throw from a transition action fails
     * <i>that transition only</i> and the tokens it consumed are lost
     * (EXEC-031); the orchestrator survives. libpetri's own default logs a
     * WARNING, but only when no {@code EventStore} recorded a
     * {@code TransitionFailed} for the failure. This builder defaults to
     * {@link EventStore#noop()}, whose append succeeds while recording
     * nothing, so on the default wiring libpetri considers the failure
     * observed and stays quiet, and a throwing action becomes a silent hole
     * in the marking. That is precisely the failure mode design commitment #2
     * ("the marking IS the state") exists to prevent, so the built-in
     * factories always install a handler.
     *
     * <p>Callers wanting different handling supply their own
     * {@link ExecutorFactory} (the documented extension point) rather than
     * a setter here, which would have to widen the factory's signature.
     * A custom factory that wants the standard behaviour should install
     * {@link ExecutorFactory#loudActionFailure()} rather than omit a handler,
     * since omitting one restores the silent hole described above.
     */
    /**
     * Compiled forms of the nets runners start, shared across sessions: a
     * {@link CompiledNet} is immutable, and a per-session runner otherwise
     * recompiles the same net on every start. Keyed by the net's identity
     * ({@code PetriNet} keeps {@code Object}'s equality), weakly; the values
     * are soft because a compiled net refers back to its net.
     */
    private static final Map<PetriNet, SoftReference<CompiledNet>> COMPILED = new WeakHashMap<>();

    static CompiledNet compiled(PetriNet net) {
        synchronized (COMPILED) {
            var ref = COMPILED.get(net);
            var compiled = ref == null ? null : ref.get();
            if (compiled == null) {
                compiled = CompiledNet.compile(net);
                COMPILED.put(net, new SoftReference<>(compiled));
            }
            return compiled;
        }
    }

    /** The transition a runner adds to take each {@code EVENT_OUT} token it has sent. */
    public static final String DRAIN_EVENT_OUT = "PetriRunner_DrainEventOut";

    private static final Map<PetriNet, PetriNet> DRAINED = new WeakHashMap<>();

    /**
     * {@code net} plus a transition that consumes each {@code EVENT_OUT} token.
     * The egress bridge sends an event when its token is added, so the token
     * itself is spent: without a consumer, a session's marking would grow by
     * one event per turn. A net that touches {@code EVENT_OUT} itself (an
     * input, read, inhibitor or reset arc) runs as given, and so does one
     * that declares {@code EVENT_OUT} terminal: its first event ends the run,
     * and libpetri rejects an input arc on a terminal place. Proofs check the
     * net without the drain, where tokens only pile up, so a bound they prove
     * on {@code EVENT_OUT} also holds for the running net. One drained net per
     * net, so sessions share its compiled form.
     */
    static PetriNet withEgressDrain(PetriNet net) {
        synchronized (DRAINED) {
            var known = DRAINED.get(net);
            if (known != null) return known;
            var running = drained(net);
            // A net kept as given is not cached: the value would hold its key.
            if (running != net) DRAINED.put(net, running);
            return running;
        }
    }

    private static PetriNet drained(PetriNet net) {
        var out = AdkColours.EVENT_OUT;
        if (!net.places().contains(out) || net.terminals().contains(out)) return net;
        for (var t : net.transitions()) {
            if (t.name().equals(DRAIN_EVENT_OUT)
                    || t.inputPlaces().contains(out)
                    || t.readPlaces().contains(out)
                    || t.inhibitors().stream().anyMatch(a -> a.place().equals(out))
                    || t.resets().stream().anyMatch(a -> a.place().equals(out))) {
                return net;
            }
        }
        var b = PetriNet.builder(net.name());
        net.places().forEach(b::place);
        net.transitions().forEach(b::transition);
        net.terminals().forEach(b::terminal);
        return b.transition(Transition.builder(DRAIN_EVENT_OUT)
                        .inputs(Arc.In.one(out))
                        .action(ctx -> {
                            ctx.input(out);
                            return CompletableFuture.completedFuture(null);
                        })
                        .build())
                .build();
    }

    private static final ActionFailureHandler LOUD_ACTION_FAILURE = (transition, cause) ->
            System.getLogger("org.libpetri.adk.runner").log(
                    System.Logger.Level.WARNING,
                    "Transition '" + transition.name() + "' action failed; its consumed tokens "
                            + "are lost (libpetri EXEC-031). The orchestrator continues.",
                    cause);

    /**
     * Strategy for constructing a {@link PetriNetExecutor}. Hides the minor
     * builder differences between {@link BitmapNetExecutor} and
     * {@link PrecompiledNetExecutor}. The library ships {@link #bitmap()} and
     * {@link #precompiled()}; callers can supply their own, for example a
     * debug-wrapped executor decorator.
     *
     * <p>A custom factory takes on the obligations the built-ins already
     * meet, and getting any of them wrong fails quietly rather than loudly:
     *
     * <ul>
     *   <li>Propagate {@code contextProvider} to the executor builder (e.g.
     *       {@code BitmapNetExecutor.builder(...).executionContextProvider(contextProvider)}).
     *       It carries the ambient {@link ExecutionContextProvider} configured
     *       on the builder, or {@link ExecutionContextProvider#NOOP} when none
     *       was set; drop it and transition actions lose ambient-context
     *       propagation such as tracing and baggage, and the stock agents
     *       tell their runs apart by the orchestrator thread instead of by
     *       the run's executor.</li>
     *   <li>Install an {@link ActionFailureHandler}, normally
     *       {@link #loudActionFailure()}. Without one, a throwing action is
     *       silent on this runner's default {@code EventStore.noop()} wiring
     *       and its consumed tokens vanish from the marking unreported.</li>
     *   <li>Apply every optional component of the {@link ExecutorSpec}:
     *       {@code restore}, {@code executionScope}, {@code environment} and
     *       {@code deadlineTolerance} (the built-ins show how). Each one is a
     *       {@link Builder} setting the caller asked for; dropped, a
     *       {@link Builder#resumeFrom resumed} session silently starts from
     *       an empty marking, minted names can collide with restored ones,
     *       and a virtual clock is ignored for the real one.</li>
     * </ul>
     *
     * <p>{@link ExecutorSpec} is constructed by the runtime, not by callers,
     * and may gain components as libpetri grows executor options. A factory
     * that reads it by accessor keeps compiling when it does; a new
     * component is one more thing to apply.
     *
     * <p>{@code orchestratorExecutor} hosts libpetri's own loop under
     * {@code run(Duration)}. Note that actions are invoked inline rather than
     * dispatched, so it does not dispatch anything on this path; see
     * {@link Builder#orchestratorExecutor(ExecutorService)}.
     */
    @FunctionalInterface
    public interface ExecutorFactory {
        PetriNetExecutor build(ExecutorSpec spec);

        /**
         * The action-failure policy the built-in factories install: log a
         * WARNING naming the transition and the token loss. Exposed so a custom
         * factory can reuse it instead of silently going without.
         */
        static ActionFailureHandler loudActionFailure() {
            return LOUD_ACTION_FAILURE;
        }

        /** Default: {@link BitmapNetExecutor}, on a compiled net shared by every session of the net. */
        static ExecutorFactory bitmap() {
            return spec -> {
                var b = BitmapNetExecutor.builder(spec.net(), spec.initialMarking())
                        .compiledNet(compiled(spec.net()))
                        .environmentPlaces(spec.envPlaces().toArray(EnvironmentPlace[]::new))
                        .eventStore(spec.eventStore())
                        .orchestratorExecutor(spec.orchestratorExecutor())
                        .executionContextProvider(spec.contextProvider())
                        .uncaughtActionHandler(LOUD_ACTION_FAILURE);
                spec.restore().ifPresent(b::restore);
                spec.executionScope().ifPresent(b::executionScope);
                spec.environment().ifPresent(b::environment);
                spec.deadlineTolerance().ifPresent(b::deadlineTolerance);
                return b.build();
            };
        }

        /** Precompiled: {@link PrecompiledNetExecutor}. Faster for hot per-session nets. */
        static ExecutorFactory precompiled() {
            return spec -> {
                var b = PrecompiledNetExecutor.builder(spec.net(), spec.initialMarking())
                        .environmentPlaces(spec.envPlaces().toArray(EnvironmentPlace[]::new))
                        .eventStore(spec.eventStore())
                        .orchestratorExecutor(spec.orchestratorExecutor())
                        .executionContextProvider(spec.contextProvider())
                        .uncaughtActionHandler(LOUD_ACTION_FAILURE);
                spec.restore().ifPresent(b::restore);
                spec.executionScope().ifPresent(b::executionScope);
                spec.environment().ifPresent(b::environment);
                spec.deadlineTolerance().ifPresent(b::deadlineTolerance);
                return b.build();
            };
        }
    }

    /**
     * Everything an {@link ExecutorFactory} needs to build one executor.
     * {@link Builder#start()} constructs it; callers only read it, and it may
     * gain components in any minor release as libpetri adds executor options.
     * The optional components are libpetri executor-builder options that are
     * left at libpetri's defaults when absent, and a factory must apply each
     * one that is present:
     *
     * <ul>
     *   <li>{@code restore}: a marking from {@code snapshot()} to resume
     *       from, instead of {@code initialMarking} (never both);</li>
     *   <li>{@code executionScope}: the scope minted names carry, which must
     *       be new for each resumed run;</li>
     *   <li>{@code environment}: an injectable clock (libpetri's
     *       {@link ExecutionEnvironment}), for tests that drive timed
     *       transitions without real waits;</li>
     *   <li>{@code deadlineTolerance}: slack before a missed deadline counts
     *       (libpetri's default is 5 ms; a virtual clock wants zero).</li>
     * </ul>
     */
    public record ExecutorSpec(
            PetriNet net,
            Map<Place<?>, List<Token<?>>> initialMarking,
            Optional<Map<String, List<Token<?>>>> restore,
            Collection<EnvironmentPlace<?>> envPlaces,
            EventStore eventStore,
            ExecutorService orchestratorExecutor,
            ExecutionContextProvider contextProvider,
            Optional<String> executionScope,
            Optional<ExecutionEnvironment> environment,
            Optional<Duration> deadlineTolerance) {

        public ExecutorSpec {
            Objects.requireNonNull(net, "net");
            Objects.requireNonNull(initialMarking, "initialMarking");
            Objects.requireNonNull(restore, "restore");
            Objects.requireNonNull(envPlaces, "envPlaces");
            Objects.requireNonNull(eventStore, "eventStore");
            Objects.requireNonNull(orchestratorExecutor, "orchestratorExecutor");
            Objects.requireNonNull(contextProvider, "contextProvider");
            Objects.requireNonNull(executionScope, "executionScope");
            Objects.requireNonNull(environment, "environment");
            Objects.requireNonNull(deadlineTolerance, "deadlineTolerance");
        }
    }

    public static final class Builder {
        private final PetriNet net;
        private final LinkedHashMap<Place<?>, EnvironmentPlace<?>> envPlaces = new LinkedHashMap<>();
        private EventStore primaryEventStore = EventStore.noop();
        private ExecutorService actionExecutor;
        private ExecutorService orchestratorExecutor;
        private Map<Place<?>, List<Token<?>>> initialMarking = Map.of();
        private ExecutorFactory executorFactory = ExecutorFactory.bitmap();
        private ExecutionContextProvider contextProvider = ExecutionContextProvider.NOOP;
        private AtomicReference<PetriNetExecutor> deferredExecutorRef;
        private Map<String, List<Token<?>>> restore;
        private boolean restoreIsCheckpoint;
        private final Set<String> checkpointExcludes =
                new TreeSet<>(Set.of(AdkColours.EVENT_OUT.name()));
        private String executionScope;
        private ExecutionEnvironment environment;
        private Duration deadlineTolerance;

        private Builder(PetriNet net) {
            this.net = Objects.requireNonNull(net, "net");
        }

        /**
         * Declare {@code place} as an env place — external producers can
         * inject tokens onto it via {@link PetriRunner#inject(Place, Object)}.
         * Each call wraps {@code place} in a fresh
         * {@link EnvironmentPlace}. Use
         * {@link #environmentPlace(EnvironmentPlace)} instead if you
         * already hold a pre-built {@code EnvironmentPlace} instance
         * (e.g. shared constants the rest of your app injects against).
         */
        public <T> Builder environmentPlace(Place<T> place) {
            Objects.requireNonNull(place, "place");
            return environmentPlace(EnvironmentPlace.of(place));
        }

        /**
         * Register a pre-built {@link EnvironmentPlace}. Use this when
         * your application maintains its own {@code EnvironmentPlace}
         * constants (e.g. a {@code Set<EnvironmentPlace<?>>} consumed by
         * both this runner and direct executor callers) so the runner
         * stores the caller's exact instance instead of wrapping the
         * underlying {@link Place} a second time.
         */
        public <T> Builder environmentPlace(EnvironmentPlace<T> env) {
            Objects.requireNonNull(env, "env");
            Place<T> place = env.place();
            if (envPlaces.containsKey(place)) {
                throw new IllegalStateException(
                        "Place " + place + " already declared as an env place");
            }
            envPlaces.put(place, env);
            return this;
        }

        /** Bulk overload of {@link #environmentPlace(Place)}. */
        public Builder environmentPlaces(Place<?>... places) {
            Objects.requireNonNull(places, "places");
            for (Place<?> p : places) environmentPlace(p);
            return this;
        }

        /** Bulk overload of {@link #environmentPlace(EnvironmentPlace)}. */
        public Builder environmentPlaces(EnvironmentPlace<?>... envs) {
            Objects.requireNonNull(envs, "envs");
            for (EnvironmentPlace<?> e : envs) environmentPlace(e);
            return this;
        }

        /**
         * Bulk overload taking a {@link java.util.Set} of pre-built
         * {@link EnvironmentPlace} constants — matches the upstream
         * {@code BitmapNetExecutor.Builder.environmentPlaces(Set)}
         * convention and the {@code Set<EnvironmentPlace<?>>} pattern
         * applications typically maintain for cross-call injection.
         */
        public Builder environmentPlaces(java.util.Set<EnvironmentPlace<?>> envs) {
            Objects.requireNonNull(envs, "envs");
            for (EnvironmentPlace<?> e : envs) environmentPlace(e);
            return this;
        }

        /**
         * Primary {@link EventStore} chained inside the runner. The
         * runner always wraps it with an
         * {@link EventStoreToFlowableBridge} watching
         * {@link AdkColours#EVENT_OUT} for the ADK egress, so this is
         * the place for observability decorators
         * ({@code EventStore.logging()}, {@code OtelEventStore},
         * structured-logging stores, etc.).
         */
        public Builder eventStore(EventStore primary) {
            this.primaryEventStore = Objects.requireNonNull(primary, "eventStore");
            return this;
        }

        /**
         * Optional, and misnamed: this executor never ran subnet actions.
         *
         * <p>It is handed to libpetri's executor builder, which uses it to
         * host the orchestrator loop under {@code run(Duration)} and nothing
         * else ("the configured ExecutorService hosts exactly one task").
         * This runner drives the no-arg {@code run()} on
         * {@link #orchestratorExecutor(ExecutorService)} instead, so on this
         * path the pool passed here is never used at all. Actions are invoked
         * inline, on whichever thread runs the orchestrator loop. Pinned by
         * {@code PetriRunnerTest.actions_run_on_the_orchestrator_executor_not_the_action_executor}.
         *
         * <p>Put your virtual-thread executor on
         * {@link #orchestratorExecutor(ExecutorService)}, which is the pool
         * that actually runs actions. Tool fan-out has its own executor
         * ({@code ToolDispatchSubnet}'s {@code dispatchExecutor}), which is a
         * genuine worker pool because that action submits to it explicitly.
         *
         * <p>Retained and still accepted so existing callers keep compiling;
         * no longer required. It may be removed in any minor release, as
         * the 0.x line allows.
         *
         * @deprecated never dispatched actions and is unused on this path.
         *     Configure {@link #orchestratorExecutor(ExecutorService)}.
         */
        @Deprecated(since = "0.4", forRemoval = true)
        public Builder actionExecutor(ExecutorService exec) {
            this.actionExecutor = Objects.requireNonNull(exec, "actionExecutor");
            return this;
        }

        /**
         * Required: executor hosting the orchestrator loop. One task per
         * runner is submitted to it.
         *
         * <p>Because libpetri invokes {@code action.execute(ctx)} inline
         * rather than submitting it anywhere, this is also the pool on which
         * every transition action runs. A blocking action (a synchronous
         * model call, say) therefore occupies this thread for its duration
         * and serialises the net, which is why
         * {@code Executors.newVirtualThreadPerTaskExecutor()} is the right
         * choice when actions block.
         */
        public Builder orchestratorExecutor(ExecutorService exec) {
            this.orchestratorExecutor = Objects.requireNonNull(exec, "orchestratorExecutor");
            return this;
        }

        /** Seed the initial marking (default: empty). */
        public Builder initialMarking(Map<Place<?>, List<Token<?>>> marking) {
            this.initialMarking = Objects.requireNonNull(marking, "initialMarking");
            return this;
        }

        /**
         * Choose the libpetri executor implementation. Defaults to
         * {@link ExecutorFactory#bitmap()}; switch to
         * {@link ExecutorFactory#precompiled()} for hot per-session
         * nets where compile-once pays off.
         */
        public Builder executorFactory(ExecutorFactory factory) {
            this.executorFactory = Objects.requireNonNull(factory, "executorFactory");
            return this;
        }

        /**
         * Ambient {@link ExecutionContextProvider} forwarded to the
         * executor builder. The provider is invoked once per transition
         * firing and its result is exposed via
         * {@code TransitionContext.executionContext(Class)} to action
         * bodies — wire a tracing provider here to give every action a
         * span scoped under the workflow root. Defaults to
         * {@link ExecutionContextProvider#NOOP}.
         *
         * <p>The runner adds its own {@link PetriNetExecutor} to every
         * firing's context, under {@code PetriNetExecutor.class}, unless the
         * provider names that class: the stock agents keep their per-run
         * state by it.
         *
         * <p>Note: this is the only sanctioned use of
         * {@code ExecutionContextProvider}. For observability that does
         * <i>not</i> involve action-side ambient context (counting
         * transition fires, structured logging, OT spans per fire),
         * chain an {@link EventStore} decorator via
         * {@link #eventStore(EventStore)} instead.
         */
        public Builder executionContextProvider(ExecutionContextProvider provider) {
            this.contextProvider = Objects.requireNonNull(provider, "executionContextProvider");
            return this;
        }

        /**
         * Register an {@link AtomicReference} that {@link #start()} populates
         * with the built {@link PetriNetExecutor} before the orchestrator is
         * submitted. Streaming subnets ({@code LlmStreamingStepSubnet}) whose
         * actions self-inject onto an env place need the executor handle, but
         * the handle only exists after build. Pass the same reference you gave
         * to the subnet's {@code Config.executorRef(...)}; this removes the
         * manual post-build {@code ref.set(...)} step and its ordering trap.
         *
         * <p>Beta, like the streaming subnets it serves.
         */
        @Experimental
        public Builder deferredExecutorRef(AtomicReference<PetriNetExecutor> ref) {
            this.deferredExecutorRef = Objects.requireNonNull(ref, "deferredExecutorRef");
            return this;
        }

        /**
         * Resume from a marking taken with {@link PetriRunner#snapshot()}
         * (libpetri's {@code SnapshotResult.marking()}), instead of an
         * initial marking. Timers restart: a {@code delayed} transition waits
         * its full delay again. Pair it with a fresh
         * {@link #executionScope(String)}. Combined with a non-empty
         * {@link #initialMarking(Map)}, {@link #start()} throws: an explicit
         * restore and an explicit seed are two answers to one question. So
         * does a marking that names a place this net does not have: libpetri
         * would restore its tokens onto a place no transition reads, and they
         * would be lost without a trace.
         */
        @Experimental
        public Builder restore(Map<String, List<Token<?>>> marking) {
            this.restore = Objects.requireNonNull(marking, "restore");
            this.restoreIsCheckpoint = false;
            return this;
        }

        /**
         * Resume this session from its latest checkpoint in {@code store}, if
         * there is one: {@link #restore(Map)} with a fresh
         * {@link #executionScope(String)}, and the checkpoint takes precedence
         * over {@link #initialMarking(Map)}. Without a checkpoint this does
         * nothing and the run starts from the initial marking, so one factory
         * serves a session's first start and every resume. The store is read
         * once, here, before the executor exists.
         *
         * <p>A checkpoint that names a place this net does not have was taken
         * from another version of the net (a place renamed or removed since).
         * It is not restored: the run starts from the initial marking and a
         * warning names the places. Restoring the rest would resume a state
         * the net never reached; refusing to start would fail the session on
         * every attempt.
         */
        @Experimental
        public Builder resumeFrom(SessionCheckpointStore store, SessionKey key) {
            Objects.requireNonNull(store, "store");
            Objects.requireNonNull(key, "key");
            store.load(key).ifPresent(marking -> {
                var unknown = unknownPlaces(marking);
                if (!unknown.isEmpty()) {
                    System.getLogger("org.libpetri.adk.runner").log(System.Logger.Level.WARNING,
                            "Checkpoint of session " + key + " names places net '" + net.name()
                                    + "' does not have " + unknown + "; it was taken from another "
                                    + "version of the net. Starting from the initial marking.");
                    return;
                }
                restore(marking);
                this.restoreIsCheckpoint = true;
                executionScope("resume-" + UUID.randomUUID());
            });
            return this;
        }

        private List<String> unknownPlaces(Map<String, List<Token<?>>> marking) {
            var names = new java.util.HashSet<String>();
            for (var p : net.places()) names.add(p.name());
            return marking.keySet().stream().filter(n -> !names.contains(n)).sorted().toList();
        }

        /**
         * Leave {@code places} out of the marking a registry checkpoints
         * for this runner (see {@link SessionCheckpointStore}). For egress
         * places nothing in the net consumes, whose tokens are already
         * delivered and would otherwise come back, and accumulate, on every
         * resume. {@link AdkColours#EVENT_OUT} is always excluded.
         */
        @Experimental
        public Builder excludeFromCheckpoint(Place<?>... places) {
            Objects.requireNonNull(places, "places");
            for (Place<?> p : places) {
                checkpointExcludes.add(Objects.requireNonNull(p, "place").name());
            }
            return this;
        }

        /**
         * The scope minted ν-names carry ({@code t#scope:n}). A resumed run
         * must use a scope its earlier runs did not, or names minted after
         * the restore could collide with names in the restored marking.
         */
        @Experimental
        public Builder executionScope(String scope) {
            this.executionScope = Objects.requireNonNull(scope, "executionScope");
            return this;
        }

        /**
         * An injectable clock for the executor (libpetri's
         * {@link ExecutionEnvironment}). Production code leaves this unset;
         * tests use it to fire timed transitions without real waits.
         */
        public Builder executionEnvironment(ExecutionEnvironment environment) {
            this.environment = Objects.requireNonNull(environment, "executionEnvironment");
            return this;
        }

        /**
         * Slack before a missed deadline counts. libpetri's default (5 ms)
         * absorbs scheduling jitter on a real clock; under a virtual clock,
         * use {@link Duration#ZERO}.
         */
        public Builder deadlineTolerance(Duration tolerance) {
            this.deadlineTolerance = Objects.requireNonNull(tolerance, "deadlineTolerance");
            return this;
        }

        /**
         * {@code marking} plus the one {@link AdkColours#TURN_PERMIT} token
         * a net with that place needs to run its first turn, unless the
         * caller's marking already names the place.
         */
        private Map<Place<?>, List<Token<?>>> withTurnPermit(Map<Place<?>, List<Token<?>>> marking) {
            if (!net.places().contains(AdkColours.TURN_PERMIT)
                    || marking.containsKey(AdkColours.TURN_PERMIT)) {
                return marking;
            }
            var seeded = new LinkedHashMap<>(marking);
            seeded.put(AdkColours.TURN_PERMIT, List.of(Token.unit()));
            return seeded;
        }

        /**
         * Fails a fresh start whose net has a permit place of an instantiated
         * agent ({@code DEF.instantiate(prefix)} renames it to
         * {@code prefix/turnPermit}) that {@code seed} leaves empty. Only the
         * unprefixed {@link AdkColours#TURN_PERMIT} is seeded automatically,
         * and an unseeded permit means no turn ever starts, silently.
         */
        private void requireInstancePermitsSeeded(Map<Place<?>, List<Token<?>>> seed) {
            var suffix = "/" + AdkColours.TURN_PERMIT.name();
            for (var place : net.places()) {
                if (place.name().endsWith(suffix) && !seed.containsKey(place)) {
                    throw new IllegalStateException(
                            "Place " + place.name() + " is the turn permit of an instantiated agent "
                            + "and needs one token to run its first turn. Add it to "
                            + "initialMarking(...): LlmAgentSubnet.turnPermitOf(instance) "
                            + "-> List.of(Token.unit()).");
                }
            }
        }

        /**
         * {@code provider} plus the run's own {@link PetriNetExecutor} under
         * its class, unless {@code provider} names that class itself: what an
         * action keeps per run (the stock agent's work in flight, which an
         * abort cancels) is kept by it, so one bound net can serve many
         * sessions' runners. {@code run} is set before the run starts.
         */
        private static ExecutionContextProvider withRun(ExecutionContextProvider provider,
                                                        AtomicReference<PetriNetExecutor> run) {
            return (transition, consumed) -> {
                var context = provider.createContext(transition, consumed);
                var executor = run.get();
                if (executor == null || context.containsKey(PetriNetExecutor.class)) return context;
                var withRun = new LinkedHashMap<Class<?>, Object>(context);
                withRun.put(PetriNetExecutor.class, executor);
                return withRun;
            };
        }

        /**
         * Build the executor, submit it to the orchestrator pool, and return
         * the running runner.
         *
         * <p>For a net that has {@link AdkColours#TURN_PERMIT}, a fresh start
         * (no {@link #restore(Map)}, no checkpoint found by
         * {@link #resumeFrom}) seeds that place with its one token, unless
         * {@link #initialMarking(Map)} names the place, which then decides.
         * That does not apply to an agent composed through
         * {@code DEF.instantiate(prefix)}, whose permit is the prefixed
         * {@code prefix/turnPermit}: a fresh start throws
         * {@link IllegalStateException} unless {@link #initialMarking(Map)}
         * seeds that place.
         *
         * <p>{@link AdkColours#TURN_ABORT}, {@link AdkColours#TURN_FAILED},
         * and an instance's own {@code prefix/turnAbort} and
         * {@code prefix/turnFailed} (an instantiated agent with those ports
         * left unbound) are each declared as an environment place if the
         * caller did not, so {@code PetriAgent} can signal them.
         */
        public PetriRunner start() {
            if (orchestratorExecutor == null) {
                throw new IllegalStateException("orchestratorExecutor must be set");
            }
            if (restore != null && !initialMarking.isEmpty() && !restoreIsCheckpoint) {
                throw new IllegalStateException(
                        "restore(...) and initialMarking(...) are exclusive: a restored run "
                        + "resumes from the snapshot's marking");
            }
            if (restore != null) {
                var unknown = unknownPlaces(restore);
                if (!unknown.isEmpty()) {
                    throw new IllegalStateException("restore(...) names places net '" + net.name()
                            + "' does not have: " + unknown + ". A snapshot of another version "
                            + "of the net cannot be restored onto this one.");
                }
            }
            // A checkpoint found by resumeFrom supersedes the seed: the
            // initial marking is for a session's first start only. A restore
            // carries its own permit, or deliberately none.
            var seed = restore != null
                    ? Map.<Place<?>, List<Token<?>>>of()
                    : withTurnPermit(initialMarking);
            if (restore == null) requireInstancePermitsSeeded(seed);
            var envPlaces = new LinkedHashMap<>(this.envPlaces);
            for (var place : net.places()) {
                if (TurnEnds.isTurnEnd(place)) envPlaces.putIfAbsent(place, EnvironmentPlace.of(place));
            }
            var bridge = new EventStoreToFlowableBridge(AdkColours.EVENT_OUT, primaryEventStore);

            // actionExecutor is optional and inert (see its setter). When a
            // caller supplies one we still hand it over, since libpetri would
            // otherwise create and own a pool it never uses. When absent, fall
            // back to the orchestrator pool so the factory contract, which
            // does not accept null, stays satisfied.
            var running = withEgressDrain(net);
            var self = new AtomicReference<PetriNetExecutor>();
            var executor = executorFactory.build(new ExecutorSpec(
                    running,
                    seed,
                    Optional.ofNullable(restore),
                    envPlaces.values(),
                    bridge,
                    actionExecutor != null ? actionExecutor : orchestratorExecutor,
                    withRun(contextProvider, self),
                    Optional.ofNullable(executionScope),
                    Optional.ofNullable(environment),
                    Optional.ofNullable(deadlineTolerance)));

            self.set(executor);
            if (deferredExecutorRef != null) {
                deferredExecutorRef.set(executor);
            }

            var task = orchestratorExecutor.submit((Runnable) executor::run);
            return new PetriRunner(running, net, executor, Map.copyOf(envPlaces), bridge, task,
                    Set.copyOf(checkpointExcludes));
        }
    }
}
