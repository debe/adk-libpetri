package org.libpetri.adk.runner;

import com.google.adk.agents.BaseAgent;
import com.google.adk.agents.InvocationContext;
import com.google.adk.agents.RunConfig;
import com.google.adk.events.Event;
import com.google.common.collect.ImmutableList;
import com.google.genai.types.Content;
import com.google.genai.types.LiveServerMessage;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.processors.PublishProcessor;
import io.reactivex.rxjava3.subjects.CompletableSubject;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Function;
import org.libpetri.adk.bridge.OtelEventStore;
import org.libpetri.adk.Experimental;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.core.Place;

/**
 * Thin {@link BaseAgent} adapter that lets a libpetri net work as a
 * drop-in inside ADK's stock {@code com.google.adk.runner.Runner} —
 * <b>no source changes to ADK required</b>.
 *
 * <p>Build one with {@link #builder}. On each {@code runAsyncImpl(ctx)} call:
 * <ol>
 *   <li>Derives a {@link SessionKey} from {@code ctx.session()}.</li>
 *   <li>Asks the {@link SessionExecutorRegistry} for the per-session
 *       {@link PetriRunner}, creating it on first call (one net per
 *       user, kept alive across invocations). With an
 *       {@code ownerExtractor} configured, the owner it returns is passed
 *       along; see the lifetime contract below.</li>
 *   <li>Waits for the session's earlier invocations to end. Two can run on
 *       one session at once (ADK's {@code Runner} sequences a session's runs
 *       per {@code Runner} instance only, and lets the next one go as soon as
 *       a run is disposed), and each would take the other's answer off the
 *       session's one egress, so a session's turns run one after another, in
 *       the order they were subscribed.</li>
 *   <li>Subscribes to the runner's egress, stamping every {@link Event}
 *       with the ADK invocation id and merging the net's failure signal,
 *       so a transition that fails mid-turn fails the turn instead of
 *       stalling it. Every failure is also signalled on every abort place
 *       the runner declares ({@link AdkColours#TURN_ABORT} and each agent
 *       instance's own {@code prefix/turnAbort}), then on the failure place
 *       of the part that failed ({@link AdkColours#TURN_FAILED}, or an
 *       instance's {@code prefix/turnFailed} for its own transitions), so
 *       the net lets go of the failed turn and serves the next one.</li>
 *   <li>{@code runner.inject(USER_IN, userContent)} injects the user's
 *       message onto the net's {@code USER_IN} env place. It is the message
 *       as ADK's {@code Runner} admitted it: since ADK 2.0 the runner's
 *       {@code FileUriPolicy} replaces each file URI it does not allow with
 *       a text placeholder (by default every URI but the session's own
 *       artifacts).</li>
 *   <li>Returns the turn: by default the first non-partial {@link Event}
 *       ({@code take(1)}), then {@code onComplete}; under
 *       {@code RunConfig.StreamingMode.SSE}, every partial through to the
 *       first non-partial one ({@code takeUntil}).</li>
 * </ol>
 *
 * <p>A turn disposed before its answer (a client gone, a timeout) signals
 * every abort place the runner declares, so the net does not run on with
 * nobody waiting; the next turn is admitted once the net has taken each
 * abort (the place reads empty again, waited for at most five seconds). A
 * turn that fails is let go the same way, once the net has taken its abort
 * and failure signals. So the next turn's input never lands beside an abort
 * meant for an earlier turn, which the stock {@code LlmAgentSubnet} would
 * read as that input's own ({@code WithdrawQueued}). The stock agent drops
 * the aborted turn's late answer, so the next turn never receives it. Each
 * agent instance hears the abort on its own place: on one shared place an
 * idle agent's {@code DropAbort} could take it ahead of the busy agent.
 *
 * <h2>Session lifetime</h2>
 * <p>Lifetime follows the registry's mode. Under
 * {@link SessionExecutorRegistry#strongOwned()}, the documented default, a
 * runner lives until {@code close(SessionKey)} or {@code closeAll()} is
 * called from your session-end hook, and no owner is needed. Under
 * {@link SessionExecutorRegistry#cleanerOwned()} the {@code ownerExtractor}
 * is required and is load-bearing: it must return an object whose
 * <b>reference identity</b> is <i>stable across every invocation for the
 * same session</i> and whose lifetime corresponds to "this session is
 * over." When the owner is collected, the
 * {@link java.lang.ref.Cleaner Cleaner} attached by the registry tears the
 * runner down. Typical choices:
 * <ul>
 *   <li>The application's websocket-session / connection object
 *       (released by the server on disconnect).</li>
 *   <li>A {@code Map<SessionKey, Object>} the application maintains
 *       and clears on session end.</li>
 * </ul>
 * <p><b>Do not</b> return {@code ctx.session()} directly when backed by
 * {@code InMemorySessionService} — it returns defensive copies, so each
 * call sees a fresh instance that becomes GC-eligible immediately,
 * triggering premature shutdown.
 *
 * <h2>{@code subAgents()} is empty by design</h2>
 * <p>The Petri net <i>is</i> the topology — there are no
 * {@code BaseAgent} sub-instances to expose. Plugins / tooling that
 * walks {@code agent.subAgents()} recursively sees nothing here; the
 * net itself is fully introspectable via {@code PetriNet.places()} /
 * {@code .transitions()} and is strictly more expressive than the agent
 * tree.
 *
 * <h2>{@code runLiveImpl} (BIDI / Live-API)</h2>
 * <p>Without a {@link LiveConfig}, this adapter is the <b>egress half</b>
 * of the bridge between ADK's BIDI runtime and the per-session libpetri
 * net: {@code runLiveImpl} resolves (or creates) the runner exactly like
 * {@code runAsyncImpl} and returns {@link PetriRunner#adkEvents()}
 * directly — the hot {@code Flowable} of {@link Event} tokens that the net
 * produces into {@link AdkColours#EVENT_OUT}. The ADK
 * {@code Runner.runLive} pipeline forwards those events to the BIDI client.
 * With a {@code LiveConfig} ({@link Builder#live}), it runs the full bridge
 * below.
 *
 * <p>Full BIDI input wiring is handled by {@link BidiPetriAgent#bridge},
 * driven by a {@code LiveConfig}'s provider-specific {@link LiveConnection}.
 * ADK delivers BIDI input as {@code com.google.adk.agents.LiveRequestQueue}
 * frames — audio chunks, text fragments, close signals — and the bridge
 * forwards those frames to the connection while the consumer callback decodes
 * raw provider server messages into typed env-place injections: model content
 * via {@link PetriRunner#inject(org.libpetri.core.Place, Object)} and turn/signal
 * edges via {@link PetriRunner#signal(org.libpetri.core.Place)}. The net (not the
 * bridge) authors the outbound {@link Event} and sets {@code partial}/{@code
 * turnComplete}. Provider-specific frame transformation remains caller-side because
 * raw PCM vs. Opus, voice-activity edges, tool routing, and reconnect policy vary
 * per transport. Sketch:
 *
 * <pre>{@code
 * return BidiPetriAgent.bridge(ctx, connection, runner,
 *     (serverMessage, r) -> {
 *         modelContentOf(serverMessage).ifPresent(c -> r.inject(MODEL_CHUNK, c));
 *         decodeSignals(serverMessage).forEach(s -> r.signal(placeFor(s)));
 *     });
 * }</pre>
 *
 * <p>The non-BIDI path ({@code runAsyncImpl}) <i>replaces</i> ADK
 * orchestration — the Petri net is the brain. The BIDI path is a bridge,
 * not a replacement: ADK owns the live runtime (bidi WebSocket, audio
 * framing, turn detection); the net provides the orchestration brain
 * underneath (barge-in policy, silence recovery, multi-agent transfer,
 * tool dispatch).
 */
public final class PetriAgent extends BaseAgent {

    private static final System.Logger LOG = System.getLogger(PetriAgent.class.getName());

    /** How long a turn's end waits for the net to take its turn-end signals. */
    private static final Duration SIGNAL_TAKEN_TIMEOUT = Duration.ofSeconds(5);

    private final SessionExecutorRegistry registry;
    private final Function<SessionKey, PetriRunner> runnerFactory;
    private final Function<InvocationContext, Object> ownerExtractor;   // nullable: strongOwned() only
    private final Tracer tracer;                       // nullable
    private final Function<SessionKey, OtelEventStore> otelStoreFor;   // nullable
    private final LiveConfig liveConfig;               // nullable
    // Per-session: the open invocation span from the most recent runAsyncImpl
    // call. End it when superseded by the next invocation on the same session,
    // so it lives long enough to cover any late TransitionCompleted emits that
    // the orchestrator produces after take(1) completed.
    private final ConcurrentMap<SessionKey, Span> openInvocationSpans = new ConcurrentHashMap<>();

    /**
     * Configuration for the shipped BIDI/live bridge path.
     *
     * @param connectionFactory creates the provider-specific live connection for this invocation
     * @param onServerMessage observes raw provider messages and may inject signals into the runner
     */
    @Experimental
    public record LiveConfig(Function<InvocationContext, LiveConnection> connectionFactory,
                             BiConsumer<LiveServerMessage, PetriRunner> onServerMessage) {
        public LiveConfig {
            Objects.requireNonNull(connectionFactory, "connectionFactory");
            Objects.requireNonNull(onServerMessage, "onServerMessage");
        }
    }

    /**
     * The net's transition failures, typed as an {@code Event} stream that only
     * ever errors, so a turn can merge it and be settled by whichever comes
     * first: its terminal event or a failure.
     *
     * <p>Scope matters here. {@link PetriRunner#failures()} is per session and
     * deliberately never terminates, so merging it must be bounded by the turn
     * ({@code take(1)} or {@code takeUntil}); otherwise the subscription
     * outlives the invocation that created it and accumulates on a long-lived
     * runner.
     *
     * <p>When {@link #abortTurnsOnFailure} handles the runner's failures, the
     * turn hears each one only once its turn-end signals are out, with its
     * number: a turn that subscribed while a failure was being handled
     * otherwise missed it and let its input go in under that failure's abort.
     * A failure numbered up to {@code settledAt} came before the turn, which
     * waited for its signals and goes on past it; the decision waits for
     * {@code settledKnown}. {@code failedNumber} gets the number of the
     * failure that ends the turn.
     */
    private static Flowable<Event> turnFailureSignal(PetriRunner runner, AtomicLong settledAt,
                                                     Completable settledKnown,
                                                     AtomicLong failedNumber) {
        var handled = runner.handledFailures;
        if (handled == null) return runner.failures().flatMap(t -> Flowable.<Event>error(t));
        return handled.onBackpressureBuffer()
                .concatMap(h -> settledKnown.andThen(Flowable.defer(() -> {
                    if (h.number() <= settledAt.get()) return Flowable.<Event>empty();
                    failedNumber.set(h.number());
                    return Flowable.<Event>error(h.failure());
                })));
    }

    /**
     * Ends the turn in flight on every transition failure of {@code runner}.
     * A failed transition keeps the turn it was part of from ever ending, and
     * a net that runs one turn at a time ({@code LlmAgentSubnet}) would then
     * queue every later input behind it. Each failure signals every abort
     * place the runner declares ({@link AdkColours#TURN_ABORT} and each
     * instance's own {@code prefix/turnAbort}), then the failure place of the
     * part of the net that failed: the one with the longest prefix of the
     * failed transition's name, an instance's {@code prefix/turnFailed} for
     * its own transitions, {@link AdkColours#TURN_FAILED} for the rest (in a
     * flat composition, only for a part that consumes it: the agent's own
     * port; see {@code TurnEnds.failureOwners}). Every
     * consumer of an abort still sees every failure, and a net that tracks
     * its in-flight work (the stock agent) learns from the failure place that
     * nothing of the turn runs any more, so it ends the turn at once
     * ({@code AbortTurn} then {@code FailAborted}; landing in one pass,
     * {@code FailTurn} and {@code DropAbort}). The turn's caller is failed
     * separately, by {@link #turnFailureSignal}.
     *
     * <p>One subscription per runner, made when the runner is created, so a
     * failure is signalled once however many invocations are waiting on the
     * session, and before any of them sees the error. It ends with the run.
     * The signals' deposit is kept on the runner: the failed turn admits the
     * next only once the net has taken them. Each failure is numbered before
     * its aborts go out and reaches the turns only once its signals are out
     * ({@link PetriRunner#handledFailures}).
     *
     * <p>A net where the net-wide {@code turnFailed} is consumed by more than
     * one part is refused before anything is wired, and the runner closed:
     * see {@code TurnEnds.failureOwners}.
     */
    private static PetriRunner abortTurnsOnFailure(PetriRunner runner) {
        var aborts = TurnEnds.abortPlaces(runner);
        var failurePlaces = TurnEnds.failurePlaces(runner);
        if (aborts.isEmpty() && failurePlaces.isEmpty()) return runner;
        Optional<Set<String>> owners;
        try {
            // Refuses a net whose turnFailed could reach the wrong part.
            owners = TurnEnds.failureOwners(runner.structure());
        } catch (IllegalArgumentException e) {
            runner.close();
            throw e;
        }
        var handled = PublishProcessor.<PetriRunner.HandledFailure>create();
        runner.handledFailures = handled;
        runner.failures().subscribe(
                failure -> {
                    var name = failure.transitionName();
                    // First: a turn that reads it before its input goes in
                    // then waits for the signals below to be taken.
                    runner.failureSignalled.set(true);
                    // Numbered before its aborts go out.
                    long number = runner.failuresSignalled.incrementAndGet();
                    var signals = new ArrayList<CompletableFuture<Boolean>>();
                    for (var abort : aborts) signals.add(runner.signal(abort));
                    TurnEnds.failurePlaceFor(failurePlaces, name)
                            .filter(failed -> TurnEnds.reports(failed, name, owners))
                            .ifPresent(failed -> signals.add(runner.signal(failed)));
                    runner.failureSignals.set(CompletableFuture.allOf(
                            signals.toArray(CompletableFuture<?>[]::new)));
                    runner.failuresDone.set(number);
                    // Turns hear a failure only now: one that subscribed later
                    // finds its signals marked before its input goes in.
                    handled.onNext(new PetriRunner.HandledFailure(failure, number));
                },
                // The signal never errors; a run that ends completes it.
                error -> handled.onComplete(),
                handled::onComplete);
        return runner;
    }

    private PetriAgent(String name,
                       String description,
                       SessionExecutorRegistry registry,
                       Function<SessionKey, PetriRunner> runnerFactory,
                       Function<InvocationContext, Object> ownerExtractor,
                       Tracer tracer,
                       Function<SessionKey, OtelEventStore> otelStoreFor,
                       LiveConfig liveConfig) {
        super(name, description, ImmutableList.of(), /*beforeAgentCallback*/ null, /*afterAgentCallback*/ null);
        this.registry = Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(runnerFactory, "runnerFactory");
        this.runnerFactory = key -> abortTurnsOnFailure(runnerFactory.apply(key));
        if (ownerExtractor == null && registry.isCleanerOwned()) {
            throw new IllegalArgumentException(
                    "A cleanerOwned() registry needs an ownerExtractor: the owner is what "
                    + "tears each session's runner down. Supply one, or use strongOwned().");
        }
        this.ownerExtractor = ownerExtractor;
        // Either both tracer + otelEventStore are provided (full OT root-span wiring),
        // or both are null (no-op observability). Mixing them would leak orphan spans
        // (tracer without store) or orphan child spans (store without parent set), so
        // disallow at construction.
        if ((tracer == null) != (otelStoreFor == null)) {
            throw new IllegalArgumentException(
                    "tracer and otelEventStore must be either both provided or both null");
        }
        this.tracer = tracer;
        this.otelStoreFor = otelStoreFor;
        this.liveConfig = liveConfig;
    }

    /**
     * Equivalent to {@code builder(name, registry, runnerFactory)} with
     * {@link Builder#description} and {@link Builder#ownerExtractor}.
     *
     * @deprecated Use {@link #builder}, the settled construction path; this
     *             overload set grew one parameter list per option.
     */
    @Deprecated
    public static PetriAgent of(String name,
                                String description,
                                SessionExecutorRegistry registry,
                                Function<SessionKey, PetriRunner> runnerFactory,
                                Function<InvocationContext, Object> ownerExtractor) {
        return builder(name, registry, runnerFactory)
                .description(description)
                .ownerExtractor(Objects.requireNonNull(ownerExtractor, "ownerExtractor"))
                .build();
    }

    /**
     * Starts a {@code PetriAgent}; this is the settled construction path. The
     * minimal form, for the default
     * {@link SessionExecutorRegistry#strongOwned()} registry, needs nothing
     * more:
     *
     * <pre>{@code
     * var registry = SessionExecutorRegistry.strongOwned();
     * var agent = PetriAgent.builder("assistant", registry, key -> startRunner(key)).build();
     * // ... and from the session-end hook: registry.close(key)
     * }</pre>
     *
     * <p>A {@link SessionExecutorRegistry#cleanerOwned()} registry also needs
     * {@link Builder#ownerExtractor}; {@link Builder#build()} rejects it
     * otherwise.
     *
     * @param name          agent name (per ADK rules: identifier-shaped, not "user")
     * @param registry      shared {@link SessionExecutorRegistry}; one
     *                      {@code PetriAgent} typically owns its own,
     *                      but a registry can be shared across multiple
     *                      agents that want to coordinate session
     *                      runners
     * @param runnerFactory lazy factory invoked on first call per
     *                      session — gets the {@link SessionKey} so it
     *                      can build a per-session-customised
     *                      {@link PetriRunner} (e.g., per-user OT
     *                      baggage, per-session initial marking)
     */
    public static Builder builder(String name,
                                  SessionExecutorRegistry registry,
                                  Function<SessionKey, PetriRunner> runnerFactory) {
        return new Builder(name, registry, runnerFactory);
    }

    /** Builder for {@link PetriAgent}; start with {@link PetriAgent#builder}. */
    public static final class Builder {
        private final String name;
        private final SessionExecutorRegistry registry;
        private final Function<SessionKey, PetriRunner> runnerFactory;
        private String description = "";
        private Function<InvocationContext, Object> ownerExtractor;
        private Tracer tracer;
        private Function<SessionKey, OtelEventStore> otelStoreFor;
        private LiveConfig liveConfig;

        private Builder(String name,
                        SessionExecutorRegistry registry,
                        Function<SessionKey, PetriRunner> runnerFactory) {
            this.name = Objects.requireNonNull(name, "name");
            this.registry = Objects.requireNonNull(registry, "registry");
            this.runnerFactory = Objects.requireNonNull(runnerFactory, "runnerFactory");
        }

        /** Human-readable description; defaults to empty. */
        public Builder description(String description) {
            this.description = Objects.requireNonNull(description, "description");
            return this;
        }

        /**
         * The per-invocation owner. Required for a cleaner-owned registry,
         * optional for a strong-owned one.
         *
         * <p>It must return the same object identity for every invocation in
         * the same session (a different owner for a known session throws).
         * Under {@link SessionExecutorRegistry#cleanerOwned()} it is also the
         * <b>lifetime owner</b>: the runner is torn down when it becomes
         * unreachable. Under {@link SessionExecutorRegistry#strongOwned()} it
         * is only an identity, and teardown is {@code close(SessionKey)}. See
         * the {@link PetriAgent} class javadoc for the lifetime contract.
         */
        public Builder ownerExtractor(Function<InvocationContext, Object> ownerExtractor) {
            this.ownerExtractor = Objects.requireNonNull(ownerExtractor, "ownerExtractor");
            return this;
        }

        /**
         * OpenTelemetry root-span observability. Opens a
         * {@code petri.invocation.<agent>} span around each invocation and
         * binds its {@link Context} onto {@code otelEventStore} for the
         * duration of the invocation, so every transition span that store
         * emits attaches as a child. Pass the same {@code OtelEventStore}
         * that is chained into the runner's {@code eventStore(...)};
         * otherwise binding has no effect. Both or neither: passing both
         * {@code null} switches tracing off, and {@link #build()} rejects
         * exactly one.
         *
         * <p>One store holds one invocation binding at a time, so every
         * session sharing it parents its transition spans on the latest
         * turn's span. When sessions run turns concurrently, give each its
         * own store with {@link #tracingPerSession}.
         */
        public Builder tracing(Tracer tracer, OtelEventStore otelEventStore) {
            this.tracer = tracer;
            this.otelStoreFor = otelEventStore == null ? null : key -> otelEventStore;
            return this;
        }

        /**
         * {@link #tracing(Tracer, OtelEventStore)} with one store per session:
         * {@code storeFor} returns the {@code OtelEventStore} chained into the
         * runner the runner factory builds for that key, so each session's
         * transition spans attach to its own turn's span. Both or neither.
         */
        public Builder tracingPerSession(Tracer tracer, Function<SessionKey, OtelEventStore> storeFor) {
            this.tracer = tracer;
            this.otelStoreFor = storeFor;
            return this;
        }

        /** Use the shipped BIDI/live bridge for {@code runLive}. */
        @Experimental
        public Builder live(LiveConfig liveConfig) {
            this.liveConfig = Objects.requireNonNull(liveConfig, "liveConfig");
            return this;
        }

        /**
         * @throws IllegalArgumentException if the registry is cleaner-owned
         *                                  and no owner extractor was set
         */
        public PetriAgent build() {
            return new PetriAgent(name, description, registry, runnerFactory, ownerExtractor,
                    tracer, otelStoreFor, liveConfig);
        }
    }

    /**
     * Equivalent to {@code builder(name, registry, runnerFactory)} with
     * {@link Builder#description}, {@link Builder#ownerExtractor} and
     * {@link Builder#tracing}.
     *
     * @deprecated Use {@link #builder} with {@link Builder#tracing}.
     */
    @Deprecated
    public static PetriAgent of(String name,
                                String description,
                                SessionExecutorRegistry registry,
                                Function<SessionKey, PetriRunner> runnerFactory,
                                Function<InvocationContext, Object> ownerExtractor,
                                Tracer tracer,
                                OtelEventStore otelEventStore) {
        return builder(name, registry, runnerFactory)
                .description(description)
                .ownerExtractor(Objects.requireNonNull(ownerExtractor, "ownerExtractor"))
                .tracing(tracer, otelEventStore)
                .build();
    }


    /**
     * Factory for BIDI/live agents that should use the shipped bridge path.
     *
     * @deprecated Use {@link #builder} with {@link Builder#live}.
     */
    @Deprecated
    @Experimental
    public static PetriAgent ofLive(String name,
                                    String description,
                                    SessionExecutorRegistry registry,
                                    Function<SessionKey, PetriRunner> runnerFactory,
                                    Function<InvocationContext, Object> ownerExtractor,
                                    LiveConfig liveConfig) {
        return builder(name, registry, runnerFactory)
                .description(description)
                .ownerExtractor(Objects.requireNonNull(ownerExtractor, "ownerExtractor"))
                .live(liveConfig)
                .build();
    }

    /**
     * Factory for BIDI/live agents that also wire OpenTelemetry root-span observability.
     *
     * @deprecated Use {@link #builder} with {@link Builder#live} and
     *             {@link Builder#tracing}.
     */
    @Deprecated
    @Experimental
    public static PetriAgent ofLive(String name,
                                    String description,
                                    SessionExecutorRegistry registry,
                                    Function<SessionKey, PetriRunner> runnerFactory,
                                    Function<InvocationContext, Object> ownerExtractor,
                                    LiveConfig liveConfig,
                                    Tracer tracer,
                                    OtelEventStore otelEventStore) {
        return builder(name, registry, runnerFactory)
                .description(description)
                .ownerExtractor(Objects.requireNonNull(ownerExtractor, "ownerExtractor"))
                .live(liveConfig)
                .tracing(tracer, otelEventStore)
                .build();
    }

    private PetriRunner runnerFor(InvocationContext ctx, SessionKey key) {
        if (ownerExtractor == null) {
            return registry.getOrCreate(key, runnerFactory);
        }
        Object owner = Objects.requireNonNull(ownerExtractor.apply(ctx),
                "ownerExtractor returned null — every invocation must yield an owner");
        return registry.getOrCreate(key, owner, runnerFactory);
    }

    @Override
    protected Flowable<Event> runAsyncImpl(InvocationContext ctx) {
        var refused = CallerContent.refusedPolicy(ctx);
        if (refused.isPresent()) {
            return Flowable.error(refused.get());
        }
        SessionKey key = SessionKey.from(ctx.session());
        PetriRunner runner = runnerFor(ctx, key);

        Content userContent = ctx.userContent().orElse(null);
        if (userContent == null) {
            return Flowable.empty();
        }
        boolean sse = ctx.runConfig().streamingMode() == RunConfig.StreamingMode.SSE;
        // The session's earlier turns first: a turn listens on the session's
        // one egress, so two open at once would take each other's answers.
        // The caller's trace context is taken when the turn is subscribed: a
        // queued turn is admitted later on the thread that released the turn
        // ahead of it, where the current context is no longer the caller's.
        return Flowable.defer(() -> {
            Context caller = Context.current();
            return runner.turnGate.admit(
                    release -> runTurn(ctx, key, runner, userContent, sse, release, caller));
        });
    }

    /**
     * One admitted turn: listen, inject, and settle on the turn's terminal
     * event or a failure. {@code release} admits the session's next turn; it
     * runs when this turn's {@code Flowable} terminates or is disposed.
     */
    private Flowable<Event> runTurn(InvocationContext ctx, SessionKey key, PetriRunner runner,
                                    Content userContent, boolean sse, Runnable release,
                                    Context caller) {
        // Open the per-invocation root span (if OTel is wired) BEFORE attaching
        // the egress subscriber and injecting USER_IN, so the binding is live
        // by the time any transition fires. We deliberately do NOT end the
        // span (or unbind the context) when the returned Flowable terminates:
        // the orchestrator emits TokenAdded(EVENT_OUT, ...) and the subsequent
        // TransitionCompleted on the same thread, and the turn's terminal
        // chain runs synchronously inside that critical section, so a
        // doFinally would clear the binding BEFORE the last transition's span
        // is emitted. Instead, we hold the span open and bound until the NEXT
        // invocation on this session supersedes it (openInvocationSpan). The
        // turn gate admits one turn per session at a time, and a settled turn
        // admits the next only once the orchestrator has moved past the
        // firing that answered it and drained its event
        // (releaseOncePublished), so the next turn binds its span after this
        // turn's last transition spans are out.
        openInvocationSpan(ctx, key, caller);

        // The terminal event settles the turn: the first non-partial event.
        // Under SSE the partials before it are the turn's too; otherwise they
        // are dropped, so a streaming-capable net run under NONE still keeps
        // the legacy one-final-event contract.
        var settled = new AtomicBoolean();
        var failed = new AtomicBoolean();
        var settledAt = new AtomicLong();
        var settledKnown = CompletableSubject.create();
        var failedNumber = new AtomicLong();
        var egress = runner.adkEvents()
                // Stamp the ADK invocation id. Without it the turn emits
                // whatever the subnet's invocationIdSupplier produced, which
                // defaults to a fresh random UUID per event: the reply would be
                // persisted under an id unrelated to the user message it
                // answers, and to the span opened for the turn.
                .map(e -> stamped(e, ctx));
        if (!sse) {
            egress = egress.filter(e -> !isPartial(e));
        }
        // Merge the net's failure signal so a transition that dies mid-turn
        // ends THIS turn with an error instead of stalling it. takeUntil's
        // terminal predicate then drops the failure subscription with the
        // rest of the turn, so it never outlives the invocation and the
        // session's hot egress is left intact for the next one.
        var listening = Flowable.merge(egress,
                        turnFailureSignal(runner, settledAt, settledKnown, failedNumber))
                .takeUntil((Event e) -> !isPartial(e))
                .doOnNext(e -> {
                    if (!isPartial(e)) settled.set(true);
                })
                .doOnError(error -> {
                    failed.set(true);
                    settled.set(true);
                })
                // The net's egress ended: nothing of the turn runs any more.
                .doOnComplete(() -> settled.set(true))
                .replay();

        // The egress is hot: a subscriber attaching after the inject could
        // miss an early emission. connect() subscribes synchronously, so the
        // turn is listening before its input goes in, and the replay keeps
        // what arrives until ADK subscribes downstream.
        Disposable connection = listening.connect();
        try {
            settledAt.set(settleEarlierFailures(runner));
        } finally {
            settledKnown.onComplete();
        }
        try {
            runner.inject(AdkColours.USER_IN, userContent);
        } catch (RuntimeException e) {
            connection.dispose();
            release.run();
            return Flowable.error(e);
        }
        // The failures whose aborts went out before the input: one of them
        // may have been taken before the input landed.
        long signalledByInject = runner.failuresSignalled.get();
        Flowable<Event> turn = sse
                ? listening
                : listening.switchIfEmpty(Flowable.error(() -> new IllegalStateException(
                        "net event stream completed without emitting a terminal Event for this invocation")));
        return turn.doFinally(() -> {
            connection.dispose();
            if (failed.get()) {
                // A failure was signalled on the abort and failure places
                // before this turn saw it; let the net take them first. If
                // the failure's aborts went out before this turn's input (it
                // came as the turn started), they may have been taken before
                // the input landed, so the turn aborts its own input, or that
                // input would run with nobody waiting and answer the next
                // turn. Otherwise the failure's abort reached the turn, and a
                // second one would stay on a net with nothing to drop it and
                // cancel the next turn.
                long number = failedNumber.get();
                var deposited = number > 0 && number <= signalledByInject
                        ? CompletableFuture.allOf(runner.failureSignals.get(), signalAborts(runner))
                        : runner.failureSignals.get();
                releaseOnceTaken(runner, deposited,
                        consumed(runner, TurnEnds.turnEndPlaces(runner)), release);
            } else if (settled.get()) {
                releaseOncePublished(runner, release);
            } else {
                abandon(runner, release);
            }
        });
    }

    /**
     * The turn's caller has gone before its answer (its {@code Flowable} was
     * disposed: a client gone, a timeout). Signals every abort place the
     * runner declares ({@link AdkColours#TURN_ABORT} and each instance's own
     * {@code prefix/turnAbort}), so the net's turn does not run on with nobody
     * waiting for it, and admits the next turn only once the net has taken
     * each abort. Once it is in the
     * marking it ranks above everything the aborted turn could still emit, so
     * the next turn never listens while the old one can still answer; once it
     * is taken, the next turn's input cannot land beside it and be withdrawn
     * as the abort's own.
     */
    private static void abandon(PetriRunner runner, Runnable release) {
        releaseOnceTaken(runner, signalAborts(runner),
                consumed(runner, TurnEnds.turnEndPlaces(runner)), release);
    }

    /**
     * Signals every abort place the runner declares; the returned future
     * completes once each signal is deposited or refused.
     */
    private static CompletableFuture<Void> signalAborts(PetriRunner runner) {
        try {
            // A closed runner refuses the token and completes the future too.
            return CompletableFuture.allOf(TurnEnds.abortPlaces(runner).stream()
                    .map(runner::signal)
                    .toArray(CompletableFuture<?>[]::new));
        } catch (RuntimeException e) {
            return CompletableFuture.completedFuture(null);
        }
    }

    /**
     * Before a turn's input goes in: a failure between turns (no turn in
     * flight to see it) signalled the abort places with nobody waiting for
     * them to be taken, and an abort still on its place when the input lands
     * would be read as that input's own and withdraw it ({@code
     * WithdrawQueued}), so the caller would never get an answer. If a failure
     * has been signalled since a turn last looked, waits (bounded, as a
     * failed turn does) until the turn-end places are empty again. The turn
     * is subscribed to handled failures already, so a failure after this
     * ends the turn itself.
     *
     * <p>Returns the number of the last failure settled so: it came before
     * the turn, which goes on past it ({@link #turnFailureSignal}). First it
     * catches up with the orchestrator: a failure whose delivery has begun
     * (an earlier subscriber of {@link PetriRunner#failures()} may still hold
     * it) is handled on the orchestrator thread, which answers no snapshot
     * before the delivery returns. The number is read before the mark: the
     * handler marks a failure before it numbers it.
     *
     * <p>The signals are not gated on a turn being in flight: an aborted turn
     * still unwinding needs its {@code turnFailed} when its late step fails.
     * The failure handler sets the mark before it signals, on the
     * orchestrator thread, so the first snapshot taken after the mark is
     * read already holds the signals.
     */
    private static long settleEarlierFailures(PetriRunner runner) {
        if (runner.handledFailures == null) return 0;
        try {
            runner.snapshot();
        } catch (RuntimeException e) {
            // A drained or closed runner handles no failure any more.
        }
        long settled = runner.failuresDone.get();
        if (runner.failureSignalled.getAndSet(false)) {
            awaitTaken(runner, consumed(runner, TurnEnds.turnEndPlaces(runner)));
        }
        return settled;
    }

    /**
     * The places of {@code places} that some transition of {@code runner}'s
     * net consumes: only those are waited on, since a signal nothing takes
     * would stay on its place for good.
     */
    private static List<Place<Void>> consumed(PetriRunner runner, List<Place<Void>> places) {
        var taken = new java.util.HashSet<String>();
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
     * one snapshot, as {@link #releaseOncePublished} does: a failed turn
     * settles on the orchestrator thread inside the event store's append of
     * the failure, and releasing there would bind the next turn's span before
     * the failed firing's span is out.
     */
    private static void releaseOnceTaken(PetriRunner runner, CompletableFuture<?> deposited,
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
     * Runs {@code release} for a turn that has its answer, once the
     * orchestrator has moved past the firing that produced it and the runner's
     * {@link PetriRunner#DRAIN_EVENT_OUT} has taken the event. The turn
     * settles on the orchestrator thread, inside the event store's
     * {@code TokenAdded(EVENT_OUT)} append, before that firing's
     * {@code TransitionCompleted} is appended; releasing there would run the
     * next turn's start, and bind its invocation span, ahead of this turn's
     * last transition spans, which would then attach to the next turn. So the
     * release runs on a virtual thread of its own, after a foreign-thread
     * snapshot (served only between firings) finds {@code EVENT_OUT} empty,
     * or after one snapshot on a net that keeps its events. Bounded by
     * {@link #SIGNAL_TAKEN_TIMEOUT}, like {@link #releaseOnceTaken}.
     */
    private static void releaseOncePublished(PetriRunner runner, Runnable release) {
        boolean drains = runner.net().transitions().stream()
                .anyMatch(t -> t.name().equals(PetriRunner.DRAIN_EVENT_OUT));
        List<Place<?>> drained = drains ? List.of(AdkColours.EVENT_OUT) : List.of();
        Thread.ofVirtual()
                .name("petri-agent-turn-release")
                .start(() -> {
                    try {
                        awaitTaken(runner, drained);
                    } finally {
                        release.run();
                    }
                });
    }

    private static void awaitTaken(PetriRunner runner, List<? extends Place<?>> signals) {
        long deadline = System.nanoTime() + SIGNAL_TAKEN_TIMEOUT.toNanos();
        try {
            while (!taken(runner, signals)) {
                if (System.nanoTime() - deadline >= 0) {
                    LOG.log(System.Logger.Level.DEBUG,
                            "turn-end signals {0} still marked after {1}; admitting the next turn",
                            signals, SIGNAL_TAKEN_TIMEOUT);
                    return;
                }
                Thread.sleep(1);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            // A drained or closed runner cannot be snapshotted; nothing will
            // take the signals any more.
            LOG.log(System.Logger.Level.DEBUG, "turn-end signals not observable; admitting the next turn", e);
        }
    }

    private static boolean taken(PetriRunner runner, List<? extends Place<?>> signals) {
        var marking = runner.snapshot().marking();
        for (var place : signals) {
            var tokens = marking.get(place.name());
            if (tokens != null && !tokens.isEmpty()) return false;
        }
        return true;
    }

    private static boolean isPartial(Event e) {
        return e.partial().orElse(false);
    }

    /**
     * Ends every still-open per-session invocation span — call before
     * agent shutdown or before reading exported spans in tests. Production
     * use: invoke when the agent is no longer in use (e.g. on application
     * shutdown alongside {@link SessionExecutorRegistry#closeAll()}). No-op
     * when OTel isn't wired or when no span is currently open.
     */
    public void endAllOpenInvocationSpans() {
        openInvocationSpans.values().forEach(Span::end);
        openInvocationSpans.clear();
    }

    /**
     * The turn's invocation id, and an event id where the net left none. ADK's
     * {@code Event.build()} assigns no id, and ADK reads ids back from the
     * session (an {@code LlmAgent} resuming in the same invocation compares
     * them), so every event this agent emits carries one.
     */
    private static Event stamped(Event e, InvocationContext ctx) {
        var b = e.toBuilder().invocationId(ctx.invocationId());
        if (e.id() == null || e.id().isEmpty()) {
            b.id(ctx.newUuid());
        }
        return b.build();
    }

    /**
     * Opens the per-invocation root span and binds its {@link Context} to
     * the configured {@link OtelEventStore} so transition spans attach as
     * children. Closes the previously-open span for the same session (if
     * any) — only one invocation per session is live at a time under ADK's
     * turn-based model, and supersession is the trigger for the previous
     * span's end. The span's parent is {@code caller}, the context current
     * when the turn was subscribed. No-op when OTel isn't wired.
     */
    private void openInvocationSpan(InvocationContext ctx, SessionKey key, Context caller) {
        if (tracer == null) {
            return;
        }
        Span span = tracer.spanBuilder("petri.invocation." + name())
                .setParent(caller)
                .setAttribute("petri.agent.name", name())
                .setAttribute("adk.invocation.id", ctx.invocationId())
                .setAttribute("adk.session.id", ctx.session().id())
                .startSpan();
        Objects.requireNonNull(otelStoreFor.apply(key), "OtelEventStore for session " + key)
                .bindInvocationContext(caller.with(span));
        Span previous = openInvocationSpans.put(key, span);
        if (previous != null) {
            previous.end();
        }
    }

    @Override
    protected Flowable<Event> runLiveImpl(InvocationContext ctx) {
        var refused = CallerContent.refusedPolicy(ctx);
        if (refused.isPresent()) {
            return Flowable.error(refused.get());
        }
        SessionKey key = SessionKey.from(ctx.session());
        PetriRunner runner = runnerFor(ctx, key);
        if (liveConfig == null) {
            return runner.adkEvents();
        }
        if (ctx.liveRequestQueue().isEmpty()) {
            throw new IllegalStateException("runLive requires a LiveRequestQueue");
        }
        LiveConnection conn = liveConfig.connectionFactory().apply(ctx);
        return BidiPetriAgent.bridge(ctx, conn, runner, liveConfig.onServerMessage());
    }
}
