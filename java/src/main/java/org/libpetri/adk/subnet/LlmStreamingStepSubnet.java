package org.libpetri.adk.subnet;

import com.google.adk.events.Event;
import com.google.adk.models.BaseLlm;
import com.google.adk.models.LlmRequest;
import com.google.adk.models.LlmResponse;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import io.reactivex.rxjava3.disposables.Disposable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.libpetri.adk.Experimental;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.core.Arc;
import org.libpetri.core.EnvironmentPlace;
import org.libpetri.core.Place;
import org.libpetri.core.SubnetDef;
import org.libpetri.core.Transition;
import org.libpetri.core.TransitionAction;
import org.libpetri.core.TransitionContext;
import org.libpetri.runtime.PetriNetExecutor;

/**
 * Streaming variant of {@link LlmStepSubnet} — does true incremental
 * env-place injection per partial chunk.
 *
 * <h2>Why env-place injection (not batched ctx.output)</h2>
 * <p>A naive "collect the {@code Flowable} into a list then produce N
 * chunk tokens via {@code ctx.output(CHUNK, chunk)}" implementation
 * would bypass the env-place interaction model — subscribers wouldn't
 * see partials until the LLM call fully completes (because libpetri
 * produces a transition's outputs only when its action's
 * {@link java.util.concurrent.CompletionStage} completes). That defeats the point of
 * streaming.
 *
 * <p>This subnet instead has the {@code T_LlmCallStream} action call
 * {@code executor.inject(chunkEnv, chunk)} once per partial chunk as
 * the underlying {@link io.reactivex.rxjava3.core.Flowable} emits, then
 * inject a terminal merged-response marker after every partial has been
 * accepted. {@code T_EmitChunk} consumes those markers in arrival order:
 * partial markers emit partial {@link Event}s, and the terminal marker
 * releases the merged {@link LlmResponse} to the downstream router.
 *
 * <h2>Emission order and back-pressure</h2>
 * <p>{@code T_EmitChunk} emits one chunk per firing, in arrival order. Its
 * action completes synchronously, and the Java executor never starts a
 * transition again while an earlier firing of it is in flight (libpetri
 * CONC-002), so emission is serial without any permit place. Earlier
 * versions threaded a {@code CHUNK_BUDGET} permit pool through the emit
 * transition; since the transition returned the permit it took, the pool
 * never bounded anything, and it was removed.
 *
 * <p>The env-side {@code CHUNK} queue itself is not marking-bounded: a stream
 * injects as fast as the model produces. Bounding it needs producer-side
 * back-pressure (for example an in-action
 * {@link java.util.concurrent.Semaphore} that {@code T_EmitChunk} releases
 * through a side callback), a load-specific extension layered on top.
 *
 * <h2>Topology</h2>
 * <pre>
 *   [LLM_REQUEST] --T_LlmCallStream--> (no direct output)
 *                   side effect: inject N partial chunks, then
 *                   one terminal merged response into CHUNK env place
 *
 *   [CHUNK]env --T_EmitChunk--> Out.xor([EVENT_OUT], [LLM_RESPONSE], [UNSENT_PARTIAL])
 *   [UNSENT_PARTIAL] --T_DropUnsent--> (nothing)
 * </pre>
 *
 * <p>{@code T_EmitChunk} is total: a partial it cannot turn into an event
 * (the invocation id supplier throws, say) goes to {@code UNSENT_PARTIAL}
 * with a warning, and {@code T_DropUnsent} drops it. A failed emission would
 * otherwise count as a failure of the whole turn while the stream still
 * runs, and the stream's terminal chunk would then answer a later turn.
 *
 * <h2>Executor wiring</h2>
 * <p>{@code T_LlmCallStream}'s action needs an executor handle (to
 * call {@code executor.inject}). The {@link Config} holds a
 * {@link AtomicReference} typed against the
 * {@link PetriNetExecutor} interface. The reference, and so the bound
 * actions, must be per session: pass the same reference to this subnet's
 * config and to {@code PetriRunner.Builder.deferredExecutorRef(...)} inside
 * the runner factory, so the runner populates it before the orchestrator
 * starts. {@link StreamingLlmAgentSubnet#runnerFactory} does this for the
 * composed agent.
 *
 * <pre>{@code
 * var structure = PetriNet.builder("stream").compose(LlmStreamingStepSubnet.DEF).build();
 * Function<SessionKey, PetriRunner> factory = key -> {
 *     var execRef = new AtomicReference<PetriNetExecutor>();
 *     var config = LlmStreamingStepSubnet.Config.builder("agent")
 *         .executorRef(execRef).build();
 *     return PetriRunner.builder(SubnetActions.bindComposed(structure,
 *                 LlmStreamingStepSubnet.actionBindings(llm, config)))
 *         .environmentPlace(LlmStreamingStepSubnet.Places.CHUNK)
 *         .deferredExecutorRef(execRef)
 *         .orchestratorExecutor(EXEC).start();
 * };
 * }</pre>
 */
@Experimental
public final class LlmStreamingStepSubnet {

    public static final String NAME = "LlmStreamingStep";

    private static final System.Logger LOG = System.getLogger(LlmStreamingStepSubnet.class.getName());

    public static final class Transitions {
        public static final String LLM_CALL_STREAM  = NAME + "_LlmCallStream";
        public static final String EMIT_CHUNK       = NAME + "_EmitChunk";
        public static final String DROP_UNSENT      = NAME + "_DropUnsent";
        private Transitions() {}
    }

    public static final class Places {
        /**
         * Per-chunk arrival queue — wrap as {@link EnvironmentPlace} at
         * executor build time. Each injection is a separate partial
         * {@link LlmResponse} produced by the streaming LLM.
         */
        public static final Place<LlmResponseChunk> CHUNK =
                Place.of(NAME + "_chunk", LlmResponseChunk.class);

        /**
         * A partial {@code T_EmitChunk} could not turn into an event, on its
         * way to being dropped by {@code T_DropUnsent}.
         */
        public static final Place<LlmResponseChunk> UNSENT_PARTIAL =
                Place.of(NAME + "_unsentPartial", LlmResponseChunk.class);

        private Places() {}
    }

    /** Typed wrapper for the chunk env place — distinguishes from the merged LlmResponse colour. */
    public record LlmResponseChunk(LlmResponse partial, boolean terminal) {
        public LlmResponseChunk(LlmResponse partial) {
            this(partial, false);
        }
    }

    /**
     * Configuration for one streaming step: the partial events' author and
     * invocation id, and the per-session executor reference chunks are
     * injected through.
     *
     * <p>Construct it with {@link #builder}: that is the stable construction
     * path. The canonical constructor, and with it record patterns over this
     * type, may change in a minor release as components are added.
     */
    public record Config(
            String author,
            Supplier<String> invocationIdSupplier,
            AtomicReference<PetriNetExecutor> executorRef) {

        public Config {
            Objects.requireNonNull(author, "author");
            Objects.requireNonNull(invocationIdSupplier, "invocationIdSupplier");
            Objects.requireNonNull(executorRef, "executorRef");
        }

        public static Builder builder(String author) { return new Builder(author); }

        public static final class Builder {
            private final String author;
            private Supplier<String> invocationIdSupplier = () -> UUID.randomUUID().toString();
            private AtomicReference<PetriNetExecutor> executorRef;
            private Builder(String author) { this.author = author; }
            public Builder invocationIdSupplier(Supplier<String> s) { this.invocationIdSupplier = s; return this; }
            public Builder executorRef(AtomicReference<PetriNetExecutor> ref) { this.executorRef = ref; return this; }
            public Config build() {
                return new Config(author, invocationIdSupplier,
                        Objects.requireNonNull(executorRef, "executorRef must be set before build"));
            }
        }
    }

    public static final SubnetDef<Void> DEF = SubnetDef.builder(NAME)
            .place(AdkColours.LLM_REQUEST)
            .place(AdkColours.LLM_RESPONSE)
            .place(AdkColours.EVENT_OUT)
            .place(Places.CHUNK)
            .place(Places.UNSENT_PARTIAL)
            .transition(Transition.builder(Transitions.LLM_CALL_STREAM)
                    .inputs(Arc.In.one(AdkColours.LLM_REQUEST))
                    .build())
            .transition(Transition.builder(Transitions.EMIT_CHUNK)
                    .inputs(Arc.In.one(Places.CHUNK))
                    .outputs(Arc.Out.xor(AdkColours.EVENT_OUT, AdkColours.LLM_RESPONSE,
                            Places.UNSENT_PARTIAL))
                    .priority(20)
                    .build())
            .transition(Transition.builder(Transitions.DROP_UNSENT)
                    .inputs(Arc.In.one(Places.UNSENT_PARTIAL))
                    .priority(20)
                    .build())
            .inputPort("llmRequest",   AdkColours.LLM_REQUEST)
            .outputPort("eventOut",    AdkColours.EVENT_OUT)
            .outputPort("llmResponse", AdkColours.LLM_RESPONSE)
            .build();

    public static Map<String, TransitionAction> actionBindings(BaseLlm baseLlm, Config config) {
        return actionBindings(baseLlm, config, null);
    }

    /**
     * {@link #actionBindings(BaseLlm, Config)} for a stock agent: with
     * {@code inflight}, an abort of the turn cancels the stream, which then
     * ends with an empty terminal chunk.
     */
    static Map<String, TransitionAction> actionBindings(BaseLlm baseLlm, Config config,
                                                        InFlight inflight) {
        Objects.requireNonNull(baseLlm, "baseLlm");
        Objects.requireNonNull(config, "config");
        var session = new LinkedHashMap<String, TransitionAction>();
        session.put(Transitions.LLM_CALL_STREAM, llmCallStreamAction(baseLlm, config, inflight));
        session.put(Transitions.EMIT_CHUNK,      emitChunkAction(config));
        session.put(Transitions.DROP_UNSENT,     dropUnsentAction());
        return SubnetActions.bind(DEF, session);
    }

    // ============================================================
    //  Actions
    // ============================================================

    private static TransitionAction llmCallStreamAction(BaseLlm baseLlm, Config config,
                                                        InFlight inflight) {
        return ctx -> {
            var executor = config.executorRef().get();
            if (executor == null) {
                return CompletableFuture.failedFuture(new IllegalStateException(
                        "Config.executorRef has not been populated. Register the"
                                + " same AtomicReference with"
                                + " PetriRunner.Builder.deferredExecutorRef(...), or set it"
                                + " after building the executor and before it runs."));
            }
            return streamChunks(baseLlm, ctx.input(AdkColours.LLM_REQUEST), executor, inflight, ctx);
        };
    }

    /**
     * Drives one streaming model call, injecting each chunk as it arrives and a
     * terminal merged chunk once every partial has been accepted.
     *
     * <p>Split out of the action so the action stays a guard plus a call. The
     * completion path below is a chain rather than nested callbacks because it
     * is genuinely sequential: wait for every partial injection, check none was
     * rejected, then inject the terminal one. Structured concurrency would
     * express it more directly, but it is still a preview API in Java 25 and
     * this module builds without preview features.
     */
    private static CompletableFuture<Void> streamChunks(
            BaseLlm baseLlm, LlmRequest request, PetriNetExecutor executor, InFlight inflight,
            TransitionContext ctx) {

        // Load-bearing contract: this fabricates a FRESH EnvironmentPlace
        // wrapper, yet it injects onto the SAME env place the runner
        // registered for Places.CHUNK. That works because libpetri resolves
        // env injection by the underlying Place (name, type) identity, not by
        // EnvironmentPlace wrapper-instance identity. Any port must preserve
        // that resolution rule, or a fresh-wrapper self-injection lands nowhere.
        var chunkEnv = EnvironmentPlace.of(Places.CHUNK);

        // Written on the subscriber thread and read in onComplete. Safe without
        // synchronisation only because RxJava serialises onNext against
        // onComplete for a single subscription; do not read them elsewhere.
        var collected = new ArrayList<LlmResponse>();
        var injections = new ArrayList<CompletableFuture<Boolean>>();

        CompletableFuture<Void> done = new CompletableFuture<>();
        // Exactly one of the stream's end (complete or error) and an abort
        // lands. An abort disposes the stream and ends the step with an empty
        // terminal chunk: the turn's chain token, which the aborted agent's
        // DropLateChunk then takes.
        var ended = new AtomicBoolean();
        var subscription = new AtomicReference<Disposable>();
        Runnable abort = () -> {
            // Under the lock a chunk's injection takes, so no partial is
            // injected after the abort's terminal chunk.
            synchronized (ended) {
                if (!ended.compareAndSet(false, true)) return;
                executor.inject(chunkEnv, new LlmResponseChunk(LlmResponse.builder().build(), true));
            }
            done.complete(null);
            var stream = subscription.get();
            if (stream != null) stream.dispose();
        };
        Runnable untrack = inflight == null ? () -> { } : inflight.track(ctx, abort);
        if (untrack == null) {
            abort.run();
            return done;
        }
        done.whenComplete((v, e) -> untrack.run());
        var stream = baseLlm.generateContent(request, /* stream */ true)
                .subscribe(
                        chunk -> {
                            synchronized (ended) {
                                if (ended.get()) return;
                                // True incremental injection: each partial chunk lands on
                                // CHUNK as the model stream produces it. T_EmitChunk
                                // outranks Router, so the terminal cannot overtake a
                                // queued partial.
                                collected.add(chunk);
                                injections.add(executor.inject(chunkEnv, new LlmResponseChunk(chunk)));
                            }
                        },
                        error -> {
                            if (ended.compareAndSet(false, true)) done.completeExceptionally(error);
                        },
                        () -> {
                            boolean complete;
                            synchronized (ended) {
                                complete = ended.compareAndSet(false, true);
                            }
                            if (complete) completeStream(executor, chunkEnv, collected, injections, done);
                        });
        subscription.set(stream);
        // Aborted before the subscription was set: dispose it here.
        if (ended.get()) stream.dispose();
        return done;
    }

    /** Terminal half of {@link #streamChunks}: drain, verify, emit the merged chunk. */
    private static void completeStream(
            PetriNetExecutor executor,
            EnvironmentPlace<LlmResponseChunk> chunkEnv,
            List<LlmResponse> collected,
            List<CompletableFuture<Boolean>> injections,
            CompletableFuture<Void> done) {

        if (collected.isEmpty()) {
            done.completeExceptionally(new IllegalStateException(
                    "BaseLlm streaming call yielded no chunks"));
            return;
        }

        CompletableFuture.allOf(injections.toArray(CompletableFuture<?>[]::new))
                .thenCompose(_ -> {
                    // Every future above is already complete here, so join() does
                    // not block. A false result means the orchestrator refused the
                    // token, which is not an exception and would otherwise pass
                    // silently as a dropped chunk.
                    if (injections.stream().anyMatch(injection -> !injection.join())) {
                        return CompletableFuture.<Boolean>failedFuture(new IllegalStateException(
                                "chunk injection was rejected before streaming completed"));
                    }
                    return executor.inject(chunkEnv,
                            new LlmResponseChunk(mergeChunks(collected), true));
                })
                .thenAccept(acceptedTerminal -> {
                    if (!acceptedTerminal) {
                        throw new IllegalStateException(
                                "terminal chunk injection was rejected before streaming completed");
                    }
                })
                .whenComplete((_, err) -> {
                    if (err != null) {
                        done.completeExceptionally(
                                err instanceof CompletionException ce ? ce.getCause() : err);
                    } else {
                        done.complete(null);
                    }
                });
    }

    private static TransitionAction emitChunkAction(Config config) {
        return ctx -> {
            LlmResponseChunk chunk = ctx.input(Places.CHUNK);
            if (chunk.terminal()) {
                ctx.output(AdkColours.LLM_RESPONSE, chunk.partial());
            } else {
                // Total for partials: a partial that cannot be emitted is
                // dropped, not a failure. A failure here would end the turn
                // while the stream still runs, and its terminal chunk would
                // then answer the next turn.
                Event partial;
                try {
                    partial = Event.builder()
                            .invocationId(config.invocationIdSupplier().get())
                            .author(config.author())
                            .content(chunk.partial().content().orElse(null))
                            .partial(Boolean.TRUE)
                            .build();
                } catch (RuntimeException e) {
                    LOG.log(System.Logger.Level.WARNING,
                            "could not emit a stream partial; dropped", e);
                    ctx.output(Places.UNSENT_PARTIAL, chunk);
                    return CompletableFuture.completedFuture(null);
                }
                ctx.output(AdkColours.EVENT_OUT, partial);
            }
            return CompletableFuture.completedFuture(null);
        };
    }

    /** {@code T_DropUnsent}: a partial {@code T_EmitChunk} could not emit. */
    private static TransitionAction dropUnsentAction() {
        return ctx -> {
            ctx.input(Places.UNSENT_PARTIAL);
            return CompletableFuture.completedFuture(null);
        };
    }

    /**
     * Merge N partial {@link LlmResponse} chunks into a single
     * {@link LlmResponse} by concatenating their content parts in
     * stream order. Sets {@code turnComplete=true}. Used for the
     * single {@link AdkColours#LLM_RESPONSE} token that downstream
     * {@link RouterSubnet} consumes.
     */
    static LlmResponse mergeChunks(List<LlmResponse> chunks) {
        var mergedParts = new ArrayList<Part>();
        for (var c : chunks) {
            c.content().ifPresent(content -> content.parts().ifPresent(mergedParts::addAll));
        }
        return LlmResponse.builder()
                .content(Content.builder().role("model").parts(mergedParts).build())
                .turnComplete(Boolean.TRUE)
                .build();
    }

    private LlmStreamingStepSubnet() {}
}
