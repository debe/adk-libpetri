package org.libpetri.adk.subnet;

import static com.google.common.truth.Truth.assertThat;

import com.google.adk.models.BaseLlm;
import com.google.adk.models.BaseLlmConnection;
import com.google.adk.models.LlmRequest;
import com.google.adk.models.LlmResponse;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import io.reactivex.rxjava3.core.Flowable;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.runner.PetriRunner;
import org.libpetri.adk.runner.SessionKey;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Token;
import org.libpetri.runtime.BitmapNetExecutor;
import org.libpetri.runtime.Marking;

/**
 * The streaming agent's abort against libpetri's firing passes.
 *
 * <p>libpetri fixes a pass's ready set when the pass starts. A stream partial
 * queued in the same pass as an abort was emitted after {@code AbortTurn} had
 * already ended the turn, so it streamed into whoever listened next. Each case
 * starts from that marking and runs it to rest.
 */
class StreamingLlmAgentAbortTest {

    private static ExecutorService EXECUTOR;

    @BeforeAll
    static void setupExecutor() {
        EXECUTOR = Executors.newVirtualThreadPerTaskExecutor();
    }

    @AfterAll
    static void shutdownExecutor() {
        EXECUTOR.shutdown();
    }

    @Test
    void a_partial_queued_with_the_abort_is_dropped_not_streamed() {
        var marking = run(Map.of(
                LlmAgentSubnet.Places.TURN_ACTIVE, List.of(Token.unit()),
                LlmAgentSubnet.Places.STEP_BUSY, List.of(Token.unit()),
                LlmStreamingStepSubnet.Places.CHUNK, List.of(Token.of(chunk("half ", false))),
                AdkColours.TURN_ABORT, List.of(Token.unit())));

        assertThat(marking.peekTokens(AdkColours.EVENT_OUT)).isEmpty();
        // The stream still owes its terminal chunk.
        assertThat(marking.peekTokens(LlmAgentSubnet.Places.ABORTED)).hasSize(1);
    }

    @Test
    void the_aborted_streams_terminal_chunk_releases_the_turn() {
        var marking = run(Map.of(
                LlmAgentSubnet.Places.TURN_ACTIVE, List.of(Token.unit()),
                LlmAgentSubnet.Places.STEP_BUSY, List.of(Token.unit()),
                LlmStreamingStepSubnet.Places.CHUNK, List.of(
                        Token.of(chunk("half ", false)), Token.of(chunk("half done", true))),
                AdkColours.TURN_ABORT, List.of(Token.unit())));

        assertThat(marking.peekTokens(AdkColours.EVENT_OUT)).isEmpty();
        assertThat(marking.peekTokens(LlmAgentSubnet.Places.ABORTED)).isEmpty();
        assertThat(marking.peekTokens(LlmAgentSubnet.Places.STEP_BUSY)).isEmpty();
        assertThat(marking.peekTokens(AdkColours.TURN_PERMIT)).hasSize(1);
    }

    @Test
    void a_failed_turns_queued_chunks_do_not_reach_the_next_turn() {
        var marking = run(Map.of(
                LlmAgentSubnet.Places.TURN_ACTIVE, List.of(Token.unit()),
                LlmAgentSubnet.Places.STEP_BUSY, List.of(Token.unit()),
                LlmStreamingStepSubnet.Places.CHUNK, List.of(Token.of(chunk("half ", false))),
                AdkColours.TURN_ABORT, List.of(Token.unit()),
                AdkColours.TURN_FAILED, List.of(Token.unit())));

        assertThat(marking.peekTokens(AdkColours.EVENT_OUT)).isEmpty();
        assertThat(marking.peekTokens(LlmStreamingStepSubnet.Places.CHUNK)).isEmpty();
        assertThat(marking.peekTokens(AdkColours.TURN_PERMIT)).hasSize(1);
    }

    /**
     * A partial the step cannot turn into an event (here the invocation id
     * supplier throws on its first call) is dropped with a warning, not a
     * failure. A failed {@code EmitChunk} counted as a failure of the turn:
     * {@code PetriAgent}'s abort and failure signals ended the turn and
     * returned the permit while the stream still ran, and the stream's
     * terminal chunk then answered the next turn. The failure is signalled
     * here the way {@code PetriAgent} does, and the stream holds its rest
     * until the first partial has been handled.
     */
    @Test
    void a_partial_that_cannot_be_emitted_is_dropped_and_the_turn_still_answers() throws Exception {
        var idCalls = new AtomicInteger();
        var continueStream = new CompletableFuture<LlmResponse>();
        var llm = new BaseLlm("streaming") {
            @Override public Flowable<LlmResponse> generateContent(LlmRequest r, boolean stream) {
                var user = r.contents().getLast().text();
                if (user.equals("one")) {
                    return Flowable.concat(Flowable.just(partial("one-a")),
                            Flowable.fromCompletionStage(continueStream));
                }
                return Flowable.just(partial(user + "-a"), partial(user + "-b"));
            }
            @Override public BaseLlmConnection connect(LlmRequest r) {
                throw new UnsupportedOperationException();
            }
        };
        var config = StreamingLlmAgentSubnet.Config.builder("agent", "fake-model")
                .dispatchExecutor(EXECUTOR)
                .invocationIdSupplier(() -> {
                    if (idCalls.getAndIncrement() == 0) {
                        throw new IllegalStateException("no invocation id yet");
                    }
                    return "inv";
                })
                .build();
        var factory = StreamingLlmAgentSubnet.runnerFactory(llm, config,
                (key, b) -> b.orchestratorExecutor(EXECUTOR));

        try (var runner = factory.apply(new SessionKey("app", "user", "session"))) {
            var signalled = new AtomicReference<CompletableFuture<?>>(
                    CompletableFuture.completedFuture(null));
            runner.failures().subscribe(failure -> signalled.set(CompletableFuture.allOf(
                    runner.signal(AdkColours.TURN_ABORT), runner.signal(AdkColours.TURN_FAILED))));
            var events = runner.adkEvents().filter(e -> !e.partial().orElse(false)).test();

            runner.inject(AdkColours.USER_IN, user("one")).get(5, TimeUnit.SECONDS);
            awaitHandled(runner, idCalls, signalled);
            continueStream.complete(partial("one-b"));
            events.awaitCount(1);

            runner.inject(AdkColours.USER_IN, user("two")).get(5, TimeUnit.SECONDS);
            events.awaitCount(2);
            assertThat(events.values().stream().map(e -> e.content().get().text()).toList())
                    .containsExactly("one-aone-b", "two-atwo-b").inOrder();
        }
    }

    /**
     * Waits until the first partial has been handled: the supplier was asked,
     * no chunk is waiting, and any failure it caused has been signalled and
     * taken.
     */
    private static void awaitHandled(PetriRunner runner, AtomicInteger idCalls,
                                     AtomicReference<CompletableFuture<?>> signalled)
            throws Exception {
        var waiting = List.of(LlmStreamingStepSubnet.Places.CHUNK.name(),
                LlmStreamingStepSubnet.Places.UNSENT_PARTIAL.name(),
                AdkColours.TURN_ABORT.name(), AdkColours.TURN_FAILED.name());
        for (int i = 0; i < 500; i++) {
            if (idCalls.get() > 0) {
                signalled.get().get(5, TimeUnit.SECONDS);
                var marking = runner.snapshot().marking();
                if (waiting.stream().allMatch(
                        p -> marking.getOrDefault(p, List.of()).isEmpty())) {
                    return;
                }
            }
            Thread.sleep(10);
        }
        throw new AssertionError("the first partial was never handled");
    }

    private static LlmResponse partial(String text) {
        return LlmResponse.builder()
                .content(Content.builder().role("model").parts(List.of(Part.fromText(text))).build())
                .partial(true)
                .build();
    }

    private static Content user(String text) {
        return Content.builder().role("user").parts(List.of(Part.fromText(text))).build();
    }

    private static Marking run(Map<Place<?>, List<Token<?>>> initial) {
        var config = StreamingLlmAgentSubnet.Config.builder("agent", "fake-model")
                .dispatchExecutor(EXECUTOR)
                .executorRef(new AtomicReference<>())
                .build();
        var net = PetriNet.builder("streaming-agent")
                .compose(StreamingLlmAgentSubnet.DEF)
                .build()
                .bindActions(StreamingLlmAgentSubnet.actionBindings(unusedLlm(), config));
        return BitmapNetExecutor.builder(net, initial).build().run();
    }

    private static LlmStreamingStepSubnet.LlmResponseChunk chunk(String text, boolean terminal) {
        var response = LlmResponse.builder()
                .content(Content.builder().role("model").parts(List.of(Part.fromText(text))).build())
                .partial(!terminal)
                .build();
        return new LlmStreamingStepSubnet.LlmResponseChunk(response, terminal);
    }

    private static BaseLlm unusedLlm() {
        return new BaseLlm("unused") {
            @Override public Flowable<LlmResponse> generateContent(LlmRequest r, boolean s) {
                throw new UnsupportedOperationException("no model call in these markings");
            }
            @Override public BaseLlmConnection connect(LlmRequest r) {
                throw new UnsupportedOperationException();
            }
        };
    }
}
