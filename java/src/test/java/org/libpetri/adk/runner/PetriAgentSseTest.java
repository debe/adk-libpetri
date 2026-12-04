package org.libpetri.adk.runner;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.adk.agents.RunConfig;
import com.google.adk.events.Event;
import com.google.adk.models.BaseLlm;
import com.google.adk.models.BaseLlmConnection;
import com.google.adk.models.LlmRequest;
import com.google.adk.models.LlmResponse;
import com.google.adk.runner.InMemoryRunner;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import io.reactivex.rxjava3.core.Flowable;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.subnet.StreamingLlmAgentSubnet;
import org.libpetri.core.Token;

class PetriAgentSseTest {

    private static final String AGENT_NAME = "sse_agent";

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
    void sse_mode_emits_ordered_partials_then_final_event_and_completes_with_one_invocation_id() {
        var events = runStreamingTurn(
                streamingLlm(List.of(
                        chunkResponse("Sure, "),
                        chunkResponse("the answer "),
                        chunkResponse("is 42."))),
                RunConfig.builder().streamingMode(RunConfig.StreamingMode.SSE).build());

        assertThat(events).hasSize(4);
        assertThat(events.stream().map(e -> e.content().get().text()).toList())
                .containsExactly("Sure, ", "the answer ", "is 42.", "Sure, the answer is 42.")
                .inOrder();

        var partials = events.subList(0, events.size() - 1);
        assertThat(partials).hasSize(3);
        for (Event partial : partials) {
            assertThat(partial.partial()).hasValue(Boolean.TRUE);
            assertThat(partial.author()).isEqualTo(AGENT_NAME);
        }

        Event finalEvent = events.getLast();
        assertThat(finalEvent.partial().orElse(false)).isFalse();
        assertThat(finalEvent.author()).isEqualTo(AGENT_NAME);

        String turnInvocationId = events.getFirst().invocationId();
        assertThat(turnInvocationId).isNotEmpty();
        assertThat(turnInvocationId).doesNotContain("net-generated-");
        assertThat(events.stream().map(Event::invocationId).distinct().toList())
                .containsExactly(turnInvocationId);
        // Every event, partials included, carries an id of its own.
        assertThat(events.stream().map(Event::id).filter(id -> id != null && !id.isEmpty()).distinct().count())
                .isEqualTo(events.size());
    }

    @Test
    void none_mode_on_streaming_net_returns_one_terminal_non_partial_event() {
        var events = runStreamingTurn(
                streamingLlm(List.of(
                        chunkResponse("Sure, "),
                        chunkResponse("the answer "),
                        chunkResponse("is 42."))),
                RunConfig.builder().streamingMode(RunConfig.StreamingMode.NONE).build());

        assertThat(events).hasSize(1);
        Event only = events.getFirst();
        assertThat(only.partial().orElse(false)).isFalse();
        assertThat(only.author()).isEqualTo(AGENT_NAME);
        assertThat(only.content().get().text()).isEqualTo("Sure, the answer is 42.");
    }

    /**
     * Two live sessions must each get their own chunks. The streaming step
     * injects chunks through an executor reference; when one bound net and one
     * reference were shared by every session's runner, each new session
     * overwrote the reference, and an earlier session's chunks were injected
     * into the newest session's executor, so that turn never completed.
     */
    @Test
    void concurrent_sse_sessions_each_receive_only_their_own_chunks() {
        var sse = RunConfig.builder().streamingMode(RunConfig.StreamingMode.SSE).build();
        var registry = SessionExecutorRegistry.strongOwned();
        try {
            var runner = new InMemoryRunner(agentFor(echoingLlm(), registry));
            var alice = newSession(runner, "alice");
            var bob = newSession(runner, "bob");

            // Start both sessions' runners before either sends again, so the
            // second runner exists when the first session's turn streams.
            assertThat(finalText(runTurn(runner, alice, "hello from alice", sse)))
                    .isEqualTo("echo: hello from alice");
            assertThat(finalText(runTurn(runner, bob, "hello from bob", sse)))
                    .isEqualTo("echo: hello from bob");
            assertThat(finalText(runTurn(runner, alice, "alice again", sse)))
                    .isEqualTo("echo: alice again");
        } finally {
            registry.closeAll();
        }
    }

    /**
     * The streaming agent runs one turn at a time too, so a stream that fails
     * mid-turn would keep the session's permit and every later turn would
     * queue behind it. {@code PetriAgent} aborts the failed turn: that turn
     * errors, the next one streams normally, and the failed turn's chunk
     * does not leak into it.
     */
    @Test
    void a_stream_that_fails_mid_turn_fails_that_turn_and_the_next_turn_streams() {
        var sse = RunConfig.builder().streamingMode(RunConfig.StreamingMode.SSE).build();
        var calls = new AtomicInteger();
        var llm = new BaseLlm("fails-mid-stream") {
            @Override
            public Flowable<LlmResponse> generateContent(LlmRequest request, boolean stream) {
                if (calls.getAndIncrement() == 0) {
                    return Flowable.concat(Flowable.just(chunkResponse("half ")),
                            Flowable.error(new IllegalStateException("stream dropped")));
                }
                return Flowable.just(chunkResponse("echo: "),
                        chunkResponse(request.contents().getLast().text()));
            }

            @Override
            public BaseLlmConnection connect(LlmRequest request) {
                throw new UnsupportedOperationException("connect()");
            }
        };
        var registry = SessionExecutorRegistry.strongOwned();
        try {
            var runner = new InMemoryRunner(agentFor(llm, registry));
            var session = newSession(runner, "user-1");

            var failed = runner.runAsync(session.userId(), session.id(),
                    userMessage("first"), sse).test();
            failed.awaitDone(3, TimeUnit.SECONDS);
            failed.assertError(Throwable.class);

            var events = runTurn(runner, session, "second", sse);
            assertThat(finalText(events)).isEqualTo("echo: second");
            assertThat(events.stream().map(e -> e.content().get().text()).toList())
                    .doesNotContain("half ");
        } finally {
            registry.closeAll();
        }
    }

    /**
     * A stream that sends one chunk and then never ends, under a turn that is
     * disposed (a client gone). {@code AbortTurn} cancels the stream, which
     * ends with an empty terminal chunk the aborted turn drops, so the next
     * turn streams its own answer. The stream used to hold the session for
     * good.
     */
    @Test
    @Timeout(20)   // a stream that never ends would otherwise keep the close waiting
    void an_abort_cancels_a_stream_that_never_ends_and_the_next_turn_streams() throws Exception {
        var sse = RunConfig.builder().streamingMode(RunConfig.StreamingMode.SSE).build();
        var calls = new AtomicInteger();
        var llm = new BaseLlm("never-ends") {
            @Override
            public Flowable<LlmResponse> generateContent(LlmRequest request, boolean stream) {
                if (calls.getAndIncrement() == 0) {
                    return Flowable.concat(Flowable.just(chunkResponse("half ")), Flowable.never());
                }
                return Flowable.just(chunkResponse("echo: "),
                        chunkResponse(request.contents().getLast().text()));
            }

            @Override
            public BaseLlmConnection connect(LlmRequest request) {
                throw new UnsupportedOperationException("connect()");
            }
        };
        var registry = SessionExecutorRegistry.strongOwned();
        try {
            var runner = new InMemoryRunner(agentFor(llm, registry));
            var session = newSession(runner, "user-1");

            var gone = runner.runAsync(session.userId(), session.id(),
                    userMessage("first"), sse).test();
            gone.awaitCount(1);
            assertThat(gone.values()).isNotEmpty();
            gone.cancel();

            var events = runTurn(runner, session, "second", sse);
            assertThat(finalText(events)).isEqualTo("echo: second");
            assertThat(events.stream().map(e -> e.content().get().text()).toList())
                    .doesNotContain("half ");
        } finally {
            registry.closeAll();
        }
    }

    /**
     * {@code customize} runs before the factory's own settings: a stray
     * {@code deferredExecutorRef} set there cannot displace the per-session
     * one (it used to, and every chunk injection then failed), and the
     * session key it receives is what a checkpoint resume needs.
     */
    @Test
    void customize_gets_the_session_key_and_cannot_displace_the_executor_ref() {
        var sse = RunConfig.builder().streamingMode(RunConfig.StreamingMode.SSE).build();
        var loaded = new CopyOnWriteArrayList<SessionKey>();
        var inner = SessionCheckpointStore.inMemory();
        var store = new SessionCheckpointStore() {
            @Override public void save(SessionKey key, Map<String, List<Token<?>>> marking) {
                inner.save(key, marking);
            }
            @Override public Optional<Map<String, List<Token<?>>>> load(SessionKey key) {
                loaded.add(key);
                return inner.load(key);
            }
            @Override public void remove(SessionKey key) {
                inner.remove(key);
            }
        };
        var config = StreamingLlmAgentSubnet.Config.builder(AGENT_NAME, "fake-model")
                .dispatchExecutor(EXECUTOR)
                .build();
        try (var registry = SessionExecutorRegistry.strongOwned()) {
            var agent = PetriAgent.builder(AGENT_NAME, registry,
                            StreamingLlmAgentSubnet.runnerFactory(echoingLlm(), config,
                                    (key, b) -> b.orchestratorExecutor(EXECUTOR)
                                            .deferredExecutorRef(new AtomicReference<>())
                                            .resumeFrom(store, key)))
                    .build();
            var runner = new InMemoryRunner(agent);
            var session = newSession(runner, "user-1");

            assertThat(finalText(runTurn(runner, session, "hi", sse))).isEqualTo("echo: hi");
            assertThat(loaded).containsExactly(SessionKey.from(session));
        }
    }

    @Test
    void customize_that_declares_a_factory_owned_env_place_fails_the_start() {
        var config = StreamingLlmAgentSubnet.Config.builder(AGENT_NAME, "fake-model")
                .dispatchExecutor(EXECUTOR)
                .build();
        var factory = StreamingLlmAgentSubnet.runnerFactory(echoingLlm(), config,
                (key, b) -> b.orchestratorExecutor(EXECUTOR).environmentPlace(AdkColours.USER_IN));

        var thrown = assertThrows(IllegalStateException.class,
                () -> factory.apply(new SessionKey("app", "user", "session")));
        assertThat(thrown).hasMessageThat().contains("already declared");
    }

    private static String finalText(List<Event> events) {
        return events.getLast().content().get().text();
    }

    private static com.google.adk.sessions.Session newSession(InMemoryRunner runner, String user) {
        return runner.sessionService()
                .createSession(runner.appName(), user, (Map<String, Object>) null,
                        "session-" + UUID.randomUUID())
                .blockingGet();
    }

    private static List<Event> runTurn(InMemoryRunner runner,
                                       com.google.adk.sessions.Session session,
                                       String text, RunConfig runConfig) {
        var sub = runner.runAsync(session.userId(), session.id(), userMessage(text), runConfig)
                .test();
        sub.awaitDone(3, TimeUnit.SECONDS);
        sub.assertComplete();
        sub.assertNoErrors();
        return List.copyOf(sub.values());
    }

    /** Streams "echo: " plus the request's last user text, in two chunks. */
    private static BaseLlm echoingLlm() {
        return new BaseLlm("echoing") {
            @Override
            public Flowable<LlmResponse> generateContent(LlmRequest request, boolean stream) {
                String text = request.contents().getLast().text();
                return Flowable.just(chunkResponse("echo: "), chunkResponse(text));
            }

            @Override
            public BaseLlmConnection connect(LlmRequest request) {
                throw new UnsupportedOperationException("echoingLlm.connect()");
            }
        };
    }

    private static List<Event> runStreamingTurn(BaseLlm llm, RunConfig runConfig) {
        var registry = SessionExecutorRegistry.strongOwned();
        try {
            var suppliedInvocationIds = new AtomicInteger();
            var config = StreamingLlmAgentSubnet.Config.builder(AGENT_NAME, "fake-model")
                    .dispatchExecutor(EXECUTOR)
                    .invocationIdSupplier(() -> "net-generated-" + suppliedInvocationIds.incrementAndGet())
                    .build();
            var runner = new InMemoryRunner(agentFor(llm, registry, config));
            return runTurn(runner, newSession(runner, "user-1"), "what's 6*7", runConfig);
        } finally {
            registry.closeAll();
        }
    }

    private static PetriAgent agentFor(BaseLlm llm, SessionExecutorRegistry registry) {
        return agentFor(llm, registry, StreamingLlmAgentSubnet.Config.builder(AGENT_NAME, "fake-model")
                .dispatchExecutor(EXECUTOR)
                .build());
    }

    private static PetriAgent agentFor(BaseLlm llm, SessionExecutorRegistry registry,
                                       StreamingLlmAgentSubnet.Config config) {
        return PetriAgent.builder(AGENT_NAME, registry,
                StreamingLlmAgentSubnet.runnerFactory(llm, config,
                        (key, b) -> b.orchestratorExecutor(EXECUTOR)))
                .description("Streaming SSE test agent")
                .build();
    }


    private static Content userMessage(String text) {
        return Content.builder().role("user")
                .parts(List.of(Part.fromText(text)))
                .build();
    }

    private static LlmResponse chunkResponse(String text) {
        return LlmResponse.builder()
                .content(Content.builder().role("model")
                        .parts(List.of(Part.fromText(text)))
                        .build())
                .build();
    }

    private static BaseLlm streamingLlm(List<LlmResponse> chunks) {
        return new BaseLlm("streaming") {
            @Override
            public Flowable<LlmResponse> generateContent(LlmRequest request, boolean stream) {
                return Flowable.fromIterable(chunks);
            }

            @Override
            public BaseLlmConnection connect(LlmRequest request) {
                throw new UnsupportedOperationException("streamingLlm.connect()");
            }
        };
    }
}
