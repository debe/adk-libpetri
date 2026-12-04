package org.libpetri.adk.runner;

import static com.google.common.truth.Truth.assertThat;

import com.google.adk.agents.RunConfig;
import com.google.adk.events.Event;
import com.google.adk.models.BaseLlm;
import com.google.adk.models.BaseLlmConnection;
import com.google.adk.models.LlmRequest;
import com.google.adk.models.LlmResponse;
import com.google.adk.runner.InMemoryRunner;
import com.google.adk.runner.Runner;
import com.google.adk.sessions.InMemorySessionService;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.reactivex.rxjava3.core.Flowable;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.libpetri.adk.bridge.OtelEventStore;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.subnet.LlmAgentSubnet;
import org.libpetri.core.Arc;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Transition;
import org.libpetri.event.EventStore;

/** Per-session tracing: concurrent turns of two sessions keep their spans apart. */
class PetriAgentTracingTest {

    private static final String AGENT = "traced";
    private static ExecutorService EXECUTOR;

    @BeforeAll
    static void setup() {
        EXECUTOR = Executors.newVirtualThreadPerTaskExecutor();
    }

    @AfterAll
    static void teardown() {
        EXECUTOR.shutdownNow();
    }

    /**
     * Session A's model call blocks until session B's whole turn has run, so
     * A's turn finishes after B bound its span. With a store per session,
     * A's later transitions still attach to A's span.
     */
    @Test
    void overlapping_turns_of_two_sessions_parent_their_spans_on_their_own_turn() throws Exception {
        var exporter = InMemorySpanExporter.create();
        var provider = SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build();
        var tracer = OpenTelemetrySdk.builder().setTracerProvider(provider).build().getTracer("test");

        var aCalled = new CountDownLatch(1);
        var releaseA = new CountDownLatch(1);
        var stores = new ConcurrentHashMap<SessionKey, OtelEventStore>();
        var registry = SessionExecutorRegistry.strongOwned();
        var agent = PetriAgent.builder(AGENT, registry, key -> {
                    var store = stores.computeIfAbsent(key, k -> new OtelEventStore(tracer, EventStore.noop()));
                    BaseLlm llm = key.sessionId().equals("a") ? blockingLlm(aCalled, releaseA) : answeringLlm();
                    return runner(llm, store);
                })
                .tracingPerSession(tracer, stores::get)
                .build();
        try {
            var adk = new InMemoryRunner(agent);
            for (var id : List.of("a", "b")) {
                adk.sessionService().createSession(adk.appName(), "u", (Map<String, Object>) null, id).blockingGet();
            }
            CompletableFuture<List<Event>> turnA = CompletableFuture.supplyAsync(
                    () -> turn(adk, "a"), EXECUTOR);
            assertThat(aCalled.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(turn(adk, "b")).isNotEmpty();
            releaseA.countDown();
            assertThat(turnA.get(5, TimeUnit.SECONDS)).isNotEmpty();
        } finally {
            registry.closeAll();
        }
        agent.endAllOpenInvocationSpans();  // a turn's span otherwise ends with the next turn
        provider.forceFlush().join(2, TimeUnit.SECONDS);

        var spans = exporter.getFinishedSpanItems();
        var invocations = spans.stream()
                .filter(s -> s.getName().equals("petri.invocation." + AGENT))
                .collect(Collectors.toMap(SpanData::getSpanId,
                        s -> s.getAttributes().asMap().entrySet().stream()
                                .filter(e -> e.getKey().getKey().equals("adk.session.id"))
                                .map(e -> (String) e.getValue()).findFirst().orElseThrow()));
        var childrenPerSession = spans.stream()
                .filter(s -> invocations.containsKey(s.getParentSpanId()))
                .collect(Collectors.groupingBy(s -> invocations.get(s.getParentSpanId()), Collectors.counting()));
        assertThat(childrenPerSession.keySet()).containsExactly("a", "b");
        assertThat(childrenPerSession.get("a")).isEqualTo(childrenPerSession.get("b"));
        provider.close();
    }

    /**
     * Two turns on one session, the second queued behind the first (two ADK
     * runners over one session service, so ADK does not sequence them). The
     * first turn settles on the orchestrator thread inside the append of its
     * answer's {@code TokenAdded}; it used to admit the second right there,
     * and the second bound its invocation span before the first turn's
     * {@code EmitAnswer} and {@code DrainEventOut} spans were out, so both
     * attached to the second turn. Each turn's spans attach to its own.
     */
    @Test
    void a_queued_turn_does_not_take_the_spans_of_the_turn_ahead_of_it() throws Exception {
        var exporter = InMemorySpanExporter.create();
        var provider = SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build();
        var tracer = OpenTelemetrySdk.builder().setTracerProvider(provider).build().getTracer("test");
        var store = new OtelEventStore(tracer, EventStore.noop());

        var firstCalled = new CountDownLatch(1);
        var releaseFirst = new CountDownLatch(1);
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var llm = new BaseLlm("first-held") {
            @Override public Flowable<LlmResponse> generateContent(LlmRequest r, boolean s) {
                if (calls.getAndIncrement() > 0) return Flowable.just(text("second"));
                return Flowable.fromCallable(() -> {
                    firstCalled.countDown();
                    releaseFirst.await(5, TimeUnit.SECONDS);
                    return text("first");
                });
            }
            @Override public BaseLlmConnection connect(LlmRequest r) { throw new UnsupportedOperationException(); }
        };
        var registry = SessionExecutorRegistry.strongOwned();
        var agent = PetriAgent.builder(AGENT, registry, key -> runner(llm, store))
                .tracing(tracer, store)
                .build();
        try {
            var sessions = new InMemorySessionService();
            var one = Runner.builder().agent(agent).appName("app").sessionService(sessions).build();
            var other = Runner.builder().agent(agent).appName("app").sessionService(sessions).build();
            sessions.createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();

            var first = one.runAsync("u", "s", message(), RunConfig.builder().build()).test();
            assertThat(firstCalled.await(5, TimeUnit.SECONDS)).isTrue();
            var second = other.runAsync("u", "s", message(), RunConfig.builder().build()).test();
            releaseFirst.countDown();
            assertThat(first.await(5, TimeUnit.SECONDS)).isTrue();
            first.assertNoErrors();
            assertThat(second.await(5, TimeUnit.SECONDS)).isTrue();
            second.assertNoErrors();
        } finally {
            registry.closeAll();
        }
        agent.endAllOpenInvocationSpans();
        provider.forceFlush().join(2, TimeUnit.SECONDS);

        var spans = exporter.getFinishedSpanItems();
        var turns = spans.stream()
                .filter(s -> s.getName().equals("petri.invocation." + AGENT))
                .sorted(java.util.Comparator.comparingLong(SpanData::getStartEpochNanos))
                .toList();
        assertThat(turns).hasSize(2);
        var firstTurnChildren = spans.stream()
                .filter(s -> s.getParentSpanId().equals(turns.get(0).getSpanId()))
                .map(SpanData::getName)
                .toList();
        var secondTurnChildren = spans.stream()
                .filter(s -> s.getParentSpanId().equals(turns.get(1).getSpanId()))
                .map(SpanData::getName)
                .toList();
        var emitAnswer = LlmAgentSubnet.Transitions.EMIT_ANSWER;
        var drain = PetriRunner.DRAIN_EVENT_OUT;
        assertThat(firstTurnChildren.stream().filter(emitAnswer::equals).count()).isEqualTo(1);
        assertThat(firstTurnChildren.stream().filter(drain::equals).count()).isEqualTo(1);
        assertThat(secondTurnChildren.stream().filter(emitAnswer::equals).count()).isEqualTo(1);
        provider.close();
    }

    /**
     * A queued turn's invocation span keeps its caller's trace. The turn is
     * admitted on the thread that released the turn ahead of it, where the
     * current context is not the caller's; the caller's is taken when the
     * turn is subscribed.
     */
    @Test
    void a_queued_turn_s_invocation_span_is_a_child_of_its_caller_s_span() throws Exception {
        var exporter = InMemorySpanExporter.create();
        var provider = SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build();
        var tracer = OpenTelemetrySdk.builder().setTracerProvider(provider).build().getTracer("test");
        var store = new OtelEventStore(tracer, EventStore.noop());

        var firstCalled = new CountDownLatch(1);
        var releaseFirst = new CountDownLatch(1);
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var llm = new BaseLlm("first-held") {
            @Override public Flowable<LlmResponse> generateContent(LlmRequest r, boolean s) {
                if (calls.getAndIncrement() > 0) return Flowable.just(text("second"));
                return Flowable.fromCallable(() -> {
                    firstCalled.countDown();
                    releaseFirst.await(5, TimeUnit.SECONDS);
                    return text("first");
                });
            }
            @Override public BaseLlmConnection connect(LlmRequest r) { throw new UnsupportedOperationException(); }
        };
        var registry = SessionExecutorRegistry.strongOwned();
        var agent = PetriAgent.builder(AGENT, registry, key -> runner(llm, store))
                .tracing(tracer, store)
                .build();
        var caller1 = tracer.spanBuilder("caller-1").startSpan();
        var caller2 = tracer.spanBuilder("caller-2").startSpan();
        try {
            var sessions = new InMemorySessionService();
            var one = Runner.builder().agent(agent).appName("app").sessionService(sessions).build();
            var other = Runner.builder().agent(agent).appName("app").sessionService(sessions).build();
            sessions.createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();

            io.reactivex.rxjava3.subscribers.TestSubscriber<Event> first;
            try (var scope = caller1.makeCurrent()) {
                first = one.runAsync("u", "s", message(), RunConfig.builder().build()).test();
            }
            assertThat(firstCalled.await(5, TimeUnit.SECONDS)).isTrue();
            io.reactivex.rxjava3.subscribers.TestSubscriber<Event> second;
            try (var scope = caller2.makeCurrent()) {
                second = other.runAsync("u", "s", message(), RunConfig.builder().build()).test();
            }
            releaseFirst.countDown();
            assertThat(first.await(5, TimeUnit.SECONDS)).isTrue();
            first.assertNoErrors();
            assertThat(second.await(5, TimeUnit.SECONDS)).isTrue();
            second.assertNoErrors();
        } finally {
            registry.closeAll();
            caller1.end();
            caller2.end();
        }
        agent.endAllOpenInvocationSpans();
        provider.forceFlush().join(2, TimeUnit.SECONDS);

        var turns = exporter.getFinishedSpanItems().stream()
                .filter(s -> s.getName().equals("petri.invocation." + AGENT))
                .sorted(java.util.Comparator.comparingLong(SpanData::getStartEpochNanos))
                .toList();
        assertThat(turns).hasSize(2);
        assertThat(turns.get(0).getParentSpanId()).isEqualTo(caller1.getSpanContext().getSpanId());
        assertThat(turns.get(1).getParentSpanId()).isEqualTo(caller2.getSpanContext().getSpanId());
        assertThat(turns.get(1).getTraceId()).isEqualTo(caller2.getSpanContext().getTraceId());
        provider.close();
    }

    /**
     * A turn whose transition fails, on a net with no turn-end place to
     * signal, while the next turn waits behind it. The failed turn settles on
     * the orchestrator thread inside the append of the failure; it used to
     * admit the next turn right there, before the failed firing's span was
     * out, so that span attached to the next turn.
     */
    @Test
    void a_failed_turn_keeps_its_failed_firing_s_span() throws Exception {
        var exporter = InMemorySpanExporter.create();
        var provider = SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build();
        var tracer = OpenTelemetrySdk.builder().setTracerProvider(provider).build().getTracer("test");
        var store = new OtelEventStore(tracer, EventStore.noop());

        var firstCalled = new CountDownLatch(1);
        var releaseFirst = new CountDownLatch(1);
        var answer = "Echo_Answer";
        var net = PetriNet.builder("echo")
                .place(AdkColours.USER_IN)
                .place(AdkColours.EVENT_OUT)
                .transition(Transition.builder(answer)
                        .inputs(Arc.In.one(AdkColours.USER_IN))
                        .outputs(Arc.Out.place(AdkColours.EVENT_OUT))
                        .action(ctx -> {
                            var said = ctx.input(AdkColours.USER_IN).text();
                            if (said.startsWith("fail")) {
                                return CompletableFuture.runAsync(() -> {
                                    firstCalled.countDown();
                                    try {
                                        releaseFirst.await(5, TimeUnit.SECONDS);
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                    }
                                    throw new IllegalStateException("echo exploded");
                                }, EXECUTOR);
                            }
                            ctx.output(AdkColours.EVENT_OUT, Event.builder().author(AGENT)
                                    .content(Content.builder().role("model")
                                            .parts(List.of(Part.fromText("echo:" + said))).build())
                                    .build());
                            return CompletableFuture.completedFuture(null);
                        })
                        .build())
                .build();
        var registry = SessionExecutorRegistry.strongOwned();
        var agent = PetriAgent.builder(AGENT, registry, key -> PetriRunner.builder(net)
                        .environmentPlace(AdkColours.USER_IN)
                        .eventStore(store)
                        .orchestratorExecutor(EXECUTOR)
                        .start())
                .tracing(tracer, store)
                .build();
        try {
            var sessions = new InMemorySessionService();
            var one = Runner.builder().agent(agent).appName("app").sessionService(sessions).build();
            var other = Runner.builder().agent(agent).appName("app").sessionService(sessions).build();
            sessions.createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();

            var first = one.runAsync("u", "s", said("fail-1"), RunConfig.builder().build()).test();
            assertThat(firstCalled.await(5, TimeUnit.SECONDS)).isTrue();
            var second = other.runAsync("u", "s", said("ok-2"), RunConfig.builder().build()).test();
            releaseFirst.countDown();
            assertThat(first.await(5, TimeUnit.SECONDS)).isTrue();
            first.assertError(Throwable.class);
            assertThat(second.await(5, TimeUnit.SECONDS)).isTrue();
            second.assertNoErrors();
        } finally {
            registry.closeAll();
        }
        agent.endAllOpenInvocationSpans();
        provider.forceFlush().join(2, TimeUnit.SECONDS);

        var spans = exporter.getFinishedSpanItems();
        var turns = spans.stream()
                .filter(s -> s.getName().equals("petri.invocation." + AGENT))
                .sorted(java.util.Comparator.comparingLong(SpanData::getStartEpochNanos))
                .toList();
        assertThat(turns).hasSize(2);
        var failedFiring = spans.stream()
                .filter(s -> s.getName().equals(answer))
                .filter(s -> s.getStatus().getStatusCode() == io.opentelemetry.api.trace.StatusCode.ERROR)
                .toList();
        assertThat(failedFiring).hasSize(1);
        assertThat(failedFiring.get(0).getParentSpanId()).isEqualTo(turns.get(0).getSpanId());
        provider.close();
    }

    private static Content said(String text) {
        return Content.builder().role("user").parts(List.of(Part.fromText(text))).build();
    }

    private static Content message() {
        return Content.builder().role("user").parts(List.of(Part.fromText("hi"))).build();
    }

    private static List<Event> turn(InMemoryRunner adk, String sessionId) {
        var message = Content.builder().role("user").parts(List.of(Part.fromText("hi"))).build();
        return adk.runAsync("u", sessionId, message, RunConfig.builder().build()).toList().blockingGet();
    }

    private static PetriRunner runner(BaseLlm llm, OtelEventStore store) {
        var config = LlmAgentSubnet.Config.builder(AGENT, "fake-model").dispatchExecutor(EXECUTOR).build();
        var net = PetriNet.builder("traced-net")
                .compose(LlmAgentSubnet.DEF)
                .build()
                .bindActions(LlmAgentSubnet.actionBindings(llm, config));
        return PetriRunner.builder(net)
                .environmentPlace(AdkColours.USER_IN)
                .eventStore(store)
                .orchestratorExecutor(EXECUTOR)
                .start();
    }

    private static BaseLlm answeringLlm() {
        return new BaseLlm("answering") {
            @Override public Flowable<LlmResponse> generateContent(LlmRequest r, boolean s) {
                return Flowable.just(text("ok"));
            }
            @Override public BaseLlmConnection connect(LlmRequest r) { throw new UnsupportedOperationException(); }
        };
    }

    private static BaseLlm blockingLlm(CountDownLatch called, CountDownLatch release) {
        return new BaseLlm("blocking") {
            @Override public Flowable<LlmResponse> generateContent(LlmRequest r, boolean s) {
                return Flowable.fromCallable(() -> {
                    called.countDown();
                    release.await(5, TimeUnit.SECONDS);
                    return text("late");
                });
            }
            @Override public BaseLlmConnection connect(LlmRequest r) { throw new UnsupportedOperationException(); }
        };
    }

    private static LlmResponse text(String t) {
        return LlmResponse.builder()
                .content(Content.builder().role("model").parts(List.of(Part.fromText(t))).build())
                .build();
    }
}
