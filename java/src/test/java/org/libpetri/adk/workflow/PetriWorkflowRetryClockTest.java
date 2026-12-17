package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.fn;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.text;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.user;

import com.google.adk.agents.RunConfig;
import com.google.adk.apps.App;
import com.google.adk.events.Event;
import com.google.adk.runner.Runner;
import com.google.adk.sessions.InMemorySessionService;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.NodeConfig;
import com.google.adk.workflow.RetryConfig;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import io.reactivex.rxjava3.core.Notification;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.libpetri.adk.ManualClock;
import org.libpetri.adk.runner.PetriRunner;
import org.libpetri.adk.runner.SessionKey;

/**
 * A compiled retry's backoff on a virtual clock: {@code Wf_N_BackoffI}
 * waits exactly ADK's delay for attempt I, and a sibling's failure or the
 * turn's dispose during the wait cancels the retry, handing the idle token
 * back, with no time passing.
 */
class PetriWorkflowRetryClockTest {

    @RegisterExtension
    final NetHealth health = new NetHealth();

    private static final Duration DELAY = Duration.ofSeconds(1);

    private final ManualClock clock = new ManualClock();
    private ExecutorService executor;
    private PetriWorkflow petri;
    private Runner runner;

    @BeforeEach
    void setUp() {
        executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    /**
     * Closes the nets. A close waits out a pending backoff
     * ({@link #a_close_during_a_backoff_of_a_live_turn_waits_for_the_rest_of_the_turn}
     * pins that), so a test that failed mid-way, leaving a backoff pending
     * on the virtual clock, would hang here: as a safety net only, the clock
     * moves on until the close is done. No test relies on it.
     */
    @AfterEach
    void tearDown() throws Exception {
        if (petri != null) {
            var closed = java.util.concurrent.CompletableFuture.runAsync(petri::close);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!closed.isDone() && System.nanoTime() < deadline) {
                clock.advance(Duration.ofMinutes(1));
                Thread.sleep(5);
            }
            closed.get(1, TimeUnit.SECONDS);
        }
        executor.shutdown();
    }

    /** A turn of {@code wf} running in the background, its signals collected. */
    private io.reactivex.rxjava3.core.Single<List<Notification<Event>>> start(Workflow wf) {
        return events(wf).materialize().toList()
                .subscribeOn(io.reactivex.rxjava3.schedulers.Schedulers.io()).cache();
    }

    /** A turn of {@code wf}, not yet subscribed. */
    private io.reactivex.rxjava3.core.Flowable<Event> events(Workflow wf) {
        var bitmap = PetriRunner.ExecutorFactory.bitmap();
        petri = PetriWorkflow.builder(wf).orchestratorExecutor(executor)
                .executorFactory(health.factory(spec -> bitmap.build(new PetriRunner.ExecutorSpec(spec.net(),
                        spec.initialMarking(), spec.restore(), spec.envPlaces(), spec.eventStore(),
                        spec.orchestratorExecutor(), spec.contextProvider(), spec.executionScope(),
                        Optional.of(clock), Optional.of(Duration.ZERO)))))
                .build();
        runner = Runner.builder().app(App.builder().name("app").rootNode(petri).build())
                .sessionService(new InMemorySessionService()).build();
        runner.sessionService().createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        return runner.runAsync("u", "s", user("x"), RunConfig.builder().build());
    }

    /** The session's next turn, on the runner of the last {@link #events}, running in the background. */
    private io.reactivex.rxjava3.core.Single<List<Notification<Event>>> next(String text) {
        return runner.runAsync("u", "s", user(text), RunConfig.builder().build()).materialize().toList()
                .subscribeOn(io.reactivex.rxjava3.schedulers.Schedulers.io()).cache();
    }

    private Map<String, ?> marking() {
        return petri.runner(new SessionKey("app", "u", "s")).orElseThrow().snapshot().marking();
    }

    /** Waits, in real time, until the net's marking satisfies {@code test}. */
    private void awaitMarking(Predicate<Map<String, ?>> test) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (petri.runner(new SessionKey("app", "u", "s")).isEmpty() || !test.test(marking())) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the marking never got there");
            }
            Thread.sleep(2);
        }
    }

    private static boolean holds(Map<String, ?> marking, String place) {
        return marking.get(place) instanceof List<?> tokens && !tokens.isEmpty();
    }

    private static NodeConfig retry(int attempts) {
        return NodeConfig.builder().retryConfig(RetryConfig.builder().maxAttempts(attempts).initialDelay(DELAY)
                .backoffFactor(2).maxDelay(Duration.ofMinutes(1)).jitter(0).build()).build();
    }

    /** A node that fails its first {@code failures} attempts, logging each. */
    private static Node failing(String name, int failures, NodeConfig config, ConcurrentLinkedQueue<String> log) {
        return FunctionNodes.builder(Object.class, String.class).name(name).config(config).body((ctx, in) -> {
            log.add(name + " attempt " + ctx.attemptCount());
            if (ctx.attemptCount() <= failures) {
                throw new IllegalStateException(name + " fails " + ctx.attemptCount());
            }
            return name + "(" + text(in) + ") attempt " + ctx.attemptCount();
        }).build();
    }

    /**
     * The first backoff waits 1 s, the second 2 s, the third 4 s: not a
     * millisecond less. Four attempts, so attempt 3's failure must pick
     * {@code retry3} of the two later retry places.
     */
    @Test
    void each_backoff_waits_exactly_adks_delay() throws InterruptedException {
        var log = new ConcurrentLinkedQueue<String>();
        var a = failing("a", 3, retry(4), log);
        var turn = start(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(a, fn("t")))
                .build());
        turn.subscribe();
        for (int attempt = 1; attempt <= 3; attempt++) {
            String waiting = "wf/a/retry" + attempt;
            awaitMarking(m -> holds(m, waiting));
            Duration delay = DELAY.multipliedBy(1L << (attempt - 1));
            // The executor has recorded the backoff's start: its timer is due a delay from now.
            assertThat(clock.awaitTimer() - clock.nanoTime()).isEqualTo(delay.toNanos());
            clock.advanceAndSettle(delay.minusMillis(1));
            assertThat(holds(marking(), waiting)).isTrue();
            assertThat(log).hasSize(attempt);
            clock.advance(Duration.ofMillis(1));
            awaitMarking(m -> !holds(m, waiting));
        }
        var signals = turn.timeout(10, TimeUnit.SECONDS).blockingGet();
        assertThat(signals.stream().filter(Notification::isOnError).toList()).isEmpty();
        assertThat(log).containsExactly("a attempt 1", "a attempt 2", "a attempt 3", "a attempt 4").inOrder();
        assertThat(signals.stream().filter(Notification::isOnNext).map(n -> n.getValue().output().orElse(null))
                .toList()).contains("t(a(x) attempt 4)");
    }

    /**
     * A session-end close made while a node of a live turn waits to retry
     * waits until the net is quiescent, i.e. for the rest of the turn: the
     * node's remaining attempts and backoffs, then its successor, all run
     * during the close. A close serves a live turn, as {@code PetriAgent}'s
     * and the Python port's drain do: it signals no abort, so the net's
     * drain waits for every enabled backoff. a fails twice, so
     * the close is still open after the first backoff and returns only
     * after the second one and t.
     */
    @Test
    void a_close_during_a_backoff_of_a_live_turn_waits_for_the_rest_of_the_turn() throws Exception {
        var log = new ConcurrentLinkedQueue<String>();
        var a = failing("a", 2, retry(3), log);
        var t = FunctionNodes.builder(Object.class, String.class).name("t").body((ctx, in) -> {
            log.add("t ran");
            return "t(" + text(in) + ")";
        }).build();
        var turn = start(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(a, t)).build());
        turn.subscribe();
        awaitMarking(m -> holds(m, "wf/a/retry1"));
        clock.awaitTimer();
        var closing = java.util.concurrent.CompletableFuture.supplyAsync(
                () -> petri.close(new SessionKey("app", "u", "s")));
        // Fixed waits here bound negative assertions only: the close has not returned.
        assertThrows(java.util.concurrent.TimeoutException.class, () -> closing.get(300, TimeUnit.MILLISECONDS));
        assertThat(log).containsExactly("a attempt 1");
        clock.advance(DELAY);
        awaitLogged(log, 2);
        // Attempt 2 failed during the close: its backoff is the next timer, 2 s from now.
        assertThat(clock.awaitTimer() - clock.nanoTime()).isEqualTo(DELAY.multipliedBy(2).toNanos());
        assertThrows(java.util.concurrent.TimeoutException.class, () -> closing.get(300, TimeUnit.MILLISECONDS));
        clock.advance(DELAY.multipliedBy(2));
        assertThat(closing.get(5, TimeUnit.SECONDS)).isTrue();
        assertThat(log).containsExactly("a attempt 1", "a attempt 2", "a attempt 3", "t ran").inOrder();
        assertThat(petri.runner(new SessionKey("app", "u", "s"))).isEmpty();
    }

    /**
     * A turn disposed while a node waits to retry, then the session closed:
     * the dispose's abort ended the turn in the net and
     * {@code Wf_a_DropRetry_retry1} dropped the retry, so the close returns
     * with the clock never moved, and no later attempt runs, though a fails
     * every attempt it gets.
     */
    @Test
    void a_close_after_a_disposed_turn_returns_without_waiting_for_the_backoff() throws Exception {
        var log = new ConcurrentLinkedQueue<String>();
        var a = failing("a", 3, retry(3), log);
        var subscription = events(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a)).build())
                .subscribeOn(io.reactivex.rxjava3.schedulers.Schedulers.io()).subscribe(e -> { }, e -> { });
        awaitMarking(m -> holds(m, "wf/a/retry1"));
        clock.awaitTimer();
        long before = clock.nanoTime();
        subscription.dispose();
        var closing = java.util.concurrent.CompletableFuture.supplyAsync(
                () -> petri.close(new SessionKey("app", "u", "s")));
        assertThat(closing.get(5, TimeUnit.SECONDS)).isTrue();
        assertThat(clock.nanoTime()).isEqualTo(before);
        assertThat(log).containsExactly("a attempt 1");
        assertThat(petri.runner(new SessionKey("app", "u", "s"))).isEmpty();
    }

    @Test
    void a_drain_that_refuses_the_disposes_abort_can_stop_without_a_marker() throws Exception {
        var log = new ConcurrentLinkedQueue<String>();
        var a = failing("a", 3, retry(3), log);
        var subscription = events(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a)).build())
                .subscribeOn(io.reactivex.rxjava3.schedulers.Schedulers.io()).subscribe(e -> { }, e -> { });
        awaitMarking(m -> holds(m, "wf/a/retry1"));
        clock.awaitTimer();
        var key = new SessionKey("app", "u", "s");
        var net = petri.runner(key).orElseThrow();
        var markers = net.adkEvents().test();
        // Close's drain stops accepting signals before the caller leaves.
        net.drainAsync();
        subscription.dispose();
        var waiting = next("y").toFuture();
        assertThat(net.awaitTermination(Duration.ofMillis(100))).isFalse();
        assertThat(waiting.isDone()).isFalse();
        clock.advance(DELAY);
        assertThat(net.awaitTermination(Duration.ofSeconds(5))).isTrue();
        markers.assertNoValues().assertComplete();
        // Egress completion, not a marker, must settle the disposed turn.
        // Only then can the next invocation reach the stopped runner.
        var error = waiting.get(5, TimeUnit.SECONDS).stream().filter(Notification::isOnError)
                .map(Notification::getError).findFirst().orElseThrow();
        assertThat(error).isInstanceOf(IllegalStateException.class);
        assertThat(error).hasMessageThat().containsMatch("no longer accepts input|stopped before");
        assertThat(log).containsExactly("a attempt 1");
        assertThat(petri.close(key)).isTrue();
    }

    /** Waits, in real time, until {@code log} holds {@code size} entries. */
    private static void awaitLogged(ConcurrentLinkedQueue<String> log, int size) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (log.size() < size) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("logged only " + log);
            }
            Thread.sleep(2);
        }
    }

    /**
     * A turn disposed while a node waits to retry: its abort ends the turn
     * in the net ({@code Wf_AbortTurn}) and {@code Wf_a_DropRetry_retry1}
     * hands the idle token back at once, as ADK cancels a disposed run's
     * pending retry. The session's next turn runs and answers with the
     * clock never moved, and attempt 2 never runs, however far the clock
     * moves after.
     */
    @Test
    void a_disposed_turn_drops_its_pending_retry_and_the_next_turn_runs_at_once() throws InterruptedException {
        var log = new ConcurrentLinkedQueue<String>();
        var runs = new java.util.concurrent.atomic.AtomicInteger();
        var a = FunctionNodes.builder(Object.class, String.class).name("a").config(retry(3)).body((ctx, in) -> {
            log.add("a(" + text(in) + ") attempt " + ctx.attemptCount());
            if (runs.getAndIncrement() == 0) {
                throw new IllegalStateException("a fails");
            }
            return "a(" + text(in) + ") attempt " + ctx.attemptCount();
        }).build();
        var subscription = events(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a)).build())
                .subscribeOn(io.reactivex.rxjava3.schedulers.Schedulers.io()).subscribe(e -> { }, e -> { });
        awaitMarking(m -> holds(m, "wf/a/retry1"));
        clock.awaitTimer();
        long before = clock.nanoTime();
        subscription.dispose();
        var signals = next("y").timeout(10, TimeUnit.SECONDS).blockingGet();
        assertThat(clock.nanoTime()).isEqualTo(before);
        assertThat(signals.stream().filter(Notification::isOnError).toList()).isEmpty();
        assertThat(signals.stream().filter(Notification::isOnNext).map(n -> n.getValue().output().orElse(null))
                .toList()).contains("a(y) attempt 1");
        assertThat(log).containsExactly("a(x) attempt 1", "a(y) attempt 1").inOrder();
        awaitMarking(m -> holds(m, "wf/a/idle") && holds(m, "turnPermit"));
        assertThat(marking().keySet()).containsExactly("turnPermit", "wf/quiet", "wf/a/idle");
        clock.advanceAndSettle(Duration.ofMinutes(5));
        assertThat(runs.get()).isEqualTo(2);
    }

    /**
     * b fails while a waits in its backoff: {@code Wf_a_CancelRetry_retry1}
     * hands a's idle token back with no time passing, the turn fails with
     * b's error, and a never runs again, however far the clock moves.
     */
    @Test
    void a_sibling_failure_during_the_backoff_cancels_the_retry() throws InterruptedException {
        var log = new ConcurrentLinkedQueue<String>();
        var go = new CountDownLatch(1);
        var a = failing("a", 1, retry(3), log);
        var b = FunctionNodes.builder(Object.class, String.class).name("b").body((ctx, in) -> {
            go.await(10, TimeUnit.SECONDS);  // bounded, so a failed test does not hang the net
            throw new IllegalStateException("b fails");
        }).build();
        var turn = start(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                new Edge(Start.INSTANCE, b)).build());
        turn.subscribe();
        awaitMarking(m -> holds(m, "wf/a/retry1"));
        assertThat(holds(marking(), "wf/a/idle")).isFalse();
        go.countDown();
        var signals = turn.timeout(10, TimeUnit.SECONDS).blockingGet();
        var error = signals.stream().filter(Notification::isOnError).map(Notification::getError).findFirst();
        assertThat(error.orElseThrow()).hasMessageThat().isEqualTo("b fails");
        awaitMarking(m -> holds(m, "wf/a/idle") && holds(m, "turnPermit"));
        assertThat(marking().keySet()).containsExactly("turnPermit", "wf/quiet", "wf/a/idle", "wf/b/idle");
        clock.advanceAndSettle(Duration.ofMinutes(5));
        assertThat(log).containsExactly("a attempt 1");
    }
}
