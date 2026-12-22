package org.libpetri.adk.runner;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.adk.agents.Context;
import com.google.adk.agents.RunConfig;
import com.google.adk.apps.App;
import com.google.adk.events.Event;
import com.google.adk.runner.Runner;
import com.google.adk.sessions.InMemorySessionService;
import com.google.adk.workflow.NodeConfig;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import io.reactivex.rxjava3.subscribers.TestSubscriber;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.ParameterizedTest;
import org.libpetri.adk.bridge.TransitionFailure;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.subnet.SubnetActions;
import org.libpetri.core.Arc;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Transition;

/**
 * {@link NetNodeBase}'s turn handling on its own, with a one-transition net
 * whose answer the test holds: for a net that takes no abort, the turn gate
 * waits for the net to end a disposed turn, and a transition that fails
 * discards the session's net.
 *
 * <p>Compiled workflows take an abort: a disposed turn ends through their
 * abort family, and the gate waits until the net has taken the abort,
 * which {@code PetriWorkflowAbortTest} covers.
 */
class NetNodeBaseTest {

    private static final Place<Object> INPUT = Place.of(AdkColours.USER_IN.name(), Object.class);
    /** Work the net does after a turn's end marker, which may fail. */
    private static final Place<Void> AFTER = Place.of("after", Void.class);

    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private EchoNode node;

    @AfterEach
    void tearDown() {
        if (node != null) {
            // A test that failed with an answer still held must not hang the
            // close, which drains the net: let every held answer go first.
            node.all.forEach(scope -> scope.hold.complete(null));
            node.close();
        }
        executor.shutdown();
    }

    /** What one session's net and turns share. */
    static final class Scope {
        volatile CompletableFuture<Void> hold = CompletableFuture.completedFuture(null);
        volatile CountDownLatch entered = new CountDownLatch(1);
        volatile boolean failNext;
        volatile CompletableFuture<Void> afterHold = CompletableFuture.completedFuture(null);
        volatile boolean failAfter;
        volatile boolean rejectNext;
        /** Holds {@code outcome}, which a turn reads before it releases the gate. */
        volatile CompletableFuture<Void> outcomeGate = CompletableFuture.completedFuture(null);
        volatile CountDownLatch outcomeEntered = new CountDownLatch(1);
        volatile String expected;
        volatile String answered;
    }

    /**
     * Answers each input once {@code hold} completes, and fails the turn
     * whose end marker answered another turn's input.
     */
    class EchoNode extends NetNodeBase<Scope> {
        volatile Scope last;
        final List<Scope> all = new java.util.concurrent.CopyOnWriteArrayList<>();

        EchoNode() {
            super("echo", "", NodeConfig.builder().build(), null, null);
        }

        @Override
        protected Scope newScope() {
            last = new Scope();
            all.add(last);
            return last;
        }

        @Override
        protected PetriRunner newRunner(SessionKey key, Scope scope) {
            var structure = PetriNet.builder("echo")
                    .transition(Transition.builder("Echo_Answer")
                            .inputs(Arc.In.one(INPUT), Arc.In.one(AdkColours.TURN_PERMIT))
                            .outputs(Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT, AFTER))
                            .build())
                    .transition(Transition.builder("Echo_After")
                            .inputs(Arc.In.one(AFTER))
                            .build())
                    .build();
            var net = SubnetActions.bindComposed(structure, Map.of("Echo_After", ctx -> {
                boolean fail = scope.failAfter;
                scope.failAfter = false;
                return scope.afterHold.thenCompose(v -> fail
                        ? CompletableFuture.<Void>failedFuture(new IllegalStateException("after failed"))
                        : CompletableFuture.<Void>completedFuture(null));
            }, "Echo_Answer", ctx -> {
                String said = ((Content) ctx.input(INPUT)).text();
                scope.entered.countDown();
                if (scope.failNext) {
                    scope.failNext = false;
                    throw new IllegalStateException("answer failed");
                }
                return scope.hold.thenRun(() -> {
                    scope.answered = said;
                    ctx.output(AdkColours.EVENT_OUT, Event.builder().id(UUID.randomUUID().toString())
                            .invocationId("").author("echo").build());
                    ctx.output(AdkColours.TURN_PERMIT, (Void) null);
                    ctx.output(AFTER, (Void) null);
                });
            }));
            return PetriRunner.builder(net)
                    .environmentPlace(INPUT)
                    .orchestratorExecutor(executor)
                    .start();
        }

        @Override
        protected CompletableFuture<Boolean> inject(PetriRunner runner, Context context, @Nullable Object nodeInput) {
            if (last.rejectNext) {
                last.rejectNext = false;
                return CompletableFuture.completedFuture(false);
            }
            return runner.inject(INPUT, nodeInput);
        }

        @Override
        protected void bind(Scope scope, Context context) {
            scope.expected = context.invocationContext().userContent().map(Content::text).orElse(null);
        }

        @Override
        protected Optional<Throwable> outcome(Scope scope) {
            scope.outcomeEntered.countDown();
            scope.outcomeGate.join();
            return scope.expected.equals(scope.answered)
                    ? Optional.empty()
                    : Optional.of(new IllegalStateException(
                            "turn for '" + scope.expected + "' ended on the answer to '" + scope.answered + "'"));
        }
    }

    private Runner runner() {
        return runner(new EchoNode());
    }

    private Runner runner(EchoNode echo) {
        node = echo;
        var runner = Runner.builder()
                .app(App.builder().name("app").rootNode(node).build())
                .sessionService(new InMemorySessionService())
                .build();
        runner.sessionService().createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        return runner;
    }

    /** Waits until the session no longer has {@code net}: closed, discarded, or replaced. */
    private void awaitGone(SessionKey key, PetriRunner net) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (node.runner(key).filter(r -> r == net).isPresent()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the session still has its net");
            }
            Thread.sleep(5);
        }
    }

    /** Waits until a turn waits at {@code runner}'s gate: it reached the node, and the gate holds it. */
    private static void awaitQueued(PetriRunner runner) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (runner.turnGate.queued() == 0) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("no turn queued at the gate");
            }
            Thread.sleep(5);
        }
    }

    /**
     * A second {@code Runner} over {@code first}'s session service and node.
     * One {@code Runner} serialises a session's runs itself; two do not, so
     * only then does a turn wait at the node's own gate.
     */
    private Runner secondRunner(Runner first) {
        return Runner.builder()
                .app(App.builder().name("app").rootNode(node).build())
                .sessionService(first.sessionService())
                .build();
    }

    private static io.reactivex.rxjava3.core.Flowable<Event> turn(Runner runner, String said) {
        return runner.runAsync("u", "s",
                Content.builder().role("user").parts(List.of(Part.fromText(said))).build(),
                RunConfig.builder().build());
    }

    /**
     * A turn disposed while the net still works on it holds the gate until
     * the net has ended it. Released at once, the next turn would bind,
     * inject its input and take the disposed turn's end marker as its own.
     */
    @Test
    void the_next_turn_waits_for_the_net_to_end_a_disposed_turn() throws Exception {
        var runner = runner();
        assertThat(turn(runner, "warm").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();
        var answerOne = new CompletableFuture<Void>();
        node.last.hold = answerOne;
        node.last.entered = new CountDownLatch(1);
        TestSubscriber<Event> first = turn(runner, "one").test();
        assertThat(node.last.entered.await(5, TimeUnit.SECONDS)).isTrue();
        first.cancel();

        var second = turn(runner, "two").toList().toFuture();
        awaitQueued(node.runner(new SessionKey("app", "u", "s")).orElseThrow());
        assertThat(second.isDone()).isFalse();

        answerOne.complete(null);
        var events = second.get(5, TimeUnit.SECONDS);
        assertThat(events).isEmpty();
        assertThat(node.last.answered).isEqualTo("two");
    }

    /** The turn fails if its answer cannot be handed on, thrown or reported, with a rest to await or without. */
    @ParameterizedTest
    @CsvSource({"true, true", "true, false", "false, true", "false, false"})
    void a_turn_whose_answer_fails_fails_with_that_error(boolean thrown, boolean untilRest) {
        var runner = runner(new EchoNode() {
            @Override
            protected CompletionStage<?> answer(Scope scope, Context context, Event marker) {
                var failure = new IllegalStateException("not handed on");
                if (thrown) throw failure;
                return CompletableFuture.failedFuture(failure);
            }

            @Override
            protected Optional<Predicate<PetriRunner>> atRest() {
                return untilRest ? Optional.of(net -> net.snapshot().isRestorePoint()) : Optional.empty();
            }
        });
        turn(runner, "one").test().awaitDone(5, TimeUnit.SECONDS).assertError(e -> e.toString().contains("not handed on"));
    }

    /** Whatever the rest test throws ends the turn, and the next one runs on a new net. */
    @Test
    void a_rest_test_that_throws_fails_the_turn() {
        var broken = new AtomicBoolean(true);
        var runner = runner(new EchoNode() {
            @Override
            protected Scope newScope() {
                var scope = super.newScope();
                // An answered turn would keep its answer, so the first has none.
                if (broken.get()) scope.hold = new CompletableFuture<>();
                return scope;
            }

            @Override
            protected Optional<Predicate<PetriRunner>> atRest() {
                return Optional.of(net -> {
                    if (broken.get()) throw new AssertionError("no rest");
                    return net.snapshot().isRestorePoint();
                });
            }
        });
        turn(runner, "one").test().awaitDone(5, TimeUnit.SECONDS).assertNotComplete()
                .assertError(e -> e.toString().contains("no rest"));
        broken.set(false);
        turn(runner, "two").test().awaitDone(5, TimeUnit.SECONDS).assertComplete().assertNoErrors();
    }

    /** A net may hear the abort and still emit its marker later. */
    @Test
    void consuming_an_abort_does_not_let_the_next_turn_take_a_late_marker() throws Exception {
        var received = new CountDownLatch(1);
        var consumed = new CountDownLatch(1);
        var reply = Place.of("reply", Void.class);
        var runner = runner(new EchoNode() {
            @Override
            protected PetriRunner newRunner(SessionKey key, Scope scope) {
                var net = PetriNet.builder("delayed")
                        .transition(Transition.builder("Echo_Abort").inputs(Arc.In.one(AdkColours.TURN_ABORT))
                                .action(ctx -> {
                                    consumed.countDown();
                                    return CompletableFuture.completedFuture(null);
                                }).build())
                        .transition(Transition.builder("Echo_Answer")
                                .inputs(Arc.In.one(INPUT), Arc.In.one(AdkColours.TURN_PERMIT)).read(reply)
                                .outputs(Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT))
                                .action(ctx -> {
                                    scope.answered = ((Content) ctx.input(INPUT)).text();
                                    ctx.output(AdkColours.EVENT_OUT, Event.builder().id(UUID.randomUUID().toString())
                                            .invocationId("").author("echo").build());
                                    ctx.output(AdkColours.TURN_PERMIT, (Void) null);
                                    return CompletableFuture.completedFuture(null);
                                }).build()).build();
                return PetriRunner.builder(net).environmentPlace(INPUT).environmentPlace(reply)
                        .orchestratorExecutor(executor).start();
            }

            @Override
            protected CompletableFuture<Boolean> inject(PetriRunner runner, Context context, @Nullable Object input) {
                return super.inject(runner, context, input).whenComplete((ok, err) -> received.countDown());
            }
        });
        var first = turn(runner, "one").test();
        assertThat(received.await(5, TimeUnit.SECONDS)).isTrue();
        first.cancel();
        assertThat(consumed.await(5, TimeUnit.SECONDS)).isTrue();
        var net = node.runner(new SessionKey("app", "u", "s")).orElseThrow();
        var second = turn(runner, "two").toList().toFuture();
        awaitQueued(net);
        // The first turn still owns its scope, despite the empty abort place.
        assertThat(node.last.outcomeEntered.await(200, TimeUnit.MILLISECONDS)).isFalse();
        assertThat(net.signal(reply).get(5, TimeUnit.SECONDS)).isTrue();
        assertThat(second.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(node.last.answered).isEqualTo("two");
    }
    /**
     * A transition that fails ends the turn with that failure and discards
     * the session's net, whose marking can no longer be trusted. The next
     * turn starts a fresh net and is answered.
     */
    @Test
    void a_failing_transition_fails_the_turn_and_discards_the_sessions_net() throws Exception {
        var runner = runner();
        assertThat(turn(runner, "warm").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();
        var key = new SessionKey("app", "u", "s");
        PetriRunner firstNet = node.runner(key).orElseThrow();
        node.last.failNext = true;

        var error = assertThrows(RuntimeException.class,
                () -> turn(runner, "boom").toList().timeout(5, TimeUnit.SECONDS).blockingGet());
        assertThat(error).hasMessageThat().contains("answer failed");
        assertThat(node.runner(key)).isEmpty();

        assertThat(turn(runner, "again").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();
        assertThat(node.runner(key).orElseThrow()).isNotSameInstanceAs(firstNet);
        assertThat(node.last.answered).isEqualTo("again");
    }

    /**
     * A turn that waited at the gate behind a turn whose net failed runs on
     * the session's next net: the failed one is discarded before the gate
     * lets it in. The waiting turn comes through a second {@code Runner}, so
     * it reaches the node while the failing turn runs.
     */
    @Test
    void a_turn_waiting_behind_a_failing_turn_runs_on_the_next_net() throws Exception {
        var runner = runner();
        assertThat(turn(runner, "warm").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();
        var key = new SessionKey("app", "u", "s");
        PetriRunner firstNet = node.runner(key).orElseThrow();
        Scope firstScope = node.last;
        var hold = new CompletableFuture<Void>();
        firstScope.hold = hold;
        firstScope.entered = new CountDownLatch(1);
        var failing = turn(runner, "held").toList().toFuture();
        assertThat(firstScope.entered.await(5, TimeUnit.SECONDS)).isTrue();

        var waiting = turn(secondRunner(runner), "after").toList().toFuture();
        awaitQueued(node.runner(new SessionKey("app", "u", "s")).orElseThrow());
        assertThat(waiting.isDone()).isFalse();
        // The held answer fails, so the transition fails while "after" waits.
        hold.completeExceptionally(new IllegalStateException("answer failed"));

        assertThat(assertThrows(java.util.concurrent.ExecutionException.class,
                () -> failing.get(5, TimeUnit.SECONDS))).hasCauseThat().hasMessageThat().contains("answer failed");
        assertThat(waiting.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(node.runner(key).orElseThrow()).isNotSameInstanceAs(firstNet);
        assertThat(node.last).isNotSameInstanceAs(firstScope);
        assertThat(node.last.answered).isEqualTo("after");
    }

    /**
     * A turn waiting at the gate when a session-end hook closes the session
     * fails: its input is refused. It does not start a new net for the
     * closed session, which nothing would close again.
     */
    @Test
    void a_turn_waiting_behind_a_close_fails_and_starts_no_net() throws Exception {
        var runner = runner();
        assertThat(turn(runner, "warm").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();
        var key = new SessionKey("app", "u", "s");
        PetriRunner net = node.runner(key).orElseThrow();
        var hold = new CompletableFuture<Void>();
        node.last.hold = hold;
        node.last.entered = new CountDownLatch(1);
        var first = turn(runner, "held").toList().toFuture();
        assertThat(node.last.entered.await(5, TimeUnit.SECONDS)).isTrue();
        var waiting = turn(secondRunner(runner), "after").toList().toFuture();
        awaitQueued(net);

        // The close drains the net, so it returns once the held answer is out.
        var closed = CompletableFuture.supplyAsync(() -> node.close(key), executor);
        awaitGone(key, net);
        hold.complete(null);
        assertThat(closed.get(5, TimeUnit.SECONDS)).isTrue();
        assertThat(first.get(5, TimeUnit.SECONDS)).isEmpty();

        var error = assertThrows(java.util.concurrent.ExecutionException.class,
                () -> waiting.get(5, TimeUnit.SECONDS));
        // Refused input, or the closed net's egress ending first: either way the turn fails.
        assertThat(error).hasCauseThat().isInstanceOf(IllegalStateException.class);
        assertThat(error).hasCauseThat().hasMessageThat().containsMatch("no longer accepts input|stopped before");
        assertThat(node.runner(key)).isEmpty();
    }

    /**
     * A transition that fails after a turn's end marker, with no turn open,
     * still discards the net: the next turn runs on a new one.
     */
    @Test
    void a_failure_between_turns_discards_the_net() throws Exception {
        var runner = runner();
        assertThat(turn(runner, "warm").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();
        var key = new SessionKey("app", "u", "s");
        PetriRunner net = node.runner(key).orElseThrow();
        Scope scope = node.last;
        var afterHold = new CompletableFuture<Void>();
        scope.afterHold = afterHold;
        scope.failAfter = true;
        assertThat(turn(runner, "ended").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();

        // The turn is over; its net's after-work fails now.
        afterHold.complete(null);
        awaitGone(key, net);

        assertThat(turn(runner, "next").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();
        assertThat(node.runner(key).orElseThrow()).isNotSameInstanceAs(net);
        assertThat(node.last.answered).isEqualTo("next");
    }

    /**
     * A failure fails the turn open when it comes, even one the turn before
     * left behind: a net cannot tell them apart. The net is discarded: the
     * turn ends once the session's slot is free, while the old net still
     * drains, the session's next turn runs on a new net, and closing the node
     * waits for the old net to stop.
     */
    @Test
    void a_failure_fails_the_turn_open_when_it_comes() throws Exception {
        var runner = runner();
        assertThat(turn(runner, "warm").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();
        var key = new SessionKey("app", "u", "s");
        PetriRunner net = node.runner(key).orElseThrow();
        Scope scope = node.last;
        var afterHold = new CompletableFuture<Void>();
        scope.afterHold = afterHold;
        scope.failAfter = true;
        assertThat(turn(runner, "ended").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();
        var hold = new CompletableFuture<Void>();
        scope.hold = hold;
        scope.entered = new CountDownLatch(1);
        var open = turn(runner, "open").toList().toFuture();
        assertThat(scope.entered.await(5, TimeUnit.SECONDS)).isTrue();
        var stopped = new CompletableFuture<Void>();
        net.adkEvents().subscribe(e -> { }, stopped::completeExceptionally, () -> stopped.complete(null));

        afterHold.complete(null);
        awaitGone(key, net);

        // The old net still drains: the open turn's answer is held.
        var error = assertThrows(java.util.concurrent.ExecutionException.class,
                () -> open.get(5, TimeUnit.SECONDS));
        assertThat(error).hasCauseThat().isInstanceOf(TransitionFailure.class);
        assertThat(error).hasCauseThat().hasMessageThat().contains("after failed");
        assertThat(turn(runner, "next").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();
        assertThat(node.runner(key).orElseThrow()).isNotSameInstanceAs(net);
        assertThat(stopped.isDone()).isFalse();

        // Correct code passes whatever the delay; it gives a close that does not
        // wait for the old net the time to return before that net stops.
        CompletableFuture.delayedExecutor(200, TimeUnit.MILLISECONDS).execute(() -> hold.complete(null));
        CompletableFuture.runAsync(node::close, executor).get(5, TimeUnit.SECONDS);
        assertThat(stopped.isDone()).isTrue();
    }

    /**
     * A transition that fails while a session-end hook drains the net fails
     * the turn in flight; the turn waiting behind it fails as on a closed
     * session, and no new net starts.
     */
    @Test
    void a_failure_while_the_session_closes_starts_no_net() throws Exception {
        var runner = runner();
        assertThat(turn(runner, "warm").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();
        var key = new SessionKey("app", "u", "s");
        PetriRunner net = node.runner(key).orElseThrow();
        var hold = new CompletableFuture<Void>();
        node.last.hold = hold;
        node.last.entered = new CountDownLatch(1);
        var first = turn(runner, "held").toList().toFuture();
        assertThat(node.last.entered.await(5, TimeUnit.SECONDS)).isTrue();
        var waiting = turn(secondRunner(runner), "after").toList().toFuture();
        awaitQueued(net);

        var closed = CompletableFuture.supplyAsync(() -> node.close(key), executor);
        awaitGone(key, net);
        hold.completeExceptionally(new IllegalStateException("held failed"));
        assertThat(closed.get(5, TimeUnit.SECONDS)).isTrue();

        var firstError = assertThrows(java.util.concurrent.ExecutionException.class,
                () -> first.get(5, TimeUnit.SECONDS));
        assertThat(firstError).hasCauseThat().isInstanceOf(TransitionFailure.class);
        var waitingError = assertThrows(java.util.concurrent.ExecutionException.class,
                () -> waiting.get(5, TimeUnit.SECONDS));
        assertThat(waitingError).hasCauseThat().hasMessageThat().contains("no longer accepts input");
        assertThat(node.runner(key)).isEmpty();
    }

    /**
     * A session-end hook that closes the session after a failure's discard
     * freed it, but before the turn waiting behind the failed turn reruns,
     * still ends the session: the waiting turn fails, and no net starts.
     */
    @Test
    void a_close_while_a_turn_waits_to_rerun_starts_no_net() throws Exception {
        var runner = runner();
        assertThat(turn(runner, "warm").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();
        var key = new SessionKey("app", "u", "s");
        PetriRunner net = node.runner(key).orElseThrow();
        Scope scope = node.last;
        var afterHold = new CompletableFuture<Void>();
        scope.afterHold = afterHold;
        scope.failAfter = true;
        assertThat(turn(runner, "ended").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();
        var hold = new CompletableFuture<Void>();
        scope.hold = hold;
        scope.entered = new CountDownLatch(1);
        var open = turn(runner, "open").toList().toFuture();
        assertThat(scope.entered.await(5, TimeUnit.SECONDS)).isTrue();
        var waiting = turn(secondRunner(runner), "after").toList().toFuture();
        awaitQueued(net);
        var outcomeGate = new CompletableFuture<Void>();
        scope.outcomeGate = outcomeGate;
        scope.outcomeEntered = new CountDownLatch(1);

        // The open turn fails; it holds the gate while it reads its outcome.
        afterHold.complete(null);
        assertThat(scope.outcomeEntered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(node.runner(key)).isEmpty();
        assertThat(node.close(key)).isFalse();
        outcomeGate.complete(null);

        var openError = assertThrows(java.util.concurrent.ExecutionException.class,
                () -> open.get(5, TimeUnit.SECONDS));
        assertThat(openError).hasCauseThat().isInstanceOf(TransitionFailure.class);
        var waitingError = assertThrows(java.util.concurrent.ExecutionException.class,
                () -> waiting.get(5, TimeUnit.SECONDS));
        assertThat(waitingError).hasCauseThat().hasMessageThat().contains("no longer accepts input");
        assertThat(node.runner(key)).isEmpty();
        hold.complete(null);
    }

    /** An input the runner no longer accepts fails the turn at once instead of waiting for an end. */
    @Test
    void an_input_the_runner_refuses_fails_the_turn() throws Exception {
        var runner = runner();
        assertThat(turn(runner, "warm").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();
        node.last.rejectNext = true;
        var error = assertThrows(RuntimeException.class,
                () -> turn(runner, "refused").toList().timeout(5, TimeUnit.SECONDS).blockingGet());
        assertThat(error).hasMessageThat().contains("no longer accepts input");
        assertThat(turn(runner, "next").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).isEmpty();
        assertThat(node.last.answered).isEqualTo("next");
    }
}
