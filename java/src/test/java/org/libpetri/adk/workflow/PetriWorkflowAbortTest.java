package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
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
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import io.reactivex.rxjava3.subscribers.TestSubscriber;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.runner.PetriRunner;
import org.libpetri.adk.runner.SessionKey;
import org.libpetri.core.Place;
import org.libpetri.core.Token;
import org.libpetri.event.EventStore;
import org.libpetri.event.NetEvent;

/**
 * The abort family of a compiled workflow (the Python port's
 * {@code Wf_AbortTurn}, {@code Wf_DropAbort}, {@code Wf_DropStale_*} and
 * {@code Wf_N_HandBack_Aborted}): a turn disposed before its end signals
 * {@code turnAbort}, which ends the turn in the net, and the session's next
 * turn answers at once. A disposed turn's pending retry is dropped too
 * ({@code PetriWorkflowRetryClockTest}, on a virtual clock).
 */
class PetriWorkflowAbortTest {

    @RegisterExtension
    final NetHealth health = new NetHealth();

    private static final SessionKey KEY = new SessionKey("app", "u", "s");

    private ExecutorService executor;
    private PetriWorkflow petri;
    private PetriRunner bare;
    /** Every transition the nets of the test completed, in order. */
    private final List<String> fired = new CopyOnWriteArrayList<>();
    /** Gates a test may leave shut when it fails; opened before the close drains the net. */
    private final List<CountDownLatch> gates = new CopyOnWriteArrayList<>();

    @BeforeEach
    void setUp() {
        executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    @AfterEach
    void tearDown() {
        gates.forEach(CountDownLatch::countDown);
        if (petri != null) {
            petri.close();
        }
        if (bare != null) {
            bare.close();
        }
        executor.shutdown();
    }

    /** Hold the first end marker, then the snapshot confirming the abort. */
    private volatile Hold hold;
    private volatile boolean failAbortAppend;

    private static final class Hold {
        final CountDownLatch reached = new CountDownLatch(1);
        final CountDownLatch open = new CountDownLatch(1);
        final CountDownLatch submitted = new CountDownLatch(1);
        final CountDownLatch stale = new CountDownLatch(1);
        final CountDownLatch inspected = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final java.util.concurrent.atomic.AtomicInteger inputs = new java.util.concurrent.atomic.AtomicInteger();
    }

    /**
     * The default executor, every net it builds watched by {@link NetHealth},
     * its firings recorded and its injections seen.
     */
    private PetriRunner.ExecutorFactory factory() {
        var bitmap = PetriRunner.ExecutorFactory.bitmap();
        return health.factory(spec -> watched(bitmap.build(new PetriRunner.ExecutorSpec(spec.net(),
                spec.initialMarking(), spec.restore(), spec.envPlaces(), recorded(spec.eventStore()),
                spec.orchestratorExecutor(), spec.contextProvider(), spec.executionScope(), spec.environment(),
                spec.deadlineTolerance()))));
    }

    /** Count submissions only once the executor has actually enqueued them. */
    private org.libpetri.runtime.PetriNetExecutor watched(org.libpetri.runtime.PetriNetExecutor executor) {
        return (org.libpetri.runtime.PetriNetExecutor) java.lang.reflect.Proxy.newProxyInstance(
                org.libpetri.runtime.PetriNetExecutor.class.getClassLoader(),
                new Class<?>[] {org.libpetri.runtime.PetriNetExecutor.class}, (proxy, method, args) -> {
                    Object result;
                    try {
                        result = method.invoke(executor, args);
                    } catch (java.lang.reflect.InvocationTargetException e) {
                        throw e.getCause();
                    }
                    Hold held = hold;
                    if (held != null && method.getName().equals("inject")
                            && args[0] instanceof org.libpetri.core.EnvironmentPlace<?> place) {
                        if (place.name().equals(AdkColours.TURN_ABORT.name())) {
                            held.submitted.countDown();
                        } else if (place.name().equals(WorkflowCompiler.INPUT.name())) {
                            held.inputs.incrementAndGet();
                        }
                    }
                    if (held != null && method.getName().equals("snapshot") && held.submitted.getCount() == 0) {
                        if (held.stale.getCount() != 0) {
                            // ENV-014: a timeout can return a pre-injection marking.
                            held.stale.countDown();
                            return new org.libpetri.runtime.SnapshotResult(Map.of(), true);
                        }
                        held.inspected.countDown();
                        await(held.release);
                    }
                    return result;
                });
    }

    private EventStore recorded(EventStore delegate) {
        return new EventStore() {
            @Override
            public void append(NetEvent event) {
                if (event instanceof NetEvent.TransitionCompleted c) {
                    fired.add(c.transitionName());
                }
                if (failAbortAppend && event instanceof NetEvent.TokenAdded token
                        && token.placeName().equals(AdkColours.TURN_ABORT.name())) {
                    failAbortAppend = false;
                    throw new IllegalStateException("store failed after abort deposit");
                }
                Hold held = event instanceof NetEvent.TokenAdded added
                        && added.placeName().equals(AdkColours.EVENT_OUT.name()) ? hold : null;
                if (held != null) {
                    held.reached.countDown();
                    await(held.open);
                }
                delegate.append(event);
            }

            @Override
            public List<NetEvent> events() {
                return delegate.events();
            }

            @Override
            public boolean isEnabled() {
                return delegate.isEnabled();
            }
        };
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static Runner runner(Node root) {
        var runner = Runner.builder().app(App.builder().name("app").rootNode(root).build())
                .sessionService(new InMemorySessionService()).build();
        runner.sessionService().createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        return runner;
    }

    private static io.reactivex.rxjava3.core.Flowable<Event> turn(Runner runner, String said) {
        return runner.runAsync("u", "s", user(said), RunConfig.builder().build());
    }

    private static List<PetriWorkflowParityTest.Trace> sessionTraces(Runner runner) {
        return runner.sessionService().getSession("app", "u", "s", Optional.empty()).blockingGet().events()
                .stream().map(PetriWorkflowParityTest.Trace::of).toList();
    }

    /** Waits, in real time, until {@code runner}'s marking satisfies {@code test}. */
    private static Map<String, List<Token<?>>> awaitMarking(PetriRunner runner,
                                                            Predicate<Map<String, List<Token<?>>>> test)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (true) {
            var snapshot = runner.snapshot();
            var marking = snapshot.marking();
            if (!snapshot.actionInFlight() && test.test(marking)) {
                return marking;
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the marking never got there: " + marking.keySet());
            }
            Thread.sleep(2);
        }
    }

    private static boolean holds(Map<String, List<Token<?>>> marking, Place<?> place) {
        return !marking.getOrDefault(place.name(), List.of()).isEmpty();
    }

    /** START -> greet -> shout; greet waits on {@code gate} for {@code "ada"}, counting down {@code started}. */
    private static Workflow linear(CountDownLatch started, CountDownLatch gate) {
        var greet = FunctionNodes.of("greet", Object.class, String.class, (ctx, in) -> {
            if (text(in).equals("ada")) {
                started.countDown();
                gate.await();
            }
            return "hello " + text(in);
        });
        var shout = FunctionNodes.of("shout", Object.class, String.class,
                (ctx, in) -> text(in).toUpperCase(java.util.Locale.ROOT));
        return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, greet), new Edge(greet, shout)).build();
    }

    /** A session's first turn disposed while greet runs, then a second turn: its events, and the session's. */
    private record Disposed(List<Event> next, List<PetriWorkflowParityTest.Trace> session) {}

    private static Disposed disposeWhileGreetRuns(Node root, CountDownLatch started) throws InterruptedException {
        var r = runner(root);
        TestSubscriber<Event> first = turn(r, "ada").test();
        assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
        first.cancel();
        var next = turn(r, "bob").toList().timeout(5, TimeUnit.SECONDS).blockingGet();
        return new Disposed(next, sessionTraces(r));
    }

    /**
     * A turn disposed while a node runs (a client gone): the session's next
     * turn answers at once, though the first turn's node never finishes on
     * its own (its gate stays shut), and the session holds the native
     * events for the same dispose. The net is back at rest.
     */
    @Test
    void a_turn_disposed_while_a_node_runs_lets_the_next_turn_answer_at_once() throws Exception {
        var nativeGate = new CountDownLatch(1);
        gates.add(nativeGate);
        var nativeStarted = new CountDownLatch(1);
        var nativeRun = disposeWhileGreetRuns(linear(nativeStarted, nativeGate), nativeStarted);

        var gate = new CountDownLatch(1);
        gates.add(gate);
        var started = new CountDownLatch(1);
        petri = PetriWorkflow.builder(linear(started, gate)).orchestratorExecutor(executor)
                .executorFactory(factory()).build();
        var compiled = disposeWhileGreetRuns(petri, started);
        // TokenAdded(eventOut) reaches the subscriber before TransitionCompleted.
        var marking = PetriWorkflowParityTest.restingMarking(petri.runner(KEY).orElseThrow());
        // The dispose's abort ended the first turn: no end marker for it.
        // greet's run, cancelled, completes on either side of the abort; it
        // puts its node on wf/greet/cancelled, which holds the turn open
        // until the abort, and the net hands the node back once the permit
        // is home.
        assertThat(fired.subList(0, fired.indexOf(WorkflowCompiler.ABORT_TURN) + 1).stream()
                .filter(n -> !n.equals("Wf_greet_Run")).toList())
                .containsExactly(WorkflowCompiler.START, WorkflowCompiler.ABORT_TURN).inOrder();
        assertThat(fired).contains("Wf_greet_HandBack_Aborted");
        assertThat(fired.stream().filter(n -> n.startsWith("Wf_EndTurn")).toList())
                .containsExactly("Wf_EndTurnOutput_shout");

        assertThat(compiled.next().stream().map(e -> e.output().orElse(null)).toList())
                .containsExactly("hello bob", "HELLO BOB").inOrder();
        assertThat(compiled.next().stream().map(PetriWorkflowParityTest.Trace::of).toList())
                .containsExactlyElementsIn(nativeRun.next().stream().map(PetriWorkflowParityTest.Trace::of).toList())
                .inOrder();
        assertThat(compiled.session()).containsExactlyElementsIn(nativeRun.session()).inOrder();
        assertThat(gate.getCount()).isEqualTo(1);
        assertThat(marking.keySet()).containsExactly("turnPermit", "wf/quiet", "wf/greet/idle", "wf/shout/idle");
    }

    @Test
    void a_store_failure_after_abort_deposit_does_not_strand_the_next_turn() throws Exception {
        var gate = new CountDownLatch(1);
        gates.add(gate);
        var started = new CountDownLatch(1);
        petri = PetriWorkflow.builder(linear(started, gate)).orchestratorExecutor(executor)
                .executorFactory(factory()).build();
        failAbortAppend = true;
        var compiled = disposeWhileGreetRuns(petri, started);
        assertThat(failAbortAppend).isFalse();
        assertThat(compiled.next().stream().map(e -> e.output().orElse(null)).toList())
                .containsExactly("hello bob", "HELLO BOB").inOrder();
    }

    /**
     * A dispose that races the turn's own end: the net has ended the turn,
     * but its end marker has not reached the turn yet (the orchestrator is
     * held in the marker's append) when the client goes, so the dispose
     * signals the abort, and the marker then settles the turn. The next turn
     * is admitted only once the net has taken that abort, which
     * {@code Wf_DropAbort} does, so the next turn's input never lands beside
     * it (an abort beside an input waits for its turn, which
     * {@code Wf_AbortTurn} then ends). Return a stale empty snapshot first,
     * then hold the next observation. The second input must still be outside
     * the executor.
     */
    @Test
    void a_dispose_that_races_the_turns_end_admits_the_next_turn_once_the_abort_is_taken() throws Exception {
        var held = new Hold();
        hold = held;
        gates.add(held.open);
        gates.add(held.release);
        petri = PetriWorkflow.builder(Workflow.builder().name("wf").edges(
                new Edge(Start.INSTANCE, PetriWorkflowRouteParityTest.fn("a"))).build())
                .orchestratorExecutor(executor).executorFactory(factory()).build();
        var r = runner(petri);
        TestSubscriber<Event> first = turn(r, "x").test();
        assertThat(held.reached.await(5, TimeUnit.SECONDS)).isTrue();
        first.cancel();
        assertThat(held.submitted.await(5, TimeUnit.SECONDS)).isTrue();
        TestSubscriber<Event> second = turn(r, "y").test();
        held.open.countDown();
        assertThat(held.inspected.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(held.inputs.get()).isEqualTo(1);
        held.release.countDown();
        assertThat(second.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(held.inputs.get()).isEqualTo(2);
        second.assertNoErrors();
        assertThat(second.values().stream().map(e -> e.output().orElse(null)).toList()).contains("a(y)");
        assertThat(fired).contains(WorkflowCompiler.DROP_ABORT);
        assertThat(fired).doesNotContain(WorkflowCompiler.ABORT_TURN);
    }

    /**
     * An abort beside the input of its turn, which has not started, waits
     * for it ({@code Wf_DropAbort} is inhibited by the input): the turn
     * starts and {@code Wf_AbortTurn} ends it at once, before any node runs
     * (every run is inhibited by the abort), and what the start put down
     * drains. The net is driven directly, its run net bound to a scope no
     * turn opens, from a marking that holds both tokens.
     */
    @Test
    void an_abort_before_its_turn_starts_ends_it_before_any_node_runs() throws Exception {
        CompiledWorkflow compiled = WorkflowCompiler.compile(Workflow.builder().name("wf").edges(
                new Edge(Start.INSTANCE, PetriWorkflowRouteParityTest.fn("a"))).build());
        var queued = new java.util.LinkedHashMap<>(compiled.initialMarking());
        queued.put(WorkflowCompiler.INPUT, List.of(Token.of(new WorkflowCompiler.WfToken("x"))));
        queued.put(AdkColours.TURN_ABORT, List.of(Token.unit()));
        queued.put(AdkColours.TURN_PERMIT, List.of(Token.unit()));
        bare = PetriRunner.builder(WorkflowCompiler.bind(compiled, new TurnScope()))
                .initialMarking(queued)
                .orchestratorExecutor(executor)
                .executorFactory(factory())
                .start();
        var marking = awaitMarking(bare, m -> !holds(m, AdkColours.TURN_ABORT)
                && !holds(m, WorkflowCompiler.trigger("a")));
        assertThat(fired).containsExactly(WorkflowCompiler.START, WorkflowCompiler.ABORT_TURN,
                "Wf_DropStale_wf_a_trigger").inOrder();
        assertThat(marking.keySet()).containsExactly("turnPermit", "wf/quiet", "wf/a/idle");
    }

    /**
     * An abort that finds no turn (it lost a race with the turn's end) is
     * dropped by {@code Wf_DropAbort}, and the session's next turn answers.
     */
    @Test
    void an_abort_on_an_idle_net_is_dropped() throws Exception {
        petri = PetriWorkflow.builder(linear(new CountDownLatch(1), new CountDownLatch(0)))
                .orchestratorExecutor(executor).executorFactory(factory()).build();
        var r = runner(petri);
        assertThat(turn(r, "x").toList().timeout(5, TimeUnit.SECONDS).blockingGet()).hasSize(2);
        PetriRunner net = petri.runner(KEY).orElseThrow();
        PetriWorkflowParityTest.restingMarking(net);
        fired.clear();
        assertThat(net.signal(AdkColours.TURN_ABORT).get(5, TimeUnit.SECONDS)).isTrue();
        awaitMarking(net, m -> !holds(m, AdkColours.TURN_ABORT));
        assertThat(fired).containsExactly(WorkflowCompiler.DROP_ABORT);
        var next = turn(r, "y").toList().timeout(5, TimeUnit.SECONDS).blockingGet();
        assertThat(next.stream().map(e -> e.output().orElse(null)).toList())
                .containsExactly("hello y", "HELLO Y").inOrder();
        assertThat(fired).doesNotContain(WorkflowCompiler.ABORT_TURN);
    }

    /**
     * {@code Wf_AbortTurn}'s action cancels the turn's runs in flight itself,
     * not only through ADK's cancel of a disposed node: an abort that
     * reaches the net while ADK still runs the turn (here signalled on the
     * session's net directly) interrupts the running node's body. On a
     * dispose ADK's own cancel would cover for it, so this is the test of
     * {@code TurnScope.abort} alone.
     */
    @Test
    void the_abort_cancels_the_runs_in_flight_itself() throws Exception {
        var started = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var gate = new CountDownLatch(1);
        gates.add(gate);
        var greet = FunctionNodes.of("greet", Object.class, String.class, (ctx, in) -> {
            started.countDown();
            try {
                gate.await();
            } catch (InterruptedException e) {
                interrupted.countDown();
                throw e;
            }
            return "hello " + text(in);
        });
        petri = PetriWorkflow.builder(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, greet)).build())
                .orchestratorExecutor(executor).executorFactory(factory()).build();
        TestSubscriber<Event> live = turn(runner(petri), "ada").test();
        assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(petri.runner(KEY).orElseThrow().signal(AdkColours.TURN_ABORT).get(5, TimeUnit.SECONDS))
                .isTrue();
        assertThat(interrupted.await(5, TimeUnit.SECONDS)).isTrue();
        awaitMarking(petri.runner(KEY).orElseThrow(), m -> holds(m, AdkColours.TURN_PERMIT));
        assertThat(fired).contains(WorkflowCompiler.ABORT_TURN);
        live.cancel();
    }

    /**
     * A node named like a drop ({@code DropStale_wf_q}) runs as a node: its
     * run {@code Wf_DropStale_wf_q_Run} gets the run's action, not a drop's,
     * which the binding tells apart by shape.
     */
    @Test
    void a_node_named_like_a_drop_runs_as_a_node() {
        var named = FunctionNodes.of("DropStale_wf_q", Object.class, String.class, (ctx, in) -> "q(" + text(in) + ")");
        petri = PetriWorkflow.builder(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, named)).build())
                .orchestratorExecutor(executor).executorFactory(factory()).build();
        var events = turn(runner(petri), "x").toList().timeout(5, TimeUnit.SECONDS).blockingGet();
        assertThat(events.stream().map(e -> e.output().orElse(null)).toList()).containsExactly("q(x)");
        assertThat(fired).contains("Wf_DropStale_wf_q_Run");
    }
}
