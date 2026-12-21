package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.adk.agents.RunConfig;
import com.google.adk.apps.App;
import com.google.adk.apps.ResumabilityConfig;
import com.google.adk.events.Event;
import com.google.adk.runner.Runner;
import com.google.adk.sessions.InMemorySessionService;
import com.google.adk.sessions.Session;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.RequestInput;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import io.reactivex.rxjava3.subscribers.TestSubscriber;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.runner.PetriRunner;
import org.libpetri.adk.runner.SessionKey;

/**
 * A linear workflow compiled into a net gives the native {@link Workflow}'s
 * events, turn for turn: the same authors, node paths, {@code outputFor}
 * chains, outputs and errors (ADR 0014).
 *
 * <p>{@code outputFor} is compared on purpose: it is where the last node's
 * {@code useAsOutput} shows. Without it the native run's terminal event names
 * the workflow ({@code wf@1}) and the compiled run's does not, while every
 * output value still matches.
 */
class PetriWorkflowParityTest {

    @RegisterExtension
    final NetHealth health = new NetHealth();

    private ExecutorService executor;
    private PetriWorkflow petri;

    @BeforeEach
    void setUp() {
        executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    /** Gates a test may leave shut when it fails; opened before the close drains the net. */
    private final List<CountDownLatch> gates = new java.util.concurrent.CopyOnWriteArrayList<>();

    @AfterEach
    void tearDown() {
        gates.forEach(CountDownLatch::countDown);
        if (petri != null) {
            petri.close();
        }
        executor.shutdown();
    }

    /** One event as the comparison sees it. */
    record Trace(String author, String path, List<String> outputFor, Object output, String errorCode) {
        static Trace of(Event e) {
            var info = e.nodeInfo();
            return new Trace(
                    e.author(),
                    info.map(i -> i.path()).orElse(""),
                    info.map(i -> List.copyOf(i.outputFor())).orElse(List.of()),
                    e.output().orElse(null),
                    e.errorCode().map(Object::toString).orElse(null));
        }
    }

    private static FunctionNode<Content, String> greet() {
        return FunctionNodes.of("greet", Content.class, String.class,
                (ctx, in) -> "hello " + in.text());
    }

    private static FunctionNode<String, String> shout() {
        return FunctionNodes.of("shout", String.class, String.class,
                (ctx, in) -> in.toUpperCase(java.util.Locale.ROOT));
    }

    private static Workflow linear(Node a, Node b) {
        return Workflow.builder().name("wf")
                .edges(new Edge(Start.INSTANCE, a), new Edge(a, b))
                .build();
    }

    private static Content user(String text) {
        return Content.builder().role("user").parts(List.of(Part.fromText(text))).build();
    }

    /** Runs {@code turns} turns in one session of an app rooted at {@code root}. */
    private static List<List<Event>> run(Node root, String... turns) {
        var runner = Runner.builder()
                .app(App.builder().name("app").rootNode(root).build())
                .sessionService(new InMemorySessionService())
                .build();
        Session session = runner.sessionService()
                .createSession("app", "u", (Map<String, Object>) null, "s")
                .blockingGet();
        var out = new java.util.ArrayList<List<Event>>();
        for (String turn : turns) {
            out.add(runner.runAsync("u", session.id(), user(turn), RunConfig.builder().build())
                    .toList().timeout(10, TimeUnit.SECONDS).blockingGet());
        }
        return out;
    }

    private static List<Trace> traces(List<Event> events) {
        return events.stream().map(Trace::of).toList();
    }

    @Test
    void linear_two_turns_match_native() {
        var nativeTurns = run(linear(greet(), shout()), "ada", "bob");
        petri = PetriWorkflow.builder(linear(greet(), shout())).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var petriTurns = run(petri, "ada", "bob");

        assertThat(petriTurns).hasSize(2);
        for (int t = 0; t < 2; t++) {
            assertThat(traces(petriTurns.get(t))).containsExactlyElementsIn(traces(nativeTurns.get(t)))
                    .inOrder();
            // Each turn's events share one invocation, and the turns differ.
            assertThat(petriTurns.get(t).stream().map(Event::invocationId).distinct().count())
                    .isEqualTo(1);
        }
        assertThat(traces(petriTurns.get(1)).get(1).output()).isEqualTo("HELLO BOB");
        assertThat(petriTurns.get(0).get(0).invocationId())
                .isNotEqualTo(petriTurns.get(1).get(0).invocationId());
        // The native trace this matches, spelled out once.
        assertThat(traces(nativeTurns.get(0))).containsExactly(
                new Trace("wf", "wf@1/greet@1", List.of("wf@1/greet@1"), "hello ada", null),
                new Trace("wf", "wf@1/shout@1", List.of("wf@1/shout@1", "wf@1"), "HELLO ADA", null))
                .inOrder();
    }

    /**
     * A caller's executor factory builds each session's net, here libpetri's
     * precompiled executor, and the turns still match native.
     */
    @Test
    void a_supplied_executor_factory_runs_each_sessions_net() {
        var nativeTurns = run(linear(greet(), shout()), "ada", "bob");
        var built = new java.util.concurrent.atomic.AtomicInteger();
        var precompiled = org.libpetri.adk.runner.PetriRunner.ExecutorFactory.precompiled();
        petri = PetriWorkflow.builder(linear(greet(), shout())).orchestratorExecutor(executor)
                .executorFactory(health.factory(spec -> {
                    built.incrementAndGet();
                    return precompiled.build(spec);
                }))
                .build();
        var petriTurns = run(petri, "ada", "bob");
        for (int t = 0; t < 2; t++) {
            assertThat(traces(petriTurns.get(t))).containsExactlyElementsIn(traces(nativeTurns.get(t))).inOrder();
        }
        assertThat(built.get()).isEqualTo(1);  // one net for the session's two turns
    }

    @Test
    void one_net_serves_every_turn_of_a_session() {
        petri = PetriWorkflow.builder(linear(greet(), shout())).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var sessions = new InMemorySessionService();
        var r = runner(petri, sessions);
        sessions.createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        var key = new SessionKey("app", "u", "s");
        r.runAsync("u", "s", user("ada"), RunConfig.builder().build()).toList().timeout(10, TimeUnit.SECONDS).blockingGet();
        var runner = petri.runner(key).orElseThrow();
        for (String turn : List.of("bob", "cy")) {
            r.runAsync("u", "s", user(turn), RunConfig.builder().build()).toList().timeout(10, TimeUnit.SECONDS).blockingGet();
        }
        assertThat(petri.runner(key).orElseThrow()).isSameInstanceAs(runner);
        // At rest after three turns: the permit home, every node idle, nothing else.
        var marking = restingMarking(runner);
        assertThat(marking.keySet()).containsExactly(
                "turnPermit", "wf/quiet", "wf/greet/idle", "wf/shout/idle");
        petri.close(key);
        assertThat(petri.runner(key)).isEmpty();
    }

    /**
     * The runner's marking once the turn's end has settled. A turn ends on
     * its end marker, which {@code PetriRunner_DrainEventOut} takes off
     * {@code EVENT_OUT} in a firing of its own, so a snapshot taken as the
     * turn ends may still hold it (and {@code isQuiescent}, an unsynchronised
     * hint, may already say so). Waits for that firing only: any other token
     * left over stays in the marking returned.
     */
    static Map<String, ?> restingMarking(PetriRunner runner) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (true) {
            var snapshot = runner.snapshot();
            var marking = snapshot.marking();
            boolean drained = marking.getOrDefault(AdkColours.EVENT_OUT.name(), List.of()).isEmpty();
            if (drained && !snapshot.actionInFlight()) return marking;
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the end marker was never drained: " + marking.keySet());
            }
            Thread.onSpinWait();
        }
    }

    /** One turn's events and its error, if it failed. */
    record Outcome(List<Trace> traces, @javax.annotation.Nullable Throwable error) {}

    /** Like {@link #run}, but a failed turn is recorded and the next turn still runs. */
    private static List<Outcome> outcomes(Node root, String... turns) {
        var runner = runner(root, new InMemorySessionService());
        runner.sessionService().createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        var out = new java.util.ArrayList<Outcome>();
        for (String turn : turns) {
            var signals = runner.runAsync("u", "s", user(turn), RunConfig.builder().build())
                    .materialize().toList().timeout(10, TimeUnit.SECONDS).blockingGet();
            var events = signals.stream().filter(n -> n.isOnNext()).map(n -> n.getValue()).toList();
            Throwable error = signals.stream().filter(n -> n.isOnError()).map(n -> n.getError())
                    .findFirst().orElse(null);
            out.add(new Outcome(traces(events), error));
        }
        return out;
    }

    /** A greet node that fails on {@code "ada"} and answers anything else. */
    private static FunctionNode<Content, String> greetFailingOnAda() {
        return FunctionNodes.of("greet", Content.class, String.class, (ctx, in) -> {
            if (in.text().equals("ada")) {
                throw new IllegalArgumentException("no " + in.text());
            }
            return "hello " + in.text();
        });
    }

    /**
     * A failing node fails the turn as natively: the same events (ADK records
     * the node's error event), the same error, and the session's next turn
     * answers on a net back at rest.
     */
    @Test
    void a_failing_node_fails_the_turn_as_natively() {
        var nativeTurns = outcomes(linear(greetFailingOnAda(), shout()), "ada", "bob");
        petri = PetriWorkflow.builder(linear(greetFailingOnAda(), shout())).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var petriTurns = outcomes(petri, "ada", "bob");

        for (int t = 0; t < 2; t++) {
            assertThat(petriTurns.get(t).traces()).containsExactlyElementsIn(nativeTurns.get(t).traces()).inOrder();
        }
        Throwable nativeError = nativeTurns.get(0).error();
        Throwable petriError = petriTurns.get(0).error();
        assertThat(nativeError).isNotNull();
        assertThat(petriError).isNotNull();
        assertThat(petriError.getClass()).isEqualTo(nativeError.getClass());
        assertThat(petriError).hasMessageThat().isEqualTo(nativeError.getMessage());
        assertThat(petriTurns.get(1).error()).isNull();
        assertThat(petriTurns.get(1).traces().get(1).output()).isEqualTo("HELLO BOB");
        var marking = restingMarking(petri.runner(new SessionKey("app", "u", "s")).orElseThrow());
        assertThat(marking.keySet()).containsExactly(
                "turnPermit", "wf/quiet", "wf/greet/idle", "wf/shout/idle");
    }

    /**
     * A known event difference (ADR 0014): an input a node's port
     * rejects. ADK checks a child's input in its caller, before the child
     * runs, so the error event sits at the workflow's path, not the node's.
     * The error itself, and the turn's failure, match. Pinned so that an ADK
     * change to this seam shows.
     */
    @Test
    void a_rejected_input_fails_as_natively_with_the_error_at_the_workflows_path() {
        var count = FunctionNodes.of("greet", Integer.class, String.class, (ctx, in) -> "n" + in);
        var nativeTurn = outcomes(linear(count, shout()), "ada").get(0);
        petri = PetriWorkflow.builder(linear(count, shout())).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var petriTurn = outcomes(petri, "ada").get(0);

        assertThat(nativeTurn.traces()).containsExactly(
                new Trace("wf", "wf@1/greet@1", List.of(), null, "NodeInputValidationException"));
        assertThat(petriTurn.traces()).containsExactly(
                new Trace("wf", "wf@1", List.of(), null, "NodeInputValidationException"));
        assertThat(petriTurn.error().getClass()).isEqualTo(nativeTurn.error().getClass());
        assertThat(petriTurn.error()).hasMessageThat().isEqualTo(nativeTurn.error().getMessage());
    }

    /** A middle node with no output hands null on, as natively: the next node still runs. */
    @Test
    void a_node_without_output_hands_null_on_as_natively() {
        var quiet = FunctionNodes.of("greet", Content.class, String.class, (ctx, in) -> null);
        var after = FunctionNodes.of("shout", Object.class, String.class, (ctx, in) -> "after " + in);
        var nativeTurns = run(linear(quiet, after), "ada");
        petri = PetriWorkflow.builder(linear(quiet, after)).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var petriTurns = run(petri, "ada");
        assertThat(traces(petriTurns.get(0))).containsExactlyElementsIn(traces(nativeTurns.get(0))).inOrder();
        assertThat(traces(nativeTurns.get(0)).stream().map(Trace::output).toList()).contains("after null");
    }

    /**
     * A compiled workflow run as a child after a node with no output gets a
     * null input, and runs its first node on it, as a native child workflow
     * does.
     */
    @Test
    void a_child_workflow_runs_on_a_null_input_as_natively() {
        var nativeTurns = run(outer(linear(nullTolerantGreet(), shout())), "ada");
        petri = PetriWorkflow.builder(linear(nullTolerantGreet(), shout())).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var petriTurns = run(outer(petri), "ada");
        assertThat(traces(petriTurns.get(0))).containsExactlyElementsIn(traces(nativeTurns.get(0))).inOrder();
        assertThat(traces(nativeTurns.get(0)).stream().map(Trace::output).toList()).contains("HELLO NULL");
    }

    private static FunctionNode<Object, String> nullTolerantGreet() {
        return FunctionNodes.of("greet", Object.class, String.class, (ctx, in) -> "hello " + in);
    }

    /** {@code START -> log -> child}, where {@code log} has no output. */
    private static Workflow outer(Node child) {
        var log = FunctionNodes.of("log", Content.class, String.class, (ctx, in) -> null);
        return Workflow.builder().name("outer")
                .edges(new Edge(Start.INSTANCE, log), new Edge(log, child))
                .build();
    }

    /** A greet node that waits on {@code gate} before answering, so a turn stays in flight. */
    private static FunctionNode<Content, String> slowGreet(CountDownLatch started, CountDownLatch gate) {
        return FunctionNodes.of("greet", Content.class, String.class, (ctx, in) -> {
            started.countDown();
            if (!gate.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("gate never opened");
            }
            return "hello " + in.text();
        });
    }

    private static Runner runner(Node root, InMemorySessionService sessions) {
        return Runner.builder()
                .app(App.builder().name("app").rootNode(root).build())
                .sessionService(sessions)
                .build();
    }

    /**
     * Two {@code Runner}s over one session service do not serialise a
     * session's runs (only one runner does), so two turns of one session
     * reach the node at once. The turn gate makes the second wait: each
     * turn's events carry its own invocation and answer its own input. Were
     * the gate gone, the net's permit would still queue the second input, but
     * the second turn would rebind the session's scope while the first runs,
     * and the first turn's second node would run in the second invocation.
     */
    @Test
    void two_runners_on_one_session_take_turns() throws Exception {
        var started = new CountDownLatch(1);
        var gate = new CountDownLatch(1);
        gates.add(gate);
        petri = PetriWorkflow.builder(linear(slowGreet(started, gate), shout()))
                .orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var sessions = new InMemorySessionService();
        var r1 = runner(petri, sessions);
        var r2 = runner(petri, sessions);
        sessions.createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        var first = r1.runAsync("u", "s", user("ada"), RunConfig.builder().build())
                .toList().toFuture();
        assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
        var second = r2.runAsync("u", "s", user("bob"), RunConfig.builder().build())
                .toList().toFuture();
        Thread.sleep(100);
        assertThat(second.isDone()).isFalse();
        gate.countDown();
        var t1 = first.get(10, TimeUnit.SECONDS);
        var t2 = second.get(10, TimeUnit.SECONDS);
        assertThat(t1.stream().map(e -> e.output().orElse(null)).toList())
                .containsExactly("hello ada", "HELLO ADA").inOrder();
        assertThat(t2.stream().map(e -> e.output().orElse(null)).toList())
                .containsExactly("hello bob", "HELLO BOB").inOrder();
        assertThat(t1.stream().map(Event::invocationId).distinct().toList()).hasSize(1);
        assertThat(t2.stream().map(Event::invocationId).distinct().toList()).hasSize(1);
        assertThat(t1.get(0).invocationId()).isNotEqualTo(t2.get(0).invocationId());
    }

    /**
     * A turn disposed in flight (a client gone) ends in the net: the
     * dispose's abort ({@code Wf_AbortTurn}) ends the turn and cancels the
     * node it was running, as ADK's own cancel of the node does, which
     * interrupts the node's body, and the run hands its idle token back. The
     * session's next turn then answers normally, and the net is back at rest.
     * The gate the first body waits on is never opened, so nothing but a
     * cancellation can end the first turn. {@code PetriWorkflowAbortTest}
     * checks which transitions end it.
     */
    @Test
    void a_disposed_turn_drains_and_the_next_turn_answers() throws Exception {
        var started = new CountDownLatch(1);
        var gate = new CountDownLatch(1);
        gates.add(gate);
        var interrupted = new CompletableFuture<Boolean>();
        var greet = FunctionNodes.of("greet", Content.class, String.class, (ctx, in) -> {
            if (in.text().equals("ada")) {
                started.countDown();
                try {
                    gate.await();
                    interrupted.complete(false);
                } catch (InterruptedException e) {
                    interrupted.complete(true);
                    throw e;
                }
            }
            return "hello " + in.text();
        });
        petri = PetriWorkflow.builder(linear(greet, shout())).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var sessions = new InMemorySessionService();
        var r = runner(petri, sessions);
        sessions.createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        TestSubscriber<Event> first = r.runAsync("u", "s", user("ada"), RunConfig.builder().build()).test();
        assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
        first.cancel();
        var next = r.runAsync("u", "s", user("bob"), RunConfig.builder().build())
                .toList().timeout(10, TimeUnit.SECONDS).blockingGet();
        assertThat(next.stream().map(e -> e.output().orElse(null)).toList())
                .containsExactly("hello bob", "HELLO BOB").inOrder();
        assertThat(interrupted.get(5, TimeUnit.SECONDS)).isTrue();
        var marking = restingMarking(petri.runner(new SessionKey("app", "u", "s")).orElseThrow());
        assertThat(marking.keySet()).containsExactly(
                "turnPermit", "wf/quiet", "wf/greet/idle", "wf/shout/idle");
    }

    /** An undeclared request fails even when a different node can park. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_node_asking_for_input_fails_the_turn(boolean optInOtherNode) {
        var asking = FunctionNodes.of("greet", Content.class, String.class,
                (ctx, in) -> FunctionNodes.requestInput("q1", "name?"));
        var builder = PetriWorkflow.builder(linear(asking, shout()))
                .orchestratorExecutor(executor).executorFactory(health.factory());
        if (optInOtherNode) builder.interruptible("shout");
        petri = builder.build();
        var error = assertThrows(RuntimeException.class, () -> run(petri, "ada"));
        assertThat(error).isInstanceOf(WorkflowCompiler.NotInterruptibleException.class);
    }

    /**
     * ADK can resume a node root without app resumability. Without the node's
     * opt-in, answering the failed turn's request is refused before the net
     * gets an input.
     */
    @Test
    void answering_an_input_request_is_refused() {
        var asking = FunctionNodes.of("greet", Content.class, String.class,
                (ctx, in) -> FunctionNodes.requestInput("q1", "name?"));
        petri = PetriWorkflow.builder(linear(asking, shout())).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var r = runner(petri, new InMemorySessionService());
        r.sessionService().createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        assertThrows(WorkflowCompiler.NotInterruptibleException.class,
                () -> r.runAsync("u", "s", user("ada"), RunConfig.builder().build()).toList().timeout(10, TimeUnit.SECONDS).blockingGet());
        var key = new SessionKey("app", "u", "s");
        var before = restingMarking(petri.runner(key).orElseThrow());

        var answer = Content.builder().role("user").parts(List.of(Part.builder()
                .functionResponse(com.google.genai.types.FunctionResponse.builder()
                        .id("q1").name(RequestInput.FUNCTION_CALL_NAME).response(Map.of("result", "bob")).build())
                .build())).build();
        var error = assertThrows(RuntimeException.class,
                () -> r.runAsync("u", "s", answer, RunConfig.builder().build()).toList().timeout(10, TimeUnit.SECONDS).blockingGet());
        assertThat(error).isInstanceOf(UnsupportedOperationException.class);
        assertThat(error).hasMessageThat().contains("cannot be resumed");
        assertThat(restingMarking(petri.runner(key).orElseThrow())).isEqualTo(before);
    }

    /** The events of a turn, then of a resume of its invocation by id, and the session's events after. */
    private static List<List<Trace>> resumedById(Node root) {
        var runner = runner(root, new InMemorySessionService());
        runner.sessionService().createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        var turn = runner.runAsync("u", "s", user("ada"), RunConfig.builder().build())
                .materialize().toList().timeout(10, TimeUnit.SECONDS).blockingGet();
        String invocation = turn.stream().filter(n -> n.isOnNext()).map(n -> n.getValue().invocationId())
                .findFirst().orElseThrow();
        var resumed = runner.runAsync("u", "s", invocation, null, RunConfig.builder().build(), null)
                .toList().timeout(10, TimeUnit.SECONDS).blockingGet();
        var session = runner.sessionService().getSession("app", "u", "s", java.util.Optional.empty())
                .blockingGet();
        return List.of(traces(turn.stream().filter(n -> n.isOnNext()).map(n -> n.getValue()).toList()),
                traces(resumed), traces(session.events()));
    }

    /**
     * A known event difference (ADR 0014): resuming by id a finished turn
     * that recorded an output. Natively ADK finds the workflow done and
     * writes nothing; for a node root that is not a {@code Workflow} it
     * writes the root's output once more, at the workflow's path. ADK does
     * not call a node root that recorded an output, so no seam of ours
     * reaches it. Pinned so that an ADK change shows.
     */
    @Test
    void resuming_a_finished_turn_by_id_writes_one_more_output_event() {
        var nativeRun = resumedById(linear(greet(), shout()));
        petri = PetriWorkflow.builder(linear(greet(), shout())).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var petriRun = resumedById(petri);
        assertThat(petriRun.get(0)).isEqualTo(nativeRun.get(0));
        assertThat(nativeRun.get(1)).isEmpty();
        var extra = new Trace("wf", "wf@1", List.of("wf@1"), "HELLO ADA", null);
        assertThat(petriRun.get(1)).containsExactly(extra);
        var expected = new java.util.ArrayList<>(nativeRun.get(2));
        expected.add(extra);
        assertThat(petriRun.get(2)).containsExactlyElementsIn(expected).inOrder();
    }

    /**
     * A resume by invocation id of a failed turn is refused at the turn,
     * before the net runs anything (ADR 0014 decision 2). ADK runs the net's
     * children as dynamic children, whose replay rules differ from its
     * scheduler's: natively a node that finished with no output is replayed,
     * as below, where a dynamic child runs again; and a sibling cancelled
     * mid-run would hand a join its output, where natively the join gets null.
     */
    @Test
    void resuming_a_failed_turn_by_id_is_refused() {
        var nativeRuns = new java.util.concurrent.atomic.AtomicInteger[] {
                new java.util.concurrent.atomic.AtomicInteger(), new java.util.concurrent.atomic.AtomicInteger()};
        var nativeRun = resumedById(sideThenFailingOnce(nativeRuns));
        var after = new Trace("wf", "wf@1/after@1", List.of("wf@1/after@1", "wf@1"), "after", null);
        assertThat(nativeRun.get(1)).containsExactly(after);
        assertThat(nativeRuns[0].get()).isEqualTo(1);

        var petriRuns = new java.util.concurrent.atomic.AtomicInteger[] {
                new java.util.concurrent.atomic.AtomicInteger(), new java.util.concurrent.atomic.AtomicInteger()};
        petri = PetriWorkflow.builder(sideThenFailingOnce(petriRuns)).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var r = runner(petri, new InMemorySessionService());
        r.sessionService().createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        var turn = r.runAsync("u", "s", user("ada"), RunConfig.builder().build())
                .materialize().toList().timeout(10, TimeUnit.SECONDS).blockingGet();
        assertThat(turn.stream().anyMatch(n -> n.isOnError())).isTrue();
        String invocation = turn.stream().filter(n -> n.isOnNext()).map(n -> n.getValue().invocationId())
                .findFirst().orElseThrow();
        var error = assertThrows(RuntimeException.class, () -> r.runAsync("u", "s", invocation, null,
                RunConfig.builder().build(), null).toList().timeout(10, TimeUnit.SECONDS).blockingGet());
        assertThat(error).isInstanceOf(UnsupportedOperationException.class);
        assertThat(error).hasMessageThat().contains("a resume by invocation id is refused");
        assertThat(petriRuns[0].get()).isEqualTo(1);
        assertThat(petriRuns[1].get()).isEqualTo(1);
        // The session goes on: a new turn runs the whole workflow.
        var next = r.runAsync("u", "s", user("bob"), RunConfig.builder().build())
                .toList().timeout(10, TimeUnit.SECONDS).blockingGet();
        assertThat(traces(next).get(traces(next).size() - 1).output()).isEqualTo("after");
        assertThat(petriRuns[0].get()).isEqualTo(2);
    }

    /**
     * A rerun within one Runner call is served: an enclosing workflow's
     * retry runs the compiled child again at the same path, as it runs a
     * native child again. The child's finished node replays its output, and
     * the failed one runs again.
     */
    @Test
    void an_enclosing_workflows_retry_runs_the_child_again_as_natively() {
        var nativeRuns = new java.util.concurrent.atomic.AtomicInteger[] {
                new java.util.concurrent.atomic.AtomicInteger(), new java.util.concurrent.atomic.AtomicInteger()};
        var petriRuns = new java.util.concurrent.atomic.AtomicInteger[] {
                new java.util.concurrent.atomic.AtomicInteger(), new java.util.concurrent.atomic.AtomicInteger()};
        var nativeTurns = run(retrying(greetThenFailingOnce(nativeRuns)), "ada");
        petri = PetriWorkflow.builder(greetThenFailingOnce(petriRuns)).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var petriTurns = run(retrying(petri), "ada");
        assertThat(traces(petriTurns.get(0))).containsExactlyElementsIn(traces(nativeTurns.get(0))).inOrder();
        assertThat(traces(nativeTurns.get(0)).get(traces(nativeTurns.get(0)).size() - 1).output())
                .isEqualTo("end:HELLO ADA");
        assertThat(petriRuns[0].get()).isEqualTo(nativeRuns[0].get());
        assertThat(petriRuns[1].get()).isEqualTo(2);
    }

    /**
     * A caller that runs the compiled workflow again under the run id it
     * failed with, in the same Runner call, reruns it as a native child is
     * rerun: a rerun within the call is served.
     */
    @Test
    void a_caller_reusing_a_run_id_runs_the_child_again_as_natively() {
        var nativeRuns = new java.util.concurrent.atomic.AtomicInteger[] {
                new java.util.concurrent.atomic.AtomicInteger(), new java.util.concurrent.atomic.AtomicInteger()};
        var petriRuns = new java.util.concurrent.atomic.AtomicInteger[] {
                new java.util.concurrent.atomic.AtomicInteger(), new java.util.concurrent.atomic.AtomicInteger()};
        var nativeTurns = run(rerunning(greetThenFailingOnce(nativeRuns)), "ada");
        petri = PetriWorkflow.builder(greetThenFailingOnce(petriRuns)).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var petriTurns = run(rerunning(petri), "ada");
        assertThat(traces(petriTurns.get(0))).containsExactlyElementsIn(traces(nativeTurns.get(0))).inOrder();
        assertThat(petriRuns[1].get()).isEqualTo(2);
    }

    /**
     * A node that delegates its output to an enclosing workflow, whose retry
     * runs the compiled workflow again: the terminal that answered on the
     * first run replays its output, which no event of this run carries, so
     * the workflow sends it as an output event of its own, as ADK's
     * scheduler does for a native workflow ({@code Scheduler.finalizeRun}).
     */
    @Test
    void a_replayed_terminal_output_is_sent_for_a_delegating_caller_as_natively() {
        var nativeRuns = new java.util.concurrent.atomic.AtomicInteger();
        var petriRuns = new java.util.concurrent.atomic.AtomicInteger();
        var nativeGreets = new java.util.concurrent.atomic.AtomicInteger();
        var petriGreets = new java.util.concurrent.atomic.AtomicInteger();
        var nativeTurns = run(delegating(answerBesideFailingOnce(nativeRuns, nativeGreets)), "ada");
        petri = PetriWorkflow.builder(answerBesideFailingOnce(petriRuns, petriGreets)).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var petriTurns = run(delegating(petri), "ada");
        assertThat(traces(petriTurns.get(0))).containsExactlyElementsIn(traces(nativeTurns.get(0)));
        // greet's event once, the workflow's replayed output once: greet replayed, not run again.
        assertThat(traces(nativeTurns.get(0)).stream().filter(t -> "hello ada".equals(t.output())).map(Trace::path)
                .toList()).containsExactly("p@1/outer@1/wf@1/greet@1", "p@1/outer@1/wf@1");
        assertThat(nativeGreets.get()).isEqualTo(1);
        assertThat(petriGreets.get()).isEqualTo(1);
        assertThat(petriRuns.get()).isEqualTo(2);
    }

    /**
     * The replay above, with the sibling's retried failure landing between
     * the replayed terminal's claim and ADK's adoption of its output: the
     * failure withdraws the claim (ADK's {@code releaseOutputDelegation}
     * matches any claim), so ADK's adoption fails. The net writes the turn's
     * output itself, so the replayed output stands and the turn succeeds,
     * as natively. The terminal's input decoding (a record constructor,
     * which ADK runs between the claim and the adoption) holds the race
     * open until the withdrawal has landed.
     */
    @Test
    void a_siblings_failure_between_a_replayed_claim_and_its_adoption_keeps_the_output() {
        var nativeRuns = new java.util.concurrent.atomic.AtomicInteger();
        var petriRuns = new java.util.concurrent.atomic.AtomicInteger();
        var nativeGreets = new java.util.concurrent.atomic.AtomicInteger();
        var petriGreets = new java.util.concurrent.atomic.AtomicInteger();
        var nativeTurns = run(delegating(replayBesideRetried(nativeRuns, nativeGreets, null)), "ada");
        var race = new Race();
        gates.add(race.claimed);
        petri = PetriWorkflow.builder(replayBesideRetried(petriRuns, petriGreets, race)).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var log = java.util.logging.Logger.getLogger(ChildRuns.class.getName());
        var records = new java.util.concurrent.CopyOnWriteArrayList<String>();
        var capture = new java.util.logging.Handler() {
            @Override
            public void publish(java.util.logging.LogRecord r) {
                records.add(r.getMessage());
            }

            @Override
            public void flush() { }

            @Override
            public void close() { }
        };
        var level = log.getLevel();
        log.setLevel(java.util.logging.Level.FINE);
        log.addHandler(capture);
        RACE.set(race);
        List<List<Event>> petriTurns;
        try {
            petriTurns = run(delegating(petri), "ada");
        } finally {
            RACE.set(null);
            log.removeHandler(capture);
            log.setLevel(level);
        }
        assertThat(race.withdrawn).isTrue();
        // greet replayed in the outer retry (its body ran once), and the recovery took its output.
        assertThat(records.stream().filter(m -> m.startsWith(
                "took the replayed output of greet@1 under p@1/outer@1/wf@1 after ADK's adoption failed"))
                .count()).isEqualTo(1);
        assertThat(nativeGreets.get()).isEqualTo(1);
        assertThat(petriGreets.get()).isEqualTo(1);
        assertThat(traces(nativeTurns.get(0)).stream().filter(t -> "hello ada".equals(t.output())).map(Trace::path)
                .toList()).containsExactly("p@1/outer@1/wf@1/greet@1", "p@1/outer@1/wf@1");
        assertThat(traces(petriTurns.get(0))).containsExactlyElementsIn(traces(nativeTurns.get(0)));
        assertThat(traces(petriTurns.get(0)).stream().filter(t -> t.errorCode() != null).map(Trace::path)
                .toList()).containsExactly("p@1/outer@1/wf@1/quiet@1", "p@1/outer@1/wf@1/quiet@1");
        assertThat(petriRuns.get()).isEqualTo(3);
    }

    /** The race the record constructor holds open; armed once quiet's first run has failed. */
    private static final java.util.concurrent.atomic.AtomicReference<Race> RACE =
            new java.util.concurrent.atomic.AtomicReference<>();

    /** Holds a replayed terminal's input decoding until a sibling's failure withdrew its claim. */
    static final class Race {
        final CountDownLatch claimed = new CountDownLatch(1);
        final CompletableFuture<java.util.concurrent.atomic.AtomicReference<?>> callerOutput =
                new CompletableFuture<>();
        volatile boolean armed;
        volatile boolean withdrawn;

        /** In greet's input decoding, after its claim: waits until the claim was withdrawn. */
        void decoding() throws Exception {
            if (!armed) {
                return;
            }
            armed = false;
            claimed.countDown();
            var output = callerOutput.get(5, TimeUnit.SECONDS);
            var none = com.google.adk.workflow.NodeExecutionState.class.getDeclaredField("NO_OUTPUT");
            none.setAccessible(true);
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (output.get() != none.get(null) && System.nanoTime() < until) {
                Thread.onSpinWait();
            }
            withdrawn = output.get() == none.get(null);
        }

        /** In quiet's body: hands over the caller's output state, then waits for greet's claim. */
        void failing(com.google.adk.agents.Context ctx) throws Exception {
            var state = ctx.requireNodeState();
            var parent = com.google.adk.workflow.NodeExecutionState.class.getDeclaredMethod("outputParent");
            parent.setAccessible(true);
            var field = com.google.adk.workflow.NodeExecutionState.class.getDeclaredField("outputState");
            field.setAccessible(true);
            callerOutput.complete((java.util.concurrent.atomic.AtomicReference<?>) field.get(parent.invoke(state)));
            claimed.await(5, TimeUnit.SECONDS);
        }
    }

    /** What greet reads; ADK's input decoding runs its constructor. */
    record Name(String text) {
        Name {
            Race race = RACE.get();
            if (race != null) {
                try {
                    race.decoding();
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }
        }
    }

    /** A failure quiet's policy retries. */
    static final class Flaky extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Flaky() {
            super("quiet flaky");
        }
    }

    /**
     * START to name to greet, and START to quiet, both terminals. On its
     * first run quiet fails once greet's output event is stored, with a
     * failure its policy does not retry; on its second it fails with one it
     * retries (with {@code race}, once greet's replay has claimed the
     * output); then it answers nothing. {@code greets} counts greet's runs.
     */
    private static Workflow replayBesideRetried(java.util.concurrent.atomic.AtomicInteger runs,
                                                java.util.concurrent.atomic.AtomicInteger greets,
                                                @javax.annotation.Nullable Race race) {
        var name = FunctionNodes.of("name", Content.class, Map.class, (ctx, in) -> Map.of("text", in.text()));
        var greet = FunctionNodes.of("greet", Name.class, String.class, (ctx, in) -> {
            greets.incrementAndGet();
            return "hello " + in.text();
        });
        var quiet = FunctionNodes.builder(Content.class, String.class).name("quiet")
                .config(com.google.adk.workflow.NodeConfig.builder().retryConfig(
                        com.google.adk.workflow.RetryConfig.builder().maxAttempts(2)
                                .initialDelay(java.time.Duration.ZERO).maxDelay(java.time.Duration.ZERO).jitter(0)
                                .exceptionClasses(com.google.common.collect.ImmutableList.of(Flaky.class))
                                .build()).build())
                .body((ctx, in) -> {
                    switch (runs.getAndIncrement()) {
                        case 0 -> {
                            awaitStored(ctx, "greet");
                            if (race != null) {
                                race.armed = true;
                            }
                            throw new IllegalArgumentException("quiet failed");
                        }
                        case 1 -> {
                            if (race != null) {
                                race.failing(ctx);
                            }
                            throw new Flaky();
                        }
                        default -> {
                            return null;
                        }
                    }
                }).build();
        return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, name), new Edge(name, greet),
                new Edge(Start.INSTANCE, quiet)).build();
    }

    /**
     * Waits until the session holds the output event of {@code node}'s first
     * run beside the caller: from then on a sibling's failure cannot cancel
     * it, and an enclosing retry replays it rather than running it again.
     */
    private static void awaitStored(com.google.adk.agents.Context ctx, String node) throws InterruptedException {
        String path = ctx.requireNodeState().nodePath();
        String sibling = path.substring(0, path.lastIndexOf('/') + 1) + node + "@1";
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (ctx.invocationContext().session().immutableEvents().stream().noneMatch(e ->
                e.output().isPresent() && e.nodeInfo().map(i -> i.path().equals(sibling)).orElse(false))) {
            if (System.nanoTime() > until) {
                throw new IllegalStateException(sibling + "'s output event was never stored");
            }
            Thread.sleep(1);
        }
    }

    /** A node that delegates its output to a retrying workflow whose one node is {@code child}. */
    private static Node delegating(Node child) {
        var outer = Workflow.builder().name("outer")
                .config(com.google.adk.workflow.NodeConfig.builder().retryConfig(
                        com.google.adk.workflow.RetryConfig.builder().maxAttempts(2)
                                .initialDelay(java.time.Duration.ZERO).maxDelay(java.time.Duration.ZERO)
                                .jitter(0).build()).build())
                .edges(new Edge(Start.INSTANCE, child)).build();
        var cfg = com.google.adk.workflow.RunNodeConfig.builder().useAsOutput(true).build();
        return new AdkSeamsTest.Probe("p", true, (ctx, in) -> ctx.runNode(outer, in, cfg).toFlowable());
    }

    /**
     * START to greet and to quiet, both terminals: quiet fails on its first
     * run, once greet's output event is stored, then answers nothing.
     */
    private static Workflow answerBesideFailingOnce(java.util.concurrent.atomic.AtomicInteger runs,
                                                    java.util.concurrent.atomic.AtomicInteger greets) {
        var greet = FunctionNodes.of("greet", Content.class, String.class, (ctx, in) -> {
            greets.incrementAndGet();
            return "hello " + in.text();
        });
        var quiet = FunctionNodes.of("quiet", Content.class, String.class, (ctx, in) -> {
            if (runs.getAndIncrement() == 0) {
                awaitStored(ctx, "greet");
                throw new IllegalArgumentException("quiet failed");
            }
            return null;
        });
        return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, greet), new Edge(Start.INSTANCE, quiet))
                .build();
    }

    /**
     * A resume by id refused on its first attempt stays refused on every
     * later attempt in the call: an enclosing workflow's retry does not get
     * it through.
     */
    @Test
    void a_resume_by_id_under_an_enclosing_retry_is_refused_on_every_attempt() {
        var runs = new java.util.concurrent.atomic.AtomicInteger[] {
                new java.util.concurrent.atomic.AtomicInteger(), new java.util.concurrent.atomic.AtomicInteger()};
        petri = PetriWorkflow.builder(greetThenFailing(runs, 3)).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var r = runner(retrying(petri), new InMemorySessionService());
        r.sessionService().createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        var turn = r.runAsync("u", "s", user("ada"), RunConfig.builder().build())
                .materialize().toList().timeout(10, TimeUnit.SECONDS).blockingGet();
        assertThat(turn.stream().anyMatch(n -> n.isOnError())).isTrue();
        assertThat(runs[1].get()).isEqualTo(3);
        String invocation = turn.stream().filter(n -> n.isOnNext()).map(n -> n.getValue().invocationId())
                .findFirst().orElseThrow();
        var resumed = r.runAsync("u", "s", invocation, null, RunConfig.builder().build(), null)
                .materialize().toList().timeout(10, TimeUnit.SECONDS).blockingGet();
        var error = resumed.stream().filter(n -> n.isOnError()).map(n -> n.getError()).findFirst().orElseThrow();
        assertThat(error).isInstanceOf(UnsupportedOperationException.class);
        assertThat(runs[1].get()).isEqualTo(3);  // no attempt reached the net
    }

    /** A root that runs {@code child} under run id x, and once more under x if that fails. */
    private static Node rerunning(Node child) {
        var cfg = com.google.adk.workflow.RunNodeConfig.builder().runId("x").useAsOutput(true).build();
        return new AdkSeamsTest.Probe("p", true, (ctx, in) -> ctx.runNode(child, in, cfg)
                .onErrorResumeNext(e -> ctx.runNode(child, in, cfg)).toFlowable());
    }

    /**
     * A known event difference (ADR 0014): on an enclosing workflow's retry,
     * a child node that finished with no output after sending an event runs
     * again, where natively it is replayed from that event (ADK runs the net's children as dynamic children). Its
     * body runs twice; the outputs match. Pinned so that it shows.
     */
    @Test
    void on_an_enclosing_retry_a_node_without_output_runs_again() {
        var nativeRuns = new java.util.concurrent.atomic.AtomicInteger[] {
                new java.util.concurrent.atomic.AtomicInteger(), new java.util.concurrent.atomic.AtomicInteger()};
        var petriRuns = new java.util.concurrent.atomic.AtomicInteger[] {
                new java.util.concurrent.atomic.AtomicInteger(), new java.util.concurrent.atomic.AtomicInteger()};
        var nativeTurns = run(retrying(sideThenFailingOnce(nativeRuns)), "ada");
        petri = PetriWorkflow.builder(sideThenFailingOnce(petriRuns)).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var petriTurns = run(retrying(petri), "ada");
        java.util.function.Function<List<Event>, Object> last = events ->
                traces(events).get(traces(events).size() - 1).output();
        assertThat(last.apply(petriTurns.get(0))).isEqualTo(last.apply(nativeTurns.get(0)));
        assertThat(nativeRuns[0].get()).isEqualTo(1);
        assertThat(petriRuns[0].get()).isEqualTo(2);
    }

    /**
     * A known event difference (ADR 0014): resuming by id a finished
     * invocation whose workflow left no output. ADK reruns a node root that
     * recorded no output; natively the workflow then replays its children and
     * writes nothing, while the net refuses, and ADK records the refusal as
     * an error event. Pinned so that it shows.
     */
    @Test
    void resuming_a_finished_turn_without_output_by_id_is_refused() {
        java.util.function.Supplier<Workflow> wf = () -> linear(greet(),
                FunctionNodes.of("quiet", String.class, String.class, (ctx, in) -> null));
        var nativeRun = resumedById(wf.get());
        assertThat(nativeRun.get(1)).isEmpty();
        petri = PetriWorkflow.builder(wf.get()).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var error = assertThrows(RuntimeException.class, () -> resumedById(petri));
        assertThat(error).isInstanceOf(UnsupportedOperationException.class);
    }

    /**
     * A failed turn that left events only at the workflow's own path (its
     * first node refused the input) is refused on a resume by id as well.
     */
    @Test
    void resuming_a_turn_with_events_only_at_the_workflows_path_is_refused() {
        var count = FunctionNodes.of("count", Integer.class, String.class, (ctx, in) -> "n" + in);
        petri = PetriWorkflow.builder(linear(count, shout())).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var r = runner(petri, new InMemorySessionService());
        r.sessionService().createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        var turn = r.runAsync("u", "s", user("ada"), RunConfig.builder().build())
                .materialize().toList().timeout(10, TimeUnit.SECONDS).blockingGet();
        var events = turn.stream().filter(n -> n.isOnNext()).map(n -> n.getValue()).toList();
        assertThat(traces(events).stream().map(Trace::path).distinct().toList()).containsExactly("wf@1");
        String invocation = events.get(0).invocationId();
        var error = assertThrows(RuntimeException.class, () -> r.runAsync("u", "s", invocation, null,
                RunConfig.builder().build(), null).toList().timeout(10, TimeUnit.SECONDS).blockingGet());
        assertThat(error).isInstanceOf(UnsupportedOperationException.class);
    }

    /** START -> child -> end, retried up to three times with no delay. */
    private static Workflow retrying(Node child) {
        var end = FunctionNodes.of("end", Object.class, String.class, (ctx, in) -> "end:" + in);
        return Workflow.builder().name("outer")
                .config(com.google.adk.workflow.NodeConfig.builder().retryConfig(
                        com.google.adk.workflow.RetryConfig.builder().maxAttempts(3)
                                .initialDelay(java.time.Duration.ZERO).maxDelay(java.time.Duration.ZERO)
                                .jitter(0).build()).build())
                .edges(new Edge(Start.INSTANCE, child), new Edge(child, end)).build();
    }

    /** START -> greet -> shout, where greet counts its runs and shout fails on its first. */
    private static Workflow greetThenFailingOnce(java.util.concurrent.atomic.AtomicInteger[] runs) {
        return greetThenFailing(runs, 1);
    }

    /** START -> greet -> shout, where greet counts its runs and shout fails on its first {@code n}. */
    private static Workflow greetThenFailing(java.util.concurrent.atomic.AtomicInteger[] runs, int n) {
        var greet = FunctionNodes.of("greet", Content.class, String.class, (ctx, in) -> {
            runs[0].incrementAndGet();
            return "hello " + in.text();
        });
        var shout = FunctionNodes.of("shout", String.class, String.class, (ctx, in) -> {
            if (runs[1].getAndIncrement() < n) {
                throw new IllegalArgumentException("shout failed");
            }
            return in.toUpperCase(java.util.Locale.ROOT);
        });
        return linear(greet, shout);
    }

    /** START -> side -> after: side sends a message and no output; after fails on its first run. */
    private static Workflow sideThenFailingOnce(java.util.concurrent.atomic.AtomicInteger[] runs) {
        var side = FunctionNodes.of("side", Content.class, String.class, (ctx, in) -> {
            runs[0].incrementAndGet();
            ctx.emit(Content.builder().role("model").parts(List.of(Part.fromText("progress"))).build());
            return null;
        });
        var after = FunctionNodes.of("after", Object.class, String.class, (ctx, in) -> {
            if (runs[1].getAndIncrement() == 0) {
                throw new IllegalArgumentException("after failed");
            }
            return "after";
        });
        return linear(side, after);
    }

    /** App-level resumability is refused before a runner starts, even with opt-in. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_resumable_app_is_refused(boolean optIn) {
        var builder = PetriWorkflow.builder(linear(greet(), shout()))
                .orchestratorExecutor(executor).executorFactory(health.factory());
        if (optIn) builder.interruptible("greet");
        petri = builder.build();
        var r = Runner.builder()
                .app(App.builder().name("app").rootNode(petri)
                        .resumabilityConfig(ResumabilityConfig.builder().resumable(true).build()).build())
                .sessionService(new InMemorySessionService())
                .build();
        r.sessionService().createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        var error = assertThrows(RuntimeException.class, () -> r.runAsync("u", "s", user("ada"),
                RunConfig.builder().build()).toList().timeout(10, TimeUnit.SECONDS).blockingGet());
        assertThat(error).isInstanceOf(UnsupportedOperationException.class);
        assertThat(petri.runner(new SessionKey("app", "u", "s"))).isEmpty();
    }
}
