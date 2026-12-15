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
        petri = PetriWorkflow.builder(linear(greet(), shout())).orchestratorExecutor(executor).build();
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

    @Test
    void one_net_serves_every_turn_of_a_session() {
        petri = PetriWorkflow.builder(linear(greet(), shout())).orchestratorExecutor(executor).build();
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
    private static Map<String, ?> restingMarking(PetriRunner runner) {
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
        petri = PetriWorkflow.builder(linear(greetFailingOnAda(), shout())).orchestratorExecutor(executor).build();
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
     * The one known event difference (ADR 0014): an input a node's port
     * rejects. ADK checks a child's input in its caller, before the child
     * runs, so the error event sits at the workflow's path, not the node's.
     * The error itself, and the turn's failure, match. Pinned so that an ADK
     * change to this seam shows.
     */
    @Test
    void a_rejected_input_fails_as_natively_with_the_error_at_the_workflows_path() {
        var count = FunctionNodes.of("greet", Integer.class, String.class, (ctx, in) -> "n" + in);
        var nativeTurn = outcomes(linear(count, shout()), "ada").get(0);
        petri = PetriWorkflow.builder(linear(count, shout())).orchestratorExecutor(executor).build();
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
        petri = PetriWorkflow.builder(linear(quiet, after)).orchestratorExecutor(executor).build();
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
        petri = PetriWorkflow.builder(linear(nullTolerantGreet(), shout())).orchestratorExecutor(executor).build();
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
                .orchestratorExecutor(executor).build();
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
     * A turn disposed in flight (a client gone) ends in the net by itself:
     * ADK cancels the node it was running, which interrupts the node's body,
     * the run hands its idle token back, and the turn ends empty. The
     * session's next turn then answers normally, and the net is back at rest.
     * The gate the first body waits on is never opened, so nothing but that
     * cancellation can end the first turn.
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
        petri = PetriWorkflow.builder(linear(greet, shout())).orchestratorExecutor(executor).build();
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

    /** A node that asks for input fails the turn: a compiled workflow cannot wait yet. */
    @Test
    void a_node_asking_for_input_fails_the_turn() {
        var asking = FunctionNodes.of("greet", Content.class, String.class,
                (ctx, in) -> FunctionNodes.requestInput("q1", "name?"));
        petri = PetriWorkflow.builder(linear(asking, shout())).orchestratorExecutor(executor).build();
        var error = assertThrows(RuntimeException.class, () -> run(petri, "ada"));
        assertThat(error).isInstanceOf(WorkflowCompiler.NotInterruptibleException.class);
    }

    /**
     * ADK resumes a node root on any app: answering the request of a failed
     * turn reruns the root with resume inputs. The net does not take part in
     * that protocol, so the rerun is refused before the net gets an input.
     */
    @Test
    void answering_an_input_request_is_refused() {
        var asking = FunctionNodes.of("greet", Content.class, String.class,
                (ctx, in) -> FunctionNodes.requestInput("q1", "name?"));
        petri = PetriWorkflow.builder(linear(asking, shout())).orchestratorExecutor(executor).build();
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

    /** A shout node that fails on its first run only. */
    private static FunctionNode<String, String> shoutFailingOnce() {
        var runs = new java.util.concurrent.atomic.AtomicInteger();
        return FunctionNodes.of("shout", String.class, String.class, (ctx, in) -> {
            if (runs.getAndIncrement() == 0) {
                throw new IllegalArgumentException("shout failed");
            }
            return in.toUpperCase(java.util.Locale.ROOT);
        });
    }

    /**
     * ADK 2.0 resumes a node root by invocation id on any app. Resuming a
     * failed turn reruns the net, ADK replays the node that had finished, and
     * the events match the native resume: only the failed node runs again.
     */
    @Test
    void resuming_a_failed_turn_by_id_matches_native() {
        var nativeRun = resumedById(linear(greet(), shoutFailingOnce()));
        petri = PetriWorkflow.builder(linear(greet(), shoutFailingOnce())).orchestratorExecutor(executor).build();
        var petriRun = resumedById(petri);
        assertThat(petriRun).isEqualTo(nativeRun);
        assertThat(nativeRun.get(1)).containsExactly(
                new Trace("wf", "wf@1/shout@1", List.of("wf@1/shout@1", "wf@1"), "HELLO ADA", null));
    }

    /**
     * The second known event difference (ADR 0014): resuming a finished turn
     * by id. Natively ADK finds the workflow done and writes nothing; for a
     * node root that is not a {@code Workflow} it writes the root's output
     * once more, at the workflow's path. ADK does not call the node, so no
     * seam of ours reaches it. Pinned so that an ADK change shows.
     */
    @Test
    void resuming_a_finished_turn_by_id_writes_one_more_output_event() {
        var nativeRun = resumedById(linear(greet(), shout()));
        petri = PetriWorkflow.builder(linear(greet(), shout())).orchestratorExecutor(executor).build();
        var petriRun = resumedById(petri);
        assertThat(petriRun.get(0)).isEqualTo(nativeRun.get(0));
        assertThat(nativeRun.get(1)).isEmpty();
        var extra = new Trace("wf", "wf@1", List.of("wf@1"), "HELLO ADA", null);
        assertThat(petriRun.get(1)).containsExactly(extra);
        var expected = new java.util.ArrayList<>(nativeRun.get(2));
        expected.add(extra);
        assertThat(petriRun.get(2)).containsExactlyElementsIn(expected).inOrder();
    }

    /** A resumable app is refused at the turn, before the net sees anything. */
    @Test
    void a_resumable_app_is_refused() {
        petri = PetriWorkflow.builder(linear(greet(), shout())).orchestratorExecutor(executor).build();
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
