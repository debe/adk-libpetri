package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.adk.agents.RunConfig;
import com.google.adk.apps.App;
import com.google.adk.events.Event;
import com.google.adk.runner.Runner;
import com.google.adk.sessions.InMemorySessionService;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.JoinNode;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.libpetri.adk.runner.SessionKey;

/**
 * A route-free DAG compiled into a net gives the native {@link Workflow}'s
 * events: fan-out, joins and {@code maxConcurrency}, with the same authors,
 * node paths, branches, {@code outputFor} chains, outputs and errors
 * (ADR 0014). Siblings run concurrently, natively too, so a turn's events are
 * compared as a multiset unless the workflow runs one node at a time.
 */
class PetriWorkflowDagParityTest {

    @RegisterExtension
    final NetHealth health = new NetHealth();

    private ExecutorService executor;
    private PetriWorkflow petri;
    private final List<CountDownLatch> gates = new java.util.concurrent.CopyOnWriteArrayList<>();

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
        executor.shutdown();
    }

    /** One event as the comparison sees it, its branch included. */
    record Trace(String author, String path, @Nullable String branch, List<String> outputFor,
                 @Nullable Object output, @Nullable String errorCode) {
        static Trace of(Event e) {
            var info = e.nodeInfo();
            return new Trace(e.author(), info.map(i -> i.path()).orElse(""), e.branch().orElse(null),
                    info.map(i -> List.copyOf(i.outputFor())).orElse(List.of()),
                    e.output().orElse(null), e.errorCode().map(Object::toString).orElse(null));
        }
    }

    /** One turn's events and its error, if it failed. */
    record Outcome(List<Trace> traces, @Nullable Throwable error, long millis) {}

    private static FunctionNode<Content, String> first(String name) {
        return FunctionNodes.of(name, Content.class, String.class, (ctx, in) -> name + ":" + in.text());
    }

    private static FunctionNode<String, String> then(String name) {
        return FunctionNodes.of(name, String.class, String.class, (ctx, in) -> name + "(" + in + ")");
    }

    /** A node over a join's map, reading it in key order. */
    private static FunctionNode<Map<String, Object>, String> over(String name) {
        return FunctionNodes.of(name, new TypeReference<Map<String, Object>>() {}, String.class,
                (ctx, in) -> name + new TreeMap<>(in).keySet() + new TreeMap<>(in).values().stream()
                        .map(v -> v instanceof Content ? "content" : String.valueOf(v)).toList());
    }

    private static Content user(String text) {
        return Content.builder().role("user").parts(List.of(Part.fromText(text))).build();
    }

    private static List<Outcome> outcomes(Node root, String... turns) {
        var runner = Runner.builder()
                .app(App.builder().name("app").rootNode(root).build())
                .sessionService(new InMemorySessionService())
                .build();
        runner.sessionService().createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        var out = new java.util.ArrayList<Outcome>();
        for (String turn : turns) {
            long start = System.nanoTime();
            var signals = runner.runAsync("u", "s", user(turn), RunConfig.builder().build())
                    .materialize().toList().timeout(20, TimeUnit.SECONDS).blockingGet();
            long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            var events = signals.stream().filter(n -> n.isOnNext()).map(n -> n.getValue()).toList();
            Throwable error = signals.stream().filter(n -> n.isOnError()).map(n -> n.getError())
                    .findFirst().orElse(null);
            out.add(new Outcome(events.stream().map(Trace::of).toList(), error, millis));
        }
        return out;
    }

    private List<Outcome> compiled(Workflow workflow, String... turns) {
        petri = PetriWorkflow.builder(workflow).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        return outcomes(petri, turns);
    }

    /** START -> (a, b) -> j -> t. */
    private static Workflow diamond(UnaryOperator<Workflow.Builder> tweak) {
        var a = first("a");
        var b = first("b");
        var j = JoinNode.create("j");
        var t = over("t");
        return tweak.apply(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                new Edge(Start.INSTANCE, b), new Edge(a, j), new Edge(b, j), new Edge(j, t))).build();
    }

    @Test
    void a_fan_out_into_a_join_matches_native_over_two_turns() {
        var nativeTurns = outcomes(diamond(b -> b), "ada", "bob");
        var petriTurns = compiled(diamond(b -> b), "ada", "bob");
        for (int t = 0; t < 2; t++) {
            assertThat(petriTurns.get(t).error()).isNull();
            assertThat(petriTurns.get(t).traces()).containsExactlyElementsIn(nativeTurns.get(t).traces());
        }
        // The native trace, spelled out once: each START successor on its own
        // sub-branch, the join on the workflow's branch, run ids back at 1 in turn two.
        assertThat(nativeTurns.get(1).traces()).containsExactly(
                new Trace("wf", "wf@1/a@1", "a@1", List.of("wf@1/a@1"), "a:bob", null),
                new Trace("wf", "wf@1/b@1", "b@1", List.of("wf@1/b@1"), "b:bob", null),
                new Trace("wf", "wf@1/j@1", null, List.of("wf@1/j@1"),
                        Map.of("a", "a:bob", "b", "b:bob"), null),
                new Trace("wf", "wf@1/t@1", null, List.of("wf@1/t@1", "wf@1"), "t[a, b][a:bob, b:bob]",
                        null));
        var marking = PetriWorkflowParityTest.restingMarking(
                petri.runner(new SessionKey("app", "u", "s")).orElseThrow());
        assertThat(marking.keySet()).containsExactly(
                "turnPermit", "wf/quiet", "wf/a/idle", "wf/b/idle", "wf/j/idle", "wf/t/idle");
    }

    /**
     * START -> (a, x); a -> (c, d); (c, d) -> j; (j, x) -> j2 -> t. The join
     * on a nested fan-out runs on its predecessors' common branch, {@code a@1}.
     */
    @Test
    void a_join_on_a_nested_fan_out_runs_on_the_common_branch() {
        java.util.function.Supplier<Workflow> wf = () -> {
            var a = first("a");
            var x = first("x");
            var c = then("c");
            var d = then("d");
            var j = JoinNode.create("j");
            var j2 = JoinNode.create("j2");
            var t = over("t");
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                    new Edge(Start.INSTANCE, x), new Edge(a, c), new Edge(a, d), new Edge(c, j),
                    new Edge(d, j), new Edge(j, j2), new Edge(x, j2), new Edge(j2, t)).build();
        };
        var nativeTurn = outcomes(wf.get(), "ada").get(0);
        var petriTurn = compiled(wf.get(), "ada").get(0);
        assertThat(petriTurn.error()).isNull();
        assertThat(petriTurn.traces()).containsExactlyElementsIn(nativeTurn.traces());
        assertThat(nativeTurn.traces().stream().filter(t -> t.path().equals("wf@1/c@1")).findFirst()
                .orElseThrow().branch()).isEqualTo("a@1.c@1");
        assertThat(nativeTurn.traces().stream().filter(t -> t.path().equals("wf@1/j@1")).findFirst()
                .orElseThrow().branch()).isEqualTo("a@1");
    }

    /** START -> (a, j); a -> j; j -> t: the join's {@code __START__} arrival is the turn's input. */
    @Test
    void a_join_with_an_arrival_from_start_matches_native() {
        java.util.function.Supplier<Workflow> wf = () -> {
            var a = first("a");
            var j = JoinNode.create("j");
            var t = over("t");
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                    new Edge(Start.INSTANCE, j), new Edge(a, j), new Edge(j, t)).build();
        };
        var nativeTurn = outcomes(wf.get(), "ada").get(0);
        var petriTurn = compiled(wf.get(), "ada").get(0);
        assertThat(petriTurn.error()).isNull();
        assertThat(petriTurn.traces()).containsExactlyElementsIn(nativeTurn.traces());
        assertThat(nativeTurn.traces().get(nativeTurn.traces().size() - 1).output())
                .isEqualTo("t[__START__, a][content, a:ada]");
    }

    /**
     * START -> a; a -> (z, j); z -> j; j -> t, with z's edge into j listed
     * first. A node fanning out to a function node and a join puts both on
     * sub-branches (joins count), and the join's map follows its incoming
     * edges' order, not the names'.
     */
    @Test
    void a_fan_out_to_a_node_and_a_join_matches_native_branches_and_key_order() {
        java.util.function.Supplier<Workflow> wf = () -> {
            var a = first("a");
            var z = then("z");
            var j = JoinNode.create("j");
            var t = FunctionNodes.of("t", Object.class, String.class, (ctx, in) -> "t");
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(a, z),
                    new Edge(z, j), new Edge(a, j), new Edge(j, t)).build();
        };
        var nativeTurn = outcomes(wf.get(), "ada").get(0);
        var petriTurn = compiled(wf.get(), "ada").get(0);
        assertThat(petriTurn.error()).isNull();
        assertThat(petriTurn.traces()).containsExactlyElementsIn(nativeTurn.traces());
        assertThat(trace(nativeTurn, "wf@1/z@1").branch()).isEqualTo("z@1");
        assertThat(joinKeys(nativeTurn, "wf@1/j@1")).containsExactly("z", "a").inOrder();
        assertThat(joinKeys(petriTurn, "wf@1/j@1")).containsExactly("z", "a").inOrder();
    }

    private static Trace trace(Outcome turn, String path) {
        return turn.traces().stream().filter(t -> t.path().equals(path)).findFirst().orElseThrow();
    }

    private static List<Object> joinKeys(Outcome turn, String path) {
        return List.copyOf(((Map<?, ?>) java.util.Objects.requireNonNull(trace(turn, path).output())).keySet());
    }

    /**
     * {@code maxConcurrency(2)}: two runs at once, never three. Each node
     * waits (up to 5 s) until two have overlapped, so a cap that regressed to
     * one fails here rather than passing slowly.
     */
    @Test
    void max_concurrency_two_runs_two_nodes_at_once() {
        var nativeProbe = new AtomicInteger[] {new AtomicInteger(), new AtomicInteger()};
        var petriProbe = new AtomicInteger[] {new AtomicInteger(), new AtomicInteger()};
        var nativeTurn = outcomes(fanOfThree(nativeProbe, 2), "ada").get(0);
        var petriTurn = compiled(fanOfThree(petriProbe, 2), "ada").get(0);
        assertThat(petriTurn.error()).isNull();
        assertThat(nativeProbe[1].get()).isEqualTo(2);
        assertThat(petriProbe[1].get()).isEqualTo(2);
        assertThat(petriTurn.traces()).containsExactlyElementsIn(nativeTurn.traces());
    }

    @Test
    void a_ready_join_and_a_failing_sibling_compete_in_edge_order_for_the_only_permit() {
        for (boolean joinFirst : List.of(true, false)) {
            var work = first("work");
            var join = new Edge(work, JoinNode.create("join"));
            var fail = new Edge(work, FunctionNodes.of("fail", Object.class, String.class, (ctx, in) -> {
                throw new IllegalArgumentException("sibling failed");
            }));
            var start = new Edge(Start.INSTANCE, work);
            Edge first = joinFirst ? join : fail;
            Edge second = joinFirst ? fail : join;
            assertSiblingOrder(joinFirst, List.of(start, first, second));
            // The extra edge is another trigger, not a prerequisite of fail's first run.
            assertSiblingOrder(joinFirst, List.of(start, first, second, new Edge(join.to(), fail.to())));
        }
    }

    private void assertSiblingOrder(boolean joinFirst, List<Edge> edges) {
        var wf = Workflow.builder().name("wf").maxConcurrency(1).edges(edges).build();
        var nativeTurn = outcomes(wf, "ada").getFirst();
        assertThat(nativeTurn.error()).hasMessageThat().isEqualTo("sibling failed");
        assertThat(nativeTurn.traces().stream().anyMatch(t -> t.path().equals("wf@1/join@1"))).isEqualTo(joinFirst);
        // Once without a budget and once with each edge budgeted in turn.
        for (int i = 0; i <= edges.size(); i++) {
            var builder = PetriWorkflow.builder(wf).orchestratorExecutor(executor).executorFactory(health.factory());
            if (i < edges.size()) {
                Edge edge = edges.get(i);
                builder.backEdgeBudget(edge.from().name(), edge.to().name(), 1);
            }
            try (var node = builder.build()) {
                var actual = outcomes(node, "ada").getFirst();
                assertThat(actual.error()).isInstanceOf(nativeTurn.error().getClass());
                assertThat(actual.traces()).containsExactlyElementsIn(nativeTurn.traces()).inOrder();
            }
        }
    }

    /** {@code maxConcurrency(1)}: one node at a time, natively in queue order. */
    @Test
    void max_concurrency_one_runs_one_node_at_a_time_in_the_native_order() {
        var nativeProbe = new AtomicInteger[] {new AtomicInteger(), new AtomicInteger()};
        var petriProbe = new AtomicInteger[] {new AtomicInteger(), new AtomicInteger()};
        var nativeTurn = outcomes(fanOfThree(nativeProbe, 1), "ada").get(0);
        var petriTurn = compiled(fanOfThree(petriProbe, 1), "ada").get(0);
        assertThat(petriTurn.error()).isNull();
        assertThat(nativeProbe[1].get()).isEqualTo(1);
        assertThat(petriProbe[1].get()).isEqualTo(1);
        assertThat(petriTurn.traces()).containsExactlyElementsIn(nativeTurn.traces()).inOrder();
    }

    /**
     * START -> (a, b, c) -> j -> t, capped at {@code cap} runs; probe = {in
     * flight, most in flight}. A node waits until {@code cap} runs have
     * overlapped, or 5 s, and then 100 ms more, so a run past the cap overlaps.
     */
    private static Workflow fanOfThree(AtomicInteger[] probe, int cap) {
        java.util.function.Function<String, FunctionNode<Content, String>> slow = name ->
                FunctionNodes.of(name, Content.class, String.class, (ctx, in) -> {
                    int now = probe[0].incrementAndGet();
                    probe[1].accumulateAndGet(now, Math::max);
                    try {
                        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                        while (probe[1].get() < cap && System.nanoTime() < until) {
                            Thread.sleep(1);
                        }
                        Thread.sleep(100);  // long enough for a run past the cap to overlap
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        probe[0].decrementAndGet();
                    }
                    return name + ":" + in.text();
                });
        var a = slow.apply("a");
        var b = slow.apply("b");
        var c = slow.apply("c");
        var j = JoinNode.create("j");
        var t = over("t");
        return Workflow.builder().name("wf").maxConcurrency(cap).edges(new Edge(Start.INSTANCE, a),
                new Edge(Start.INSTANCE, b), new Edge(Start.INSTANCE, c), new Edge(a, j),
                new Edge(b, j), new Edge(c, j), new Edge(j, t)).build();
    }

    /**
     * A node that fails while its sibling blocks: ADK cancels the sibling and
     * fails the turn at once, and so does the net. The sibling's body is
     * interrupted and writes no event; the next turn answers.
     */
    @Test
    void a_failure_cancels_the_running_sibling_as_natively() throws InterruptedException {
        var nativeSide = new FailingFan();
        var petriSide = new FailingFan();
        var nativeTurns = outcomes(nativeSide.workflow(), "ada", "bob");
        var petriTurns = compiled(petriSide.workflow(), "ada", "bob");

        assertThat(nativeTurns.get(0).error()).isNotNull();
        assertThat(petriTurns.get(0).error()).isNotNull();
        assertThat(petriTurns.get(0).error().getClass()).isEqualTo(nativeTurns.get(0).error().getClass());
        assertThat(petriTurns.get(0).error()).hasMessageThat()
                .isEqualTo(nativeTurns.get(0).error().getMessage());
        assertThat(petriTurns.get(0).traces()).containsExactlyElementsIn(nativeTurns.get(0).traces());
        // Neither waited for the blocked sibling's 15 s.
        assertThat(nativeTurns.get(0).millis()).isLessThan(10_000);
        assertThat(petriTurns.get(0).millis()).isLessThan(10_000);
        assertThat(nativeSide.interrupted.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(petriSide.interrupted.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(petriTurns.get(1).error()).isNull();
        assertThat(petriTurns.get(1).traces()).containsExactlyElementsIn(nativeTurns.get(1).traces());
        var marking = PetriWorkflowParityTest.restingMarking(
                petri.runner(new SessionKey("app", "u", "s")).orElseThrow());
        assertThat(marking.keySet()).containsExactly(
                "turnPermit", "wf/quiet", "wf/a/idle", "wf/b/idle", "wf/j/idle", "wf/t/idle");
    }

    /** START -> (a, b) -> j -> t, where on "ada" a fails once b runs, and b blocks until cancelled. */
    private final class FailingFan {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch interrupted = new CountDownLatch(1);
        private final CountDownLatch never = new CountDownLatch(1);

        Workflow workflow() {
            gates.add(never);
            var a = FunctionNodes.of("a", Content.class, String.class, (ctx, in) -> {
                if (in.text().equals("ada")) {
                    started.await(10, TimeUnit.SECONDS);
                    throw new IllegalArgumentException("no " + in.text());
                }
                return "a:" + in.text();
            });
            var b = FunctionNodes.of("b", Content.class, String.class, (ctx, in) -> {
                if (in.text().equals("ada")) {
                    started.countDown();
                    try {
                        never.await(15, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        interrupted.countDown();
                        throw e;
                    }
                }
                return "b:" + in.text();
            });
            var j = JoinNode.create("j");
            var t = over("t");
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                    new Edge(Start.INSTANCE, b), new Edge(a, j), new Edge(b, j), new Edge(j, t)).build();
        }
    }
}
