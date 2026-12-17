package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;

import com.google.adk.agents.RunConfig;
import com.google.adk.apps.App;
import com.google.adk.events.Event;
import com.google.adk.events.EventActions;
import com.google.adk.runner.Runner;
import com.google.adk.sessions.InMemorySessionService;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.JoinNode;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.Route;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import com.google.adk.workflow.WorkflowConfigurationException;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.libpetri.adk.runner.SessionKey;

/**
 * Routed edges, several terminals and cycles compiled into a net give the
 * native {@link Workflow}'s events (ADR 0014): the edges a selection fires
 * ({@code Graph.nodesTriggeredBy}), the run ids of re-runs, the outputs of
 * terminal runs and ADK's error for two terminal outputs. Each test builds
 * the workflow twice from a supplier, so a node's own counters start fresh
 * on each side. Concurrent siblings run in either order on both sides, so a
 * turn's events compare as a multiset unless the run is sequential.
 */
class PetriWorkflowRouteParityTest {

    @RegisterExtension
    final NetHealth health = new NetHealth();

    private ExecutorService executor;
    private PetriWorkflow petri;

    @BeforeEach
    void setUp() {
        executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    @AfterEach
    void tearDown() {
        if (petri != null) {
            petri.close();
        }
        executor.shutdown();
    }

    /** One event as the comparison sees it, its route included. */
    record Trace(String path, @Nullable String branch, List<String> outputFor, @Nullable Object output,
                 @Nullable Object route, @Nullable String errorCode) {
        static Trace of(Event e) {
            var info = e.nodeInfo();
            return new Trace(info.map(i -> i.path()).orElse(""), e.branch().orElse(null),
                    info.map(i -> List.copyOf(i.outputFor())).orElse(List.of()),
                    e.output().orElse(null), e.actions().route().orElse(null),
                    e.errorCode().map(Object::toString).orElse(null));
        }
    }

    /** One turn's events and its error, if it failed. */
    record Outcome(List<Trace> traces, @Nullable Throwable error) {
        List<String> paths() {
            return traces.stream().map(Trace::path).toList();
        }
    }

    static Content user(String text) {
        return Content.builder().role("user").parts(List.of(Part.fromText(text))).build();
    }

    static String text(Object in) {
        return in instanceof Content c ? c.text() : String.valueOf(in);
    }

    static FunctionNode<Object, String> fn(String name) {
        return FunctionNodes.of(name, Object.class, String.class, (ctx, in) -> name + "(" + text(in) + ")");
    }

    /** A node that selects the routes {@code pick} gives for its input and outputs its name. */
    static FunctionNode<Object, String> router(String name, Function<String, List<Route>> pick) {
        return FunctionNodes.of(name, Object.class, String.class, (ctx, in) -> {
            List<Route> routes = pick.apply(text(in));
            if (routes != null) {
                ctx.routes(routes);
            }
            return name + "!";
        });
    }

    /** Selects the routes named by the input's characters: "xy" selects x and y. */
    static List<Route> byLetters(String in) {
        return in.chars().mapToObj(c -> (Route) new Route.Tag(String.valueOf((char) c))).toList();
    }

    static Route tag(String s) {
        return new Route.Tag(s);
    }

    static List<Outcome> outcomes(Node root, String... turns) {
        var runner = Runner.builder()
                .app(App.builder().name("app").rootNode(root).build())
                .sessionService(new InMemorySessionService())
                .build();
        runner.sessionService().createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        var out = new ArrayList<Outcome>();
        for (String turn : turns) {
            var signals = runner.runAsync("u", "s", user(turn), RunConfig.builder().build())
                    .materialize().toList().timeout(20, TimeUnit.SECONDS).blockingGet();
            var events = signals.stream().filter(n -> n.isOnNext()).map(n -> n.getValue()).toList();
            Throwable error = signals.stream().filter(n -> n.isOnError()).map(n -> n.getError())
                    .findFirst().orElse(null);
            out.add(new Outcome(events.stream().map(Trace::of).toList(), error));
        }
        return out;
    }

    private List<Outcome> compiled(PetriWorkflow workflow, String... turns) {
        petri = workflow;
        return outcomes(petri, turns);
    }

    private List<Outcome> compiled(Workflow workflow, String... turns) {
        return compiled(PetriWorkflow.builder(workflow).orchestratorExecutor(executor).executorFactory(health.factory()).build(), turns);
    }

    /** Each turn's events as a multiset, and each error by type and message. */
    static void assertSameTurns(List<Outcome> petriTurns, List<Outcome> nativeTurns) {
        assertThat(petriTurns).hasSize(nativeTurns.size());
        for (int t = 0; t < nativeTurns.size(); t++) {
            Outcome n = nativeTurns.get(t);
            Outcome p = petriTurns.get(t);
            assertThat(p.traces()).containsExactlyElementsIn(n.traces());
            if (n.error() == null) {
                assertThat(p.error()).isNull();
            } else {
                assertThat(p.error()).isNotNull();
                assertThat(p.error().getClass()).isEqualTo(n.error().getClass());
                assertThat(p.error()).hasMessageThat().isEqualTo(n.error().getMessage());
            }
        }
    }

    private Map<String, ?> restingMarking() {
        return PetriWorkflowParityTest.restingMarking(petri.runner(new SessionKey("app", "u", "s")).orElseThrow());
    }

    // -- routes ---------------------------------------------------------------

    /** START -> r; r -x-> p, r -y-> q, r -DEFAULT-> d: three terminals. */
    private static Workflow router3() {
        var r = router("r", PetriWorkflowRouteParityTest::byLetters);
        return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, r), new Edge(r, fn("p"), tag("x")),
                new Edge(r, fn("q"), tag("y")), new Edge(r, fn("d"), Route.Default.INSTANCE)).build();
    }

    /**
     * Each route, DEFAULT for an unknown route and for none, and a selection
     * of two routes, which fans out to two terminals: ADK fails that turn
     * with its own error, after both ran, and the next turn answers.
     */
    @Test
    void a_router_follows_each_selection_as_natively() {
        String[] turns = {"x", "y", "z", "", "xy", "x"};
        var nativeTurns = outcomes(router3(), turns);
        var petriTurns = compiled(router3(), turns);
        assertSameTurns(petriTurns, nativeTurns);
        assertThat(nativeTurns.get(0).paths()).containsExactly("wf@1/r@1", "wf@1/r@1", "wf@1/p@1");
        assertThat(nativeTurns.get(2).paths()).contains("wf@1/d@1");
        assertThat(nativeTurns.get(3).paths()).contains("wf@1/d@1");
        assertThat(nativeTurns.get(4).error()).isInstanceOf(WorkflowConfigurationException.class);
        assertThat(petriTurns.get(4).error()).hasMessageThat().isEqualTo("Workflow 'wf': multiple "
                + "terminal nodes produced output (2). A workflow must have at most one terminal output.");
        // Both terminals of the fan-out ran on their own sub-branches.
        assertThat(petriTurns.get(4).traces().stream().map(Trace::branch).toList())
                .containsAtLeast("p@1", "q@1");
        assertThat(restingMarking().keySet()).containsExactly("turnPermit", "wf/quiet",
                "wf/r/idle", "wf/p/idle", "wf/q/idle", "wf/d/idle");
    }

    /** Three terminals with an output: the count in ADK's message is three. */
    @Test
    void three_terminal_outputs_fail_the_turn_with_a_count_of_three() {
        Supplier<Workflow> wf = () -> {
            var r = router("r", PetriWorkflowRouteParityTest::byLetters);
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, r),
                    new Edge(r, fn("p"), tag("x")), new Edge(r, fn("q"), tag("y")),
                    new Edge(r, fn("s"), tag("z"))).build();
        };
        var nativeTurns = outcomes(wf.get(), "xyz", "xz");
        var petriTurns = compiled(wf.get(), "xyz", "xz");
        assertSameTurns(petriTurns, nativeTurns);
        assertThat(petriTurns.get(0).error()).hasMessageThat().contains("(3)");
        assertThat(petriTurns.get(1).error()).hasMessageThat().contains("(2)");
    }

    /**
     * A selection that fires no edge ends its branch, natively with a
     * warning: the turn ends with no output and no error, and the next turn
     * routes again.
     */
    @Test
    void a_selection_that_fires_no_edge_ends_the_turn_with_no_output() {
        Supplier<Workflow> wf = () -> {
            var r = router("r", PetriWorkflowRouteParityTest::byLetters);
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, r),
                    new Edge(r, fn("p"), tag("x"))).build();
        };
        var nativeTurns = outcomes(wf.get(), "y", "x", "");
        var petriTurns = compiled(wf.get(), "y", "x", "");
        assertSameTurns(petriTurns, nativeTurns);
        assertThat(nativeTurns.get(0).paths()).containsExactly("wf@1/r@1", "wf@1/r@1");
        assertThat(restingMarking().keySet()).containsExactly(
                "turnPermit", "wf/quiet", "wf/r/idle", "wf/p/idle");
    }

    /**
     * A terminal that answers, then another that ends with no output: the
     * first answer stays the workflow's output, at the root and as a child
     * node whose successor takes it.
     */
    @Test
    void a_terminal_with_no_output_after_one_that_answered_keeps_the_answer() {
        Supplier<Workflow> wf = () -> {
            var a = fn("a");
            var b = fn("b");
            var silent = FunctionNodes.of("t2", Object.class, String.class, (ctx, in) -> null);
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(a, fn("t1")),
                    new Edge(a, b), new Edge(b, silent)).build();
        };
        var nativeTurns = outcomes(wf.get(), "x", "y");
        var petriTurns = compiled(wf.get(), "x", "y");
        assertSameTurns(petriTurns, nativeTurns);
        assertThat(nativeTurns.get(0).traces().stream().map(Trace::output).toList()).contains("t1(a(x))");

        Function<Node, Workflow> outer = inner -> Workflow.builder().name("outer")
                .edges(new Edge(Start.INSTANCE, inner), new Edge(inner, fn("next"))).build();
        var nativeNested = outcomes(outer.apply(wf.get()), "x");
        petri = PetriWorkflow.builder(wf.get()).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        var petriNested = outcomes(outer.apply(petri), "x");
        assertSameTurns(petriNested, nativeNested);
        assertThat(nativeNested.get(0).traces().stream().map(Trace::output).toList())
                .contains("next(t1(a(x)))");
    }

    /** An unconditional edge beside routed ones fires whatever the selection (P3). */
    @Test
    void an_unconditional_edge_fires_beside_any_selection() {
        Supplier<Workflow> wf = () -> {
            var r = router("r", PetriWorkflowRouteParityTest::byLetters);
            var u = fn("u");
            var p = fn("p");
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, r),
                    new Edge(r, u), new Edge(r, p, tag("x")), new Edge(u, fn("t"))).build();
        };
        var nativeTurns = outcomes(wf.get(), "x", "zzz");
        var petriTurns = compiled(wf.get(), "x", "zzz");
        assertSameTurns(petriTurns, nativeTurns);
        assertThat(nativeTurns.get(1).paths()).contains("wf@1/t@1");
    }

    /** A fallback is queued last, even if it is declared first and fails the turn. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_default_edge_waits_for_the_unconditional_sibling_under_a_cap(boolean siblingAlsoTriggersFail) {
        var work = fn("work");
        var sibling = fn("sibling");
        var fail = FunctionNodes.of("fail", Object.class, String.class, (ctx, in) -> {
            throw new IllegalArgumentException("fallback failed");
        });
        var edges = new ArrayList<>(List.of(new Edge(Start.INSTANCE, work),
                new Edge(work, fail, Route.Default.INSTANCE), new Edge(work, sibling)));
        if (siblingAlsoTriggersFail) edges.add(new Edge(sibling, fail));
        var wf = Workflow.builder().name("wf").maxConcurrency(1).edges(edges).build();
        var nativeTurn = outcomes(wf, "x").getFirst();
        var actual = compiled(wf, "x").getFirst();
        assertThat(nativeTurn.paths()).contains("wf@1/sibling@1");
        assertThat(nativeTurn.error()).hasMessageThat().isEqualTo("fallback failed");
        assertThat(actual.error()).isInstanceOf(nativeTurn.error().getClass());
        assertThat(actual.traces()).containsExactlyElementsIn(nativeTurn.traces()).inOrder();
    }

    /** A route with no output (P11), and a returned Event carrying an output and a route (P10). */
    @Test
    void a_route_with_no_output_and_a_routed_event_match_native() {
        Supplier<Workflow> wf = () -> {
            var r = FunctionNodes.of("r", Object.class, Object.class, (ctx, in) -> {
                if (text(in).equals("event")) {
                    return Event.builder().output("v")
                            .actions(EventActions.builder().route(List.of(tag("x"))).build()).build();
                }
                ctx.routes(List.of(tag("x")));
                return null;
            });
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, r),
                    new Edge(r, fn("p"), tag("x"))).build();
        };
        var nativeTurns = outcomes(wf.get(), "none", "event");
        var petriTurns = compiled(wf.get(), "none", "event");
        assertSameTurns(petriTurns, nativeTurns);
        assertThat(nativeTurns.get(0).traces().stream().map(Trace::output).toList()).contains("p(null)");
        assertThat(nativeTurns.get(1).traces().stream().map(Trace::output).toList()).contains("p(v)");
    }

    /**
     * Flag and number routes, DEFAULT suppressed by a match, and a later
     * {@code ctx.routes} replacing an earlier one (P12).
     */
    @Test
    void flag_and_number_routes_and_a_replaced_selection_match_native() {
        Supplier<Workflow> wf = () -> {
            var r = FunctionNodes.of("r", Object.class, String.class, (ctx, in) -> {
                ctx.routes(List.of(new Route.Num(9)));
                ctx.routes(text(in).equals("flag") ? List.of(new Route.Flag(true)) : List.of(new Route.Num(3)));
                return "r";
            });
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, r),
                    new Edge(r, fn("pf"), new Route.Flag(true)), new Edge(r, fn("pn"), new Route.Num(3)),
                    new Edge(r, fn("p9"), new Route.Num(9)), new Edge(r, fn("pd"), Route.Default.INSTANCE))
                    .build();
        };
        var nativeTurns = outcomes(wf.get(), "flag", "num");
        var petriTurns = compiled(wf.get(), "flag", "num");
        assertSameTurns(petriTurns, nativeTurns);
        assertThat(nativeTurns.get(0).paths()).contains("wf@1/pf@1");
        assertThat(nativeTurns.get(1).paths()).contains("wf@1/pn@1");
    }

    // -- a node that runs more than once --------------------------------------

    /**
     * Two edges from r into p, on routes x and y: selecting both runs p twice,
     * serially, and p's latest output is the workflow's (each run clears
     * ADK's output delegation before it claims it, and the net writes the
     * turn's output).
     */
    @Test
    void two_matched_edges_into_one_terminal_run_it_twice() {
        Supplier<Workflow> wf = () -> {
            var r = router("r", PetriWorkflowRouteParityTest::byLetters);
            var count = new AtomicInteger();
            var p = FunctionNodes.of("p", Object.class, String.class,
                    (ctx, in) -> "p" + count.incrementAndGet());
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, r),
                    new Edge(r, p, tag("x")), new Edge(r, p, tag("y"))).build();
        };
        var nativeTurns = outcomes(wf.get(), "xy", "x");
        var petriTurns = compiled(wf.get(), "xy", "x");
        assertSameTurns(petriTurns, nativeTurns);
        assertThat(nativeTurns.get(0).paths()).containsAtLeast("wf@1/p@1", "wf@1/p@2");
        assertThat(petriTurns.get(0).traces()).contains(
                new Trace("wf@1/p@2", "p@2", List.of("wf@1/p@2", "wf@1"), "p2", null, null));
    }

    /** Fan-in to a node that is not a join: c runs once per arrival. */
    @Test
    void fan_in_to_a_function_node_runs_it_once_per_arrival() {
        Supplier<Workflow> wf = () -> {
            var a = fn("a");
            var b = fn("b");
            var c = fn("c");
            return Workflow.builder().name("wf").maxConcurrency(1).edges(new Edge(Start.INSTANCE, a),
                    new Edge(Start.INSTANCE, b), new Edge(a, c), new Edge(b, c)).build();
        };
        var nativeTurns = outcomes(wf.get(), "ada", "bob");
        var petriTurns = compiled(wf.get(), "ada", "bob");
        assertSameTurns(petriTurns, nativeTurns);
        assertThat(nativeTurns.get(0).paths()).containsAtLeast("wf@1/c@1", "wf@1/c@2");
    }

    /** A join predecessor and an unrelated sibling compete for the only START permit. */
    @Test
    void a_capped_join_does_not_delay_its_start_predecessor_behind_a_bypass() {
        Function<List<String>, Workflow> workflow = starts -> {
            Function<String, FunctionNode<Object, String>> start = name ->
                    FunctionNodes.of(name, Object.class, String.class, (ctx, in) -> {
                        starts.add(name);
                        return name.equals("b") ? null : name + "(" + text(in) + ")";
                    });
            var a = start.apply("a");
            var b = start.apply("b");
            var c = start.apply("c");
            var j = JoinNode.create("j");
            return Workflow.builder().name("wf").maxConcurrency(1).edges(new Edge(Start.INSTANCE, a),
                    new Edge(Start.INSTANCE, b), new Edge(Start.INSTANCE, c), new Edge(a, j), new Edge(c, j),
                    new Edge(j, fn("t"))).build();
        };
        var nativeStarts = new CopyOnWriteArrayList<String>();
        var petriStarts = new CopyOnWriteArrayList<String>();
        var nativeTurns = outcomes(workflow.apply(nativeStarts), "x");
        var petriTurns = compiled(workflow.apply(petriStarts), "x");
        assertSameTurns(petriTurns, nativeTurns);
        assertThat(nativeTurns.getFirst().error()).isNull();
        assertThat(nativeTurns.getFirst().traces().stream().filter(t -> t.path().equals("wf@1/j@1"))
                .map(Trace::output).toList()).containsExactly(Map.of("a", "a(x)", "c", "c(x)"));
        assertThat(nativeStarts).containsExactly("a", "b", "c");
        assertThat(petriStarts).containsExactly("a", "b", "c");
        assertThat(nativeStarts.getFirst()).isEqualTo("a");
        assertThat(petriStarts.getFirst()).isEqualTo(nativeStarts.getFirst());
    }

    // -- cycles ---------------------------------------------------------------

    /** a -> b; b routes "again" back to a twice, then "done" to t (P1). */
    private static Workflow loop(int agains) {
        var n = new AtomicInteger();
        var a = fn("a");
        var b = router("b", in -> List.of(tag(n.incrementAndGet() <= agains ? "again" : "done")));
        return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(a, b),
                new Edge(b, a, tag("again")), new Edge(b, fn("t"), tag("done"))).build();
    }

    @Test
    void an_unbudgeted_loop_that_exits_matches_native() {
        var nativeTurns = outcomes(loop(2), "x");
        var compiledLoop = PetriWorkflow.builder(loop(2)).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        assertThat(compiledLoop.compiled().unbudgetedCycles()).containsExactly(List.of("a", "b", "a"));
        var petriTurns = compiled(compiledLoop, "x");
        // A loop runs one node at a time: the order is the native order.
        assertThat(petriTurns.get(0).traces()).containsExactlyElementsIn(nativeTurns.get(0).traces()).inOrder();
        assertThat(petriTurns.get(0).error()).isNull();
        assertThat(nativeTurns.get(0).paths().stream().distinct().toList()).containsExactly(
                "wf@1/a@1", "wf@1/b@1", "wf@1/a@2", "wf@1/b@2", "wf@1/a@3", "wf@1/b@3", "wf@1/t@1").inOrder();
    }

    @Test
    void a_budgeted_loop_within_its_budget_matches_native_over_two_turns() {
        var nativeTurns = outcomes(loop(2), "x", "y");
        var compiledLoop = PetriWorkflow.builder(loop(2)).backEdgeBudget("b", "a", 2)
                .orchestratorExecutor(executor).executorFactory(health.factory()).build();
        assertThat(compiledLoop.compiled().unbudgetedCycles()).isEmpty();
        var petriTurns = compiled(compiledLoop, "x", "y");
        // Turn two: the counter is past 2, so b says "done" at once.
        for (int t = 0; t < 2; t++) {
            assertThat(petriTurns.get(t).traces()).containsExactlyElementsIn(nativeTurns.get(t).traces()).inOrder();
            assertThat(petriTurns.get(t).error()).isNull();
        }
        // t follows a node on the loop, so it may run more than once (through wf/t/newOutput); no claim token
        // rests. Turn two used no traversal: both refunded credits remain available.
        var marking = restingMarking();
        assertThat(marking.keySet()).containsExactly(
                "turnPermit", "wf/quiet", "wf/a/idle", "wf/b/idle", "wf/t/idle", "wf/budget/b->a");
        assertThat((List<?>) marking.get("wf/budget/b->a")).hasSize(2);
    }

    /**
     * One more traversal than the budget fails the turn with the typed error
     * and Python's text, at the workflow's own path; the next turn starts
     * with the budget whole again.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void a_loop_past_its_budget_fails_the_turn_and_the_next_turn_is_budgeted_afresh(int budget) {
        var runs = new AtomicInteger();
        var a = fn("a");
        // Turn one asks for one extra traversal; turn two uses the full refund and exits.
        var b = FunctionNodes.of("b", Object.class, String.class, (ctx, in) -> {
            ctx.routes(List.of(tag(runs.getAndIncrement() <= 2 * budget ? "again" : "done")));
            return "b!";
        });
        var wf = Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(a, b),
                new Edge(b, a, tag("again")), new Edge(b, fn("t"), tag("done"))).build();
        var petriTurns = compiled(PetriWorkflow.builder(wf).backEdgeBudget("b", "a", budget)
                .orchestratorExecutor(executor).executorFactory(health.factory()).build(), "x", "y");
        Outcome failed = petriTurns.get(0);
        assertThat(failed.error()).isInstanceOf(LoopBudgetExhaustedException.class);
        assertThat(failed.error()).hasMessageThat().isEqualTo("back edge b->a exhausted its budget of " + budget);
        var exhausted = (LoopBudgetExhaustedException) failed.error();
        assertThat(List.of(exhausted.from(), exhausted.to(), exhausted.budget())).containsExactly("b", "a", budget);
        var paths = new ArrayList<String>();
        for (int run = 1; run <= budget + 1; run++) {
            paths.add("wf@1/a@" + run);
            paths.add("wf@1/b@" + run);
        }
        paths.add("wf@1");
        assertThat(failed.paths().stream().distinct().toList()).containsExactlyElementsIn(paths).inOrder();
        assertThat(failed.traces().getLast().errorCode()).isNotNull();
        paths.set(paths.size() - 1, "wf@1/t@1");
        assertThat(petriTurns.get(1).error()).isNull();
        assertThat(petriTurns.get(1).paths().stream().distinct().toList()).containsExactlyElementsIn(paths).inOrder();
        // Nothing is refunded while the workflow rests without a new input.
        var marking = restingMarking();
        assertThat(marking.keySet()).containsExactly(
                "turnPermit", "wf/quiet", "wf/a/idle", "wf/b/idle", "wf/t/idle", "wf/spent/b->a");
        assertThat((List<?>) marking.get("wf/spent/b->a")).hasSize(budget);
    }

    /** A loop with no terminal: the last selection fires nothing, and the turn has no output. */
    @Test
    void a_loop_with_no_terminal_ends_with_no_output_as_natively() {
        Supplier<Workflow> wf = () -> {
            var n = new AtomicInteger();
            var a = fn("a");
            var b = router("b", in -> List.of(tag(n.incrementAndGet() <= 1 ? "again" : "stop")));
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(a, b),
                    new Edge(b, a, tag("again"))).build();
        };
        var nativeTurns = outcomes(wf.get(), "x");
        var compiledWf = PetriWorkflow.builder(wf.get()).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        assertThat(compiledWf.compiled().terminals()).isEmpty();
        var petriTurns = compiled(compiledWf, "x");
        assertThat(petriTurns.get(0).traces()).containsExactlyElementsIn(nativeTurns.get(0).traces()).inOrder();
        assertThat(petriTurns.get(0).error()).isNull();
    }

    /**
     * A join on a cycle (P6): START -> (a, b) -> j -> r; r routes back to a
     * once. The second run of j keeps b's arrival, as ADK keeps b COMPLETED
     * with its output, and takes a's new one.
     */
    @Test
    void a_join_on_a_cycle_refires_with_the_kept_arrival_as_natively() {
        Supplier<Workflow> wf = () -> {
            var n = new AtomicInteger();
            var a = FunctionNodes.of("a", Object.class, String.class, (ctx, in) -> "a" + n.get());
            var b = fn("b");
            var j = JoinNode.create("j");
            var r = router("r", in -> List.of(tag(n.incrementAndGet() < 2 ? "again" : "done")));
            var t = fn("t");
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                    new Edge(Start.INSTANCE, b), new Edge(a, j), new Edge(b, j), new Edge(j, r),
                    new Edge(r, a, tag("again")), new Edge(r, t, tag("done"))).build();
        };
        var nativeTurns = outcomes(wf.get(), "x", "y");
        var petriTurns = compiled(wf.get(), "x", "y");
        assertSameTurns(petriTurns, nativeTurns);
        assertThat(nativeTurns.get(0).traces().stream().filter(t -> t.path().equals("wf@1/j@2"))
                .map(Trace::output).toList()).containsExactly(Map.of("a", "a1", "b", "b(x)"));
    }

    /**
     * A join on a cycle whose taken predecessor answers nothing on its second
     * run: ADK passes that predecessor's latest output this turn, the first
     * run's, and so does the net. In the next turn a answers nothing at all,
     * and the join gets null, not the last turn's output.
     */
    @Test
    void a_join_takes_a_predecessors_earlier_output_when_its_rerun_has_none() {
        Supplier<Workflow> wf = () -> {
            var n = new AtomicInteger();
            var a = FunctionNodes.of("a", Object.class, String.class, (ctx, in) -> n.get() == 0 ? "a0" : null);
            var b = fn("b");
            var j = JoinNode.create("j");
            var r = router("r", in -> List.of(tag(n.incrementAndGet() < 2 ? "again" : "done")));
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                    new Edge(Start.INSTANCE, b), new Edge(a, j), new Edge(b, j), new Edge(j, r),
                    new Edge(r, a, tag("again")), new Edge(r, fn("t"), tag("done"))).build();
        };
        var nativeTurns = outcomes(wf.get(), "x", "y");
        var petriTurns = compiled(wf.get(), "x", "y");
        assertSameTurns(petriTurns, nativeTurns);
        assertThat(nativeTurns.get(0).traces().stream().filter(t -> t.path().equals("wf@1/j@2"))
                .map(Trace::output).toList()).containsExactly(Map.of("a", "a0", "b", "b(x)"));
        var second = nativeTurns.get(1).traces().stream().filter(t -> t.path().equals("wf@1/j@1"))
                .map(t -> (Map<?, ?>) t.output()).toList();
        assertThat(second).hasSize(1);
        assertThat(second.get(0).get("a")).isNull();
        assertThat(second.get(0).get("b")).isEqualTo("b(y)");
    }

    /**
     * A terminal that answers, runs again with no output, beside another
     * terminal that answers: ADK keeps the first answer, so two terminals
     * have an output and the turn fails, in the net too.
     */
    @Test
    void a_terminal_rerun_with_no_output_still_counts_toward_a_conflict() {
        Supplier<Workflow> wf = () -> {
            var runs = new AtomicInteger();
            var r = router("r", PetriWorkflowRouteParityTest::byLetters);
            var p = FunctionNodes.of("p", Object.class, String.class,
                    (ctx, in) -> runs.getAndIncrement() == 0 ? "p1" : null);
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, r), new Edge(r, p, tag("x")),
                    new Edge(r, p, tag("y")), new Edge(r, fn("q"), tag("z"))).build();
        };
        var nativeTurns = outcomes(wf.get(), "xyz");
        var petriTurns = compiled(wf.get(), "xyz");
        assertSameTurns(petriTurns, nativeTurns);
        assertThat(nativeTurns.get(0).error()).hasMessageThat().contains("(2)");
    }

    /**
     * An exhausted budget fails the turn as a node's failure does: the run
     * in flight beside the loop is cancelled, so its output never comes and
     * the turn does not wait for it.
     */
    @Test
    void an_exhausted_budget_cancels_the_runs_in_flight() {
        var finished = new AtomicInteger();
        var slow = FunctionNodes.of("slow", Object.class, String.class, (ctx, in) -> {
            Thread.sleep(5_000);
            finished.incrementAndGet();
            return "slow";
        });
        var a = fn("a");
        var b = router("b", in -> List.of(tag("again")));
        var wf = Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, slow),
                new Edge(a, b), new Edge(b, a, tag("again"))).build();
        long t0 = System.nanoTime();
        var turns = compiled(PetriWorkflow.builder(wf).backEdgeBudget("b", "a", 1)
                .orchestratorExecutor(executor).executorFactory(health.factory()).build(), "x");
        assertThat(turns.get(0).error()).isInstanceOf(LoopBudgetExhaustedException.class);
        assertThat(java.time.Duration.ofNanos(System.nanoTime() - t0)).isLessThan(java.time.Duration.ofSeconds(4));
        assertThat(turns.get(0).traces().stream().map(Trace::output).toList()).doesNotContain("slow");
        assertThat(finished.get()).isEqualTo(0);
    }

    /**
     * A loop through a fan-out (P7): r routes "again" to s, which loops back,
     * and to k, a terminal; then "done" to t. k and t both output, so ADK
     * fails the turn after everything ran, with a count of two.
     */
    @Test
    void a_loop_through_a_fan_out_with_two_terminal_outputs_fails_as_natively() {
        Supplier<Workflow> wf = () -> {
            var n = new AtomicInteger();
            var r = router("r", in -> List.of(tag(n.incrementAndGet() < 3 ? "again" : "done")));
            var s = fn("s");
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, r),
                    new Edge(r, s, tag("again")), new Edge(r, fn("k"), tag("again")),
                    new Edge(s, r), new Edge(r, fn("t"), tag("done"))).build();
        };
        var nativeTurns = outcomes(wf.get(), "x");
        var petriTurns = compiled(wf.get(), "x");
        assertSameTurns(petriTurns, nativeTurns);
        assertThat(nativeTurns.get(0).error()).isInstanceOf(WorkflowConfigurationException.class);
    }

    /**
     * Two back edges into r under {@code maxConcurrency(1)} (P9): r runs three
     * times, serially, and the terminal t twice; t's latest output stands.
     */
    @Test
    void two_back_edges_into_one_node_run_it_serially_as_natively() {
        Supplier<Workflow> wf = () -> {
            var n = new AtomicInteger();
            var r = router("r", in -> List.of(tag(n.incrementAndGet() < 2 ? "again" : "done")));
            var count = new AtomicInteger();
            var t = FunctionNodes.of("t", Object.class, String.class, (ctx, in) -> "t" + count.incrementAndGet());
            var s = fn("s");
            var k = fn("k");
            return Workflow.builder().name("wf").maxConcurrency(1).edges(new Edge(Start.INSTANCE, r),
                    new Edge(r, s, tag("again")), new Edge(r, k, tag("again")),
                    new Edge(s, r), new Edge(k, r), new Edge(r, t, tag("done"))).build();
        };
        var nativeTurns = outcomes(wf.get(), "x");
        var petriTurns = compiled(wf.get(), "x");
        assertSameTurns(petriTurns, nativeTurns);
        assertThat(nativeTurns.get(0).paths()).containsAtLeast("wf@1/r@3", "wf@1/t@2");
    }
}
