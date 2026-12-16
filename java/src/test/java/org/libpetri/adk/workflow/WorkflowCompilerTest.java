package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.adk.agents.LlmAgent;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.JoinNode;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.NodeConfig;
import com.google.adk.workflow.RetryConfig;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import com.google.genai.types.Schema;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.core.Arc;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Timing;
import org.libpetri.core.Transition;
import org.libpetri.smt.SmtVerificationResult;
import org.libpetri.smt.SmtVerifier;

/**
 * The compiler's net for a linear workflow and for a join, arc for arc; its refusals, one
 * construct each; and the Z3 proofs {@link PetriWorkflow#verify(int)} runs.
 */
class WorkflowCompilerTest {

    static boolean z3Available() {
        return SmtVerifier.z3Available();
    }

    static FunctionNode<String, String> fn(String name) {
        return FunctionNodes.of(name, String.class, String.class, (ctx, in) -> in);
    }

    static FunctionNode<String, String> fn(String name, UnaryOperator<FunctionNode.Builder<String, String>> tweak) {
        return tweak.apply(FunctionNodes.builder(String.class, String.class).name(name)
                .body((ctx, in) -> in)).build();
    }

    static Workflow chain(Node... nodes) {
        var b = Workflow.builder().name("wf");
        var edges = new java.util.ArrayList<Edge>();
        Node prev = Start.INSTANCE;
        for (Node n : nodes) {
            edges.add(new Edge(prev, n));
            prev = n;
        }
        return b.edges(edges).build();
    }

    // -- structure ------------------------------------------------------------

    @Test
    void a_linear_net_has_the_python_compilers_names_and_arcs() {
        PetriNet net = WorkflowCompiler.compile(chain(fn("a"), fn("b"))).structure();
        assertThat(net.name()).isEqualTo("Workflow_wf");
        Map<String, Transition> t = net.transitions().stream()
                .collect(Collectors.toMap(Transition::name, x -> x));
        assertThat(t.keySet()).containsExactly(
                "Wf_Start", "Wf_a_Run", "Wf_b_Run",
                "Wf_EndTurnOutput_b", "Wf_EndTurnEmpty", "Wf_EndTurnFailed");

        var a = WorkflowCompiler.idle("a");
        var b = WorkflowCompiler.idle("b");
        var ta = WorkflowCompiler.trigger("a");
        var tb = WorkflowCompiler.trigger("b");
        var out = WorkflowCompiler.terminal("b");
        var failed = WorkflowCompiler.FAILED;
        var active = WorkflowCompiler.TURN_ACTIVE;
        var quiet = WorkflowCompiler.QUIET;

        assertArcs(t.get("Wf_Start"), 0,
                List.of(WorkflowCompiler.INPUT, AdkColours.TURN_PERMIT), List.of(a, b),
                List.of(ta, tb, out, failed), List.of());
        assertThat(t.get("Wf_Start").outputSpec()).isEqualTo(Arc.Out.and(active, ta));
        assertArcs(t.get("Wf_a_Run"), 0, List.of(ta, a), List.of(), List.of(failed), List.of());
        assertThat(t.get("Wf_a_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(a, tb), Arc.Out.and(a), Arc.Out.and(a, failed)));
        assertArcs(t.get("Wf_b_Run"), 0, List.of(tb, b), List.of(), List.of(failed), List.of(out));
        assertThat(t.get("Wf_b_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(b, out), Arc.Out.and(b), Arc.Out.and(b, failed)));
        var end = Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT);
        assertArcs(t.get("Wf_EndTurnOutput_b"), -100, List.of(active, out), List.of(quiet, a, b),
                List.of(ta, tb, failed), List.of());
        assertArcs(t.get("Wf_EndTurnEmpty"), -100, List.of(active), List.of(quiet, a, b),
                List.of(ta, tb, out, failed), List.of());
        assertArcs(t.get("Wf_EndTurnFailed"), -90, List.of(active, failed), List.of(quiet, a, b),
                List.of(), List.of(ta, tb, out));
        for (String e : List.of("Wf_EndTurnOutput_b", "Wf_EndTurnEmpty", "Wf_EndTurnFailed")) {
            assertThat(t.get(e).outputSpec()).isEqualTo(end);
        }
    }

    /** START -> (a, j); a -> j; j -> t, capped at one run: arrivals, permits and START's fan-out. */
    @Test
    void a_join_net_takes_one_arrival_per_predecessor_and_a_permit_per_run() {
        var a = fn("a");
        var join = JoinNode.create("j");
        var last = fn("t");
        PetriNet net = WorkflowCompiler.compile(Workflow.builder().name("wf").maxConcurrency(1)
                .edges(new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, join),
                        new Edge(a, join), new Edge(join, last)).build()).structure();
        Map<String, Transition> t = net.transitions().stream()
                .collect(Collectors.toMap(Transition::name, x -> x));
        assertThat(t.keySet()).containsExactly("Wf_Start", "Wf_a_Run", "Wf_j_Run", "Wf_t_Run",
                "Wf_EndTurnOutput_t", "Wf_EndTurnEmpty", "Wf_EndTurnFailed");
        var fromStart = WorkflowCompiler.from("j", "__START__");
        var fromA = WorkflowCompiler.from("j", "a");
        assertThat(fromStart.name()).isEqualTo("wf/j/from/__START__");
        var permit = WorkflowCompiler.CONCURRENCY;
        assertThat(permit.name()).isEqualTo("wf/concurrency");
        var ia = WorkflowCompiler.idle("a");
        var ij = WorkflowCompiler.idle("j");
        var it = WorkflowCompiler.idle("t");
        var ta = WorkflowCompiler.trigger("a");
        var tt = WorkflowCompiler.trigger("t");
        var out = WorkflowCompiler.terminal("t");
        var failed = WorkflowCompiler.FAILED;
        var work = List.<Place<?>>of(ta, tt);
        var pending = List.<Place<?>>of(fromStart, fromA);

        assertThat(t.get("Wf_Start").outputSpec())
                .isEqualTo(Arc.Out.and(WorkflowCompiler.TURN_ACTIVE, ta, fromStart));
        assertArcs(t.get("Wf_Start"), 0, List.of(WorkflowCompiler.INPUT, AdkColours.TURN_PERMIT),
                List.of(ia, ij, it), concatAll(concatAll(work, pending), List.of(out, failed)), List.of());
        assertArcs(t.get("Wf_a_Run"), 0, List.of(ta, ia, permit), List.of(), List.of(failed), List.of());
        assertThat(t.get("Wf_a_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(ia, permit, fromA), Arc.Out.and(ia, permit), Arc.Out.and(ia, permit, failed)));
        assertArcs(t.get("Wf_j_Run"), 0, List.of(fromStart, fromA, ij, permit), List.of(),
                List.of(failed), List.of());
        assertThat(t.get("Wf_j_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(ij, permit, tt), Arc.Out.and(ij, permit), Arc.Out.and(ij, permit, failed)));
        assertArcs(t.get("Wf_EndTurnEmpty"), -100, List.of(WorkflowCompiler.TURN_ACTIVE),
                List.of(WorkflowCompiler.QUIET, ia, ij, it), concatAll(work, List.of(out, failed)),
                pending);
        assertArcs(t.get("Wf_EndTurnOutput_t"), -100, List.of(WorkflowCompiler.TURN_ACTIVE, out),
                List.of(WorkflowCompiler.QUIET, ia, ij, it), concatAll(work, List.of(failed)), pending);
        assertArcs(t.get("Wf_EndTurnFailed"), -90, List.of(WorkflowCompiler.TURN_ACTIVE, failed),
                List.of(WorkflowCompiler.QUIET, ia, ij, it), List.of(),
                concatAll(concatAll(work, pending), List.of(out)));
    }

    @Test
    void common_branch_prefix_follows_adks_scheduler() {
        assertThat(WorkflowCompiler.commonBranchPrefix(java.util.Arrays.asList("a@1.c@1", "a@1.d@1")))
                .isEqualTo("a@1");
        assertThat(WorkflowCompiler.commonBranchPrefix(java.util.Arrays.asList("a@1", "x@1"))).isNull();
        assertThat(WorkflowCompiler.commonBranchPrefix(java.util.Arrays.asList(null, "a@1"))).isNull();
        assertThat(WorkflowCompiler.commonBranchPrefix(java.util.Arrays.asList("p", "p.a@1", "p.b@1")))
                .isEqualTo("p");
        assertThat(WorkflowCompiler.commonBranchPrefix(java.util.Arrays.asList("ab.c", "a.c"))).isNull();
    }

    static List<Place<?>> concatAll(List<Place<?>> a, List<Place<?>> b) {
        var out = new java.util.ArrayList<Place<?>>(a);
        out.addAll(b);
        return out;
    }

    static void assertArcs(Transition t, int priority, List<Place<?>> inputs,
                                   List<Place<?>> reads, List<Place<?>> inhibitors,
                                   List<Place<?>> resets) {
        assertThat(t.priority()).isEqualTo(priority);
        assertThat(t.inputSpecs().stream().map(Arc.In::place).toList())
                .containsExactlyElementsIn(inputs);
        assertThat(t.reads().stream().map(Arc.Read::place).toList()).containsExactlyElementsIn(reads);
        assertThat(t.inhibitors().stream().map(Arc.Inhibitor::place).toList())
                .containsExactlyElementsIn(inhibitors);
        assertThat(t.resets().stream().map(Arc.Reset::place).toList()).containsExactlyElementsIn(resets);
    }

    // -- refusals -------------------------------------------------------------

    /** The one refused construct of {@code workflow}. */
    static String refused(Workflow workflow) {
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(workflow));
        assertThat(e.problems()).hasSize(1);
        return e.problems().get(0).construct();
    }

    /** A node of its own that waits for every predecessor is not a {@link JoinNode}. */
    @Test
    void a_custom_join_node_is_refused() {
        var custom = new com.google.adk.workflow.BaseNode("j", "", false, false,
                NodeConfig.builder().build(), null, null, null) {
            @Override
            public boolean requiresAllPredecessors() {
                return true;
            }

            @Override
            public io.reactivex.rxjava3.core.Flowable<?> runNode(com.google.adk.agents.Context ctx, Object in) {
                return io.reactivex.rxjava3.core.Flowable.just(in);
            }
        };
        var a = fn("a");
        var b = fn("b");
        assertThat(refused(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                new Edge(Start.INSTANCE, b), new Edge(a, custom), new Edge(b, custom)).build()))
                .isEqualTo("node type");
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                        new Edge(Start.INSTANCE, b), new Edge(a, custom), new Edge(b, custom)).build()));
        assertThat(e.problems().get(0).detail()).isEqualTo("j is a " + custom.getClass().getName()
                + " that requires all predecessors, not a FunctionNode or JoinNode");
    }

    /** A node with ADK's policy of {@code attempts} attempts, 10 ms doubling, no jitter. */
    private static FunctionNode<String, String> retried(String name, int attempts) {
        return fn(name, b -> b.config(NodeConfig.builder().retryConfig(RetryConfig.builder()
                .maxAttempts(attempts).initialDelay(Duration.ofMillis(10)).backoffFactor(2).jitter(0).build())
                .timeout(Duration.ofSeconds(1)).build()));
    }

    /**
     * A retry is a loop in the net with timed backoff, under the Python
     * port's names: {@code Wf_N_Run} and {@code Wf_N_Retry} put a failure
     * the policy retries on {@code wf/N/retryI} without handing back the
     * idle token, {@code Wf_N_BackoffI} waits ADK's delay, and
     * {@code Wf_N_CancelRetry_*} hands the idle token back once the turn
     * fails. The loop's places are no turn's work and no end's.
     */
    @Test
    void a_retry_is_a_loop_in_the_net_with_timed_backoff() {
        CompiledWorkflow compiled = WorkflowCompiler.compile(chain(retried("flaky", 3), fn("t")));
        var t = compiled.structure().transitions().stream()
                .collect(Collectors.toMap(Transition::name, x -> x));
        assertThat(t.keySet().stream().filter(n -> n.startsWith("Wf_flaky_")).sorted().toList()).containsExactly(
                "Wf_flaky_Backoff1", "Wf_flaky_Backoff2", "Wf_flaky_CancelRetry_again",
                "Wf_flaky_CancelRetry_retry1", "Wf_flaky_CancelRetry_retry2", "Wf_flaky_Retry", "Wf_flaky_Run");
        var idle = WorkflowCompiler.idle("flaky");
        var next = WorkflowCompiler.trigger("t");
        var failed = WorkflowCompiler.FAILED;
        var retry1 = WorkflowCompiler.retry("flaky", 1);
        var retry2 = WorkflowCompiler.retry("flaky", 2);
        var again = WorkflowCompiler.nextAttempt("flaky");
        assertThat(List.of(retry1.name(), retry2.name(), again.name()))
                .containsExactly("wf/flaky/retry1", "wf/flaky/retry2", "wf/flaky/again").inOrder();
        assertThat(t.get("Wf_flaky_Run").outputSpec()).isEqualTo(Arc.Out.xor(Arc.Out.and(idle, next),
                Arc.Out.and(retry1), Arc.Out.and(idle), Arc.Out.and(idle, failed)));
        // A retry holds the node: the retry transition takes no idle token.
        var retry = t.get("Wf_flaky_Retry");
        assertThat(retry.inputSpecs()).containsExactly(Arc.In.one(again));
        assertThat(retry.outputSpec()).isEqualTo(Arc.Out.xor(Arc.Out.and(idle, next),
                Arc.Out.and(retry2), Arc.Out.and(idle), Arc.Out.and(idle, failed)));
        assertThat(retry.inhibitors().stream().map(Arc.Inhibitor::place).toList()).containsExactly(failed);
        // The last attempt has no retry place to fail to.
        var last = t.get("Wf_flaky_Retry").outputSpec().toString();
        assertThat(last).doesNotContain("wf/flaky/retry3");
        for (int i = 1; i <= 2; i++) {
            var backoff = t.get("Wf_flaky_Backoff" + i);
            assertThat(backoff.inputSpecs()).containsExactly(Arc.In.one(WorkflowCompiler.retry("flaky", i)));
            assertThat(backoff.outputSpec()).isEqualTo(Arc.Out.and(again));
            assertThat(backoff.timing()).isEqualTo(Timing.delayed(Duration.ofMillis(10L << (i - 1))));
            assertThat(backoff.inhibitors().stream().map(Arc.Inhibitor::place).toList()).containsExactly(failed);
            assertThat(backoff.reads()).isEmpty();
        }
        for (var stage : List.of(retry1, retry2, again)) {
            var cancel = t.get("Wf_flaky_CancelRetry_" + stage.name().substring("wf/flaky/".length()));
            assertThat(cancel.inputSpecs()).containsExactly(Arc.In.one(stage));
            assertThat(cancel.outputSpec()).isEqualTo(Arc.Out.and(idle));
            assertThat(cancel.reads().stream().map(Arc.Read::place).toList()).containsExactly(failed);
            assertThat(cancel.priority()).isEqualTo(30);
        }
        var loop = List.<Place<?>>of(retry1, retry2, again);
        assertThat(compiled.initialMarking().keySet()).containsNoneIn(loop);
        assertThat(compiled.sinks()).containsNoneIn(loop);
        for (var end : t.values().stream().filter(x -> x.name().startsWith("Wf_EndTurn")).toList()) {
            assertThat(end.inhibitors().stream().map(Arc.Inhibitor::place).toList()).containsNoneIn(loop);
            assertThat(end.resets().stream().map(Arc.Reset::place).toList()).containsNoneIn(loop);
        }
        // A retried terminal that runs once a turn: its retry replaces the output as its run does.
        var terminal = WorkflowCompiler.compile(chain(fn("a"), retried("t", 2))).structure().transitions()
                .stream().collect(Collectors.toMap(Transition::name, x -> x));
        assertThat(terminal.get("Wf_t_Run").resets().stream().map(Arc.Reset::place).toList())
                .containsExactly(WorkflowCompiler.terminal("t"));
        assertThat(terminal.get("Wf_t_Retry").resets()).isEqualTo(terminal.get("Wf_t_Run").resets());
        // One attempt compiles no loop.
        assertThat(WorkflowCompiler.compile(chain(retried("flaky", 1), fn("t"))).structure().transitions()
                .stream().map(Transition::name).filter(n -> n.startsWith("Wf_flaky_")).toList())
                .containsExactly("Wf_flaky_Run");
    }

    /**
     * The fold leaves exactly the net the workflow compiles to with one
     * attempt per node: the same places, and each transition with the same
     * arcs, priority and timing.
     */
    @Test
    void the_folded_net_is_the_net_with_one_attempt_per_node() {
        java.util.function.IntFunction<Workflow> wf = attempts -> {
            var a = retried("a", attempts);
            var t = retried("t", attempts);
            return Workflow.builder().name("wf").maxConcurrency(2).edges(new Edge(Start.INSTANCE, a),
                    new Edge(Start.INSTANCE, fn("b")), new Edge(a, t)).build();
        };
        PetriNet folded = WorkflowCompiler.fold(WorkflowCompiler.compile(wf.apply(3)).structure());
        PetriNet once = WorkflowCompiler.compile(wf.apply(1)).structure();
        assertThat(arcs(folded)).containsExactlyElementsIn(arcs(once));
        assertThat(folded.places()).containsExactlyElementsIn(once.places());
        assertThat(arcs(folded)).isNotEqualTo(arcs(WorkflowCompiler.compile(wf.apply(3)).structure()));
    }

    /** Each transition with every arc, its priority and timing. */
    private static List<String> arcs(PetriNet net) {
        return net.transitions().stream().map(t -> String.join(" ", t.name(),
                t.inputSpecs().toString(), t.outputSpec().toString(), t.inhibitors().toString(),
                t.reads().toString(), t.resets().toString(), String.valueOf(t.priority()),
                t.timing().toString())).toList();
    }

    /** A capped workflow's retry token holds the permit too, and its cancel hands both back. */
    @Test
    void a_capped_retry_holds_the_permit_and_its_cancel_hands_it_back() {
        CompiledWorkflow compiled = WorkflowCompiler.compile(Workflow.builder().name("wf").maxConcurrency(2)
                .edges(new Edge(Start.INSTANCE, retried("a", 2))).build());
        var t = compiled.structure().transitions().stream()
                .collect(Collectors.toMap(Transition::name, x -> x));
        var idle = WorkflowCompiler.idle("a");
        var permit = WorkflowCompiler.CONCURRENCY;
        assertThat(t.get("Wf_a_Run").inputSpecs()).containsAtLeast(Arc.In.one(idle), Arc.In.one(permit));
        // The retry branch puts the retry token alone: it keeps the permit as it keeps the idle token.
        var output = WorkflowCompiler.terminal("a");
        assertThat(t.get("Wf_a_Run").outputSpec()).isEqualTo(Arc.Out.xor(Arc.Out.and(idle, permit, output),
                Arc.Out.and(WorkflowCompiler.retry("a", 1)), Arc.Out.and(idle, permit),
                Arc.Out.and(idle, permit, WorkflowCompiler.FAILED)));
        assertThat(t.get("Wf_a_CancelRetry_again").outputSpec()).isEqualTo(Arc.Out.and(idle, permit));
        assertThat(t.get("Wf_a_Retry").inputSpecs()).containsExactly(Arc.In.one(WorkflowCompiler.nextAttempt("a")));
    }

    /**
     * With four attempts, {@code Wf_N_Retry} offers both later retry places:
     * the attempt number is in the retry token, not in the topology, so the
     * net cannot tell attempt 2's failure from attempt 3's and the action
     * picks the place ({@code WorkflowCompiler.run}). The clock test pins
     * that pick ({@code each_backoff_waits_exactly_adks_delay}).
     */
    @Test
    void with_four_attempts_the_retry_offers_both_later_retry_places() {
        var t = WorkflowCompiler.compile(chain(retried("a", 4), fn("t"))).structure().transitions().stream()
                .collect(Collectors.toMap(Transition::name, x -> x));
        var idle = WorkflowCompiler.idle("a");
        assertThat(t.get("Wf_a_Run").outputSpec()).isEqualTo(Arc.Out.xor(Arc.Out.and(idle, WorkflowCompiler.trigger("t")),
                Arc.Out.and(WorkflowCompiler.retry("a", 1)), Arc.Out.and(idle),
                Arc.Out.and(idle, WorkflowCompiler.FAILED)));
        assertThat(t.get("Wf_a_Retry").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(idle, WorkflowCompiler.trigger("t")),
                Arc.Out.and(WorkflowCompiler.retry("a", 2)), Arc.Out.and(WorkflowCompiler.retry("a", 3)),
                Arc.Out.and(idle), Arc.Out.and(idle, WorkflowCompiler.FAILED)));
        for (int i = 1; i <= 3; i++) {
            assertThat(t.get("Wf_a_Backoff" + i).inputSpecs())
                    .containsExactly(Arc.In.one(WorkflowCompiler.retry("a", i)));
        }
        assertThat(t).doesNotContainKey("Wf_a_Backoff4");
    }

    /**
     * Node names that make two generated names one are refused, naming the
     * nodes: a node {@code Edge_x} and a budgeted edge {@code x->Retry} both
     * give {@code Wf_Edge_x_Retry}, as {@code x->Run} gives
     * {@code Wf_Edge_x_Run}. Actions bind by name, so the net would bind one
     * action to both.
     */
    @Test
    void generated_names_that_clash_are_refused_naming_the_nodes() {
        for (String to : List.of("Retry", "Run")) {
            var x = fn("x");
            var target = fn(to);
            var wf = Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, retried("Edge_x", 2)),
                    new Edge(Start.INSTANCE, x), new Edge(x, target)).build();
            var e = assertThrows(WorkflowTranslationException.class,
                    () -> WorkflowCompiler.compile(wf, Map.of(new CompiledWorkflow.BackEdge("x", to), 1)));
            assertThat(e.problems()).hasSize(1);
            assertThat(e.problems().get(0).construct()).isEqualTo("names");
            assertThat(e.problems().get(0).detail()).isEqualTo("the nodes [Edge_x, " + to + ", x] give two"
                    + " parts of the net the one name Wf_Edge_x_" + to + ": rename one of them");
        }
        // Without the budget there is no edge transition, so nothing clashes.
        var x = fn("x");
        WorkflowCompiler.compile(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, retried("Edge_x", 2)),
                new Edge(Start.INSTANCE, x), new Edge(x, fn("Retry"))).build());
        // x->Run clashes with no retry policy: every node has a Wf_N_Run.
        var y = fn("x");
        var run = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, fn("Edge_x")),
                        new Edge(Start.INSTANCE, y), new Edge(y, fn("Run"))).build(),
                Map.of(new CompiledWorkflow.BackEdge("x", "Run"), 1)));
        assertThat(run.problems().get(0).detail()).contains("the one name Wf_Edge_x_Run");
    }

    /**
     * Two budgeted edges whose places would get one name are refused before
     * libpetri merges the places: {@code a -> b->c} and {@code a->b -> c}
     * both give {@code wf/edge/a->b->c} and {@code wf/budget/a->b->c}. Their
     * transitions differ, so only the place check catches it.
     */
    @Test
    void budgeted_edges_whose_places_clash_are_refused_naming_the_edges() {
        var a = fn("a");
        var ab = fn("a->b");
        var bc = fn("b->c");
        var c = fn("c");
        var wf = Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, ab),
                new Edge(a, bc), new Edge(ab, c)).build();
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(wf,
                Map.of(new CompiledWorkflow.BackEdge("a", "b->c"), 1, new CompiledWorkflow.BackEdge("a->b", "c"), 1)));
        assertThat(e.problems()).hasSize(1);
        assertThat(e.problems().get(0).construct()).isEqualTo("names");
        assertThat(e.problems().get(0).detail()).isEqualTo("the budgeted edges 'a' to 'b->c' and 'a->b' to"
                + " 'c' give their places the one name wf/edge/a->b->c: rename one of the nodes");
        // One of the two budgeted alone compiles, its places its own.
        var one = WorkflowCompiler.compile(wf, Map.of(new CompiledWorkflow.BackEdge("a", "b->c"), 1));
        assertThat(one.structure().places().stream().map(Place::name).toList()).contains("wf/edge/a->b->c");
    }

    /**
     * Two mistyped budgets that would clash, on a workflow without their
     * nodes: each is refused as naming no edge, and nothing more, since a
     * budget that names no edge gets no place.
     */
    @Test
    void mistyped_budgets_that_would_clash_are_refused_only_as_naming_no_edge() {
        var wf = Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, fn("x"))).build();
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(wf,
                Map.of(new CompiledWorkflow.BackEdge("a", "b->c"), 1, new CompiledWorkflow.BackEdge("a->b", "c"), 1)));
        assertThat(e.problems().stream().map(p -> p.construct() + ": " + p.detail()).toList()).containsExactly(
                "budget: the budget of a->b->c names no edge", "budget: the budget of a->b->c names no edge");
    }

    /** More than eight attempts, or a delay past a net's timing, are refused naming the node. */
    @Test
    void a_retry_policy_past_the_nets_limits_is_refused() {
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                chain(retried("a", WorkflowCompiler.MAX_ATTEMPTS + 1))));
        assertThat(e.problems().get(0).construct()).isEqualTo("retry");
        assertThat(e.problems().get(0).node()).isEqualTo("a");
        assertThat(e.problems().get(0).detail()).isEqualTo(
                "a's retry policy gives 9 attempts: a compiled workflow takes at most 8");
        assertThat(WorkflowCompiler.compile(chain(retried("a", WorkflowCompiler.MAX_ATTEMPTS))).structure()
                .transitions().stream().map(Transition::name).toList()).contains("Wf_a_Backoff7");
        var slow = fn("a", b -> b.config(NodeConfig.builder().retryConfig(RetryConfig.builder().maxAttempts(2)
                .initialDelay(Duration.ofDays(365 * 200)).maxDelay(Duration.ofDays(365 * 300)).jitter(0)
                .build()).build()));
        var late = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(chain(slow)));
        assertThat(late.problems().get(0).construct()).isEqualTo("retry");
        assertThat(late.problems().get(0).detail()).startsWith("a's retry policy waits PT1752000H, longer");
    }

    @Test
    void workflow_options_are_refused() {
        var a = fn("a");
        var timed = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                        .config(NodeConfig.builder().timeout(Duration.ofSeconds(1)).build()).build()));
        assertThat(timed.problems().get(0).construct()).isEqualTo("timeout");
        assertThat(timed.problems().get(0).detail()).contains("turn gate");
        assertThat(refused(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                .outputSchema(Schema.builder().type("STRING").build()).build()))
                .isEqualTo("outputSchema");
        assertThat(refused(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                .rerunOnResume(false).build())).isEqualTo("rerunOnResume");
        assertThat(refused(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                .waitForOutput(true).build())).isEqualTo("waitForOutput");
        var retried = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                        .config(NodeConfig.builder().retryConfig(RetryConfig.builder().build()).build())
                        .build()));
        assertThat(retried.problems().get(0).construct()).isEqualTo("retry");
        assertThat(retried.problems().get(0).detail()).contains("would not retry");
    }

    @Test
    void confirmations_and_waiting_nodes_are_refused() {
        assertThat(refused(chain(fn("a", b -> b.requireConfirmation(true))))).isEqualTo("rerunOnResume");
        assertThat(refused(chain(fn("a", b -> b.waitForOutput(true))))).isEqualTo("waitForOutput");
    }

    @Test
    void agent_and_nested_workflow_nodes_are_refused() {
        var agent = LlmAgent.builder().name("agent").model("fake").build();
        assertThat(refused(chain(agent))).isEqualTo("node type");
        assertThat(refused(chain(com.google.adk.workflow.ParallelWorkers.parallelNode(fn("each")))))
                .isEqualTo("node type");
        assertThat(refused(chain(Workflow.builder().name("inner")
                .edges(new Edge(Start.INSTANCE, fn("x"))).build()))).isEqualTo("node type");
    }

    @Test
    void an_empty_workflow_is_refused() {
        assertThat(refused(Workflow.builder().name("wf").build())).isEqualTo("empty");
    }

    // -- proofs ---------------------------------------------------------------

    @Test
    @EnabledIf("z3Available")
    void a_compiled_linear_workflow_proves_every_claim() {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = PetriWorkflow.builder(chain(fn("a"), fn("b"), fn("c")))
                    .orchestratorExecutor(executor).build().verify(2);
            assertThat(results.keySet()).containsExactly(
                    "one turn at a time", "the permit never doubles", "one terminal output",
                    "a is serial", "b is serial", "c is serial", "deadlock free", "one end per input");
            results.forEach((claim, result) ->
                    assertWithMessage("%s: %s", claim, result.report()).that(result.isProven()).isTrue());
        }
    }

    /**
     * The proofs run on the folded net (no retry loop); the run net, with
     * its loops, proves the same claims at k = 1 and 2: Proven on both.
     * Each run net is checked to hold the loops of its retried nodes, so the
     * run net really is the one verified. Mirrors the Python port's
     * test_folding_the_retry_loop_keeps_the_verdicts, on three shapes: one
     * retried node, a capped fan-out whose retried node feeds a terminal,
     * and a join of two retried predecessors. (A retried node on a budgeted
     * loop proves too, but its run net takes about 40 s at k = 1 and two
     * minutes at k = 2, too slow for the suite.) Both nets proven cannot
     * show a fold that drops behaviour:
     * {@link #the_folded_net_is_the_net_with_one_attempt_per_node} pins that.
     */
    @Test
    @EnabledIf("z3Available")
    void folding_the_retry_loop_keeps_the_verdicts() {
        var a = retried("a", 3);
        var capped = Workflow.builder().name("wf").maxConcurrency(1).edges(
                new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, fn("b")), new Edge(a, fn("t"))).build();
        var ja = retried("a", 3);
        var jb = retried("b", 2);
        var j = JoinNode.create("j");
        var join = Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, ja), new Edge(Start.INSTANCE, jb),
                new Edge(ja, j), new Edge(jb, j), new Edge(j, fn("t"))).build();
        record Shape(Workflow workflow, List<String> retried) {}
        for (var shape : List.of(new Shape(Workflow.builder().name("retrying")
                        .edges(new Edge(Start.INSTANCE, retried("flaky", 3))).build(), List.of("flaky")),
                new Shape(capped, List.of("a")), new Shape(join, List.of("a", "b")))) {
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                var node = PetriWorkflow.builder(shape.workflow()).orchestratorExecutor(executor).build();
                PetriNet run = node.net(false);
                PetriNet proved = node.net(true);
                for (String n : shape.retried()) {
                    var loopNames = List.of("Wf_" + n + "_Retry", "Wf_" + n + "_Backoff1");
                    assertThat(run.transitions().stream().map(Transition::name).toList()).containsAtLeastElementsIn(
                            loopNames);
                    assertThat(run.places().stream().map(Place::name).toList()).contains("wf/" + n + "/retry1");
                    assertThat(proved.transitions().stream().map(Transition::name).toList()).containsNoneIn(
                            loopNames);
                }
                for (int k = 1; k <= 2; k++) {
                    var folded = node.verify(proved, k);
                    var unfolded = node.verify(run, k);
                    assertThat(unfolded.keySet()).containsExactlyElementsIn(folded.keySet()).inOrder();
                    for (var claim : folded.keySet()) {
                        for (var result : List.of(folded.get(claim), unfolded.get(claim))) {
                            assertWithMessage("%s k=%s %s: %s", shape.workflow().name(), k, claim, result.report())
                                    .that(result.verdict()).isInstanceOf(SmtVerificationResult.Verdict.Proven.class);
                        }
                    }
                }
            }
        }
    }

    /**
     * The nested fan-out of the parity test plus an edge START -> j2, capped
     * at two runs: every claim proven.
     */
    @Test
    @EnabledIf("z3Available")
    void a_compiled_dag_with_joins_and_a_cap_proves_every_claim() {
        var a = fn("a");
        var x = fn("x");
        var c = fn("c");
        var d = fn("d");
        var j = JoinNode.create("j");
        var j2 = JoinNode.create("j2");
        var t = FunctionNodes.of("t", Object.class, String.class, (ctx, in) -> "t");
        var wf = Workflow.builder().name("wf").maxConcurrency(2).edges(new Edge(Start.INSTANCE, a),
                new Edge(Start.INSTANCE, x), new Edge(Start.INSTANCE, j2), new Edge(a, c),
                new Edge(a, d), new Edge(c, j), new Edge(d, j), new Edge(j, j2), new Edge(x, j2),
                new Edge(j2, t)).build();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = PetriWorkflow.builder(wf).orchestratorExecutor(executor).build().verify(2);
            assertThat(results.keySet()).containsAtLeast("j takes one arrival from c",
                    "j takes one arrival from d", "j2 takes one arrival from __START__",
                    "j2 takes one arrival from j", "j2 takes one arrival from x", "t is serial",
                    "deadlock free", "one end per input");
            results.forEach((claim, result) ->
                    assertWithMessage("%s: %s", claim, result.report()).that(result.isProven()).isTrue());
        }
    }

    /** START -> (a, b) -> j -> t, uncapped: no permit arcs, every claim proven. */
    @Test
    @EnabledIf("z3Available")
    void a_compiled_diamond_proves_every_claim() {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = PetriWorkflow.builder(diamond(b -> b)).orchestratorExecutor(executor).build().verify(2);
            assertThat(results.keySet()).containsAtLeast("j takes one arrival from a",
                    "j takes one arrival from b", "deadlock free", "one end per input");
            assertThat(results.keySet().stream().filter(k -> k.startsWith("the permits")).toList()).isEmpty();
            results.forEach((claim, result) ->
                    assertWithMessage("%s: %s", claim, result.report()).that(result.isProven()).isTrue());
        }
    }

    /**
     * The DAG claims catch the nets that break them: a run that mints a
     * permit, and an arrival {@code Wf_Start} injects. The injected arrival
     * is a non-vacuity check, not a broken guard: the join-arrival claim is
     * guarded twice ({@code Wf_Start}'s inhibitor and the turn ends'
     * resets), so removing only one guard leaves it proven.
     */
    @Test
    @EnabledIf("z3Available")
    void each_dag_claim_catches_the_net_that_breaks_it() {
        CompiledWorkflow compiled = WorkflowCompiler.compile(diamond(b -> b.maxConcurrency(1)));
        // A turn starts with a's arrival at j already there: a's run stacks a second.
        assertViolated(mutant(compiled, WorkflowCompiler.START, t -> rebuilt(t, inputsOf(t), Arc.Out.and(
                WorkflowCompiler.TURN_ACTIVE, WorkflowCompiler.trigger("a"), WorkflowCompiler.trigger("b"),
                WorkflowCompiler.from("j", "a")), p -> true)), "j takes one arrival from a");
        // j takes no permit but gives one back: the permits multiply.
        String runJ = WorkflowCompiler.runTransition("j");
        assertViolated(mutant(compiled, runJ, t -> rebuilt(t, t.inputSpecs().stream()
                .filter(in -> !in.place().equals(WorkflowCompiler.CONCURRENCY)).toArray(Arc.In[]::new),
                t.outputSpec(), p -> true)), "the permits never exceed 1");
    }

    /** START -> (a, b) -> j -> t. */
    private static Workflow diamond(UnaryOperator<Workflow.Builder> tweak) {
        var a = fn("a");
        var b = fn("b");
        var j = JoinNode.create("j");
        var t = FunctionNodes.of("t", Object.class, String.class, (ctx, in) -> "t");
        return tweak.apply(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                new Edge(Start.INSTANCE, b), new Edge(a, j), new Edge(b, j), new Edge(j, t))).build();
    }

    /**
     * The claims catch a broken net: each mutant breaks one guard of the
     * compiled net, and the claim that guard upholds is violated. Without
     * these, a vacuous proof (wrong sinks, an environment that admits no
     * input) would pass as well as a real one.
     */
    @Test
    @EnabledIf("z3Available")
    void each_claim_catches_the_net_that_breaks_it() {
        CompiledWorkflow compiled = WorkflowCompiler.compile(chain(fn("a"), fn("b")));
        String runA = WorkflowCompiler.runTransition("a");
        // a hands b a second idle token: b could run twice at once.
        assertViolated(mutant(compiled, runA, t -> rebuilt(t, inputsOf(t), Arc.Out.xor(
                Arc.Out.and(WorkflowCompiler.idle("a"), WorkflowCompiler.trigger("b"), WorkflowCompiler.idle("b")),
                Arc.Out.and(WorkflowCompiler.idle("a")),
                Arc.Out.and(WorkflowCompiler.idle("a"), WorkflowCompiler.FAILED)), p -> true)), "b is serial");
        // a mints a permit: a second turn could start while this one runs.
        assertViolated(mutant(compiled, runA, t -> rebuilt(t, inputsOf(t), Arc.Out.xor(
                Arc.Out.and(WorkflowCompiler.idle("a"), WorkflowCompiler.trigger("b"), AdkColours.TURN_PERMIT),
                Arc.Out.and(WorkflowCompiler.idle("a")),
                Arc.Out.and(WorkflowCompiler.idle("a"), WorkflowCompiler.FAILED)), p -> true)),
                "the permit never doubles");
        // A turn starts without the permit: two turns at once.
        assertViolated(mutant(compiled, WorkflowCompiler.START, t -> rebuilt(t,
                new Arc.In[] {Arc.In.one(WorkflowCompiler.INPUT)}, t.outputSpec(), p -> true)),
                "one turn at a time");
        // The empty end no longer waits for idle nodes: it fires while a node
        // runs, and that node's output then has no turn to end.
        assertViolated(mutant(compiled, WorkflowCompiler.END_EMPTY, t -> rebuilt(t, inputsOf(t), t.outputSpec(),
                p -> !p.name().endsWith("/idle"))), "deadlock free", "one end per input");
    }

    static Arc.In[] inputsOf(Transition t) {
        return t.inputSpecs().toArray(Arc.In[]::new);
    }

    /** {@code t} with the given inputs and outputs and only the reads {@code keepRead} admits. */
    static Transition rebuilt(Transition t, Arc.In[] inputs, Arc.Out outputs,
                                      java.util.function.Predicate<Place<?>> keepRead) {
        var b = Transition.builder(t.name()).inputs(inputs).outputs(outputs)
                .timing(t.timing()).priority(t.priority());
        t.reads().stream().filter(r -> keepRead.test(r.place())).forEach(b::readArc);
        t.inhibitors().forEach(b::inhibitorArc);
        t.resets().forEach(b::resetArc);
        return b.build();
    }

    /** {@code compiled} with its transition {@code name} replaced by {@code change}'s. */
    static CompiledWorkflow mutant(CompiledWorkflow compiled, String name,
                                           UnaryOperator<Transition> change) {
        var net = PetriNet.builder(compiled.structure().name());
        compiled.structure().places().forEach(net::place);
        compiled.structure().terminals().forEach(net::terminal);
        for (Transition t : compiled.structure().transitions()) {
            net.transition(t.name().equals(name) ? change.apply(t) : t);
        }
        return new CompiledWorkflow(compiled.workflow(), compiled.nodes(), compiled.budgets(), net.build());
    }

    static void assertViolated(CompiledWorkflow mutant, String... claims) {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = PetriWorkflow.builder(mutant).orchestratorExecutor(executor).build().verify(2);
            for (String claim : claims) {
                assertWithMessage("%s: %s", claim, results.get(claim).report())
                        .that(results.get(claim).isViolated()).isTrue();
            }
        }
    }
}
