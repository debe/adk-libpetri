package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.libpetri.adk.workflow.WorkflowCompilerTest.assertArcs;
import static org.libpetri.adk.workflow.WorkflowCompilerTest.assertViolated;
import static org.libpetri.adk.workflow.WorkflowCompilerTest.fn;
import static org.libpetri.adk.workflow.WorkflowCompilerTest.inputsOf;
import static org.libpetri.adk.workflow.WorkflowCompilerTest.mutant;
import static org.libpetri.adk.workflow.WorkflowCompilerTest.rebuilt;
import static org.libpetri.adk.workflow.WorkflowCompilerTest.refused;

import com.google.adk.workflow.Edge;
import com.google.adk.workflow.JoinNode;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.NodeConfig;
import com.google.adk.workflow.Route;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.libpetri.adk.workflow.CompiledWorkflow.BackEdge;
import org.libpetri.core.Arc;
import org.libpetri.core.Place;
import org.libpetri.core.Transition;
import org.libpetri.smt.SmtVerificationResult;

/**
 * The compiler's net for routed edges, several terminals and cycles, arc for
 * arc where it differs from a route-free one; the refusals that remain; and
 * the Z3 proofs, with a mutant per new claim. Route-free nets keep the arcs
 * {@link WorkflowCompilerTest} pins.
 */
class WorkflowCompilerRoutesTest {

    static boolean z3Available() {
        return WorkflowCompilerTest.z3Available();
    }

    private static Route tag(String s) {
        return new Route.Tag(s);
    }

    private static Map<String, Transition> transitions(CompiledWorkflow compiled) {
        return compiled.structure().transitions().stream().collect(Collectors.toMap(Transition::name, x -> x));
    }

    /** START -> r; r -x-> p, r -y-> q, r -DEFAULT-> d. */
    private static Workflow router3() {
        var r = fn("r");
        return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, r), new Edge(r, fn("p"), tag("x")),
                new Edge(r, fn("q"), tag("y")), new Edge(r, fn("d"), Route.Default.INSTANCE)).build();
    }

    /** a -> b; b -again-> a, b -done-> t. */
    private static Workflow loop() {
        var a = fn("a");
        var b = fn("b");
        return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(a, b),
                new Edge(b, a, tag("again")), new Edge(b, fn("t"), tag("done"))).build();
    }

    /** START -> (a, b) -> j -> r; r -again-> a, r -done-> t (probe P6). */
    private static Workflow joinOnACycle() {
        var a = fn("a");
        var b = fn("b");
        var j = JoinNode.create("j");
        var r = fn("r");
        return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, b),
                new Edge(a, j), new Edge(b, j), new Edge(j, r), new Edge(r, a, tag("again")),
                new Edge(r, fn("t"), tag("done"))).build();
    }

    // -- structure ------------------------------------------------------------

    /**
     * One alternative per set of places a selection reaches, over every subset
     * of the labels: none (DEFAULT, d), x (p), y (q), both (p and q). Three
     * terminals take the output claim, and each set of two or more has its
     * conflict end, with the other terminals as inhibitors.
     */
    @Test
    void a_router_has_one_alternative_per_reachable_set_and_a_conflict_end_per_subset() {
        CompiledWorkflow compiled = WorkflowCompiler.compile(router3());
        var t = transitions(compiled);
        var ir = WorkflowCompiler.idle("r");
        var tp = WorkflowCompiler.trigger("p");
        var tq = WorkflowCompiler.trigger("q");
        var td = WorkflowCompiler.trigger("d");
        var failed = WorkflowCompiler.FAILED;
        assertThat(t.get("Wf_r_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(ir, td), Arc.Out.and(ir, tp), Arc.Out.and(ir, tq), Arc.Out.and(ir, tp, tq),
                Arc.Out.and(ir), Arc.Out.and(ir, failed)));
        assertThat(compiled.terminals().stream().map(Node::name).toList()).containsExactly("p", "q", "d").inOrder();

        var claim = WorkflowCompiler.OUTPUT_CLAIM;
        assertThat(claim.name()).isEqualTo("wf/outputClaim");
        var ip = WorkflowCompiler.idle("p");
        var op = WorkflowCompiler.terminal("p");
        assertArcs(t.get("Wf_p_Run"), 0, List.of(tp, ip, claim), List.of(), List.of(failed), List.of(op));
        assertThat(t.get("Wf_p_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(ip, claim, op), Arc.Out.and(ip, claim), Arc.Out.and(ip, claim, failed)));
        assertThat(compiled.initialMarking()).containsKey(claim);
        assertThat(compiled.sinks()).contains(claim);

        assertThat(t.keySet().stream().filter(n -> n.startsWith("Wf_EndTurnConflict_")).toList())
                .containsExactly("Wf_EndTurnConflict_p_q", "Wf_EndTurnConflict_p_d",
                        "Wf_EndTurnConflict_q_d", "Wf_EndTurnConflict_p_q_d");
        var oq = WorkflowCompiler.terminal("q");
        var od = WorkflowCompiler.terminal("d");
        var reads = List.<Place<?>>of(WorkflowCompiler.QUIET, ir, ip, WorkflowCompiler.idle("q"),
                WorkflowCompiler.idle("d"));
        var work = List.<Place<?>>of(WorkflowCompiler.trigger("r"), tp, tq, td);
        assertArcs(t.get("Wf_EndTurnConflict_p_q"), -95, List.of(WorkflowCompiler.TURN_ACTIVE, op, oq), reads,
                WorkflowCompilerTest.concatAll(work, List.of(od, failed)), List.of());
        // One output ends the turn only with no other terminal's.
        assertArcs(t.get("Wf_EndTurnOutput_p"), -100, List.of(WorkflowCompiler.TURN_ACTIVE, op), reads,
                WorkflowCompilerTest.concatAll(work, List.of(oq, od, failed)), List.of());
        assertArcs(t.get("Wf_EndTurnEmpty"), -100, List.of(WorkflowCompiler.TURN_ACTIVE), reads,
                WorkflowCompilerTest.concatAll(work, List.of(op, oq, od, failed)), List.of());
    }

    /**
     * A selection that fires no edge lands on {@code wf/r/unmatched}, which is
     * pending like a join arrival: {@code Wf_Start} inhibits it and every end
     * clears it, and it holds no turn open.
     */
    @Test
    void a_selection_that_fires_nothing_lands_on_the_unmatched_place() {
        var r = fn("r");
        var p = fn("p");
        CompiledWorkflow compiled = WorkflowCompiler.compile(Workflow.builder().name("wf")
                .edges(new Edge(Start.INSTANCE, r), new Edge(r, p, tag("x"))).build());
        var t = transitions(compiled);
        var ir = WorkflowCompiler.idle("r");
        var unmatched = WorkflowCompiler.unmatched("r");
        assertThat(unmatched.name()).isEqualTo("wf/r/unmatched");
        assertThat(t.get("Wf_r_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(ir, unmatched), Arc.Out.and(ir, WorkflowCompiler.trigger("p")),
                Arc.Out.and(ir), Arc.Out.and(ir, WorkflowCompiler.FAILED)));
        assertThat(t.get("Wf_Start").inhibitors().stream().map(Arc.Inhibitor::place).toList()).contains(unmatched);
        for (String end : List.of("Wf_EndTurnOutput_p", "Wf_EndTurnEmpty", "Wf_EndTurnFailed")) {
            assertThat(t.get(end).resets().stream().map(Arc.Reset::place).toList()).contains(unmatched);
            assertThat(t.get(end).inhibitors().stream().map(Arc.Inhibitor::place).toList())
                    .doesNotContain(unmatched);
        }
        // One terminal that runs once a turn: no output claim.
        assertThat(compiled.initialMarking()).doesNotContainKey(WorkflowCompiler.OUTPUT_CLAIM);
    }

    /**
     * A budgeted back edge, with the Python compiler's names and arcs: b's
     * selection "again" goes to {@code wf/edge/b->a}, which {@code Wf_Edge_b_a}
     * moves to a's trigger while the budget lasts and
     * {@code Wf_Edge_b_a_Exhausted} turns into a failure once it is spent.
     * {@code Wf_Start} resets and seeds the budget, every end resets it, and
     * the edge place is work.
     */
    @Test
    void a_budgeted_back_edge_has_the_python_compilers_edge_and_budget_transitions() {
        CompiledWorkflow compiled = WorkflowCompiler.compile(loop(), Map.of(new BackEdge("b", "a"), 3));
        var t = transitions(compiled);
        var edge = WorkflowCompiler.edge("b", "a");
        var budget = WorkflowCompiler.budget("b", "a");
        assertThat(List.of(edge.name(), budget.name())).containsExactly("wf/edge/b->a", "wf/budget/b->a");
        var quiet = WorkflowCompiler.QUIET;
        var failed = WorkflowCompiler.FAILED;
        var ta = WorkflowCompiler.trigger("a");
        var tt = WorkflowCompiler.trigger("t");
        var ib = WorkflowCompiler.idle("b");

        assertArcs(t.get("Wf_Edge_b_a"), 10, List.of(edge, budget, quiet), List.of(), List.of(), List.of());
        assertThat(t.get("Wf_Edge_b_a").outputSpec()).isEqualTo(Arc.Out.and(ta, quiet));
        assertArcs(t.get("Wf_Edge_b_a_Exhausted"), -10, List.of(edge, quiet), List.of(), List.of(budget),
                List.of());
        assertThat(t.get("Wf_Edge_b_a_Exhausted").outputSpec()).isEqualTo(Arc.Out.and(failed, quiet));
        assertThat(t.get("Wf_b_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(ib, WorkflowCompiler.unmatched("b")), Arc.Out.and(ib, edge),
                Arc.Out.and(ib, tt), Arc.Out.and(ib, edge, tt), Arc.Out.and(ib), Arc.Out.and(ib, failed)));
        assertThat(t.get("Wf_Start").outputSpec()).isEqualTo(Arc.Out.and(WorkflowCompiler.TURN_ACTIVE, ta, budget));
        assertThat(t.get("Wf_Start").resets().stream().map(Arc.Reset::place).toList()).containsExactly(budget);
        for (String end : List.of("Wf_EndTurnOutput_t", "Wf_EndTurnEmpty", "Wf_EndTurnFailed")) {
            assertThat(t.get(end).resets().stream().map(Arc.Reset::place).toList()).contains(budget);
        }
        for (String end : List.of("Wf_EndTurnOutput_t", "Wf_EndTurnEmpty")) {
            assertThat(t.get(end).inhibitors().stream().map(Arc.Inhibitor::place).toList()).contains(edge);
        }
        assertThat(compiled.budgets()).containsExactly(new BackEdge("b", "a"), 3);
        assertThat(compiled.unbudgetedCycles()).isEmpty();
        assertThat(compiled.nodes().stream().map(Node::name).toList()).containsExactly("a", "b", "t").inOrder();
    }

    /** With no budget the loop compiles as natively, back edge straight to a's trigger, and is listed. */
    @Test
    void an_unbudgeted_cycle_compiles_and_is_listed() {
        CompiledWorkflow compiled = WorkflowCompiler.compile(loop());
        var t = transitions(compiled);
        var ib = WorkflowCompiler.idle("b");
        assertThat(t.get("Wf_b_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(ib, WorkflowCompiler.unmatched("b")), Arc.Out.and(ib, WorkflowCompiler.trigger("a")),
                Arc.Out.and(ib, WorkflowCompiler.trigger("t")),
                Arc.Out.and(ib, WorkflowCompiler.trigger("a"), WorkflowCompiler.trigger("t")),
                Arc.Out.and(ib), Arc.Out.and(ib, WorkflowCompiler.FAILED)));
        assertThat(t.keySet().stream().filter(n -> n.startsWith("Wf_Edge_")).toList()).isEmpty();
        assertThat(compiled.unbudgetedCycles()).containsExactly(List.of("a", "b", "a"));
        // A budget on an edge that is not the DFS back edge bounds the cycle too.
        assertThat(WorkflowCompiler.compile(loop(), Map.of(new BackEdge("a", "b"), 2)).unbudgetedCycles())
                .isEmpty();
        // a -> c -> a closes through c, which a walk first reaches from b: a
        // budget on b -> c leaves it unbounded, and it is listed.
        var a = fn("a");
        var b = fn("b");
        var c = fn("c");
        var crossing = Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                new Edge(a, b, tag("viaB")), new Edge(a, c, tag("skip")), new Edge(b, c),
                new Edge(c, a, tag("again")), new Edge(c, fn("t"), tag("done"))).build();
        assertThat(WorkflowCompiler.compile(crossing, Map.of(new BackEdge("b", "c"), 2)).unbudgetedCycles())
                .containsExactly(List.of("a", "c", "a"));
        assertThat(WorkflowCompiler.compile(crossing, Map.of(new BackEdge("c", "a"), 2)).unbudgetedCycles())
                .isEmpty();
    }

    /**
     * A join on a cycle reads b's arrival, which the loop never sends again,
     * and takes a's, which comes once for each run of the join.
     */
    @Test
    void a_join_on_a_cycle_keeps_the_arrival_it_cannot_reach_again() {
        CompiledWorkflow compiled = WorkflowCompiler.compile(joinOnACycle());
        var t = transitions(compiled);
        var fromA = WorkflowCompiler.from("j", "a");
        var fromB = WorkflowCompiler.from("j", "b");
        var ij = WorkflowCompiler.idle("j");
        assertArcs(t.get("Wf_j_Run"), 0, List.of(fromA, ij), List.of(fromB), List.of(WorkflowCompiler.FAILED),
                List.of());
        assertThat(t.keySet().stream().filter(n -> n.contains("Latest")).toList()).isEmpty();
    }

    /**
     * A terminal that may run twice puts its output on {@code wf/p/newOutput};
     * {@code Wf_NewOutput_p} then replaces the earlier one, so a run with no
     * output leaves it, as ADK keeps a node's latest output.
     */
    @Test
    void a_terminal_that_may_run_twice_replaces_its_output_only_with_a_new_one() {
        var r = fn("r");
        var p = fn("p");
        var t = transitions(WorkflowCompiler.compile(Workflow.builder().name("wf").edges(
                new Edge(Start.INSTANCE, r), new Edge(r, p, tag("x")), new Edge(r, p, tag("y"))).build()));
        var ip = WorkflowCompiler.idle("p");
        var claim = WorkflowCompiler.OUTPUT_CLAIM;
        assertThat(t.get("Wf_p_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(ip, claim, WorkflowCompiler.newOutput("p")), Arc.Out.and(ip, claim),
                Arc.Out.and(ip, claim, WorkflowCompiler.FAILED)));
        assertThat(t.get("Wf_p_Run").resets()).isEmpty();
        var replace = t.get("Wf_NewOutput_p");
        assertArcs(replace, 40, List.of(WorkflowCompiler.newOutput("p"), WorkflowCompiler.QUIET), List.of(),
                List.of(), List.of(WorkflowCompiler.terminal("p")));
        assertThat(replace.outputSpec()).isEqualTo(Arc.Out.and(WorkflowCompiler.terminal("p"),
                WorkflowCompiler.QUIET));
        assertThat(t.get("Wf_EndTurnOutput_p").inhibitors().stream().map(i -> i.place()).toList())
                .contains(WorkflowCompiler.newOutput("p"));
    }

    /** Fan-in to a node that is not a join: each arrival is a trigger, so c may run twice and claims. */
    @Test
    void fan_in_to_a_function_node_compiles_with_a_trigger_per_arrival() {
        var a = fn("a");
        var b = fn("b");
        var c = fn("c");
        CompiledWorkflow compiled = WorkflowCompiler.compile(Workflow.builder().name("wf").edges(
                new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, b), new Edge(a, c), new Edge(b, c)).build());
        var t = transitions(compiled);
        assertThat(t.get("Wf_a_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(WorkflowCompiler.idle("a"), WorkflowCompiler.trigger("c")),
                Arc.Out.and(WorkflowCompiler.idle("a")),
                Arc.Out.and(WorkflowCompiler.idle("a"), WorkflowCompiler.FAILED)));
        assertThat(compiled.initialMarking()).containsKey(WorkflowCompiler.OUTPUT_CLAIM);
    }

    /**
     * Two routed edges from r into p: selecting both triggers p twice, as
     * natively. A net's output names a place once, so the second token goes
     * to {@code wf/p/trigger/2}, and {@code Wf_Again_wf_p_trigger_2} moves it
     * to p's trigger; the proofs then see both runs.
     */
    @Test
    void a_selection_of_two_edges_into_one_node_puts_its_second_token_on_an_again_place() {
        var r = fn("r");
        var p = fn("p");
        CompiledWorkflow compiled = WorkflowCompiler.compile(Workflow.builder().name("wf").edges(
                new Edge(Start.INSTANCE, r), new Edge(r, p, tag("x")), new Edge(r, p, tag("y"))).build());
        var t = transitions(compiled);
        var ir = WorkflowCompiler.idle("r");
        var tp = WorkflowCompiler.trigger("p");
        var again = WorkflowCompiler.again(tp, 2);
        assertThat(again.name()).isEqualTo("wf/p/trigger/2");
        assertThat(t.get("Wf_r_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(ir, WorkflowCompiler.unmatched("r")), Arc.Out.and(ir, tp),
                Arc.Out.and(ir, tp, again), Arc.Out.and(ir), Arc.Out.and(ir, WorkflowCompiler.FAILED)));
        assertArcs(t.get("Wf_Again_wf_p_trigger_2"), 10, List.of(again, WorkflowCompiler.QUIET), List.of(),
                List.of(), List.of());
        assertThat(t.get("Wf_Again_wf_p_trigger_2").outputSpec()).isEqualTo(Arc.Out.and(tp, WorkflowCompiler.QUIET));
        for (String end : List.of("Wf_EndTurnOutput_p", "Wf_EndTurnEmpty")) {
            assertThat(t.get(end).inhibitors().stream().map(Arc.Inhibitor::place).toList()).contains(again);
        }
        assertThat(t.get("Wf_EndTurnFailed").resets().stream().map(Arc.Reset::place).toList()).contains(again);
    }

    /** A cycle and the nodes after it are compiled, so each node's own constructs are still named. */
    @Test
    void a_node_on_or_after_a_cycle_is_checked() {
        var a = fn("a");
        var b = fn("b", x -> x.config(NodeConfig.builder().timeout(Duration.ofSeconds(1)).build()));
        var c = fn("c", x -> x.config(NodeConfig.builder().timeout(Duration.ofSeconds(1)).build()));
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(a, b),
                        new Edge(b, a, tag("again")), new Edge(b, c, tag("done"))).build()));
        assertThat(e.problems().stream().map(p -> p.construct() + " " + p.node()).toList())
                .containsExactly("timeout b", "timeout c").inOrder();
    }

    // -- refusals -------------------------------------------------------------

    /** Natively a predecessor that routes away still counts toward the barrier (P4): no net keeps that. */
    @Test
    void a_routed_edge_into_a_join_is_refused() {
        var a = fn("a");
        var b = fn("b");
        var j = JoinNode.create("j");
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, b),
                        new Edge(a, j, tag("x")), new Edge(b, j), new Edge(j, fn("t"))).build()));
        assertThat(e.problems()).hasSize(1);
        assertThat(e.problems().get(0).construct()).isEqualTo("route");
        assertThat(e.problems().get(0).detail()).isEqualTo("edge a -> j is routed into a JoinNode");
    }

    /**
     * A join that takes two arrivals, one of which may come again (a runs
     * once from START and once from x): ADK reruns j with b's earlier output
     * when a comes again, the net would wait for a fresh b.
     */
    @Test
    void a_join_taking_two_arrivals_one_of_which_repeats_is_refused() {
        var a = fn("a");
        var b = fn("b");
        var x = fn("x");
        var j = JoinNode.create("j");
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, b),
                        new Edge(Start.INSTANCE, x), new Edge(x, a), new Edge(a, j), new Edge(b, j),
                        new Edge(j, fn("t"))).build()));
        assertThat(e.problems()).hasSize(1);
        assertThat(e.problems().get(0).construct()).isEqualTo("join");
        assertThat(e.problems().get(0).detail()).isEqualTo("j takes arrivals from [a, b] and one may come"
                + " again: a compiled join takes such an arrival only when it takes no other, since ADK may"
                + " rerun the join with the others' earlier outputs");
        // One arrival taken, from a node that may run again before the join
        // runs, beside START's: ADK's barrier skips a's first completion
        // while its second run is queued, so it runs the join once.
        var a2 = fn("a");
        var x2 = fn("x");
        var j2 = JoinNode.create("j");
        var e2 = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a2), new Edge(Start.INSTANCE, x2),
                        new Edge(Start.INSTANCE, j2), new Edge(x2, a2), new Edge(a2, j2),
                        new Edge(j2, fn("t"))).build()));
        assertThat(e2.problems().stream().map(q -> q.detail()).toList()).containsExactly("j takes the arrival"
                + " from a, which may come other than once for each run of the join: ADK's barrier may then"
                + " skip one");
        // A join on a cycle whose kept arrival comes from a fan-in: each of
        // q's completions reruns the join natively.
        var a3 = fn("a");
        var x3 = fn("x");
        var y3 = fn("y");
        var q3 = fn("q");
        var j3 = JoinNode.create("j");
        var r3 = fn("r");
        var e3 = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a3), new Edge(Start.INSTANCE, x3),
                        new Edge(Start.INSTANCE, y3), new Edge(x3, q3), new Edge(y3, q3), new Edge(a3, j3),
                        new Edge(q3, j3), new Edge(j3, r3), new Edge(r3, a3, tag("again")),
                        new Edge(r3, fn("t"), tag("done"))).build()));
        assertThat(e3.problems().stream().map(q -> q.detail()).toList()).containsExactly("j keeps the arrival"
                + " from q, which may run again: ADK then reruns the join with the others' earlier outputs");
        // A join on a cycle whose taken arrival also comes from x, outside
        // the loop: a may come twice before j runs.
        String skips = "j takes the arrival from a, which may come other than once for each run of the join:"
                + " ADK's barrier may then skip one";
        var a4 = fn("a");
        var b4 = fn("b");
        var x4 = fn("x");
        var j4 = JoinNode.create("j");
        var r4 = fn("r");
        var e4 = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a4), new Edge(Start.INSTANCE, b4),
                        new Edge(Start.INSTANCE, x4), new Edge(x4, a4), new Edge(a4, j4), new Edge(b4, j4),
                        new Edge(j4, r4), new Edge(r4, a4, tag("again")), new Edge(r4, fn("t"), tag("done")))
                        .build()));
        assertThat(e4.problems().stream().map(q -> q.detail()).toList()).containsExactly(skips);
        // The loop reaches a twice in one round (r -> a and r -> y -> a).
        var a5 = fn("a");
        var b5 = fn("b");
        var y5 = fn("y");
        var j5 = JoinNode.create("j");
        var r5 = fn("r");
        var e5 = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a5), new Edge(Start.INSTANCE, b5),
                        new Edge(a5, j5), new Edge(b5, j5), new Edge(j5, r5), new Edge(r5, a5, tag("again")),
                        new Edge(r5, y5, tag("again")), new Edge(y5, a5), new Edge(r5, fn("t"), tag("done")))
                        .build()));
        assertThat(e5.problems().stream().map(q -> q.detail()).toList()).containsExactly(skips);
        // The join's own loop (P6): a comes once for each run of j. Compiled.
        assertThat(WorkflowCompiler.compile(joinOnACycle()).nodes()).hasSize(5);
    }

    @Test
    void more_than_ten_route_labels_on_one_node_are_refused() {
        var r = fn("r");
        var p = fn("p");
        var edges = new ArrayList<Edge>(List.of(new Edge(Start.INSTANCE, r)));
        var routes = new ArrayList<Route>();
        for (int i = 0; i < 11; i++) {
            routes.add(tag("l" + i));
        }
        edges.add(new Edge(r, p, com.google.common.collect.ImmutableList.copyOf(routes)));
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(edges).build()));
        assertThat(e.problems()).hasSize(1);
        assertThat(e.problems().get(0).construct()).isEqualTo("routes");
        assertThat(e.problems().get(0).detail()).isEqualTo(
                "r's edges carry 11 routes: a compiled workflow takes at most 10 per node");
        // Ten compile.
        edges.set(1, new Edge(r, p, com.google.common.collect.ImmutableList.copyOf(routes.subList(0, 10))));
        assertThat(WorkflowCompiler.compile(Workflow.builder().name("wf").edges(edges).build()).terminals())
                .hasSize(1);
    }

    @Test
    void more_than_eight_terminals_are_refused() {
        var r = fn("r");
        var edges = new ArrayList<Edge>(List.of(new Edge(Start.INSTANCE, r)));
        for (int i = 0; i < 9; i++) {
            edges.add(new Edge(r, fn("t" + i)));
        }
        assertThat(refused(Workflow.builder().name("wf").edges(edges).build())).isEqualTo("terminals");
        edges.remove(edges.size() - 1);
        assertThat(WorkflowCompiler.compile(Workflow.builder().name("wf").edges(edges).build()).terminals())
                .hasSize(8);
    }

    @Test
    void a_budget_that_names_no_edge_or_is_below_one_is_refused() {
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(loop(),
                Map.of(new BackEdge("t", "a"), 2)));
        assertThat(e.problems()).hasSize(1);
        assertThat(e.problems().get(0).construct()).isEqualTo("budget");
        assertThat(e.problems().get(0).detail()).isEqualTo("the budget of t->a names no edge");
        e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(loop(),
                Map.of(new BackEdge("b", "a"), 0)));
        assertThat(e.problems().get(0).detail()).isEqualTo("the budget of b->a is 0, not at least 1");
        var noValue = new java.util.HashMap<BackEdge, Integer>();
        noValue.put(new BackEdge("b", "a"), null);
        e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(loop(), noValue));
        assertThat(e.problems().get(0).detail()).isEqualTo("the budget of b->a is null, not at least 1");
    }

    @Test
    void a_budget_on_a_builder_of_a_compiled_workflow_is_refused() {
        var builder = PetriWorkflow.builder(WorkflowCompiler.compile(loop()));
        var e = assertThrows(IllegalStateException.class, () -> builder.backEdgeBudget("b", "a", 2));
        assertThat(e).hasMessageThat().contains("WorkflowCompiler.compile(workflow, budgets)");
    }

    // -- proofs ---------------------------------------------------------------

    private static Map<String, SmtVerificationResult> verify(CompiledWorkflow compiled) {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            return PetriWorkflow.builder(compiled).orchestratorExecutor(executor).build().verify(2);
        }
    }

    private static void assertProven(Map<String, SmtVerificationResult> results) {
        results.forEach((claim, result) ->
                assertWithMessage("%s: %s", claim, result.report()).that(result.isProven()).isTrue());
    }

    @Test
    @EnabledIf("z3Available")
    void a_router_with_three_terminals_proves_every_claim() {
        var results = verify(WorkflowCompiler.compile(router3()));
        assertThat(results.keySet()).containsAtLeast("p keeps one output", "q keeps one output",
                "d keeps one output", "one terminal run at a time", "deadlock free", "one end per input");
        assertThat(results).doesNotContainKey("one terminal output");
        assertProven(results);
    }

    @Test
    @EnabledIf("z3Available")
    void a_budgeted_loop_proves_every_claim() {
        var results = verify(WorkflowCompiler.compile(loop(), Map.of(new BackEdge("b", "a"), 3)));
        assertThat(results.keySet()).containsAtLeast("the budget of b->a is seeded once", "one terminal output",
                "one terminal run at a time", "deadlock free", "one end per input");
        assertProven(results);
    }

    /** Unbounded, the loop's claims still hold for every marking it reaches. */
    @Test
    @EnabledIf("z3Available")
    void an_unbudgeted_loop_proves_its_safety_and_deadlock_freedom() {
        var results = verify(WorkflowCompiler.compile(loop()));
        results.forEach((claim, result) -> {
            if (!claim.equals("one end per input")) {
                assertWithMessage("%s: %s", claim, result.report()).that(result.isProven()).isTrue();
            }
        });
        assertThat(results.get("one end per input").isViolated()).isFalse();
    }

    @Test
    @EnabledIf("z3Available")
    void a_join_on_a_cycle_proves_every_claim_it_states() {
        var results = verify(WorkflowCompiler.compile(joinOnACycle(), Map.of(new BackEdge("r", "a"), 2)));
        assertThat(results).containsKey("j takes one arrival from b");
        assertThat(results).containsKey("j takes one arrival from a");
        assertProven(results);
    }

    /**
     * Each new claim catches the net that breaks it: b minting budget, a
     * terminal run that skips the claim, and a terminal run twice that keeps
     * its earlier output.
     */
    @Test
    @EnabledIf("z3Available")
    void each_new_claim_catches_the_net_that_breaks_it() {
        CompiledWorkflow budgeted = WorkflowCompiler.compile(loop(), Map.of(new BackEdge("b", "a"), 3));
        var ib = WorkflowCompiler.idle("b");
        var edge = WorkflowCompiler.edge("b", "a");
        var budget = WorkflowCompiler.budget("b", "a");
        assertViolated(mutant(budgeted, "Wf_b_Run", t -> rebuilt(t, inputsOf(t), Arc.Out.xor(
                Arc.Out.and(ib, WorkflowCompiler.unmatched("b")), Arc.Out.and(ib, edge, budget),
                Arc.Out.and(ib, WorkflowCompiler.trigger("t")), Arc.Out.and(ib),
                Arc.Out.and(ib, WorkflowCompiler.FAILED)), p -> true)), "the budget of b->a is seeded once");

        var r = fn("r");
        var p = fn("p");
        CompiledWorkflow twice = WorkflowCompiler.compile(Workflow.builder().name("wf").edges(
                new Edge(Start.INSTANCE, r), new Edge(r, p, tag("x")), new Edge(r, p, tag("y"))).build());
        // p runs without taking the claim, and gives it back: two claims.
        assertViolated(mutant(twice, "Wf_p_Run", t -> rebuilt(t, t.inputSpecs().stream()
                .filter(in -> !in.place().equals(WorkflowCompiler.OUTPUT_CLAIM)).toArray(Arc.In[]::new),
                t.outputSpec(), x -> true)), "one terminal run at a time");
        // p's new output no longer replaces its first.
        assertViolated(mutant(twice, "Wf_NewOutput_p", t -> {
            var b = Transition.builder(t.name()).inputs(inputsOf(t)).outputs(t.outputSpec())
                    .timing(t.timing()).priority(t.priority());
            t.reads().forEach(b::readArc);
            t.inhibitors().forEach(b::inhibitorArc);
            return b.build();
        }), "one terminal output");
    }
}
