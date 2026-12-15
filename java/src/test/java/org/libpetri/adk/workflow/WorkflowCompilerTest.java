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
import com.google.adk.workflow.Route;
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
import org.libpetri.core.Transition;
import org.libpetri.smt.SmtVerifier;

/**
 * The compiler's net for a linear workflow, arc for arc; its refusals, one
 * construct each; and the Z3 proofs {@link PetriWorkflow#verify(int)} runs.
 */
class WorkflowCompilerTest {

    static boolean z3Available() {
        return SmtVerifier.z3Available();
    }

    private static FunctionNode<String, String> fn(String name) {
        return FunctionNodes.of(name, String.class, String.class, (ctx, in) -> in);
    }

    private static FunctionNode<String, String> fn(String name, UnaryOperator<FunctionNode.Builder<String, String>> tweak) {
        return tweak.apply(FunctionNodes.builder(String.class, String.class).name(name)
                .body((ctx, in) -> in)).build();
    }

    private static Workflow chain(Node... nodes) {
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

    private static void assertArcs(Transition t, int priority, List<Place<?>> inputs,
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
    private static String refused(Workflow workflow) {
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(workflow));
        assertThat(e.problems()).hasSize(1);
        return e.problems().get(0).construct();
    }

    @Test
    void routes_are_refused() {
        var a = fn("a");
        var b = fn("b");
        assertThat(refused(Workflow.builder().name("wf")
                .edges(new Edge(Start.INSTANCE, a), new Edge(a, b, new Route.Tag("x"))).build()))
                .isEqualTo("route");
    }

    @Test
    void fan_out_is_refused() {
        var a = fn("a");
        assertThat(refused(Workflow.builder().name("wf")
                .edges(new Edge(Start.INSTANCE, a), new Edge(a, fn("b")), new Edge(a, fn("c"))).build()))
                .isEqualTo("fan-out");
    }

    @Test
    void fan_out_from_start_is_refused() {
        assertThat(refused(Workflow.builder().name("wf")
                .edges(new Edge(Start.INSTANCE, fn("a")), new Edge(Start.INSTANCE, fn("b"))).build()))
                .isEqualTo("fan-out");
    }

    @Test
    void fan_in_is_refused() {
        var a = fn("a");
        var b = fn("b");
        var c = fn("c");
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                        new Edge(Start.INSTANCE, b), new Edge(a, c), new Edge(b, c)).build()));
        assertThat(e.problems().stream().map(WorkflowTranslationException.Problem::construct).toList())
                .containsExactly("fan-out", "fan-in");
    }

    @Test
    void a_join_is_refused() {
        var a = fn("a");
        var join = JoinNode.create("j");
        assertThat(refused(Workflow.builder().name("wf")
                .edges(new Edge(Start.INSTANCE, a), new Edge(a, join)).build()))
                .isEqualTo("join");
        assertThat(join.requiresAllPredecessors()).isTrue();
    }

    /**
     * ADK's own graph validation refuses a cycle without a routed edge, so a
     * cycle reaches the compiler only through a route. It always enters
     * through a node with two predecessors, so it is reported three ways.
     */
    @Test
    void a_cycle_is_refused() {
        var a = fn("a");
        var b = fn("b");
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(a, b),
                        new Edge(b, a, new Route.Tag("again"))).build()));
        assertThat(e.problems().stream().map(WorkflowTranslationException.Problem::construct).toList())
                .containsExactly("route", "fan-in", "cycle");
    }

    @Test
    void node_retries_and_timeouts_are_refused() {
        assertThat(refused(chain(fn("a", b -> b.config(NodeConfig.builder()
                .retryConfig(RetryConfig.builder().build()).build())))))
                .isEqualTo("retry");
        assertThat(refused(chain(fn("a", b -> b.config(NodeConfig.builder()
                .timeout(Duration.ofSeconds(1)).build())))))
                .isEqualTo("timeout");
    }

    @Test
    void workflow_options_are_refused() {
        var a = fn("a");
        assertThat(refused(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                .maxConcurrency(2).build())).isEqualTo("maxConcurrency");
        assertThat(refused(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                .config(NodeConfig.builder().timeout(Duration.ofSeconds(1)).build()).build()))
                .isEqualTo("timeout");
        assertThat(refused(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                .outputSchema(Schema.builder().type("STRING").build()).build()))
                .isEqualTo("outputSchema");
        assertThat(refused(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                .rerunOnResume(false).build())).isEqualTo("rerunOnResume");
        assertThat(refused(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                .waitForOutput(true).build())).isEqualTo("waitForOutput");
        assertThat(refused(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                .config(NodeConfig.builder().retryConfig(RetryConfig.builder().build()).build())
                .build())).isEqualTo("retry");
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

    private static Arc.In[] inputsOf(Transition t) {
        return t.inputSpecs().toArray(Arc.In[]::new);
    }

    /** {@code t} with the given inputs and outputs and only the reads {@code keepRead} admits. */
    private static Transition rebuilt(Transition t, Arc.In[] inputs, Arc.Out outputs,
                                      java.util.function.Predicate<Place<?>> keepRead) {
        var b = Transition.builder(t.name()).inputs(inputs).outputs(outputs)
                .timing(t.timing()).priority(t.priority());
        t.reads().stream().filter(r -> keepRead.test(r.place())).forEach(b::readArc);
        t.inhibitors().forEach(b::inhibitorArc);
        t.resets().forEach(b::resetArc);
        return b.build();
    }

    /** {@code compiled} with its transition {@code name} replaced by {@code change}'s. */
    private static CompiledWorkflow mutant(CompiledWorkflow compiled, String name,
                                           UnaryOperator<Transition> change) {
        var net = PetriNet.builder(compiled.structure().name());
        compiled.structure().places().forEach(net::place);
        compiled.structure().terminals().forEach(net::terminal);
        for (Transition t : compiled.structure().transitions()) {
            net.transition(t.name().equals(name) ? change.apply(t) : t);
        }
        return new CompiledWorkflow(compiled.workflow(), compiled.chain(), net.build());
    }

    private static void assertViolated(CompiledWorkflow mutant, String... claims) {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = PetriWorkflow.builder(mutant).orchestratorExecutor(executor).build().verify(2);
            for (String claim : claims) {
                assertWithMessage("%s: %s", claim, results.get(claim).report())
                        .that(results.get(claim).isViolated()).isTrue();
            }
        }
    }
}
