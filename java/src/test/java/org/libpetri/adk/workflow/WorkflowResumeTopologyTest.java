package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.fn;
import static org.libpetri.adk.workflow.WorkflowTopologyProbeTest.mutants;
import static org.libpetri.adk.workflow.WorkflowTopologyProbeTest.outcome;

import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.JoinNode;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.NodeConfig;
import com.google.adk.workflow.RetryConfig;
import com.google.adk.workflow.Route;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.libpetri.analysis.MarkingState;
import org.libpetri.analysis.StateClassGraph;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.smt.SmtVerifier;

/** Probe the resume family without adding it to the shared, non-resumable model fixtures. */
class WorkflowResumeTopologyTest {
    private static final int K = 2;
    private static final int WITNESS_CLASSES = 2048;
    private static final int DEEP_WITNESS_CLASSES = 8192;
    private static final Set<Place<?>> OBSERVATIONS = TurnModel.claims().values().stream()
            .<Place<?>>map(name -> Place.of(name, Object.class)).collect(Collectors.toUnmodifiableSet());

    static boolean z3Available() {
        return SmtVerifier.z3Available();
    }

    private record Shape(Workflow workflow, Set<String> interruptible, Map<CompiledWorkflow.BackEdge, Integer> budgets) {
        Shape(Workflow workflow, Set<String> interruptible) {
            this(workflow, interruptible, Map.of());
        }
    }

    private static Node rerun(String name, int attempts) {
        var node = FunctionNodes.builder(Object.class, String.class).name(name).rerunOnResume(true)
                .body((ctx, in) -> name);
        if (attempts > 1) {
            node.config(NodeConfig.builder().retryConfig(RetryConfig.builder().maxAttempts(attempts)
                    .initialDelay(Duration.ofMillis(10)).jitter(0).build()).build());
        }
        return node.build();
    }

    private static List<Shape> shapes() {
        var a = fn("a");
        var b = fn("b");
        var c = fn("c");
        var again = rerun("a", 1);
        var j = JoinNode.create("j");
        var start = Start.INSTANCE;
        return List.of(
                new Shape(Workflow.builder().name("single").edges(new Edge(start, a)).build(), Set.of("a")),
                new Shape(Workflow.builder().name("routed").edges(new Edge(start, a),
                        new Edge(a, b, new Route.Tag("go"))).build(), Set.of("a")),
                // One branch can resume, route away or fail downstream while another still waits.
                new Shape(Workflow.builder().name("parallel").edges(new Edge(start, a), new Edge(start, b),
                        new Edge(a, c, new Route.Tag("go"))).build(), Set.of("a", "b")),
                new Shape(Workflow.builder().name("partialJoin").edges(new Edge(start, a), new Edge(start, j),
                        new Edge(a, j)).build(), Set.of("a")),
                // One batch can activate the same node twice; the second trigger must survive parking.
                new Shape(Workflow.builder().name("deferred").edges(new Edge(start, b),
                        new Edge(b, a, new Route.Tag("x")), new Edge(b, a, new Route.Tag("y"))).build(), Set.of("a")),
                // Two outputs do not let an ordinary end overtake a third, parked branch.
                new Shape(Workflow.builder().name("conflict").maxConcurrency(1)
                        .edges(new Edge(start, a), new Edge(start, b), new Edge(start, c)).build(), Set.of("c")),
                // An independent join must finish receiving and rearming all slots before pausing.
                new Shape(Workflow.builder().name("joining").maxConcurrency(1)
                        .edges(new Edge(start, a), new Edge(start, j), new Edge(start, b), new Edge(b, j))
                        .build(), Set.of("a")),
                // A sibling can fail after a node parks but before its next trigger is deferred.
                new Shape(Workflow.builder().name("failureBesideDeferred").maxConcurrency(1)
                        .edges(new Edge(start, a), new Edge(start, b), new Edge(b, a), new Edge(start, c))
                        .build(), Set.of("a")),
                // An answer runs the node again: it can send on, ask again, fail or be cancelled.
                new Shape(Workflow.builder().name("rerun").edges(new Edge(start, rerun("a", 1))).build(), Set.of("a")),
                new Shape(Workflow.builder().name("rerunRouted").edges(new Edge(start, again),
                        new Edge(again, b, new Route.Tag("go"))).build(), Set.of("a")),
                new Shape(Workflow.builder().name("rerunRetried").edges(new Edge(start, rerun("a", 2))).build(),
                        Set.of("a")),
                new Shape(Workflow.builder().name("rerunCappedRetry").maxConcurrency(1)
                        .edges(new Edge(start, rerun("a", 2)), new Edge(start, b)).build(), Set.of("a")),
                // A second trigger waits while the resumed run is on its way or running.
                new Shape(Workflow.builder().name("rerunOnCycle").edges(new Edge(start, again), new Edge(again, b),
                        new Edge(b, again, new Route.Tag("again"))).build(), Set.of("a"),
                        Map.of(new CompiledWorkflow.BackEdge("b", "a"), 1)),
                // An answer passed on beside it reaches its join before the resumed run takes the permit.
                new Shape(Workflow.builder().name("rerunBesideAnswer").maxConcurrency(1)
                        .edges(new Edge(start, b), new Edge(start, again), new Edge(b, j)).build(), Set.of("a", "b")),
                new Shape(Workflow.builder().name("rerunBesideBudget").maxConcurrency(1)
                        .edges(new Edge(start, b), new Edge(start, again), new Edge(b, c)).build(), Set.of("a", "b"),
                        Map.of(new CompiledWorkflow.BackEdge("b", "c"), 1)),
                // What a resumed run can send on: into a join, over a budgeted edge, as one of several
                // outputs of a terminal that runs twice, or twice to one node.
                new Shape(Workflow.builder().name("rerunIntoJoin").edges(new Edge(start, again), new Edge(again, j))
                        .build(), Set.of("a")),
                new Shape(Workflow.builder().name("rerunOverBudget").edges(new Edge(start, again),
                        new Edge(again, again, new Route.Tag("again")),
                        new Edge(again, c, new Route.Tag("done"))).build(), Set.of("a"),
                        Map.of(new CompiledWorkflow.BackEdge("a", "a"), 1)),
                new Shape(Workflow.builder().name("rerunTerminalTwice").edges(new Edge(start, b),
                        new Edge(b, again, new Route.Tag("x")), new Edge(b, again, new Route.Tag("y"))).build(),
                        Set.of("a")),
                new Shape(Workflow.builder().name("rerunSendsTwice").edges(new Edge(start, again),
                        new Edge(again, b, new Route.Tag("x")), new Edge(again, b, new Route.Tag("y"))).build(),
                        Set.of("a")),
                new Shape(Workflow.builder().name("rerunForks").edges(new Edge(start, again), new Edge(again, b),
                        new Edge(again, c)).build(), Set.of("a")),
                // Its target can park on the first traversal while the second still waits.
                new Shape(Workflow.builder().name("rerunBudgetTwice").edges(new Edge(start, again),
                        new Edge(again, b, new Route.Tag("x")), new Edge(again, b, new Route.Tag("y"))).build(),
                        Set.of("a", "b"), Map.of(new CompiledWorkflow.BackEdge("a", "b"), 2)),
                // The same under a cap: each outcome also gives its permit back.
                new Shape(Workflow.builder().name("rerunCappedIntoJoin").maxConcurrency(1)
                        .edges(new Edge(start, again), new Edge(again, j)).build(), Set.of("a")),
                new Shape(Workflow.builder().name("rerunCappedForks").maxConcurrency(1).edges(new Edge(start, again),
                        new Edge(again, b), new Edge(again, c), new Edge(again, j)).build(), Set.of("a")),
                new Shape(Workflow.builder().name("rerunCappedOverBudget").maxConcurrency(1)
                        .edges(new Edge(start, again), new Edge(again, again, new Route.Tag("again")),
                                new Edge(again, c, new Route.Tag("done"))).build(), Set.of("a"),
                        Map.of(new CompiledWorkflow.BackEdge("a", "a"), 1)),
                new Shape(Workflow.builder().name("rerunCappedTerminalTwice").maxConcurrency(1)
                        .edges(new Edge(start, b), new Edge(b, again, new Route.Tag("x")),
                                new Edge(b, again, new Route.Tag("y"))).build(), Set.of("a")),
                new Shape(Workflow.builder().name("rerunCappedSendsTwice").maxConcurrency(1)
                        .edges(new Edge(start, again), new Edge(again, b, new Route.Tag("x")),
                                new Edge(again, b, new Route.Tag("y"))).build(), Set.of("a")));
    }

    private record Probe(PetriWorkflow node, Map<String, Integer> marking, TurnModel.Roles roles) {}

    private record Candidate(String shape, Probe probe, WorkflowTopologyProbeTest.Mutant mutant) {
        String verify() {
            return outcome(probe.node().turnClaims(mutant.build().get(), K, true));
        }

        /** A reached observation is already a witness; a prefix without one proves nothing. */
        boolean reachesObservation(int limit) {
            var model = TurnModel.of(mutant.build().get(), probe.roles(), probe.marking(), List.of(), K,
                    TurnModel.Client.FREE, true);
            if (!model.faults().isEmpty()) model = TurnModel.beforeFault(model);
            var initial = MarkingState.builder();
            model.marking().forEach((p, count) -> initial.tokens(Place.of(p, Object.class), count));
            var graph = StateClassGraph.build(WorkflowQueues.project(model.net(), model.queues()),
                    initial.build(), limit);
            return graph.stateClasses().stream().anyMatch(s -> s.marking().hasTokensInAny(OBSERVATIONS));
        }
    }

    /**
     * A resumed run ends as a first run does, so each way a first run can end
     * on any probe shape needs a shape where a resumed run ends that way:
     * otherwise its rules are never generated, and so never probed. A join's
     * outcomes, which rearm its arrivals, are not a resumed run's.
     */
    @Test
    void every_outcome_of_a_first_run_is_probed_for_a_resumed_run() {
        var first = new TreeSet<String>();
        var resumed = new TreeSet<String>();
        var nets = new ArrayList<>(WorkflowTopologyProbeTest.shapes().values().stream().map(s -> s.get()).toList());
        shapes().forEach(s -> nets.add(WorkflowCompiler.compile(s.workflow(), s.budgets(), s.interruptible())));
        for (var compiled : nets) {
            var names = compiled.nodes().stream().map(Node::name).collect(Collectors.toSet());
            for (var mutant : mutants(compiled.structure(), names)) {
                String rule = mutant.rule();
                if (rule.startsWith("Wf_N_Run offers ") && !rule.contains("/rearm/")) {
                    first.add(rule.substring("Wf_N_Run offers ".length()));
                } else if (rule.startsWith("Wf_N_ResumeRun offers ")) {
                    resumed.add(rule.substring("Wf_N_ResumeRun offers ".length()));
                }
            }
        }
        assertThat(first).isNotEmpty();
        first.removeAll(resumed);
        assertWithMessage("outcomes of a first run that no shape gives a resumed run").that(first).isEmpty();
    }

    @Test
    @EnabledIf("z3Available")
    void resume_transfers_and_guards_have_counterexamples_when_removed() throws Exception {
        var byRule = new TreeMap<String, List<Candidate>>();
        var nodes = new ArrayList<PetriWorkflow>();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor();
             var pool = new ForkJoinPool(Math.min(4, Runtime.getRuntime().availableProcessors()))) {
            try {
                for (var shape : shapes()) {
                    var compiled = WorkflowCompiler.compile(shape.workflow(), shape.budgets(), shape.interruptible());
                    var node = PetriWorkflow.builder(compiled).orchestratorExecutor(executor).build();
                    nodes.add(node);
                    collectProbe(shape, compiled, node, byRule);
                }
                var open = pool.submit(() -> byRule.entrySet().parallelStream().map(e ->
                        Map.entry(e.getKey(), withoutWitness(e.getValue())))
                        .filter(e -> !e.getValue().isEmpty()).toList()).get();
                assertWithMessage("resume rules with no violating witness at k=%s", K).that(open).isEmpty();
            } finally {
                nodes.forEach(PetriWorkflow::close);
            }
        }
        assertWithMessage("missing resume phase, suspension or abort probes").that(byRule.keySet()).containsAtLeast(
                "no Wf_Resume", "no Wf_ResumeReady", "no Wf_EndTurnWaiting_N", "no Wf_EndTurnUnclaimed",
                "no Wf_Match_N", "no Wf_Defer_N", "no Wf_Restore_N", "no Wf_AbortResume", "no Wf_AbortUnclaimed",
                "no Wf_N_Resume", "no Wf_N_ResumeRun");
        // The resumed run's guards are its own arcs, not the first run's: each needs its own witness.
        assertWithMessage("missing resumed-run guards").that(byRule.keySet()).containsAtLeast(
                "Wf_N_ResumeRun takes wf/N/resume", "Wf_N_ResumeRun takes wf/N/idle",
                "Wf_N_ResumeRun takes wf/concurrency", "Wf_N_ResumeRun reads wf/turnActive",
                "Wf_N_ResumeRun is inhibited by wf/failed", "Wf_N_ResumeRun is inhibited by turnAbort",
                "Wf_N_ResumeRun reads wf/quiet"); // its outcomes: every_outcome_of_a_first_run_is_probed_for_a_resumed_run
    }

    private static void collectProbe(Shape shape, CompiledWorkflow compiled, PetriWorkflow node,
                                     Map<String, List<Candidate>> byRule) {
        var name = shape.workflow().name();
        var run = node.net(false);
        if (name.equals("single")) {
            requireProofs(node, run, name, 1);
            assertWithMessage("interruptible public verification").that(outcome(node.verify(K))).isEqualTo("all proven");
        }
        requireProofs(node, run, name, K);
        var marking = compiled.initialMarking().entrySet().stream()
                .collect(Collectors.toMap(e -> e.getKey().name(), e -> e.getValue().size()));
        var probe = new Probe(node, marking, node.turnRoles());
        var names = compiled.nodes().stream().map(Node::name).collect(Collectors.toSet());
        // Probe the delta, including new arcs on existing transitions. Shared rules
        // are already exercised by WorkflowTopologyProbeTest's non-resumable shapes.
        var stock = mutants(WorkflowCompiler.compile(shape.workflow(), shape.budgets()).structure(), names).stream()
                .map(WorkflowTopologyProbeTest.Mutant::rule).collect(Collectors.toSet());
        for (var mutant : mutants(run, names)) {
            if (!stock.contains(mutant.rule())) {
                byRule.computeIfAbsent(mutant.rule(), rule -> new ArrayList<>()).add(new Candidate(name, probe, mutant));
            }
        }
    }

    private static List<String> withoutWitness(List<Candidate> candidates) {
        if (candidates.stream().anyMatch(c -> c.reachesObservation(WITNESS_CLASSES))) return List.of();
        // Missing transitions usually strand work. Look for a deeper safety
        // witness for arc mutations before asking for full turn verdicts.
        if (!candidates.getFirst().mutant().name().startsWith("no ")
                && candidates.reversed().stream().anyMatch(c -> c.reachesObservation(DEEP_WITNESS_CLASSES))) {
            return List.of();
        }
        var tried = new ArrayList<String>();
        for (var candidate : candidates) {
            var result = candidate.verify();
            if (result.startsWith("VIOLATED")) return List.of();
            tried.add(candidate.shape() + ": " + candidate.mutant().name() + ": " + result);
        }
        return tried;
    }

    private static void requireProofs(PetriWorkflow node, PetriNet run, String name, int k) {
        var proofs = node.turnClaims(run, k);
        assertWithMessage("%s accounting at k=%s", name, k).that(proofs).containsKey("one end or abort per input");
        assertWithMessage("%s abort recovery at k=%s", name, k).that(proofs).containsKey("recovers from an abort");
        assertWithMessage("%s at k=%s: %s", name, k, proofs.entrySet().stream()
                .filter(p -> !p.getValue().isProven()).toList()).that(outcome(proofs)).isEqualTo("all proven");
    }
}
