package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.fn;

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
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.libpetri.core.Arc;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Transition;
import org.libpetri.smt.SmtVerificationResult;
import org.libpetri.smt.SmtVerifier;

/**
 * The compiled topology has no mechanism the claims do not need: on a set
 * of probe shapes, each mutant of a run net that drops one transition, or
 * one input, output, XOR alternative, read, inhibitor or reset, is checked with the turn claims
 * ({@link PetriWorkflow#turnClaims(PetriNet, int)}), including readiness
 * and the resource bounds on the unfolded net. Every rule of the
 * compiler that put such an arc down (a mutant with its node names taken
 * out) is Violated on at least one shape. A mutant still Proven on a shape
 * is an arc that shape's other arcs imply; a rule Proven on every shape
 * would be a mechanism no claim needs, which the compiler must not emit.
 * Each base net is Proven first. Stop trying instances of a rule once a
 * counterexample witnesses it; never treat an Unknown as a counterexample.
 */
class WorkflowTopologyProbeTest {

    static boolean z3Available() {
        return SmtVerifier.z3Available();
    }

    private static final int K = 2;

    /** The probe shapes, by name. */
    static Map<String, Supplier<CompiledWorkflow>> shapes() {
        var shapes = new LinkedHashMap<String, Supplier<CompiledWorkflow>>();
        shapes.put("retried", () -> WorkflowCompiler.compile(Workflow.builder().name("wf")
                .edges(new Edge(Start.INSTANCE, retried("a", 3))).build()));
        // A cancelled sibling can hold a permit when the other run fails.
        // With a cap of one, this hand-back cannot fire.
        shapes.put("cappedPair", () -> WorkflowCompiler.compile(Workflow.builder().name("wf").maxConcurrency(2)
                .edges(new Edge(Start.INSTANCE, fn("a")), new Edge(Start.INSTANCE, fn("b"))).build()));
        shapes.put("cappedRetry", () -> WorkflowCompiler.compile(Workflow.builder().name("wf").maxConcurrency(2)
                .edges(new Edge(Start.INSTANCE, retried("a", 3)), new Edge(Start.INSTANCE, fn("b"))).build()));
        shapes.put("arrival", () -> {
            var a = fn("a");
            return WorkflowCompiler.compile(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                    new Edge(a, JoinNode.create("j"))).build());
        });
        shapes.put("budgetedStart", () -> WorkflowCompiler.compile(Workflow.builder().name("wf")
                .edges(new Edge(Start.INSTANCE, JoinNode.create("j"))).build(),
                Map.of(new CompiledWorkflow.BackEdge(Start.INSTANCE.name(), "j"), 1)));
        shapes.put("budgetedDelivery", () -> {
            var a = fn("a");
            return WorkflowCompiler.compile(Workflow.builder().name("wf").maxConcurrency(1)
                    .edges(new Edge(Start.INSTANCE, a), new Edge(a, JoinNode.create("j")), new Edge(a, fn("s")))
                    .build(), Map.of(new CompiledWorkflow.BackEdge("a", "j"), 1));
        });
        shapes.put("joinRetried", () -> {
            var j = JoinNode.create("j");
            var s = fn("s");
            var a = retried("a", 3);
            return WorkflowCompiler.compile(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                    new Edge(Start.INSTANCE, s), new Edge(a, j), new Edge(s, j)).build());
        });
        shapes.put("fanOut", () -> {
            var x = fn("x");
            return WorkflowCompiler.compile(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, x),
                    new Edge(Start.INSTANCE, retried("y", 2)), new Edge(x, fn("z"))).build());
        });
        shapes.put("joinBeside", () -> {
            var j = JoinNode.create("j");
            var a = fn("a");
            return WorkflowCompiler.compile(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                    new Edge(Start.INSTANCE, j), new Edge(Start.INSTANCE, fn("c")), new Edge(a, j)).build());
        });
        shapes.put("capped", () -> {
            var x = fn("x");
            return WorkflowCompiler.compile(Workflow.builder().name("wf").maxConcurrency(1)
                    .edges(new Edge(Start.INSTANCE, x), new Edge(Start.INSTANCE, fn("y")), new Edge(x, fn("z")))
                    .build());
        });
        shapes.put("loop", () -> {
            var a = fn("a");
            var b = fn("b");
            return WorkflowCompiler.compile(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                    new Edge(a, b), new Edge(b, a, tag("again")), new Edge(b, fn("t"), tag("done"))).build(),
                    Map.of(new CompiledWorkflow.BackEdge("b", "a"), 2));
        });
        shapes.put("joinOnCycle", () -> {
            var a = fn("a");
            var b = fn("b");
            var j = JoinNode.create("j");
            var r = fn("r");
            return WorkflowCompiler.compile(Workflow.builder().name("wf").maxConcurrency(1)
                    .edges(new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, b), new Edge(a, j),
                            new Edge(b, j), new Edge(j, r), new Edge(r, a, tag("again"))).build(),
                    Map.of(new CompiledWorkflow.BackEdge("r", "a"), 1));
        });
        shapes.put("routedJoin", () -> {
            var r = fn("r");
            var p = fn("p");
            var j = JoinNode.create("j");
            return WorkflowCompiler.compile(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, r),
                    new Edge(r, p, tag("x")), new Edge(Start.INSTANCE, j), new Edge(p, j)).build());
        });
        shapes.put("twice", () -> twice(Map.of()));
        shapes.put("twiceBudgeted", () -> twice(Map.of(new CompiledWorkflow.BackEdge("r", "p"), 2)));
        shapes.put("loopBeside", () -> {
            var a = fn("a");
            return WorkflowCompiler.compile(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, fn("x")),
                    new Edge(Start.INSTANCE, a), new Edge(a, a, tag("again")), new Edge(a, fn("t"), tag("done"))).build(),
                    Map.of(new CompiledWorkflow.BackEdge("a", "a"), 1));
        });
        shapes.put("conflictJoin", () -> WorkflowCompiler.compile(Workflow.builder().name("wf").maxConcurrency(1).edges(
                new Edge(Start.INSTANCE, fn("x")), new Edge(Start.INSTANCE, fn("y")),
                new Edge(Start.INSTANCE, JoinNode.create("j"))).build()));
        // Two outputs can conflict before a third terminal's arrival is installed.
        shapes.put("conflictArrival", () -> {
            var a = fn("a");
            return WorkflowCompiler.compile(Workflow.builder().name("wf").maxConcurrency(1).edges(
                    new Edge(Start.INSTANCE, a), new Edge(a, fn("x")), new Edge(a, fn("y")),
                    new Edge(a, JoinNode.create("j"))).build());
        });
        shapes.put("conflictBeforeDelivery", () -> {
            var a = fn("a");
            return WorkflowCompiler.compile(Workflow.builder().name("wf").maxConcurrency(1).edges(
                    new Edge(Start.INSTANCE, fn("x")), new Edge(Start.INSTANCE, fn("y")),
                    new Edge(Start.INSTANCE, a), new Edge(a, JoinNode.create("j"))).build());
        });
        shapes.put("unboundedFork", () -> {
            var a = fn("a");
            return WorkflowCompiler.compile(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                    new Edge(a, a, tag("again")), new Edge(a, fn("t"))).build());
        });
        return shapes;
    }

    // A repeated destination can be either a trigger or a budgeted edge.
    private static CompiledWorkflow twice(Map<CompiledWorkflow.BackEdge, Integer> budgets) {
        var r = fn("r");
        var p = fn("p");
        return WorkflowCompiler.compile(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, r),
                new Edge(r, p, tag("x")), new Edge(r, p, tag("y"))).build(), budgets);
    }

    private static Route tag(String label) {
        return new Route.Tag(label);
    }

    private static Node retried(String name, int attempts) {
        return FunctionNodes.builder(Object.class, String.class).name(name)
                .config(NodeConfig.builder().retryConfig(RetryConfig.builder().maxAttempts(attempts)
                        .initialDelay(Duration.ofMillis(10)).backoffFactor(2).jitter(0).build()).build())
                .body((ctx, in) -> name).build();
    }

    /** One mutant: what it drops, the rule that put it down, and the mutated run net. */
    record Mutant(String name, String rule, Supplier<PetriNet> build) {}

    record Witness(String shape, String mutant, String outcome) {}

    @Test
    @EnabledIf("z3Available")
    void every_mechanism_of_the_compiled_topology_is_needed_by_a_claim() throws Exception {
        var guards = new TreeMap<String, Witness>();
        var open = new TreeMap<String, List<String>>();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor();
             var pool = new ForkJoinPool(Math.min(4, Runtime.getRuntime().availableProcessors()))) {
            for (var shape : shapes().entrySet()) {
                long started = System.nanoTime();
                CompiledWorkflow compiled = shape.getValue().get();
                PetriWorkflow node = PetriWorkflow.builder(compiled).orchestratorExecutor(executor).build();
                PetriNet run = node.net(false);
                assertWithMessage("base %s", shape.getKey()).that(outcome(node.turnClaims(run, K)))
                        .isEqualTo("all proven");
                Set<String> nodes = compiled.nodes().stream().map(Node::name).collect(Collectors.toSet());
                var byRule = mutants(run, nodes).stream().filter(m -> !guards.containsKey(m.rule()))
                        .collect(Collectors.groupingBy(Mutant::rule));
                var tried = new java.util.concurrent.atomic.LongAdder();
                var outcomes = pool.submit(() -> byRule.entrySet().parallelStream().map(entry -> {
                    for (var m : entry.getValue()) {
                        tried.increment();
                        String result = outcome(node.turnClaims(m.build().get(), K, true));
                        assertWithMessage("%s: %s", shape.getKey(), m.name()).that(result).doesNotContain("UNKNOWN");
                        if (result.startsWith("VIOLATED")) {
                            return Map.entry(entry.getKey(), new Witness(shape.getKey(), m.name(), result));
                        }
                    }
                    return Map.entry(entry.getKey(), new Witness(shape.getKey(), "", "all proven"));
                }).toList()).get();
                outcomes.forEach(e -> {
                    if (e.getValue().outcome().startsWith("VIOLATED")) {
                        guards.put(e.getKey(), e.getValue());
                        open.remove(e.getKey());
                    } else {
                        open.computeIfAbsent(e.getKey(), key -> new ArrayList<>()).add(shape.getKey());
                    }
                });
                System.out.printf("probe %s: %d places, %d transitions, %d mutants, %.2f s%n", shape.getKey(),
                        run.places().size(), run.transitions().size(), tried.sum(), (System.nanoTime() - started) / 1e9);
            }
        }
        guards.forEach((rule, w) -> System.out.printf("%s: %s (%s: %s)%n", rule, w.shape(), w.mutant(), w.outcome()));
        assertThat(guards).isNotEmpty();
        assertWithMessage("rules no claim needs at k=%s", K).that(open).isEmpty();
    }

    static String outcome(Map<String, SmtVerificationResult> results) {
        var bad = new ArrayList<String>();
        results.forEach((claim, r) -> {
            if (!r.isProven()) {
                bad.add((r.isViolated() ? "VIOLATED " : "UNKNOWN ") + claim);
            }
        });
        return bad.isEmpty() ? "all proven" : String.join("; ", bad);
    }

    /** Build a mutant only when this rule still needs a witness. */
    static List<Mutant> mutants(PetriNet net, Set<String> nodes) {
        var out = new ArrayList<Mutant>();
        for (Transition t : net.transitions()) {
            String n = t.name();
            String rule = rule(n, nodes);
            out.add(new Mutant("no " + n, "no " + rule, () -> replaced(net, n, x -> null)));
            for (var in : t.inputSpecs()) {
                out.add(new Mutant(n + " without input " + in.place().name(),
                        rule + " takes " + rule(in.place().name(), nodes),
                        () -> replaced(net, n, x -> without(x, a -> a != in))));
            }
            if (t.outputSpec() != null) {
                outputs(net, nodes, t, out);
            }
            for (var r : t.reads()) {
                out.add(new Mutant(n + " without read " + r.place().name(),
                        rule + " reads " + rule(r.place().name(), nodes), () -> replaced(net, n, x -> without(x, a -> a != r))));
            }
            for (var i : t.inhibitors()) {
                out.add(new Mutant(n + " without inhibitor " + i.place().name(),
                        rule + " is inhibited by " + rule(i.place().name(), nodes),
                        () -> replaced(net, n, x -> without(x, a -> a != i))));
            }
            for (var r : t.resets()) {
                out.add(new Mutant(n + " without reset " + r.place().name(),
                        rule + " resets " + rule(r.place().name(), nodes), () -> replaced(net, n, x -> without(x, a -> a != r))));
            }
        }
        return out;
    }

    /**
     * Remove one write in one alternative, not that place from every branch.
     * A singleton's only write is the alternative itself: IO-011/012 does
     * not allow an empty leg or two legs with the same effects.
     */
    private static void outputs(PetriNet net, Set<String> nodes, Transition t, List<Mutant> out) {
        var branches = t.outputSpec().enumerateBranches();
        String n = t.name();
        for (var branch : branches) {
            String choice = branch.stream().map(p -> rule(p.name(), nodes)).sorted().collect(Collectors.joining("+"));
            String key = rule(n, nodes);
            if (branches.size() > 1) {
                out.add(new Mutant(n + " without alternative " + choice, key + " offers " + choice,
                        () -> replaced(net, n, x -> omit(x, branches, branch, null))));
                if (branch.size() == 1) {
                    continue;
                }
            }
            for (var p : branch) {
                out.add(new Mutant(n + " without output " + p.name() + " in " + choice,
                        key + " delivers " + rule(p.name(), nodes) + " in " + choice,
                        () -> replaced(net, n, x -> omit(x, branches, branch, p))));
            }
        }
    }

    private static Transition omit(Transition t, List<Set<Place<?>>> branches, Set<Place<?>> branch, Place<?> write) {
        var choices = new LinkedHashSet<>(branches);
        choices.remove(branch);
        if (write != null && branch.size() > 1) {
            var kept = new LinkedHashSet<>(branch);
            kept.remove(write);
            choices.add(kept);
        }
        var legs = choices.stream().map(c -> (Arc.Out) Arc.Out.and(c.toArray(Place<?>[]::new))).toList();
        Arc.Out output = switch (legs.size()) {
            case 0 -> null;
            case 1 -> legs.getFirst();
            default -> new Arc.Out.Xor(legs);
        };
        return rebuilt(t, a -> true, output);
    }

    // START is an endpoint of the same budgeted edges as a node. Match
    // its full name before treating underscores as segment separators.
    private static final Pattern SEGMENT = Pattern.compile(Pattern.quote(Start.INSTANCE.name()) + "|[^/_>-]+");

    /** {@code name} with every segment that names a node (or START) as {@code N}: the rule behind it. */
    static String rule(String name, Set<String> nodes) {
        var m = SEGMENT.matcher(name);
        var sb = new StringBuilder();
        while (m.find()) {
            String seg = m.group();
            m.appendReplacement(sb, nodes.contains(seg) || seg.equals(Start.INSTANCE.name()) ? "N"
                    : seg.matches("\\d+") ? "I" : seg);
        }
        m.appendTail(sb);
        // The same generator emits a conflict end for every subset size.
        return sb.toString().replaceFirst("^Wf_EndTurnConflict(_N){2,}$", "Wf_EndTurnConflict_subset");
    }

    static Transition without(Transition t, Predicate<Object> keep) {
        return rebuilt(t, keep, t.outputSpec());
    }

    private static Transition rebuilt(Transition t, Predicate<Object> keep, Arc.Out output) {
        var b = Transition.builder(t.name()).timing(t.timing()).priority(t.priority()).action(t.action());
        var ins = t.inputSpecs().stream().filter(keep).toArray(Arc.In[]::new);
        if (ins.length > 0) {
            b.inputs(ins);
        }
        if (output != null) {
            b.outputs(output);
        }
        t.reads().stream().filter(keep).forEach(b::readArc);
        t.inhibitors().stream().filter(keep).forEach(b::inhibitorArc);
        t.resets().stream().filter(keep).forEach(b::resetArc);
        return b.build();
    }

    static PetriNet replaced(PetriNet net, String name, UnaryOperator<Transition> change) {
        var b = PetriNet.builder(net.name());
        net.places().forEach(b::place);
        net.terminals().forEach(b::terminal);
        for (Transition t : net.transitions()) {
            Transition c = t.name().equals(name) ? change.apply(t) : t;
            if (c != null) {
                b.transition(c);
            }
        }
        return b.build();
    }
}
