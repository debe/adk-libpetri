package org.libpetri.adk.workflow;

import com.google.adk.agents.Context;
import com.google.adk.events.Event;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.JoinNode;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.NodeConfig;
import com.google.adk.workflow.NodeRunner;
import com.google.adk.workflow.RunNodeConfig;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nullable;
import org.libpetri.adk.Experimental;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.subnet.SubnetActions;
import org.libpetri.core.Arc;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Transition;
import org.libpetri.core.TransitionAction;
import org.libpetri.core.TransitionContext;

/**
 * Compiles an ADK Java 2.0 {@link Workflow} into a net whose transitions run
 * each node through ADK's own node runner, as the Python port's
 * {@code compile_workflow} does (ADR 0014). A node runs as a child of the
 * turn's workflow node, as {@link com.google.adk.agents.Context#runNode} runs
 * it; the package's {@code ChildRuns} also reads the child's run id, branch
 * and routes from ADK's classes, which have no public API for them yet.
 *
 * <p>This slice compiles a route-free DAG: fan-out from START and from nodes,
 * fan-in through a {@link JoinNode}, {@link Workflow#maxConcurrency()}, and
 * exactly one terminal node. Every node then runs once per turn. Everything
 * else is refused with a {@link WorkflowTranslationException} that names
 * each construct, never approximated. Places and transitions carry the
 * Python compiler's names:
 *
 * <pre>
 *   userIn + turnPermit --Wf_Start--> wf/turnActive + each START destination
 *   wf/N/trigger + wf/N/idle [+ wf/concurrency] --Wf_N_Run-->
 *       xor(idle [+ permit] + each successor's place | idle [+ permit] | idle [+ permit] + wf/failed)
 *   wf/J/from/P (one per predecessor) + wf/J/idle --Wf_J_Run--> as above
 *   wf/turnActive + wf/T/terminalOutput --Wf_EndTurnOutput_T (-100)--> eventOut + turnPermit
 *   wf/turnActive --Wf_EndTurnEmpty (-100)--> eventOut + turnPermit
 *   wf/turnActive + wf/failed --Wf_EndTurnFailed (-90)--> eventOut + turnPermit
 * </pre>
 *
 * A successor's place is {@code wf/S/trigger}, or {@code wf/S/from/N} for a
 * join (START arrives as {@code __START__}). The terminal node runs with
 * {@code useAsOutput}, so its output becomes the workflow node's own, on the
 * node's own event, as in a native run. The first failure cancels the node
 * runs still in flight, as ADK's scheduler does.
 */
@Experimental
public final class WorkflowCompiler {

    /**
     * The turn's node input: the user's message for a root workflow, or a
     * parent's node input, which may be null (wrapped, since a place holds no null).
     */
    public static final Place<WfToken> INPUT = Place.of(AdkColours.USER_IN.name(), WfToken.class);
    public static final Place<Void> TURN_ACTIVE = Place.of("wf/turnActive", Void.class);
    public static final Place<WorkflowFailure> FAILED = Place.of("wf/failed", WorkflowFailure.class);
    /**
     * Read by every turn end. Nothing in this slice takes it yet; it is kept
     * so the ends keep Python's arcs when bookkeeping transitions arrive.
     */
    public static final Place<Void> QUIET = Place.of("wf/quiet", Void.class);
    /** The workflow's {@code maxConcurrency} permits, when it sets one. */
    public static final Place<Void> CONCURRENCY = Place.of("wf/concurrency", Void.class);

    /**
     * A node run's input, with where its producer ran: the producer's branch
     * (null: the workflow's own) and whether the run takes a sub-branch of it,
     * as ADK's scheduler passes them.
     */
    public record WfToken(@Nullable Object input, @Nullable String branch, boolean useSubBranch) {
        public WfToken(@Nullable Object input) {
            this(input, null, false);
        }
    }

    /** A terminal node's output. */
    public record NodeOutput(String node, @Nullable Object output) {}

    /** A node run that failed, and why; the error is rethrown as the turn's. */
    public record WorkflowFailure(String node, Throwable error) {}

    /** A node that asked for input; a compiled workflow cannot wait yet. */
    public static final class NotInterruptibleException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        NotInterruptibleException(String node) {
            super("Node '" + node + "' asked for input, which a compiled workflow does not "
                    + "support yet: run it as a native Workflow.");
        }
    }

    public static Place<Void> idle(String node) {
        return Place.of("wf/" + node + "/idle", Void.class);
    }

    public static Place<WfToken> trigger(String node) {
        return Place.of("wf/" + node + "/trigger", WfToken.class);
    }

    /** A join's arrival from one predecessor ({@code __START__} for START). */
    public static Place<WfToken> from(String join, String predecessor) {
        return Place.of("wf/" + join + "/from/" + predecessor, WfToken.class);
    }

    public static Place<NodeOutput> terminal(String node) {
        return Place.of("wf/" + node + "/terminalOutput", NodeOutput.class);
    }

    public static String runTransition(String node) {
        return "Wf_" + node + "_Run";
    }

    public static final String START = "Wf_Start";
    public static final String END_EMPTY = "Wf_EndTurnEmpty";
    public static final String END_FAILED = "Wf_EndTurnFailed";

    public static String endOutput(String node) {
        return "Wf_EndTurnOutput_" + node;
    }

    private WorkflowCompiler() {}

    /**
     * Compiles {@code workflow}.
     *
     * @throws WorkflowTranslationException listing every construct this slice
     *                                      does not compile
     * @throws IllegalStateException        if this ADK release moved a member
     *                                      the compiled net reads (ADR 0014)
     */
    public static CompiledWorkflow compile(Workflow workflow) {
        ChildRuns.check();
        Graph graph = plan(workflow);
        return new CompiledWorkflow(workflow, graph.order(), structure(workflow, graph));
    }

    // -- the graph ------------------------------------------------------------

    /**
     * A workflow's DAG: each node's successors and predecessors in edge order
     * (START included, as ADK's {@code Graph} keeps them), the nodes in
     * topological order, and the terminal node.
     */
    record Graph(Map<Node, List<Node>> next, Map<Node, List<Node>> preds, List<Node> order,
                 @Nullable Node terminal) {

        List<Node> successors(Node node) {
            return next.getOrDefault(node, List.of());
        }

        List<Node> predecessors(Node node) {
            return preds.getOrDefault(node, List.of());
        }
    }

    /** The graph of {@code workflow}, as compiled: no checks beyond ordering. */
    static Graph graph(Workflow workflow) {
        var next = new LinkedHashMap<Node, List<Node>>();
        var preds = new LinkedHashMap<Node, LinkedHashSet<Node>>();
        for (Edge edge : workflow.edges()) {
            next.computeIfAbsent(edge.from(), k -> new ArrayList<>()).add(edge.to());
            preds.computeIfAbsent(edge.to(), k -> new LinkedHashSet<>()).add(edge.from());
        }
        var predLists = new LinkedHashMap<Node, List<Node>>();
        preds.forEach((node, from) -> predLists.put(node, List.copyOf(from)));
        // Kahn's order from START, successors in edge order: deterministic.
        var remaining = new HashMap<Node, Integer>();
        predLists.forEach((node, from) -> remaining.put(node, from.size()));
        var order = new ArrayList<Node>();
        var ready = new ArrayDeque<Node>(List.of(Start.INSTANCE));
        while (!ready.isEmpty()) {
            Node node = ready.poll();
            if (node != Start.INSTANCE) {
                order.add(node);
            }
            for (Node to : next.getOrDefault(node, List.of())) {
                if (remaining.merge(to, -1, Integer::sum) == 0) {
                    ready.add(to);
                }
            }
        }
        List<Node> terminals = order.stream().filter(n -> !next.containsKey(n)).toList();
        return new Graph(Collections.unmodifiableMap(next), Collections.unmodifiableMap(predLists),
                List.copyOf(order), terminals.size() == 1 ? terminals.get(0) : null);
    }

    // -- refusals -------------------------------------------------------------

    private static Graph plan(Workflow workflow) {
        var problems = new ArrayList<WorkflowTranslationException.Problem>();
        refuseWorkflowOptions(workflow, problems);
        for (Edge edge : workflow.edges()) {
            if (!edge.isUnconditional()) {
                problems.add(problem("route", edge.from().name(),
                        "edge " + edge.from().name() + " -> " + edge.to().name() + " is routed"));
            }
        }
        Graph graph = graph(workflow);
        if (graph.successors(Start.INSTANCE).isEmpty()) {
            problems.add(problem("empty", workflow.name(), "no edge leaves START"));
        }
        var unordered = new LinkedHashSet<Node>(graph.preds().keySet());
        unordered.removeAll(graph.order());
        // Left out of the order: the nodes on a cycle and those after one.
        unordered.stream().filter(n -> returnsTo(n, graph)).findFirst().ifPresent(on ->
                problems.add(problem("cycle", on.name(), "the graph returns to " + on.name())));
        // Every node, in edge order: one on or after a cycle never comes up
        // in the topological order, and its own constructs are named too.
        for (Node node : graph.preds().keySet()) {
            refuseNode(node, graph, problems);
        }
        List<String> terminals = graph.preds().keySet().stream()
                .filter(n -> graph.successors(n).isEmpty()).map(Node::name).toList();
        if (terminals.size() > 1) {
            problems.add(problem("terminals", workflow.name(), terminals.size()
                    + " terminal nodes " + terminals + ": a node run through Context.runNode "
                    + "gives its output to one useAsOutput child per turn"));
        }
        if (!problems.isEmpty()) {
            throw new WorkflowTranslationException(workflow.name(), problems);
        }
        return graph;
    }

    /** Whether a path of edges leads from {@code node} back to it. */
    private static boolean returnsTo(Node node, Graph graph) {
        var seen = new HashSet<Node>();
        var next = new ArrayDeque<Node>(graph.successors(node));
        while (!next.isEmpty()) {
            Node at = next.poll();
            if (at == node) {
                return true;
            }
            if (seen.add(at)) {
                next.addAll(graph.successors(at));
            }
        }
        return false;
    }

    private static void refuseWorkflowOptions(Workflow wf, List<WorkflowTranslationException.Problem> out) {
        String n = wf.name();
        refuseConfig(wf.config(), n, out);
        if (wf.outputSchema().isPresent()) {
            out.add(problem("outputSchema", n, "the workflow has an output schema"));
        }
        if (!wf.rerunOnResume()) {
            out.add(problem("rerunOnResume", n, "the workflow does not rerun on resume"));
        }
        if (wf.waitForOutput()) {
            out.add(problem("waitForOutput", n, "the workflow waits for output"));
        }
    }

    private static void refuseNode(Node node, Graph graph, List<WorkflowTranslationException.Problem> out) {
        String n = node.name();
        int preds = graph.predecessors(node).size();
        if (node instanceof JoinNode) {
            return; // a JoinNode has no options this slice refuses
        }
        if (!(node instanceof FunctionNode<?, ?>)) {
            String type = node.getClass().getSimpleName().isEmpty()
                    ? node.getClass().getName() : node.getClass().getSimpleName();
            out.add(problem("node type", n, n + " is a " + type
                    + (node.requiresAllPredecessors() ? " that requires all predecessors" : "")
                    + ", not a FunctionNode or JoinNode"));
            return;
        }
        if (preds > 1) {
            // It would run once per arrival: twice through a later join, which
            // ADK fires a timing-dependent number of times, or twice into the
            // terminal node, whose output a turn takes once.
            out.add(problem("fan-in", n, n + " has " + preds + " predecessors and is not a JoinNode"));
        }
        refuseConfig(node.config(), n, out);
        if (node.rerunOnResume()) {
            out.add(problem("rerunOnResume", n, n + " reruns on resume (a confirmation)"));
        }
        if (node.waitForOutput()) {
            out.add(problem("waitForOutput", n, n + " waits for output"));
        }
    }

    private static void refuseConfig(NodeConfig config, String n,
                                     List<WorkflowTranslationException.Problem> out) {
        if (config.retryConfig().isPresent()) {
            out.add(problem("retry", n, n + " has a retry policy"));
        }
        if (config.timeout().isPresent()) {
            out.add(problem("timeout", n, n + " has a timeout"));
        }
    }

    private static WorkflowTranslationException.Problem problem(String construct, String node,
                                                                String detail) {
        return new WorkflowTranslationException.Problem(construct, node, detail);
    }

    // -- structure ------------------------------------------------------------

    /** Where {@code to} takes an arrival from {@code from}. */
    static Place<WfToken> destination(Node from, Node to) {
        return to.requiresAllPredecessors() ? from(to.name(), from.name()) : trigger(to.name());
    }

    /** The places a node run takes from: its trigger, or a join's arrivals. */
    private static List<Place<WfToken>> arrivals(Node node, Graph graph) {
        if (!node.requiresAllPredecessors()) {
            return List.of(trigger(node.name()));
        }
        return graph.predecessors(node).stream().map(p -> from(node.name(), p.name())).toList();
    }

    /** The triggers: work a turn has not done yet, which holds the turn open. */
    static List<Place<WfToken>> triggers(Graph graph) {
        return graph.order().stream().filter(n -> !n.requiresAllPredecessors())
                .map(n -> trigger(n.name())).toList();
    }

    /**
     * The join arrivals. Like the Python port's, they are pending, not work:
     * once every node is idle an arrival still waiting for its siblings can
     * never be joined (a run that ADK cancels sends nothing on), so it does
     * not hold the turn open, and every turn end clears it.
     */
    static List<Place<WfToken>> pending(Graph graph) {
        return graph.order().stream().filter(Node::requiresAllPredecessors)
                .flatMap(n -> arrivals(n, graph).stream()).toList();
    }

    private static PetriNet structure(Workflow workflow, Graph graph) {
        Node last = graph.terminal();
        boolean capped = workflow.maxConcurrency().isPresent();
        Place<?>[] idles = graph.order().stream().map(n -> idle(n.name())).toArray(Place<?>[]::new);
        Place<?>[] work = triggers(graph).toArray(Place<?>[]::new);
        Place<?>[] pending = pending(graph).toArray(Place<?>[]::new);
        Place<?>[] endReads = concat(new Place<?>[] {QUIET}, idles);
        Place<?>[] startDests = graph.successors(Start.INSTANCE).stream()
                .map(to -> destination(Start.INSTANCE, to)).toArray(Place<?>[]::new);

        var net = PetriNet.builder("Workflow_" + workflow.name());
        net.transition(Transition.builder(START)
                .inputs(Arc.In.one(INPUT), Arc.In.one(AdkColours.TURN_PERMIT))
                .outputs(Arc.Out.and(concat(new Place<?>[] {TURN_ACTIVE}, startDests)))
                .reads(idles)
                .inhibitors(concat(concat(work, pending), new Place<?>[] {terminal(last.name()), FAILED}))
                .build());
        for (Node node : graph.order()) {
            String n = node.name();
            var inputs = new ArrayList<Arc.In>();
            arrivals(node, graph).forEach(p -> inputs.add(Arc.In.one(p)));
            inputs.add(Arc.In.one(idle(n)));
            Place<?>[] giveBack = capped ? new Place<?>[] {idle(n), CONCURRENCY} : new Place<?>[] {idle(n)};
            if (capped) {
                inputs.add(Arc.In.one(CONCURRENCY));
            }
            Place<?>[] onward = node == last
                    ? new Place<?>[] {terminal(n)}
                    : graph.successors(node).stream().map(to -> destination(node, to))
                            .toArray(Place<?>[]::new);
            var run = Transition.builder(runTransition(n))
                    .inputs(inputs.toArray(Arc.In[]::new))
                    .outputs(Arc.Out.xor(
                            Arc.Out.and(concat(giveBack, onward)),
                            Arc.Out.and(giveBack),
                            Arc.Out.and(concat(giveBack, new Place<?>[] {FAILED}))))
                    .inhibitor(FAILED);
            if (node == last) {
                // A terminal run replaces the node's earlier output.
                run.reset(terminal(n));
            }
            net.transition(run.build());
        }
        net.transition(Transition.builder(endOutput(last.name()))
                .inputs(Arc.In.one(TURN_ACTIVE), Arc.In.one(terminal(last.name())))
                .outputs(Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT))
                .reads(endReads)
                .inhibitors(concat(work, new Place<?>[] {FAILED}))
                .resets(pending)
                .priority(-100)
                .build());
        net.transition(Transition.builder(END_EMPTY)
                .inputs(Arc.In.one(TURN_ACTIVE))
                .outputs(Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT))
                .reads(endReads)
                .inhibitors(concat(work, new Place<?>[] {terminal(last.name()), FAILED}))
                .resets(pending)
                .priority(-100)
                .build());
        net.transition(Transition.builder(END_FAILED)
                .inputs(Arc.In.one(TURN_ACTIVE), Arc.In.atLeast(1, FAILED))
                .outputs(Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT))
                .reads(endReads)
                .resets(concat(concat(work, pending), new Place<?>[] {terminal(last.name())}))
                .priority(-90)
                .build());
        return net.build();
    }

    private static Place<?>[] concat(Place<?>[] a, Place<?>[] b) {
        var out = new Place<?>[a.length + b.length];
        System.arraycopy(a, 0, out, 0, a.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }

    // -- actions --------------------------------------------------------------

    /** The run net: {@code compiled}'s structure with each transition's action bound to {@code scope}. */
    static PetriNet bind(CompiledWorkflow compiled, TurnScope scope) {
        Workflow workflow = compiled.workflow();
        Graph graph = graph(workflow);
        boolean capped = workflow.maxConcurrency().isPresent();
        var actions = new LinkedHashMap<String, TransitionAction>();
        List<Node> startTo = graph.successors(Start.INSTANCE);
        actions.put(START, ctx -> {
            WfToken input = ctx.input(INPUT);
            ctx.output(TURN_ACTIVE, (Void) null);
            for (Node to : startTo) {
                // ADK gives each of several START successors its own sub-branch.
                ctx.output(destination(Start.INSTANCE, to),
                        new WfToken(input.input(), null, startTo.size() > 1));
            }
            return CompletableFuture.completedFuture(null);
        });
        for (Node node : graph.order()) {
            actions.put(runTransition(node.name()), run(node, graph, capped, scope));
        }
        String name = workflow.name();
        actions.put(endOutput(graph.terminal().name()), end(name));
        actions.put(END_EMPTY, end(name));
        actions.put(END_FAILED, ctx -> {
            // The first failure is the turn's, as ADK's scheduler stops at it.
            List<WorkflowFailure> failures = ctx.inputs(FAILED);
            scope.fail(failures.get(0).error());
            return end(name).execute(ctx);
        });
        return SubnetActions.bindComposed(compiled.structure(), actions);
    }

    private static TransitionAction end(String workflow) {
        return ctx -> {
            ctx.output(AdkColours.EVENT_OUT, Event.builder()
                    .id(UUID.randomUUID().toString())
                    .invocationId("")
                    .author(workflow)
                    .build());
            ctx.output(AdkColours.TURN_PERMIT, (Void) null);
            return CompletableFuture.completedFuture(null);
        };
    }

    /** What a node run is handed: its input and where ADK runs it. */
    private record Call(@Nullable Object input, RunNodeConfig config) {}

    /** The run's input and config, from its trigger or, for a join, from every arrival. */
    private static Call call(TransitionContext ctx, Node node, Graph graph, boolean useAsOutput,
                             Context turn) {
        var config = RunNodeConfig.builder().useAsOutput(useAsOutput);
        if (!node.requiresAllPredecessors()) {
            WfToken token = ctx.input(trigger(node.name()));
            return new Call(token.input(), config.useSubBranch(token.useSubBranch())
                    .overrideBranch(token.branch()).build());
        }
        // ADK's barrier: each predecessor's output by name, in edge order, on
        // the common prefix of their branches (START's is the workflow's own).
        String own = turn.invocationContext().branch().orElse(null);
        var inputs = new LinkedHashMap<String, Object>();
        var branches = new ArrayList<String>();
        for (Node pred : graph.predecessors(node)) {
            WfToken token = ctx.input(from(node.name(), pred.name()));
            inputs.put(pred.name(), token.input());
            branches.add(pred == Start.INSTANCE ? own : token.branch());
        }
        return new Call(Collections.unmodifiableMap(inputs),
                config.overrideBranch(commonBranchPrefix(branches)).build());
    }

    /** ADK's {@code Scheduler.commonBranchPrefix}: the longest common run of '.'-separated segments. */
    static @Nullable String commonBranchPrefix(List<String> branches) {
        List<String[]> segmented = branches.stream()
                .map(b -> b == null || b.isEmpty() ? new String[0] : b.split("\\.", -1))
                .toList();
        int shortest = segmented.stream().mapToInt(a -> a.length).min().orElse(0);
        var common = new ArrayList<String>();
        for (int i = 0; i < shortest; i++) {
            String segment = segmented.get(0)[i];
            int index = i;
            if (segmented.stream().anyMatch(s -> !s[index].equals(segment))) {
                break;
            }
            common.add(segment);
        }
        return common.isEmpty() ? null : String.join(".", common);
    }

    /**
     * Runs {@code node} as a child of the turn's workflow node. The action
     * never blocks: it subscribes to ADK's run and completes when it settles,
     * writing its outputs first. The turn's first failure cancels its other
     * runs in flight, which hand their idle token back with no outputs
     * ({@link TurnRuns}).
     */
    private static TransitionAction run(Node node, Graph graph, boolean capped, TurnScope scope) {
        String name = node.name();
        boolean isLast = node == graph.terminal();
        List<Node> successors = graph.successors(node);
        return ctx -> {
            TurnRuns.Run run = scope.runs().run(() -> {
                ctx.output(idle(name), (Void) null);
                if (capped) {
                    ctx.output(CONCURRENCY, (Void) null);
                }
            });
            Context turn;
            Call call;
            try {
                turn = scope.context();
                call = call(ctx, node, graph, isLast, turn);
            } catch (RuntimeException refused) {
                // What throws here is a scope with no turn open: it fails the
                // node like any error, and no action of this net throws.
                run.fail(() -> ctx.output(FAILED, new WorkflowFailure(name, refused)));
                return run.done();
            }
            boolean started = run.start(() -> ChildRuns.run(turn, node, call.input(), call.config())
                    .subscribe(
                            result -> run.end(() -> {
                                if (isLast) {
                                    if (result.output() != null) {
                                        ctx.output(terminal(name), new NodeOutput(name, result.output()));
                                    }
                                    return;
                                }
                                // No output: the successors still run, with no
                                // input, as in ADK's scheduler.
                                for (Node to : successors) {
                                    ctx.output(destination(node, to), new WfToken(result.output(),
                                            result.branch(), successors.size() > 1));
                                }
                            }),
                            error -> {
                                if (error instanceof CancellationException) {
                                    run.end(() -> { });
                                } else {
                                    run.fail(() -> ctx.output(FAILED,
                                            new WorkflowFailure(name, failure(name, error))));
                                }
                            }));
            if (!started) {
                run.end(() -> { });  // the turn is failing: run nothing
            }
            return run.done();
        };
    }

    private static Throwable failure(String node, Throwable error) {
        // A child's failure (DynamicNodeFailedException) is rethrown as is, so
        // ADK takes it as this node's own and records no second error event.
        return NodeRunner.isWaitSignal(error) ? new NotInterruptibleException(node) : error;
    }
}
