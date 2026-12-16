package org.libpetri.adk.workflow;

import com.google.adk.agents.Context;
import com.google.adk.events.Event;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.JoinNode;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.NodeConfig;
import com.google.adk.workflow.NodeRunner;
import com.google.adk.workflow.Route;
import com.google.adk.workflow.RunNodeConfig;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import com.google.adk.workflow.WorkflowConfigurationException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.libpetri.adk.Experimental;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.subnet.SubnetActions;
import org.libpetri.adk.workflow.CompiledWorkflow.BackEdge;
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
 * <p>It compiles graphs of {@link FunctionNode}s and {@link JoinNode}s with
 * fan-out and fan-in, routed edges (a node's selection fires exactly the
 * edges ADK's {@code Graph.nodesTriggeredBy} fires), cycles (bounded by a
 * caller's back-edge budget or not, ADR 0007), up to 8 terminal nodes, and
 * {@link Workflow#maxConcurrency()}. Everything else is refused with a
 * {@link WorkflowTranslationException} that names each construct, never
 * approximated. Places and transitions carry the Python compiler's names:
 *
 * <pre>
 *   userIn + turnPermit --Wf_Start--> wf/turnActive + each START destination [+ each budget]
 *   wf/N/trigger + wf/N/idle [+ wf/concurrency] [+ wf/outputClaim] --Wf_N_Run-->
 *       xor(give back + each destination set a selection reaches | give back + wf/N/unmatched
 *           | give back | give back + wf/failed)
 *   wf/J/from/P (one per predecessor, some read) + wf/J/idle --Wf_J_Run--> as above
 *   wf/edge/A->B + wf/budget/A->B + wf/quiet --Wf_Edge_A_B (10)--> B's place + wf/quiet
 *   wf/edge/A->B + wf/quiet --Wf_Edge_A_B_Exhausted (-10)--> wf/failed + wf/quiet
 *   D/k + wf/quiet --Wf_Again_&lt;D/k&gt; (10)--> D + wf/quiet   (D a trigger, arrival or budgeted edge)
 *   wf/T/newOutput + wf/quiet --Wf_NewOutput_T (40), resets wf/T/terminalOutput--> wf/T/terminalOutput + wf/quiet
 *   wf/turnActive + wf/T/terminalOutput --Wf_EndTurnOutput_T (-100)--> eventOut + turnPermit
 *   wf/turnActive + 2 or more outputs --Wf_EndTurnConflict_T1_T2.. (-95)--> eventOut + turnPermit
 *   wf/turnActive --Wf_EndTurnEmpty (-100)--> eventOut + turnPermit
 *   wf/turnActive + wf/failed --Wf_EndTurnFailed (-90)--> eventOut + turnPermit
 * </pre>
 *
 * A destination is {@code wf/S/trigger}, {@code wf/S/from/N} for a join
 * (START arrives as {@code __START__}) or {@code wf/edge/N->S} for a budgeted
 * edge. Every terminal run uses {@code useAsOutput}, so its output becomes
 * the workflow node's own, on the node's own event, as in a native run; two
 * terminals with an output fail the turn with ADK's
 * {@link WorkflowConfigurationException}. The first failure, an exhausted
 * budget included, cancels the node runs still in flight, as ADK's scheduler
 * does. The bookkeeping places and transitions (budgets, unmatched
 * selections, the again places, {@code Wf_NewOutput_T}, the output claim,
 * the conflict ends) appear only in a graph that needs them.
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
     * Read by every turn end, taken and given back by the bookkeeping
     * transitions ({@code Wf_Edge_*}, {@code Wf_Again_*}, {@code Wf_NewOutput_T}), as in the Python port.
     */
    public static final Place<Void> QUIET = Place.of("wf/quiet", Void.class);
    /** The workflow's {@code maxConcurrency} permits, when it sets one. */
    public static final Place<Void> CONCURRENCY = Place.of("wf/concurrency", Void.class);
    /**
     * One terminal run at a time, when a terminal may run more than once a
     * turn or there are several: a node run through {@code Context.runNode}
     * delegates its output to one {@code useAsOutput} child at a time (Java only).
     */
    public static final Place<Void> OUTPUT_CLAIM = Place.of("wf/outputClaim", Void.class);

    /** The most route labels one node's edges may carry: the alternatives grow as 2^labels. */
    static final int MAX_LABELS = 10;
    /** The most terminal nodes: the conflict ends grow as 2^terminals. */
    static final int MAX_TERMINALS = 8;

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

    /**
     * The output of a run of a terminal that may run more than once a turn,
     * until {@code Wf_NewOutput_T} replaces the terminal's earlier output
     * with it: a run with no output leaves the earlier one, as ADK keeps a
     * node's latest output.
     */
    public static Place<NodeOutput> newOutput(String node) {
        return Place.of("wf/" + node + "/newOutput", NodeOutput.class);
    }

    /** Where a run whose selection fired no edge ends its branch. */
    public static Place<WfToken> unmatched(String node) {
        return Place.of("wf/" + node + "/unmatched", WfToken.class);
    }

    /**
     * The {@code k}-th token one run puts on {@code destination}: a selection
     * that matches two routed edges into one node triggers it twice, as
     * natively, and a net's output names each place once, so the second
     * goes here and {@code Wf_Again_*} moves it on.
     */
    public static Place<WfToken> again(Place<WfToken> destination, int k) {
        return Place.of(destination.name() + "/" + k, WfToken.class);
    }

    /** The transition that moves {@link #again}'s token to its destination. */
    public static String againTransition(Place<WfToken> again) {
        return "Wf_Again_" + again.name().replace('/', '_').replace("->", "_");
    }

    /** A traversal of a budgeted edge, waiting for its budget. */
    public static Place<WfToken> edge(String from, String to) {
        return Place.of("wf/edge/" + from + "->" + to, WfToken.class);
    }

    /** A budgeted edge's traversals left this turn. */
    public static Place<Void> budget(String from, String to) {
        return Place.of("wf/budget/" + from + "->" + to, Void.class);
    }

    public static String runTransition(String node) {
        return "Wf_" + node + "_Run";
    }

    public static String edgeTransition(String from, String to) {
        return "Wf_Edge_" + from + "_" + to;
    }

    public static String exhaustedTransition(String from, String to) {
        return edgeTransition(from, to) + "_Exhausted";
    }

    /** The transition that makes {@link #newOutput}'s token the terminal's output. */
    public static String newOutputTransition(String terminal) {
        return "Wf_NewOutput_" + terminal;
    }

    public static final String START = "Wf_Start";
    public static final String END_EMPTY = "Wf_EndTurnEmpty";
    public static final String END_FAILED = "Wf_EndTurnFailed";

    public static String endOutput(String node) {
        return "Wf_EndTurnOutput_" + node;
    }

    /** The end of a turn in which each of {@code terminals}, and no other, has an output. */
    public static String endConflict(List<String> terminals) {
        return "Wf_EndTurnConflict_" + String.join("_", terminals);
    }

    private WorkflowCompiler() {}

    /**
     * Compiles {@code workflow} with no back-edge budget.
     *
     * @throws WorkflowTranslationException listing every construct it does not compile
     * @throws IllegalStateException        if this ADK release moved a member
     *                                      the compiled net reads (ADR 0014)
     */
    public static CompiledWorkflow compile(Workflow workflow) {
        return compile(workflow, Map.of());
    }

    /**
     * Compiles {@code workflow}, each edge in {@code budgets} taken at most
     * its budget's times a turn (ADR 0007): one more traversal fails the turn
     * with {@link LoopBudgetExhaustedException}.
     *
     * @throws WorkflowTranslationException listing every construct it does not
     *                                      compile, and every budget that names
     *                                      no edge or is below 1
     * @throws IllegalStateException        if this ADK release moved a member
     *                                      the compiled net reads (ADR 0014)
     */
    public static CompiledWorkflow compile(Workflow workflow, Map<BackEdge, Integer> budgets) {
        ChildRuns.check();
        Graph graph = plan(workflow, budgets);
        return new CompiledWorkflow(workflow, graph.order(), budgets, structure(workflow, graph));
    }

    // -- the graph ------------------------------------------------------------

    /**
     * A workflow's graph: each node's edges out and predecessors in edge order
     * (START included, as ADK's {@code Graph} keeps them), the nodes in
     * topological order of the graph without its back edges and budgeted
     * edges, its terminal nodes, the nodes that may run more than once a
     * turn, cycles no budget bounds (see
     * {@link CompiledWorkflow#unbudgetedCycles()}) and the caller's budgets.
     */
    record Graph(Map<Node, List<Edge>> out, Map<Node, List<Node>> preds, List<Node> order,
                 List<Node> terminals, Set<Node> repeats, List<List<Node>> unbudgeted,
                 Map<BackEdge, Integer> budgets) {

        List<Edge> edgesOut(Node node) {
            return out.getOrDefault(node, List.of());
        }

        List<Node> predecessors(Node node) {
            return preds.getOrDefault(node, List.of());
        }

        boolean budgeted(Edge edge) {
            return budgets.containsKey(new BackEdge(edge.from().name(), edge.to().name()));
        }

        /** Whether terminal runs take turns at the workflow node's output. */
        boolean reclaims() {
            return terminals.size() > 1 || terminals.stream().anyMatch(repeats::contains);
        }

        /** Whether {@code node} is a predecessor of a join, whose input takes its latest output. */
        boolean feedsAJoin(Node node) {
            return edgesOut(node).stream().anyMatch(e -> e.to().requiresAllPredecessors());
        }

        boolean onCycle(Node node) {
            return descendants(node).contains(node);
        }

        /** The nodes one or more edges lead to from {@code node} (ADK's {@code _descendants}). */
        Set<Node> descendants(Node node) {
            var reached = new HashSet<Node>();
            var frontier = new ArrayDeque<Node>(List.of(node));
            while (!frontier.isEmpty()) {
                for (Edge e : edgesOut(frontier.pop())) {
                    if (reached.add(e.to())) {
                        frontier.push(e.to());
                    }
                }
            }
            return reached;
        }

        /**
         * The predecessors whose arrival a firing of {@code join} reads and
         * keeps, as the Python port's {@code _kept_arrivals}: none for a node
         * that is not a join or for a join that runs once a turn; else START, which ADK counts as arrived for
         * the whole run, and for a join on a cycle each predecessor the join
         * cannot reach, which the loop never runs again. A join whose
         * arrivals would all be kept keeps none (a read alone fires forever).
         */
        List<Node> kept(Node join) {
            if (!join.requiresAllPredecessors() || !repeats.contains(join)) {
                return List.of();
            }
            Set<Node> reach = descendants(join);
            List<Node> kept = predecessors(join).stream()
                    .filter(q -> q == Start.INSTANCE || (reach.contains(join) && !reach.contains(q)))
                    .toList();
            return kept.size() == predecessors(join).size() ? List.of() : kept;
        }
    }

    /** The graph of {@code workflow}, as compiled: no checks beyond ordering. */
    static Graph graph(Workflow workflow, Map<BackEdge, Integer> budgets) {
        List<Edge> edges = workflow.edges();
        var out = new LinkedHashMap<Node, List<Edge>>();
        var preds = new LinkedHashMap<Node, LinkedHashSet<Node>>();
        var outIndex = new HashMap<Node, List<Integer>>();
        for (int i = 0; i < edges.size(); i++) {
            Edge edge = edges.get(i);
            out.computeIfAbsent(edge.from(), k -> new ArrayList<>()).add(edge);
            outIndex.computeIfAbsent(edge.from(), k -> new ArrayList<>()).add(i);
            preds.computeIfAbsent(edge.to(), k -> new LinkedHashSet<>()).add(edge.from());
        }
        var predLists = new LinkedHashMap<Node, List<Node>>();
        preds.forEach((node, from) -> predLists.put(node, List.copyOf(from)));
        var outLists = new LinkedHashMap<Node, List<Edge>>();
        out.forEach((node, from) -> outLists.put(node, List.copyOf(from)));

        // The back edges of a depth-first walk from START, edges in order, and
        // the nodes it reaches, in the order it reaches them.
        boolean[] back = new boolean[edges.size()];
        var reached = new ArrayList<Node>();
        walk(Start.INSTANCE, edges, outIndex, new HashSet<>(), new HashSet<>(), back, reached);
        var reachable = new HashSet<Node>(reached);
        reachable.add(Start.INSTANCE);
        // Kahn's order over the reachable graph without its back edges and its
        // budgeted edges, successors in edge order: deterministic.
        var forward = new boolean[edges.size()];
        var remaining = new HashMap<Node, Integer>();
        for (int i = 0; i < edges.size(); i++) {
            Edge e = edges.get(i);
            forward[i] = !back[i] && reachable.contains(e.from())
                    && !budgets.containsKey(new BackEdge(e.from().name(), e.to().name()));
            if (forward[i]) {
                remaining.merge(e.to(), 1, Integer::sum);
            }
        }
        var ready = new ArrayDeque<Node>(List.of(Start.INSTANCE));
        reached.stream().filter(n -> !remaining.containsKey(n)).forEach(ready::add);
        var order = new ArrayList<Node>();
        while (!ready.isEmpty()) {
            Node node = ready.poll();
            if (node != Start.INSTANCE) {
                order.add(node);
            }
            for (int i : outIndex.getOrDefault(node, List.of())) {
                if (forward[i] && remaining.merge(edges.get(i).to(), -1, Integer::sum) == 0) {
                    ready.add(edges.get(i).to());
                }
            }
        }
        List<Node> terminals = order.stream().filter(n -> !out.containsKey(n)).toList();
        var unbudgeted = new LinkedHashMap<Node, List<Edge>>();
        outLists.forEach((node, from) -> unbudgeted.put(node, from.stream()
                .filter(e -> !budgets.containsKey(new BackEdge(e.from().name(), e.to().name()))).toList()));
        var unrepeated = new Graph(Collections.unmodifiableMap(outLists),
                Collections.unmodifiableMap(predLists), List.copyOf(order), terminals, Set.of(),
                cycles(unbudgeted), Map.copyOf(budgets));
        return new Graph(unrepeated.out(), unrepeated.preds(), unrepeated.order(), terminals,
                Collections.unmodifiableSet(repeats(Start.INSTANCE, unrepeated.out(), e -> true)),
                unrepeated.unbudgeted(), unrepeated.budgets());
    }

    private static void walk(Node node, List<Edge> edges, Map<Node, List<Integer>> outIndex,
                             Set<Node> seen, Set<Node> onPath, boolean[] back, List<Node> reached) {
        seen.add(node);
        onPath.add(node);
        for (int i : outIndex.getOrDefault(node, List.of())) {
            Node to = edges.get(i).to();
            if (onPath.contains(to)) {
                back[i] = true;
            } else if (!seen.contains(to)) {
                reached.add(to);
                walk(to, edges, outIndex, seen, onPath, back, reached);
            }
        }
        onPath.remove(node);
    }

    /**
     * Cycles of {@code out}, each as its nodes from where it closes back to
     * that node: one per back edge of a depth-first walk from each node in
     * edge order. A directed graph has a cycle exactly when such a walk finds
     * a back edge, so the list is empty exactly when {@code out} has none,
     * though it need not list every cycle.
     */
    private static List<List<Node>> cycles(Map<Node, List<Edge>> out) {
        var cycles = new ArrayList<List<Node>>();
        var seen = new HashSet<Node>();
        for (Node node : out.keySet()) {
            if (!seen.contains(node)) {
                findCycles(node, out, seen, new ArrayList<>(), cycles);
            }
        }
        return List.copyOf(cycles);
    }

    private static void findCycles(Node node, Map<Node, List<Edge>> out, Set<Node> seen,
                                   List<Node> path, List<List<Node>> cycles) {
        seen.add(node);
        path.add(node);
        for (Edge e : out.getOrDefault(node, List.of())) {
            int at = path.indexOf(e.to());
            if (at >= 0) {
                var cycle = new ArrayList<Node>(path.subList(at, path.size()));
                cycle.add(e.to());
                cycles.add(List.copyOf(cycle));
            } else if (!seen.contains(e.to())) {
                findCycles(e.to(), out, seen, path, cycles);
            }
        }
        path.remove(path.size() - 1);
    }

    /**
     * The nodes that may run more than once for one run of {@code root},
     * over-approximated, over the edges {@code keep} keeps that {@code root}
     * reaches: those on a cycle, a node that is not a join with two or more
     * such edges in, and every node after one of them.
     */
    static Set<Node> repeats(Node root, Map<Node, List<Edge>> out, Predicate<Edge> keep) {
        Set<Node> reached = reachedFrom(List.of(root), out, keep);
        var ins = new HashMap<Node, Integer>();
        Stream.concat(Stream.of(root), reached.stream()).distinct()
                .flatMap(n -> out.getOrDefault(n, List.of()).stream()).filter(keep)
                .forEach(e -> ins.merge(e.to(), 1, Integer::sum));
        var repeats = new HashSet<Node>();
        for (Node node : reached) {
            if (reachedFrom(List.of(node), out, keep).contains(node)
                    || (!node.requiresAllPredecessors() && ins.getOrDefault(node, 0) > 1)) {
                repeats.add(node);
            }
        }
        repeats.addAll(reachedFrom(repeats, out, keep));
        return repeats;
    }

    /** The nodes one or more kept edges lead to from any of {@code from}. */
    private static Set<Node> reachedFrom(Collection<Node> from, Map<Node, List<Edge>> out, Predicate<Edge> keep) {
        var reached = new LinkedHashSet<Node>();
        var frontier = new ArrayDeque<Node>(from);
        while (!frontier.isEmpty()) {
            for (Edge e : out.getOrDefault(frontier.pop(), List.of())) {
                if (keep.test(e) && reached.add(e.to())) {
                    frontier.push(e.to());
                }
            }
        }
        return reached;
    }

    // -- routes ---------------------------------------------------------------

    /**
     * The edges a run fires when it selected {@code routes}, as ADK's
     * {@code Graph.nodesTriggeredBy} fires them, in its order: every
     * unconditional edge, each routed edge with a selected route, and every
     * DEFAULT edge when no routed edge matched. An edge whose routes hold
     * DEFAULT is a DEFAULT edge, whatever else it holds.
     */
    static List<Edge> fired(List<Edge> out, List<? extends Route> routes) {
        var fired = new ArrayList<Edge>();
        var defaults = new ArrayList<Edge>();
        boolean matched = false;
        for (Edge edge : out) {
            if (edge.isUnconditional()) {
                fired.add(edge);
            } else if (edge.routes().contains(Route.Default.INSTANCE)) {
                defaults.add(edge);
            } else if (edge.routes().stream().anyMatch(routes::contains)) {
                fired.add(edge);
                matched = true;
            }
        }
        if (!matched) {
            fired.addAll(defaults);
        }
        return fired;
    }

    /** The distinct routes on a node's routed edges that are not DEFAULT edges, in edge order. */
    static List<Route> labels(List<Edge> out) {
        var labels = new LinkedHashSet<Route>();
        for (Edge edge : out) {
            if (!edge.isUnconditional() && !edge.routes().contains(Route.Default.INSTANCE)) {
                labels.addAll(edge.routes());
            }
        }
        return List.copyOf(labels);
    }

    /**
     * Each set of places a run of a node with these edges may put tokens on,
     * one per distinct set over every subset of its labels (a selection
     * matters only through the labels it holds). An empty set is a selection
     * that fired nothing ({@code wf/N/unmatched}).
     */
    private static List<Set<Place<?>>> reachable(List<Edge> out, Graph graph) {
        List<Route> labels = labels(out);
        var sets = new LinkedHashSet<Set<Place<?>>>();
        for (int mask = 0; mask < 1 << labels.size(); mask++) {
            var selected = new ArrayList<Route>();
            for (int i = 0; i < labels.size(); i++) {
                if ((mask & 1 << i) != 0) {
                    selected.add(labels.get(i));
                }
            }
            sets.add(Collections.unmodifiableSet(new LinkedHashSet<Place<?>>(
                    placesOf(fired(out, selected), graph).keySet())));
        }
        return List.copyOf(sets);
    }

    /**
     * Where a run puts each token for the edges it fired, in their order,
     * each place once: a destination's second token goes to its
     * {@link #again} place, and so on.
     */
    static LinkedHashMap<Place<WfToken>, Place<WfToken>> placesOf(List<Edge> fired, Graph graph) {
        var places = new LinkedHashMap<Place<WfToken>, Place<WfToken>>();
        var seen = new HashMap<Place<WfToken>, Integer>();
        for (Edge e : fired) {
            Place<WfToken> destination = destination(e, graph);
            int k = seen.merge(destination, 1, Integer::sum);
            places.put(k == 1 ? destination : again(destination, k), destination);
        }
        return places;
    }

    /** Every {@link #again} place a run of the graph may put a token on, with its destination. */
    static Map<Place<WfToken>, Place<WfToken>> againPlaces(Graph graph) {
        var places = new LinkedHashMap<Place<WfToken>, Place<WfToken>>();
        for (Node node : graph.order()) {
            List<Edge> out = graph.edgesOut(node);
            List<Route> labels = labels(out);
            for (int mask = 0; mask < 1 << labels.size(); mask++) {
                var selected = new ArrayList<Route>();
                for (int i = 0; i < labels.size(); i++) {
                    if ((mask & 1 << i) != 0) {
                        selected.add(labels.get(i));
                    }
                }
                placesOf(fired(out, selected), graph).forEach((place, destination) -> {
                    if (!place.equals(destination)) {
                        places.put(place, destination);
                    }
                });
            }
        }
        return places;
    }

    // -- refusals -------------------------------------------------------------

    private static Graph plan(Workflow workflow, Map<BackEdge, Integer> budgets) {
        var problems = new ArrayList<WorkflowTranslationException.Problem>();
        refuseWorkflowOptions(workflow, problems);
        refuseBudgets(workflow, budgets, problems);
        if (budgets.values().stream().anyMatch(Objects::isNull)) {
            throw new WorkflowTranslationException(workflow.name(), problems);
        }
        Graph graph = graph(workflow, budgets);
        // ADK's validation refuses a routed edge from START, so START fires each of its edges.
        if (graph.edgesOut(Start.INSTANCE).isEmpty()) {
            problems.add(problem("empty", workflow.name(), "no edge leaves START"));
        }
        // Every node, in edge order: one ADK never reaches is checked too.
        for (Node node : graph.preds().keySet()) {
            refuseNode(node, graph, problems);
        }
        List<String> terminals = graph.terminals().stream().map(Node::name).toList();
        if (terminals.size() > MAX_TERMINALS) {
            problems.add(problem("terminals", workflow.name(), terminals.size() + " terminal nodes "
                    + terminals + ": a compiled workflow has at most " + MAX_TERMINALS));
        }
        if (!problems.isEmpty()) {
            throw new WorkflowTranslationException(workflow.name(), problems);
        }
        return graph;
    }

    private static void refuseBudgets(Workflow workflow, Map<BackEdge, Integer> budgets,
                                      List<WorkflowTranslationException.Problem> out) {
        var named = new HashSet<BackEdge>();
        workflow.edges().forEach(e -> named.add(new BackEdge(e.from().name(), e.to().name())));
        budgets.forEach((edge, k) -> {
            if (!named.contains(edge)) {
                out.add(problem("budget", edge.from(), "the budget of " + edge + " names no edge"));
            }
            if (k == null || k < 1) {
                out.add(problem("budget", edge.from(),
                        "the budget of " + edge + " is " + k + ", not at least 1"));
            }
        });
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
        if (node instanceof JoinNode) {
            refuseJoin(node, graph, out);
            refuseLabels(node, graph, out);
            return;
        }
        if (!(node instanceof FunctionNode<?, ?>)) {
            String type = node.getClass().getSimpleName().isEmpty()
                    ? node.getClass().getName() : node.getClass().getSimpleName();
            out.add(problem("node type", n, n + " is a " + type
                    + (node.requiresAllPredecessors() ? " that requires all predecessors" : "")
                    + ", not a FunctionNode or JoinNode"));
            return;
        }
        refuseLabels(node, graph, out);
        refuseConfig(node.config(), n, out);
        if (node.rerunOnResume()) {
            out.add(problem("rerunOnResume", n, n + " reruns on resume (a confirmation)"));
        }
        if (node.waitForOutput()) {
            out.add(problem("waitForOutput", n, n + " waits for output"));
        }
    }

    private static void refuseJoin(Node join, Graph graph, List<WorkflowTranslationException.Problem> out) {
        String n = join.name();
        // Natively a predecessor that routes away still counts toward the
        // barrier, and the order of completions decides whether the join
        // runs (JoinNode's javadoc, probe P4): no net keeps that order.
        graph.predecessors(join).forEach(from -> graph.edgesOut(from).stream()
                .filter(e -> e.to() == join && !e.isUnconditional())
                .forEach(e -> out.add(problem("route", n, "edge " + from.name() + " -> " + n
                        + " is routed into a JoinNode"))));
        // ADK's barrier runs the join when a predecessor completes and every
        // one has completed with no trigger queued, on their latest outputs;
        // the net runs it on fresh arrivals. The two agree when no kept
        // arrival repeats and the one taken arrival that may repeat comes
        // once for each run of the join, after it (probe P6, ADR 0014
        // decision 5). The check is conservative: repeats over-approximates,
        // so some exact joins are refused too.
        List<Node> kept = graph.kept(join);
        List<Node> taken = graph.predecessors(join).stream()
                .filter(q -> q != Start.INSTANCE && !kept.contains(q)).toList();
        kept.stream().filter(q -> q != Start.INSTANCE && graph.repeats().contains(q))
                .forEach(q -> out.add(problem("join", n, n + " keeps the arrival from " + q.name()
                        + ", which may run again: ADK then reruns the join with the others' earlier outputs")));
        List<Node> repeating = taken.stream().filter(graph.repeats()::contains).toList();
        if (taken.size() > 1 && !repeating.isEmpty()) {
            out.add(problem("join", n, n + " takes arrivals from " + taken.stream().map(Node::name).toList()
                    + " and one may come again: a compiled join takes such an arrival only when it takes no"
                    + " other, since ADK may rerun the join with the others' earlier outputs"));
        } else if (repeating.size() == 1 && !onceEachRun(join, repeating.get(0), graph)) {
            out.add(problem("join", n, n + " takes the arrival from " + repeating.get(0).name()
                    + ", which may come other than once for each run of the join: ADK's barrier may then"
                    + " skip one"));
        }
    }

    /**
     * Whether {@code pred} runs at most once a turn but for the join's own
     * loop, and at most once for each run of {@code join}: then its arrivals
     * come one at a time, each after the join took the one before.
     */
    private static boolean onceEachRun(Node join, Node pred, Graph graph) {
        return graph.onCycle(join)
                && !repeats(Start.INSTANCE, graph.out(), e -> e.from() != join).contains(pred)
                && !repeats(join, graph.out(), e -> e.to() != join).contains(pred);
    }

    private static void refuseLabels(Node node, Graph graph, List<WorkflowTranslationException.Problem> out) {
        int labels = labels(graph.edgesOut(node)).size();
        if (labels > MAX_LABELS) {
            out.add(problem("routes", node.name(), node.name() + "'s edges carry " + labels
                    + " routes: a compiled workflow takes at most " + MAX_LABELS + " per node"));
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

    /** Where {@code to} takes an arrival from {@code from} on an unbudgeted edge. */
    static Place<WfToken> destination(Node from, Node to) {
        return to.requiresAllPredecessors() ? from(to.name(), from.name()) : trigger(to.name());
    }

    /** Where a traversal of {@code edge} goes: its budget's edge place, or its target's. */
    static Place<WfToken> destination(Edge edge, Graph graph) {
        return graph.budgeted(edge) ? edge(edge.from().name(), edge.to().name())
                : destination(edge.from(), edge.to());
    }

    /** The places a node run takes from: its trigger, or a join's arrivals. */
    private static List<Place<WfToken>> arrivals(Node node, Graph graph) {
        if (!node.requiresAllPredecessors()) {
            return List.of(trigger(node.name()));
        }
        return graph.predecessors(node).stream().map(p -> from(node.name(), p.name())).toList();
    }

    /**
     * Work a turn has not done yet, which holds the turn open: the triggers,
     * the traversals of budgeted edges, the {@link #again} tokens and the
     * {@link #newOutput}s.
     */
    static List<Place<?>> work(Graph graph) {
        var work = new ArrayList<Place<?>>();
        graph.order().stream().filter(n -> !n.requiresAllPredecessors())
                .forEach(n -> work.add(trigger(n.name())));
        graph.budgets().keySet().forEach(e -> work.add(edge(e.from(), e.to())));
        work.addAll(againPlaces(graph).keySet());
        repeatingTerminals(graph).forEach(t -> work.add(newOutput(t.name())));
        return List.copyOf(work);
    }

    /**
     * Pending, not work: the join arrivals and the selections that fired no
     * edge. Like the Python port's, they never hold a turn open: once every
     * node is idle an arrival still waiting for its siblings can never be
     * joined (a run that ADK cancels sends nothing on), and every turn end
     * clears them.
     */
    static List<Place<WfToken>> pending(Graph graph) {
        var pending = new ArrayList<Place<WfToken>>();
        graph.order().stream().filter(Node::requiresAllPredecessors)
                .forEach(n -> pending.addAll(arrivals(n, graph)));
        graph.order().stream().filter(n -> unmatches(n, graph))
                .forEach(n -> pending.add(unmatched(n.name())));
        return List.copyOf(pending);
    }

    /** Whether some selection of {@code node} fires none of its edges. */
    private static boolean unmatches(Node node, Graph graph) {
        List<Edge> out = graph.edgesOut(node);
        return !out.isEmpty() && reachable(out, graph).contains(Set.of());
    }

    private static Place<?>[] budgetPlaces(Graph graph) {
        return graph.budgets().keySet().stream().map(e -> budget(e.from(), e.to()))
                .toArray(Place<?>[]::new);
    }

    private static Place<?>[] terminalPlaces(List<Node> terminals) {
        return terminals.stream().map(n -> terminal(n.name())).toArray(Place<?>[]::new);
    }

    /** Where a budgeted edge's traversal arrives once its budget allows it. */
    private static Place<WfToken> target(BackEdge edge, Graph graph) {
        Node to = graph.order().stream().filter(n -> n.name().equals(edge.to())).findFirst().orElseThrow();
        return to.requiresAllPredecessors() ? from(edge.to(), edge.from()) : trigger(edge.to());
    }

    /** The terminals that may run more than once a turn: their runs go through {@link #newOutput}. */
    private static List<Node> repeatingTerminals(Graph graph) {
        return graph.terminals().stream().filter(graph.repeats()::contains).toList();
    }

    private static PetriNet structure(Workflow workflow, Graph graph) {
        boolean capped = workflow.maxConcurrency().isPresent();
        Place<?>[] idles = graph.order().stream().map(n -> idle(n.name())).toArray(Place<?>[]::new);
        Place<?>[] work = work(graph).toArray(Place<?>[]::new);
        Place<?>[] pending = pending(graph).toArray(Place<?>[]::new);
        Place<?>[] budgets = budgetPlaces(graph);
        Place<?>[] terminals = terminalPlaces(graph.terminals());
        Place<?>[] endReads = concat(new Place<?>[] {QUIET}, idles);
        var startDests = new LinkedHashSet<Place<?>>(List.of(TURN_ACTIVE));
        startDests.addAll(placesOf(fired(graph.edgesOut(Start.INSTANCE), List.of()), graph).keySet());
        startDests.addAll(List.of(budgets));

        var net = PetriNet.builder("Workflow_" + workflow.name());
        var start = Transition.builder(START)
                .inputs(Arc.In.one(INPUT), Arc.In.one(AdkColours.TURN_PERMIT))
                .outputs(Arc.Out.and(startDests.toArray(Place<?>[]::new)))
                .reads(idles)
                .inhibitors(concat(concat(work, pending), concat(terminals, new Place<?>[] {FAILED})));
        if (budgets.length > 0) {
            start.resets(budgets);
        }
        net.transition(start.build());
        for (Node node : graph.order()) {
            net.transition(runStructure(node, graph, capped));
        }
        for (BackEdge e : graph.budgets().keySet()) {
            net.transition(Transition.builder(edgeTransition(e.from(), e.to()))
                    .inputs(Arc.In.one(edge(e.from(), e.to())), Arc.In.one(budget(e.from(), e.to())),
                            Arc.In.one(QUIET))
                    .outputs(Arc.Out.and(target(e, graph), QUIET))
                    .priority(10)
                    .build());
            net.transition(Transition.builder(exhaustedTransition(e.from(), e.to()))
                    .inputs(Arc.In.one(edge(e.from(), e.to())), Arc.In.one(QUIET))
                    .outputs(Arc.Out.and(FAILED, QUIET))
                    .inhibitor(budget(e.from(), e.to()))
                    .priority(-10)
                    .build());
        }
        againPlaces(graph).forEach((again, destination) -> net.transition(
                Transition.builder(againTransition(again))
                        .inputs(Arc.In.one(again), Arc.In.one(QUIET))
                        .outputs(Arc.Out.and(destination, QUIET))
                        .priority(10)
                        .build()));
        for (Node t : repeatingTerminals(graph)) {
            net.transition(Transition.builder(newOutputTransition(t.name()))
                    .inputs(Arc.In.one(newOutput(t.name())), Arc.In.one(QUIET))
                    .outputs(Arc.Out.and(terminal(t.name()), QUIET))
                    .reset(terminal(t.name()))
                    .priority(40)
                    .build());
        }
        Place<?>[] endResets = concat(pending, budgets);
        for (Node t : graph.terminals()) {
            net.transition(end(endOutput(t.name()), List.of(t), graph, endReads, work, endResets, -100));
        }
        for (List<Node> outputs : conflicts(graph)) {
            net.transition(end(endConflict(outputs.stream().map(Node::name).toList()), outputs, graph,
                    endReads, work, endResets, -95));
        }
        net.transition(end(END_EMPTY, List.of(), graph, endReads, work, endResets, -100));
        net.transition(Transition.builder(END_FAILED)
                .inputs(Arc.In.one(TURN_ACTIVE), Arc.In.atLeast(1, FAILED))
                .outputs(Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT))
                .reads(endReads)
                .resets(concat(concat(work, pending), concat(terminals, budgets)))
                .priority(-90)
                .build());
        return net.build();
    }

    /** A turn end once no work is left, the terminals in {@code outputs} with an output and no other. */
    private static Transition end(String name, List<Node> outputs, Graph graph, Place<?>[] endReads,
                                  Place<?>[] work, Place<?>[] resets, int priority) {
        var inputs = new ArrayList<Arc.In>(List.of(Arc.In.one(TURN_ACTIVE)));
        outputs.forEach(t -> inputs.add(Arc.In.one(terminal(t.name()))));
        Place<?>[] others = terminalPlaces(graph.terminals().stream().filter(t -> !outputs.contains(t)).toList());
        return Transition.builder(name)
                .inputs(inputs.toArray(Arc.In[]::new))
                .outputs(Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT))
                .reads(endReads)
                .inhibitors(concat(concat(work, others), new Place<?>[] {FAILED}))
                .resets(resets)
                .priority(priority)
                .build();
    }

    private static Transition runStructure(Node node, Graph graph, boolean capped) {
        String n = node.name();
        boolean isTerminal = graph.terminals().contains(node);
        var giveBack = new ArrayList<Place<?>>(List.of(idle(n)));
        if (capped) {
            giveBack.add(CONCURRENCY);
        }
        if (isTerminal && graph.reclaims()) {
            giveBack.add(OUTPUT_CLAIM);
        }
        List<Node> kept = graph.kept(node);
        var inputs = new ArrayList<Arc.In>();
        arrivals(node, graph).stream().filter(p -> !keptPlaces(node, kept).contains(p))
                .forEach(p -> inputs.add(Arc.In.one(p)));
        giveBack.forEach(p -> inputs.add(Arc.In.one(p)));
        Place<?>[] back = giveBack.toArray(Place<?>[]::new);
        var run = Transition.builder(runTransition(n))
                .inputs(inputs.toArray(Arc.In[]::new))
                .outputs(Arc.Out.xor(branches(node, graph, back).toArray(Arc.Out[]::new)))
                .inhibitor(FAILED);
        if (!kept.isEmpty()) {
            run.reads(keptPlaces(node, kept).toArray(Place<?>[]::new));
        }
        if (isTerminal && !graph.repeats().contains(node)) {
            // The run replaces the node's output (it has none: it runs once a turn).
            run.reset(terminal(n));
        }
        return run.build();
    }

    /** Where a terminal run's output goes: its own place, or {@link #newOutput} if it may run again. */
    private static Place<NodeOutput> outputPlace(Node terminal, Graph graph) {
        return graph.repeats().contains(terminal) ? newOutput(terminal.name()) : terminal(terminal.name());
    }

    private static List<Place<WfToken>> keptPlaces(Node join, List<Node> kept) {
        return kept.stream().map(q -> from(join.name(), q.name())).toList();
    }

    /** A run's outputs: each destination set it may reach, then none and a failure, all with {@code back}. */
    private static List<Arc.Out> branches(Node node, Graph graph, Place<?>[] back) {
        var branches = new ArrayList<Arc.Out>();
        if (graph.terminals().contains(node)) {
            branches.add(Arc.Out.and(concat(back, new Place<?>[] {outputPlace(node, graph)})));
        } else {
            for (Set<Place<?>> dests : reachable(graph.edgesOut(node), graph)) {
                branches.add(Arc.Out.and(concat(back, dests.isEmpty()
                        ? new Place<?>[] {unmatched(node.name())} : dests.toArray(Place<?>[]::new))));
            }
        }
        branches.add(Arc.Out.and(back));
        branches.add(Arc.Out.and(concat(back, new Place<?>[] {FAILED})));
        return branches;
    }

    /** Each set of two or more terminals, in the order of a bit mask over the terminals. */
    static List<List<Node>> conflicts(Graph graph) {
        List<Node> terminals = graph.terminals();
        var subsets = new ArrayList<List<Node>>();
        for (int mask = 1; mask < 1 << terminals.size(); mask++) {
            if (Integer.bitCount(mask) > 1) {
                var subset = new ArrayList<Node>();
                for (int i = 0; i < terminals.size(); i++) {
                    if ((mask & 1 << i) != 0) {
                        subset.add(terminals.get(i));
                    }
                }
                subsets.add(List.copyOf(subset));
            }
        }
        return List.copyOf(subsets);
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
        Graph graph = compiled.graph();
        boolean capped = workflow.maxConcurrency().isPresent();
        var actions = new LinkedHashMap<String, TransitionAction>();
        List<Edge> startEdges = fired(graph.edgesOut(Start.INSTANCE), List.of());
        Map<BackEdge, Integer> budgets = graph.budgets();
        actions.put(START, ctx -> {
            WfToken input = ctx.input(INPUT);
            ctx.output(TURN_ACTIVE, (Void) null);
            // ADK gives each of several START successors its own sub-branch.
            var token = new WfToken(input.input(), null, startEdges.size() > 1);
            placesOf(startEdges, graph).keySet().forEach(place -> ctx.output(place, token));
            budgets.forEach((e, k) -> ctx.output(budget(e.from(), e.to()),
                    Collections.<Void>nCopies(k, null)));
            return CompletableFuture.completedFuture(null);
        });
        for (Node node : graph.order()) {
            actions.put(runTransition(node.name()), run(node, graph, capped, scope));
        }
        budgets.forEach((e, k) -> {
            Place<WfToken> target = target(e, graph);
            actions.put(edgeTransition(e.from(), e.to()), ctx -> {
                ctx.output(target, ctx.input(edge(e.from(), e.to())));
                ctx.output(QUIET, (Void) null);
                return CompletableFuture.completedFuture(null);
            });
            actions.put(exhaustedTransition(e.from(), e.to()), ctx -> {
                // A failure like a node's: no run starts after it, and the runs in flight are cancelled.
                scope.runs().failTurn();
                ctx.output(FAILED, new WorkflowFailure(e.from(),
                        new LoopBudgetExhaustedException(e.from(), e.to(), k)));
                ctx.output(QUIET, (Void) null);
                return CompletableFuture.completedFuture(null);
            });
        });
        againPlaces(graph).forEach((again, destination) -> actions.put(againTransition(again), ctx -> {
            ctx.output(destination, ctx.input(again));
            ctx.output(QUIET, (Void) null);
            return CompletableFuture.completedFuture(null);
        }));
        for (Node t : repeatingTerminals(graph)) {
            actions.put(newOutputTransition(t.name()), ctx -> {
                ctx.output(terminal(t.name()), ctx.input(newOutput(t.name())));
                ctx.output(QUIET, (Void) null);
                return CompletableFuture.completedFuture(null);
            });
        }
        String name = workflow.name();
        for (Node t : graph.terminals()) {
            actions.put(endOutput(t.name()), end(name));
        }
        for (List<Node> outputs : conflicts(graph)) {
            actions.put(endConflict(outputs.stream().map(Node::name).toList()), ctx -> {
                // ADK's own failure, raised once everything ran (Scheduler.finalizeRun).
                scope.fail(new WorkflowConfigurationException(String.format(
                        "Workflow '%s': multiple terminal nodes produced output (%d). A workflow"
                                + " must have at most one terminal output.", name, outputs.size())));
                return end(name).execute(ctx);
            });
        }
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
                             Context turn, TurnRuns runs) {
        var config = RunNodeConfig.builder().useAsOutput(useAsOutput);
        if (!node.requiresAllPredecessors()) {
            WfToken token = ctx.input(trigger(node.name()));
            return new Call(token.input(), config.useSubBranch(token.useSubBranch())
                    .overrideBranch(token.branch()).build());
        }
        // ADK's barrier: each predecessor's output by name, in edge order, on
        // the common prefix of their branches (START's is the workflow's own).
        String own = turn.invocationContext().branch().orElse(null);
        List<Node> kept = graph.kept(node);
        var inputs = new LinkedHashMap<String, Object>();
        var branches = new ArrayList<String>();
        for (Node pred : graph.predecessors(node)) {
            Place<WfToken> arrival = from(node.name(), pred.name());
            WfToken token = kept.contains(pred) ? ctx.read(arrival) : ctx.input(arrival);
            // ADK passes a predecessor's latest output this turn: a run with
            // none leaves an earlier one (Scheduler's nodeOutputs).
            inputs.put(pred.name(), token.input() != null || pred == Start.INSTANCE
                    ? token.input() : runs.latestOutput(pred.name()));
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
        boolean isTerminal = graph.terminals().contains(node);
        boolean claims = isTerminal && graph.reclaims();
        return ctx -> {
            TurnRuns runs = scope.runs();
            TurnRuns.Run run = runs.run(() -> {
                ctx.output(idle(name), (Void) null);
                if (capped) {
                    ctx.output(CONCURRENCY, (Void) null);
                }
                if (claims) {
                    ctx.output(OUTPUT_CLAIM, (Void) null);
                }
            });
            Context turn;
            Call call;
            try {
                turn = scope.context();
                call = call(ctx, node, graph, isTerminal, turn, runs);
            } catch (RuntimeException refused) {
                // What throws here is a scope with no turn open: it fails the
                // node like any error, and no action of this net throws.
                run.fail(() -> ctx.output(FAILED, new WorkflowFailure(name, refused)));
                return run.done();
            }
            boolean started = run.start(() -> ChildRuns.run(turn, node, call.input(), call.config(), claims)
                    .subscribe(
                            result -> run.end(() -> sendOn(ctx, node, graph, runs, result)),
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

    /**
     * A finished run's outputs: a terminal's output, or a token for each
     * successor the selection fires, carrying the output (or no input) as
     * ADK's scheduler passes it, or {@code wf/N/unmatched} when it fires none.
     */
    private static void sendOn(TransitionContext ctx, Node node, Graph graph, TurnRuns runs,
                               ChildRuns.Result result) {
        String name = node.name();
        if (result.output() != null && graph.feedsAJoin(node)) {
            runs.recordOutput(name, result.output());
        }
        if (graph.terminals().contains(node)) {
            if (result.output() != null) {
                ctx.output(outputPlace(node, graph), new NodeOutput(name, result.output()));
            }
            return;
        }
        List<Edge> fired = fired(graph.edgesOut(node), result.routes().isPresent()
                ? result.routes().get() : List.of());
        if (fired.isEmpty()) {
            ctx.output(unmatched(name), new WfToken(result.output(), result.branch(), false));
        }
        var token = new WfToken(result.output(), result.branch(), fired.size() > 1);
        placesOf(fired, graph).keySet().forEach(place -> ctx.output(place, token));
    }

    private static Throwable failure(String node, Throwable error) {
        // A child's failure (DynamicNodeFailedException) is rethrown as is, so
        // ADK takes it as this node's own and records no second error event.
        return NodeRunner.isWaitSignal(error) ? new NotInterruptibleException(node) : error;
    }
}
