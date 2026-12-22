package org.libpetri.adk.workflow;

import com.google.adk.workflow.Node;
import com.google.adk.workflow.Workflow;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.libpetri.adk.Experimental;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Token;

/**
 * A {@link Workflow} compiled by {@link WorkflowCompiler}: the source, its
 * nodes in order, the caller's back-edge budgets and the net's structure (no
 * actions bound; a {@link PetriWorkflow} binds them per session).
 *
 * @param workflow  the compiled workflow
 * @param nodes     its nodes in topological order of the graph without its
 *                  depth-first back edges (Kahn's, from START, successors in
 *                  edge order whether or not the edge is budgeted)
 * @param budgets   the traversals each budgeted edge allows per turn (ADR 0007)
 * @param interruptibleNodes nodes that may wait for the user: those named, and those that require confirmation
 * @param structure the net, every transition a passthrough, its retry loops
 *                  included (only the independent-arrival bounds fold them away)
 */
@Experimental
public record CompiledWorkflow(Workflow workflow, List<Node> nodes, Map<BackEdge, Integer> budgets,
                               Set<String> interruptibleNodes, PetriNet structure) {

    /** An edge by its nodes' names, as {@code backEdgeBudget} names it. */
    public record BackEdge(String from, String to) {
        public BackEdge {
            Objects.requireNonNull(from, "from");
            Objects.requireNonNull(to, "to");
        }

        @Override
        public String toString() {
            return from + "->" + to;
        }
    }

    public CompiledWorkflow {
        Objects.requireNonNull(workflow, "workflow");
        nodes = List.copyOf(nodes);
        budgets = Collections.unmodifiableMap(new LinkedHashMap<>(budgets));
        interruptibleNodes = Set.copyOf(interruptibleNodes);
        Objects.requireNonNull(structure, "structure");
    }

    /** A workflow compiled without interruption support. */
    public CompiledWorkflow(Workflow workflow, List<Node> nodes, Map<BackEdge, Integer> budgets,
                            PetriNet structure) {
        this(workflow, nodes, budgets, Set.of(), structure);
    }

    /** A workflow compiled without back-edge budgets or interruption support. */
    public CompiledWorkflow(Workflow workflow, List<Node> nodes, PetriNet structure) {
        this(workflow, nodes, Map.of(), Set.of(), structure);
    }

    /** The nodes with no edge out, whose output is the workflow's, in order. */
    public List<Node> terminals() {
        return graph().terminals();
    }

    /**
     * Cycles no budget bounds, each as its nodes from where it closes back to
     * that node: empty exactly when every cycle crosses a budgeted edge, so
     * every turn ends; else one or more cycles of the graph without its
     * budgeted edges, though not each of them. A turn may go round such a
     * cycle without bound, as natively, so {@code verify} shows safety and
     * deadlock freedom for it but not that the turn ends.
     */
    public List<List<String>> unbudgetedCycles() {
        return graph().unbudgeted().stream()
                .map(cycle -> cycle.stream().map(Node::name).toList())
                .toList();
    }

    /**
     * The marking a fresh session starts from: every node idle, the quiet
     * token, the configured edge credits and any {@code maxConcurrency} permits.
     * The runner adds the turn permit.
     */
    public Map<Place<?>, List<Token<?>>> initialMarking() {
        var marking = new LinkedHashMap<Place<?>, List<Token<?>>>();
        for (Node node : nodes) {
            marking.put(WorkflowCompiler.idle(node.name()), List.of(Token.unit()));
        }
        marking.put(WorkflowCompiler.QUIET, List.of(Token.unit()));
        budgets.forEach((e, k) -> marking.put(WorkflowCompiler.budget(e.from(), e.to()),
                Collections.<Token<?>>nCopies(k, Token.unit())));
        workflow.maxConcurrency().ifPresent(k -> marking.put(WorkflowCompiler.CONCURRENCY,
                Collections.<Token<?>>nCopies(k, Token.unit())));
        return marking;
    }

    /**
     * The places a proof may leave tokens on at rest: the egress, the
     * permit, {@code wf/quiet}, each idle token, the concurrency permits and
     * each back-edge budget, split between remaining and spent credits.
     */
    public List<Place<?>> sinks() {
        var sinks = new ArrayList<Place<?>>(List.of(
                AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT, WorkflowCompiler.QUIET));
        nodes.forEach(node -> sinks.add(WorkflowCompiler.idle(node.name())));
        budgets.keySet().forEach(e -> {
            sinks.add(WorkflowCompiler.budget(e.from(), e.to()));
            sinks.add(WorkflowCompiler.spent(e.from(), e.to()));
        });
        if (workflow.maxConcurrency().isPresent()) {
            sinks.add(WorkflowCompiler.CONCURRENCY);
        }
        if (!interruptibleNodes.isEmpty()) sinks.add(WorkflowResumes.FINISHED);
        return List.copyOf(sinks);
    }

    WorkflowCompiler.Graph graph() {
        return WorkflowCompiler.graph(workflow, budgets, interruptibleNodes);
    }
}
