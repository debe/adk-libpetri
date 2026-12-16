package org.libpetri.adk.workflow;

import com.google.adk.workflow.Node;
import com.google.adk.workflow.Workflow;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.libpetri.adk.Experimental;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Token;

/**
 * A {@link Workflow} compiled by {@link WorkflowCompiler}: the source, its
 * nodes in topological order, and the net's structure (no actions bound; a
 * {@link PetriWorkflow} binds them per session).
 *
 * @param workflow  the compiled workflow
 * @param nodes     its nodes in topological order (Kahn's, from START,
 *                  edges in order), the terminal node last
 * @param structure the net, every transition a passthrough
 */
@Experimental
public record CompiledWorkflow(Workflow workflow, List<Node> nodes, PetriNet structure) {

    public CompiledWorkflow {
        Objects.requireNonNull(workflow, "workflow");
        nodes = List.copyOf(nodes);
        Objects.requireNonNull(structure, "structure");
    }

    /** The node whose output is the workflow's. */
    public Node terminal() {
        return nodes.get(nodes.size() - 1);
    }

    /**
     * The marking a fresh session starts from: every node idle, the quiet
     * token, and the {@code maxConcurrency} permits if the workflow sets one.
     * The runner adds the turn permit.
     */
    public Map<Place<?>, List<Token<?>>> initialMarking() {
        var marking = new java.util.LinkedHashMap<Place<?>, List<Token<?>>>();
        for (Node node : nodes) {
            marking.put(WorkflowCompiler.idle(node.name()), List.of(Token.unit()));
        }
        marking.put(WorkflowCompiler.QUIET, List.of(Token.unit()));
        workflow.maxConcurrency().ifPresent(k -> marking.put(WorkflowCompiler.CONCURRENCY,
                java.util.Collections.<Token<?>>nCopies(k, Token.unit())));
        return marking;
    }

    /** The places a proof may leave tokens on at rest. */
    public List<Place<?>> sinks() {
        var sinks = new java.util.ArrayList<Place<?>>(List.of(
                AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT, WorkflowCompiler.QUIET));
        nodes.forEach(node -> sinks.add(WorkflowCompiler.idle(node.name())));
        if (workflow.maxConcurrency().isPresent()) {
            sinks.add(WorkflowCompiler.CONCURRENCY);
        }
        return List.copyOf(sinks);
    }
}
