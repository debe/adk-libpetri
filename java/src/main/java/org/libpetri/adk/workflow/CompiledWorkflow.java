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
 * A {@link Workflow} compiled by {@link WorkflowCompiler}: the source, the
 * nodes in run order, and the net's structure (no actions bound; a
 * {@link PetriWorkflow} binds them per session).
 *
 * @param workflow  the compiled workflow
 * @param chain     its nodes, START's successor first
 * @param structure the net, every transition a passthrough
 */
@Experimental
public record CompiledWorkflow(Workflow workflow, List<Node> chain, PetriNet structure) {

    public CompiledWorkflow {
        Objects.requireNonNull(workflow, "workflow");
        chain = List.copyOf(chain);
        Objects.requireNonNull(structure, "structure");
    }

    /**
     * The marking a fresh session starts from: every node idle and the quiet
     * token. The runner adds the turn permit.
     */
    public Map<Place<?>, List<Token<?>>> initialMarking() {
        var marking = new java.util.LinkedHashMap<Place<?>, List<Token<?>>>();
        for (Node node : chain) {
            marking.put(WorkflowCompiler.idle(node.name()), List.of(Token.unit()));
        }
        marking.put(WorkflowCompiler.QUIET, List.of(Token.unit()));
        return marking;
    }

    /** The places a proof may leave tokens on at rest. */
    public List<Place<?>> sinks() {
        var sinks = new java.util.ArrayList<Place<?>>(List.of(
                AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT, WorkflowCompiler.QUIET));
        chain.forEach(node -> sinks.add(WorkflowCompiler.idle(node.name())));
        return List.copyOf(sinks);
    }
}
