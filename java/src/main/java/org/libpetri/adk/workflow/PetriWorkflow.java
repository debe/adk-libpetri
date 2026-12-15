package org.libpetri.adk.workflow;

import com.google.adk.agents.Context;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.Workflow;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import javax.annotation.Nullable;
import org.libpetri.adk.Experimental;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.runner.NetNodeBase;
import org.libpetri.adk.runner.PetriRunner;
import org.libpetri.adk.runner.SessionKey;
import org.libpetri.analysis.EnvironmentAnalysisMode;
import org.libpetri.core.EnvironmentPlace;
import org.libpetri.core.Place;
import org.libpetri.smt.SmtProperty;
import org.libpetri.smt.SmtVerificationResult;
import org.libpetri.smt.SmtVerifier;

/**
 * An ADK {@link Workflow} compiled into a net and run as an ADK node: a
 * drop-in for the workflow in {@code App.builder().rootNode(...)} or as a
 * child node. The Java counterpart of the Python port's {@code PetriWorkflow}
 * (ADR 0014).
 *
 * <pre>{@code
 * var petri = PetriWorkflow.builder(workflow).orchestratorExecutor(executor).build();
 * App app = App.builder().name("app").rootNode(petri).build();
 * // from the session-end hook:
 * petri.close(petri.sessionKey(context));   // or petri.close() on shutdown
 * }</pre>
 *
 * <p>It has the workflow's name, so the events its nodes send carry the same
 * author and node paths as a native run. The net's transitions run the nodes
 * through ADK's own node runner, so schema checks, the events and the output
 * are ADK's. Two events differ (ADR 0014): when a node's port rejects its
 * input, ADK checks it in the caller, so the error event carries the
 * workflow's path, not the node's; and resuming a finished invocation by id
 * makes ADK write the workflow's output once more, which it does not for a
 * native {@code Workflow}. Java's compiler cannot see into a node's body,
 * so a node that reads session state is not refused, as the Python port's
 * is.
 *
 * <p>The orchestrator executor runs every session's net; it is the caller's,
 * as {@link PetriRunner}'s is. Function nodes run their bodies on the
 * invocation's scheduler (ADK's default); a {@code Runner} built with an
 * inline scheduler would run them on the orchestrator thread instead.
 */
@Experimental
public final class PetriWorkflow extends NetNodeBase<TurnScope> {

    private final CompiledWorkflow compiled;
    private final ExecutorService orchestrator;

    private PetriWorkflow(CompiledWorkflow compiled, ExecutorService orchestrator) {
        super(compiled.workflow().name(), compiled.workflow().description(),
                compiled.workflow().config(),
                compiled.workflow().inputSchema().orElse(null),
                compiled.workflow().stateSchema().orElse(null));
        this.compiled = compiled;
        this.orchestrator = orchestrator;
    }

    /** Starts building a node for {@code workflow}, which is compiled on {@link Builder#build()}. */
    public static Builder builder(Workflow workflow) {
        return new Builder(WorkflowCompiler.compile(workflow));
    }

    /** Starts building a node for an already compiled workflow. */
    public static Builder builder(CompiledWorkflow compiled) {
        return new Builder(compiled);
    }

    /** The compiled workflow this node runs. */
    public CompiledWorkflow compiled() {
        return compiled;
    }

    @Override
    protected TurnScope newScope() {
        return new TurnScope();
    }

    @Override
    protected PetriRunner newRunner(SessionKey key, TurnScope scope) {
        return PetriRunner.builder(WorkflowCompiler.bind(compiled, scope))
                .environmentPlace(WorkflowCompiler.INPUT)
                .initialMarking(compiled.initialMarking())
                .orchestratorExecutor(orchestrator)
                .start();
    }

    @Override
    protected CompletableFuture<Boolean> inject(PetriRunner runner, @Nullable Object nodeInput) {
        return runner.inject(WorkflowCompiler.INPUT, new WorkflowCompiler.WfToken(nodeInput));
    }

    @Override
    protected void bind(TurnScope scope, Context context) {
        scope.open(context);
    }

    @Override
    protected Optional<Throwable> outcome(TurnScope scope) {
        return scope.end();
    }

    /**
     * Proves the compiled net with Z3, as the Python port's
     * {@code verify_workflow} does, for up to {@code k} turns:
     * <ul>
     *   <li>one turn at a time ({@code wf/turnActive} and the turn permit
     *       bounded by 1);</li>
     *   <li>at most one terminal output, and every node serial (its idle
     *       token bounded by 1);</li>
     *   <li>deadlock freedom, and one end marker per input, when exactly
     *       {@code k} inputs arrive.</li>
     * </ul>
     * Each property gets its own verifier. Needs the {@code z3} binary
     * ({@link SmtVerifier}). Use {@code k >= 2}, as the Python port's default
     * does: with one input, no second turn can start while the first runs,
     * so "one turn at a time" holds trivially.
     *
     * <p>On a linear net "one terminal output" and "&lt;node&gt; is serial"
     * follow from the structure; they start to carry weight with fan-out,
     * retries and back edges. The slice's load-bearing claims are deadlock
     * freedom, one end per input and the two turn bounds.
     *
     * @return each claim by name, with libpetri's result
     */
    public Map<String, SmtVerificationResult> verify(int k) {
        if (k < 1) {
            throw new IllegalArgumentException("k must be at least 1: " + k);
        }
        List<Node> chain = compiled.chain();
        String last = chain.get(chain.size() - 1).name();
        var safety = new LinkedHashMap<String, SmtProperty>();
        safety.put("one turn at a time", SmtProperty.placeBound(WorkflowCompiler.TURN_ACTIVE, 1));
        safety.put("the permit never doubles", SmtProperty.placeBound(AdkColours.TURN_PERMIT, 1));
        safety.put("one terminal output", SmtProperty.placeBound(WorkflowCompiler.terminal(last), 1));
        for (Node node : chain) {
            safety.put(node.name() + " is serial",
                    SmtProperty.placeBound(WorkflowCompiler.idle(node.name()), 1));
        }
        var results = new LinkedHashMap<String, SmtVerificationResult>();
        safety.forEach((label, property) -> results.put(label,
                verifier(EnvironmentAnalysisMode.arrivals(k)).property(property).verify()));
        Place<?>[] sinks = compiled.sinks().toArray(Place<?>[]::new);
        results.put("deadlock free", verifier(EnvironmentAnalysisMode.arrivals(k, k))
                .sinkPlaces(sinks)
                .property(SmtProperty.deadlockFree())
                .verify());
        results.put("one end per input", verifier(EnvironmentAnalysisMode.arrivals(k, k))
                .sinkPlaces(sinks)
                .property(SmtProperty.quiescentCount(
                        List.of(AdkColours.EVENT_OUT), k, OptionalInt.of(k)))
                .verify());
        return results;
    }

    private SmtVerifier verifier(EnvironmentAnalysisMode mode) {
        // The run net's arcs, with actions bound to a scope no turn opens: the
        // verifier never runs them, but refuses a net whose actions could not
        // produce its declared outputs.
        return SmtVerifier.forNet(WorkflowCompiler.bind(compiled, newScope()))
                .initialMarking(b -> {
                    compiled.initialMarking().keySet().forEach(place -> b.tokens(place, 1));
                    b.tokens(AdkColours.TURN_PERMIT, 1);
                })
                .environmentPlaces(EnvironmentPlace.of(WorkflowCompiler.INPUT))
                .environmentMode(mode);
    }

    /** Builds a {@link PetriWorkflow}. */
    public static final class Builder {
        private final CompiledWorkflow compiled;
        private ExecutorService orchestrator;

        private Builder(CompiledWorkflow compiled) {
            this.compiled = Objects.requireNonNull(compiled, "compiled");
        }

        /** The executor every session's net runs its orchestrator loop and actions on. Required. */
        public Builder orchestratorExecutor(ExecutorService executor) {
            this.orchestrator = Objects.requireNonNull(executor, "executor");
            return this;
        }

        public PetriWorkflow build() {
            if (orchestrator == null) {
                throw new IllegalStateException("orchestratorExecutor(...) is required");
            }
            return new PetriWorkflow(compiled, orchestrator);
        }
    }
}
