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
 * are ADK's. Events differ in three cases (ADR 0014): when a node's port
 * rejects its input, ADK checks it in the caller, so the error event carries
 * the workflow's path, not the node's; resuming by id a finished invocation
 * that recorded an output makes ADK write the workflow's output once more,
 * which it does not for a native {@code Workflow}; and on an enclosing
 * workflow's retry a node that finished with no output after sending an event
 * runs again, where natively it is replayed. A resume by invocation id of an
 * invocation in which the node already ran (its session holds the node's
 * events from it: a failed turn, or a finished one with no output) is
 * refused, on every attempt in that call ({@link NetNodeBase}); reruns within
 * one Runner call, such as an enclosing retry, are served, given a session
 * service that returns a new {@code Session} per fetch. The retry difference
 * and the refusal have one cause: ADK runs the net's nodes as dynamic
 * children, which it replays by other rules than its scheduler's. Java's
 * compiler cannot see into a node's body, so a node that reads session state
 * is not refused, as the Python port's is.
 *
 * <p>The orchestrator executor runs every session's net; it is the caller's,
 * as {@link PetriRunner}'s is. Function nodes run their bodies on the
 * invocation's scheduler (ADK's default); a {@code Runner} built with an
 * inline scheduler would run them on the orchestrator thread instead.
 *
 * <p>Each session's net runs on the libpetri executor that
 * {@link Builder#executorFactory} builds, {@link PetriRunner.ExecutorFactory#bitmap()}
 * by default. A turn hands work between threads four times or more (the
 * input, each node's result, the end; ADR 0014, Benchmarks), about 4 to
 * 6 µs each; a caller who needs less can supply an executor that fires
 * differently.
 */
@Experimental
public final class PetriWorkflow extends NetNodeBase<TurnScope> {

    private final CompiledWorkflow compiled;
    private final ExecutorService orchestrator;
    private final PetriRunner.ExecutorFactory executors;

    private PetriWorkflow(CompiledWorkflow compiled, ExecutorService orchestrator,
                          PetriRunner.ExecutorFactory executors) {
        super(compiled.workflow().name(), compiled.workflow().description(),
                compiled.workflow().config(),
                compiled.workflow().inputSchema().orElse(null),
                compiled.workflow().stateSchema().orElse(null));
        this.compiled = compiled;
        this.orchestrator = orchestrator;
        this.executors = executors;
    }

    /**
     * Starts building a node for {@code workflow}, compiled now, and again on
     * {@link Builder#build()} with the back-edge budgets the builder was given.
     *
     * @throws WorkflowTranslationException listing every construct the compiler refuses
     */
    public static Builder builder(Workflow workflow) {
        return new Builder(WorkflowCompiler.compile(workflow), true);
    }

    /** Starts building a node for an already compiled workflow, its budgets compiled in. */
    public static Builder builder(CompiledWorkflow compiled) {
        return new Builder(compiled, false);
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
                .executorFactory(executors)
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
     *   <li>each terminal keeps one output ("one terminal output" when the
     *       workflow has one terminal, "T keeps one output" for each of
     *       several), every node serial (its idle token bounded by 1), each
     *       join arrival single ({@code wf/J/from/P} bounded by 1: a join
     *       that compiles takes each arrival before the next can come),
     *       each back-edge budget seeded once per
     *       turn, one terminal run at a time when they take turns at the
     *       output ({@code wf/outputClaim} bounded by 1), and, with
     *       {@code maxConcurrency} K, no run minting a permit
     *       ({@code wf/concurrency} bounded by K; that each run takes one is
     *       the net's arcs, which {@code WorkflowCompilerTest} pins);</li>
     *   <li>deadlock freedom, and one end marker per input, when exactly
     *       {@code k} inputs arrive.</li>
     * </ul>
     * Two terminals with an output are a run-time failure natively, so no
     * claim says it never happens. On a cycle no budget bounds
     * ({@link CompiledWorkflow#unbudgetedCycles()}) a turn may go round
     * without end: the claims hold for every marking it reaches, and "one end
     * per input" covers only the turns that end.
     * The claims are blind to priorities: what a priority orders (a join
     * firing before {@code Wf_EndTurnEmpty} may end the turn) rests on the
     * compiled arcs and priorities, pinned arc by arc in
     * {@code WorkflowCompilerTest}, not on a proof.
     *
     * Each property gets its own verifier. Needs the {@code z3} binary
     * ({@link SmtVerifier}). Use {@code k >= 2}, as the Python port's default
     * does: with one input, no second turn can start while the first runs,
     * so "one turn at a time" holds trivially.
     *
     * @return each claim by name, with libpetri's result
     */
    public Map<String, SmtVerificationResult> verify(int k) {
        if (k < 1) {
            throw new IllegalArgumentException("k must be at least 1: " + k);
        }
        var results = new LinkedHashMap<String, SmtVerificationResult>();
        safetyClaims().forEach((label, property) -> results.put(label,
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

    /** The safety claims of {@link #verify(int)}, by name, in order. */
    private Map<String, SmtProperty> safetyClaims() {
        var graph = compiled.graph();
        var safety = new LinkedHashMap<String, SmtProperty>();
        safety.put("one turn at a time", SmtProperty.placeBound(WorkflowCompiler.TURN_ACTIVE, 1));
        safety.put("the permit never doubles", SmtProperty.placeBound(AdkColours.TURN_PERMIT, 1));
        List<Node> terminals = graph.terminals();
        for (Node t : terminals) {
            safety.put(terminals.size() == 1 ? "one terminal output" : t.name() + " keeps one output",
                    SmtProperty.placeBound(WorkflowCompiler.terminal(t.name()), 1));
        }
        for (Node node : compiled.nodes()) {
            safety.put(node.name() + " is serial",
                    SmtProperty.placeBound(WorkflowCompiler.idle(node.name()), 1));
        }
        for (Node node : compiled.nodes()) {
            if (node.requiresAllPredecessors()) {
                for (Node pred : graph.predecessors(node)) {
                    safety.put(node.name() + " takes one arrival from " + pred.name(),
                            SmtProperty.placeBound(WorkflowCompiler.from(node.name(), pred.name()), 1));
                }
            }
        }
        compiled.budgets().keySet().forEach(e -> safety.put("the budget of " + e + " is seeded once",
                SmtProperty.placeBound(WorkflowCompiler.budget(e.from(), e.to()), 1)));
        if (graph.reclaims()) {
            safety.put("one terminal run at a time",
                    SmtProperty.placeBound(WorkflowCompiler.OUTPUT_CLAIM, 1));
        }
        compiled.workflow().maxConcurrency().ifPresent(cap -> safety.put(
                "the permits never exceed " + cap,
                SmtProperty.placeBound(WorkflowCompiler.CONCURRENCY, cap)));
        return safety;
    }

    private SmtVerifier verifier(EnvironmentAnalysisMode mode) {
        // The run net's arcs, with actions bound to a scope no turn opens: the
        // verifier never runs them, but refuses a net whose actions could not
        // produce its declared outputs.
        return SmtVerifier.forNet(WorkflowCompiler.bind(compiled, newScope()))
                .initialMarking(b -> {
                    compiled.initialMarking().forEach((place, tokens) -> b.tokens(place, tokens.size()));
                    b.tokens(AdkColours.TURN_PERMIT, 1);
                })
                .environmentPlaces(EnvironmentPlace.of(WorkflowCompiler.INPUT))
                .environmentMode(mode);
    }

    /** Builds a {@link PetriWorkflow}. */
    public static final class Builder {
        private final CompiledWorkflow compiled;
        private final boolean recompiles;
        private final Map<CompiledWorkflow.BackEdge, Integer> budgets = new LinkedHashMap<>();
        private ExecutorService orchestrator;
        private PetriRunner.ExecutorFactory executors = PetriRunner.ExecutorFactory.bitmap();

        private Builder(CompiledWorkflow compiled, boolean recompiles) {
            this.compiled = Objects.requireNonNull(compiled, "compiled");
            this.recompiles = recompiles;
        }

        /**
         * Lets a turn take the edge {@code from -> to} at most {@code k}
         * times (ADR 0007, the Python port's {@code back_edge_budget}): one
         * more traversal fails the turn with
         * {@link LoopBudgetExhaustedException}. Any edge may be budgeted; on
         * a cycle it bounds that cycle, and once every cycle is bounded
         * ({@link CompiledWorkflow#unbudgetedCycles()} empty) {@code verify}
         * covers every turn. Checked on {@link #build()}.
         *
         * @throws IllegalStateException if the builder was given a compiled
         *                               workflow, whose budgets are compiled in
         */
        public Builder backEdgeBudget(String from, String to, int k) {
            if (!recompiles) {
                throw new IllegalStateException("a compiled workflow has its budgets: pass them to "
                        + "WorkflowCompiler.compile(workflow, budgets)");
            }
            budgets.put(new CompiledWorkflow.BackEdge(from, to), k);
            return this;
        }

        /** The executor every session's net runs its orchestrator loop and actions on. Required. */
        public Builder orchestratorExecutor(ExecutorService executor) {
            this.orchestrator = Objects.requireNonNull(executor, "executor");
            return this;
        }

        /**
         * The libpetri executor each session's net runs on (default
         * {@link PetriRunner.ExecutorFactory#bitmap()}), as
         * {@link PetriRunner.Builder#executorFactory} takes it, with its
         * obligations.
         */
        public Builder executorFactory(PetriRunner.ExecutorFactory factory) {
            this.executors = Objects.requireNonNull(factory, "factory");
            return this;
        }

        public PetriWorkflow build() {
            if (orchestrator == null) {
                throw new IllegalStateException("orchestratorExecutor(...) is required");
            }
            CompiledWorkflow net = budgets.isEmpty() ? compiled
                    : WorkflowCompiler.compile(compiled.workflow(), budgets);
            return new PetriWorkflow(net, orchestrator, executors);
        }
    }
}
