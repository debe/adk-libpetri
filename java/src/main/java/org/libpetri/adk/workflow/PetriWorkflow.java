package org.libpetri.adk.workflow;

import com.google.adk.agents.Context;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.Workflow;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import javax.annotation.Nullable;
import org.libpetri.adk.Experimental;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.runner.NetNodeBase;
import org.libpetri.adk.runner.PetriRunner;
import org.libpetri.adk.runner.SessionKey;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.smt.SmtProperty;
import org.libpetri.smt.SmtVerificationResult;
import org.libpetri.smt.SmtVerifier;
import org.libpetri.smt.StateSpaceCache;
import org.libpetri.smt.opennet.OpenNetClosure;
import org.libpetri.smt.opennet.OpenNetContract;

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
 * <p>A turn disposed before its end (a client gone) signals
 * {@code turnAbort}. While the abort is pending, no new turn work starts.
 * If the turn is still active, {@code Wf_AbortTurn} waits for bookkeeping
 * in flight, cancels running nodes and hands back the permit without an
 * end marker. {@code Wf_N_DropRetry_*} hands a pending retry's idle token back, so the
 * next turn need not wait out the aborted backoff. A close waits until
 * the session's net is quiescent, including abort cleanup. Made
 * while a node of a running turn waits to retry, it serves the turn to its
 * end, as {@code PetriAgent}'s close does: the node's remaining attempts
 * and backoffs, and the nodes after it, run after the session ended.
 * Under ADK's default retry policy the backoffs add up to at most 15 s
 * per node run (1, 2, 4 and 8 s). An abort refused by an ongoing drain
 * does not cut that wait short.
 *
 * <p>It has the workflow's name, so the events its nodes send carry the same
 * author and node paths as a native run. The net's transitions run the nodes
 * through ADK's own node runner, so schema checks, the events and the output
 * are ADK's. A node's retries are a loop in the net, each attempt one ADK
 * child run under the same run id, with ADK's retry decision and delay; its
 * terminal runs run at the same time, as natively, and the net writes the
 * turn's output as ADK's scheduler does. Under a concurrency cap, ties use
 * static declaration order, not ADK's live queue: a route or a repeated
 * trigger can change which sibling runs first. Three other event differences
 * (ADR 0014): when a node's port rejects its input, ADK checks it in the caller,
 * so the error event carries the workflow's path, not the node's (under a
 * retry the net retries the rejection silently, reading the input again
 * for each attempt: an attempt it retries leaves no event, and a turn the
 * rejection fails sends one error event at the workflow's path, where
 * natively each rejected attempt sends one at the node's path); resuming by id a finished invocation that recorded an output
 * makes ADK write the workflow's output once more, which it does not for a
 * native {@code Workflow}; and on an enclosing workflow's retry a node that
 * finished with no output after sending an event runs again, where natively
 * it is replayed. Backoffs use the net's clock with ADK's jitter draw fixed
 * at 0.5. ADK decodes a compiled node's input in the caller, before the
 * child's timeout starts. Unlike in native ADK, slow decoding cannot by
 * itself time out the attempt; the child run is still timed. Without the
 * interruptible opt-in, a resume by invocation id in which the node
 * already ran (its session holds the node's events from it: a failed turn, or
 * a finished one with no output) is refused, on every attempt in that call
 * ({@link NetNodeBase}); reruns within one Runner call, such as an enclosing
 * retry, are served, given a session service that returns a new
 * {@code Session} per fetch. The enclosing-retry difference and the refusal
 * have one cause: ADK runs the net's nodes as dynamic children, which it
 * replays by other rules than its scheduler's. Java's compiler cannot see into
 * a function node's body, so one that reads session state is not refused, as
 * the Python port's is; an agent's instruction template is checked
 * ({@link StateReads}).
 *
 * <p>{@link Builder#interruptible} opts named function nodes and agents into
 * waiting for the user. A function response continues the matching
 * invocation and node path on the live session net. A node that does not
 * rerun on resume passes its answer on without running its body again. One
 * that does, as every agent, runs again under its run id, with the answers
 * ADK recorded for it, and may ask again: at each resume, as natively, once
 * any of its answers is recorded. With every answer in, a route it recorded
 * before it asked is replayed instead. A function node that requires confirmation
 * waits without being named. An agent with a tool that asks for
 * confirmation or runs long must be named. Two differences from native (ADR 0014
 * decision 9): a rerunning node that ended with no output, no route and no
 * closing event of its own stays done, where natively each later resume of
 * its turn runs it again; and a resumed run that fails ends its wait, where
 * natively the same answer can be sent again. Stale replies do not consume a different wait.
 * Partial joins, terminal candidates and edge credits survive a wait. ADK
 * emits this workflow's own output only at successful completion. A fresh
 * input discards the old continuation. App-level ADK resumability remains
 * unsupported (ADR 0014 decision 8).
 *
 * <p>The orchestrator executor runs every session's net; it is the caller's,
 * as {@link PetriRunner}'s is. Function nodes and agents run on the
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
     * {@link Builder#build()} with any back-edge budgets or interruptible names.
     *
     * An agent's instruction that reads session state is refused on
     * {@link Builder#build()}, unless {@link Builder#stateReads} accepts it.
     *
     * @throws WorkflowTranslationException listing every other construct the compiler refuses
     */
    public static Builder builder(Workflow workflow) {
        return new Builder(WorkflowCompiler.compile(workflow, Map.of(), Set.of(), StateReads.LEGACY_READ), true);
    }

    /** Starts building a node with the budgets and interruptible nodes already compiled in. */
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
        var runner = PetriRunner.builder(WorkflowCompiler.bind(compiled, scope))
                .environmentPlace(WorkflowCompiler.INPUT)
                .initialMarking(compiled.initialMarking())
                .orchestratorExecutor(orchestrator)
                .executorFactory(executors);
        if (acceptsResume()) runner.environmentPlace(WorkflowResumes.INPUT);
        return runner.start();
    }

    @Override
    protected CompletableFuture<Boolean> inject(PetriRunner runner, Context context, @Nullable Object nodeInput) {
        return runner.inject(WorkflowCompiler.INPUT, new WorkflowCompiler.WfToken(nodeInput));
    }

    @Override
    protected boolean acceptsResume() {
        return !compiled.interruptibleNodes().isEmpty();
    }

    @Override
    protected CompletableFuture<Boolean> injectResume(PetriRunner runner, Context context) {
        return runner.inject(WorkflowResumes.INPUT, WorkflowResumes.Origin.of(context));
    }

    /** The abort of graph work or a resume phase emits no marker. */
    @Override
    protected boolean abortEndsTurn() {
        return true;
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
     * Checks structural claims with Z3, as the Python port's
     * {@code verify_workflow} does, for up to {@code k} inputs:
     * <ul>
     *   <li>one turn at a time ({@code wf/turnActive} and the turn permit
     *       bounded by 1);</li>
     *   <li>each terminal keeps one output ("one terminal output" when the
     *       workflow has one terminal, "T keeps one output" for each of
     *       several), every node serial (its idle token bounded by 1), each
     *       join arrival single ({@code wf/J/from/P} bounded by 1: a join
     *       that compiles takes each arrival before the next can come),
     *       each remaining back-edge budget bounded by its initial credits, and, with
     *       {@code maxConcurrency} K, no run minting a permit
     *       ({@code wf/concurrency} bounded by K; that each run takes one is
     *       the net's arcs, which {@code WorkflowCompilerTest} pins);</li>
     *   <li>the turn claims, on the turn model of the run net
     *       ({@link TurnModel}: each turn's tokens and firings told apart
     *       from the next one's, with a client that sends each input once
     *       the turn before it answered or its abort was taken, as
     *       {@code NetNodeBase} does): a turn starts with nothing of an
     *       earlier one, no firing takes tokens of two turns, an abort ends
     *       only its own turn, nothing of a running turn is dropped, no new work
     *       starts after failure or end or while an abort is pending, and a turn ends
     *       once its work is done, by the end its outputs call for. Joins
     *       require every arrival, exhaustion requires an empty budget, and
     *       permit, output and budget bounds hold with retries present. Each
     *       enabled firing must take its prerequisites and offer every complete
     *       outcome required by the graph;</li>
     *   <li>on the same model, "deadlock free, aborted only for a cancelled
     *       run" (the client may abort a non-failing turn only after a node
     *       run is cancelled), "recovers from an abort" (the client may
     *       abort any request it sent) and
     *       a total of {@code k} end markers and turn-ending aborts at quiescence.
     *       With interruptible nodes the turn model allows up to {@code k} resume
     *       requests; unused opportunities count alongside outcomes toward a
     *       total of {@code 2k}. A claimed resume stays in the parked origin's
     *       epoch, and the model checks both match outcomes, not the ADK identity
     *       and response checks themselves.</li>
     * </ul>
     * The safety claims (the first two items) hold with up to {@code k}
     * inputs, {@code k} aborts and (when enabled) {@code k} resumes arriving
     * independently, on the net
     * with its retry loops folded away ({@code WorkflowCompiler.fold}), as
     * in the Python port. {@code WorkflowCompilerTest} pins the folded
     * structure and checks verdict agreement on sample nets. The turn
     * model is of the run net itself, retry loops
     * included. Two terminals with an output are a run-time failure
     * natively, so no claim says it never happens. On a cycle no budget
     * bounds ({@link CompiledWorkflow#unbudgetedCycles()}) a turn may go
     * round without end: accounting at quiescence does not imply termination.
     * For unbounded queues, verification tracks empty versus nonempty and
     * allows a dequeue to leave further work. A counterexample in this
     * abstraction may need checking against the actual queue lengths.
     * The claims do not rely on priorities or timing.
     *
     * Needs the {@code z3} binary
     * ({@link SmtVerifier}). Use {@code k >= 2}, as the Python port's default
     * does: with one input, no second turn can start while the first runs,
     * so "one turn at a time" holds trivially.
     *
     * @return each claim by name, with libpetri's result
     */
    public Map<String, SmtVerificationResult> verify(int k) {
        var results = new LinkedHashMap<>(verify(net(true), k));
        results.putAll(turnClaims(k));
        return results;
    }

    /**
     * The net {@link #verify(int)} proves, folded, or with {@code folded}
     * false the run net with its retry loops (the fold's check).
     */
    PetriNet net(boolean folded) {
        return folded ? WorkflowCompiler.bindFolded(compiled, newScope())
                : WorkflowCompiler.bind(compiled, newScope());
    }

    /**
     * The safety claims of {@link #verify(int)} on {@code net}: this
     * workflow's {@link #net(boolean)}. The turn claims are
     * {@link #turnClaims(PetriNet, int)}.
     */
    Map<String, SmtVerificationResult> verify(PetriNet net, int k) {
        if (k < 1) {
            throw new IllegalArgumentException("k must be at least 1: " + k);
        }
        var results = new LinkedHashMap<String, SmtVerificationResult>();
        var graph = compiled.graph();
        var verifier = verifier(net, k, graph);
        safetyClaims(graph).forEach((label, property) -> results.put(label, verifier.property(property).verify()));
        return results;
    }

    /**
     * The claims of the run net's turn model ({@link TurnModel}): the run
     * net with its retry loops, each turn's tokens and firings told apart
     * from the next one's, with a client that sends inputs, aborts and
     * resumes as {@code NetNodeBase} does.
     */
    Map<String, SmtVerificationResult> turnClaims(int k) {
        return turnClaims(net(false), k);
    }

    /** As {@link #turnClaims(int)}, of {@code run}: this workflow's run net, or a net derived from it. */
    Map<String, SmtVerificationResult> turnClaims(PetriNet run, int k) {
        return turnClaims(run, k, false);
    }

    /** As {@link #turnClaims(PetriNet, int)}; with {@code untilBroken}, up to the first claim not proven. */
    Map<String, SmtVerificationResult> turnClaims(PetriNet run, int k, boolean untilBroken) {
        return turnClaims(run, k, untilBroken, false);
    }

    Map<String, SmtVerificationResult> turnClaims(PetriNet run, int k, boolean untilBroken, boolean folded) {
        var marking = new LinkedHashMap<String, Integer>();
        compiled.initialMarking().forEach((place, tokens) -> marking.put(place.name(), tokens.size()));
        var graph = compiled.graph();
        var roles = WorkflowCompiler.turnRoles(graph, compiled.structure(), compiled.workflow().maxConcurrency().isPresent(), folded);
        return TurnModel.verify(run, roles, marking,
                compiled.sinks().stream().map(Place::name).toList(), k, CLASS_LIMIT, untilBroken);
    }

    TurnModel.Roles turnRoles() {
        return WorkflowCompiler.turnRoles(compiled.graph(), compiled.structure(),
                compiled.workflow().maxConcurrency().isPresent(), false);
    }

    private static final int CLASS_LIMIT = 250_000;

    /** The safety claims of {@link #verify(int)}, by name, in order. */
    Map<String, SmtProperty> safetyClaims(WorkflowCompiler.Graph graph) {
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
        compiled.budgets().forEach((e, credits) -> safety.put("the budget of " + e + " is seeded once",
                SmtProperty.placeBound(WorkflowCompiler.budget(e.from(), e.to()), credits)));
        compiled.workflow().maxConcurrency().ifPresent(cap -> safety.put(
                "the permits never exceed " + cap,
                SmtProperty.placeBound(WorkflowCompiler.CONCURRENCY, cap)));
        return safety;
    }

    /** Up to k independent arrivals on each port, at any moment. */
    SmtVerifier verifier(PetriNet net, int k, WorkflowCompiler.Graph graph) {
        // Close the same two arrival groups as arrivals(k) once. VER-017
        // cannot share an enumeration across per-property arrival rewrites.
        var contract = OpenNetContract.builder()
                .initialMarking(b -> {
                    compiled.initialMarking().forEach((place, tokens) -> b.tokens(place, tokens.size()));
                    b.tokens(AdkColours.TURN_PERMIT, 1);
                })
                .arriveAtMost(k, WorkflowCompiler.INPUT)
                .arriveAtMost(k, AdkColours.TURN_ABORT);
        if (acceptsResume()) contract.arriveAtMost(k, WorkflowResumes.INPUT);
        var closed = OpenNetClosure.closeOpenNet(net, contract.build());
        // As in VER-004, the environment's injections are atomic. Splitting
        // them too would enumerate reservations for every optional arrival.
        var split = WorkflowQueues.bounds(closed.net(), closed.environment().keySet(), WorkflowCompiler.queues(graph));
        return SmtVerifier.forNet(split).initialMarking(closed.initialMarking())
                .assumeAtomicFiring(true)  // VER-004 already applied before any queue projection
                .linearBound(false)
                .stateSpaceCache(new StateSpaceCache())
                .enumerationMaxClasses(CLASS_LIMIT);
    }

    /** Builds a {@link PetriWorkflow}. */
    public static final class Builder {
        private final CompiledWorkflow compiled;
        private final boolean recompiles;
        private final Map<CompiledWorkflow.BackEdge, Integer> budgets = new LinkedHashMap<>();
        private final LinkedHashSet<String> interruptible = new LinkedHashSet<>();
        private StateReads stateReads = StateReads.REJECT;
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
         * {@link LoopBudgetExhaustedException}. If every cycle crosses a
         * budgeted edge ({@link CompiledWorkflow#unbudgetedCycles()} is
         * empty), no cycle can repeat indefinitely within one turn.
         * {@link PetriWorkflow#verify(int)} still checks a bounded number
         * of inputs. The range {@code 1..2147483646} leaves room to check
         * the first excess token. Checked on {@link #build()}.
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

        /**
         * Allows these function nodes and agents to wait for the user and
         * continue from ADK's replies: a node that reruns on resume by
         * running again, any other by passing its answer on. A function node
         * that requires confirmation needs no name here. Names are checked
         * on {@link #build()}.
         *
         * @throws IllegalStateException if the builder was given a compiled
         *                               workflow whose interruptible nodes are fixed
         */
        public Builder interruptible(String... nodes) {
            if (!recompiles) {
                throw new IllegalStateException("a compiled workflow has its interruptible nodes: pass them to "
                        + "WorkflowCompiler.compile(workflow, budgets, interruptibleNodes)");
            }
            for (String node : nodes) interruptible.add(Objects.requireNonNull(node, "interruptible node"));
            return this;
        }

        /**
         * Whether an agent's instruction template may read session state
         * (default {@link StateReads#REJECT}). Checked on {@link #build()}.
         *
         * @throws IllegalStateException if the builder was given a compiled
         *                               workflow, already checked
         */
        public Builder stateReads(StateReads stateReads) {
            if (!recompiles) {
                throw new IllegalStateException("a compiled workflow has its state reads checked: pass them to "
                        + "WorkflowCompiler.compile(workflow, budgets, interruptibleNodes, stateReads)");
            }
            this.stateReads = Objects.requireNonNull(stateReads, "stateReads");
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
            CompiledWorkflow net = recompiles
                    ? WorkflowCompiler.compile(compiled.workflow(), budgets, interruptible, stateReads) : compiled;
            return new PetriWorkflow(net, orchestrator, executors);
        }
    }
}
