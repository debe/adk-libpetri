package org.libpetri.adk.workflow;

import com.google.adk.agents.Context;
import com.google.adk.agents.LlmAgent;
import com.google.adk.events.Event;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.JoinNode;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.NodeRunner;
import com.google.adk.workflow.Route;
import com.google.adk.workflow.RunNodeConfig;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import com.google.adk.workflow.WorkflowConfigurationException;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Single;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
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
import org.libpetri.core.Timing;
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
 * <p>It compiles graphs of {@link FunctionNode}s, single-turn
 * {@link LlmAgent}s and {@link JoinNode}s with
 * fan-out and fan-in, routed edges (a node's selection fires exactly the
 * edges ADK's {@code Graph.nodesTriggeredBy} fires), cycles (bounded by a
 * caller's back-edge budget or not, ADR 0007), up to 8 terminal nodes,
 * {@link Workflow#maxConcurrency()}, a node's timeout (ADK's node runner
 * times out each attempt) and a node's retry policy of up to 8 attempts,
 * whose retry loop is the net's, as in the Python port: each attempt is one
 * child run, and a failure the policy retries puts a retry token on
 * {@code wf/N/retry1}, which holds the node's idle token through a timed
 * backoff (ADK's delay with its draw fixed at 0.5, see
 * {@code NodeAttempts.backoffs}) until the next
 * attempt. ADK's {@code RetryConfig} decides each retry ({@code NodeAttempts}).
 * Everything else is refused with a
 * {@link WorkflowTranslationException} that names each construct, never
 * approximated. Places and transitions carry the Python compiler's names:
 *
 * <pre>
 *   userIn + turnPermit, read each wf/N/idle, inhibited by each drop's place
 *       --Wf_Start--> wf/turnActive + each START destination
 *                     [+ wf/J/rearm/P for each predecessor P but START of each join J]
 *   wf/N/trigger + wf/N/idle [+ wf/concurrency]
 *       --Wf_N_Run--> xor(give back + each destination set a selection reaches
 *           | give back + wf/N/unmatched [| wf/N/retry1] [| give back, a terminal with no output]
 *           | wf/N/cancelled | give back + wf/failed)
 *   wf/N/again --Wf_N_Retry--> as Wf_N_Run, with wf/N/retry2 .. wf/N/retry{A-1}
 *   wf/N/retryI --Wf_N_BackoffI (delayed: ADK's delay after attempt I)--> wf/N/again
 *   wf/N/retryI, read wf/failed --Wf_N_CancelRetry_retryI (30)--> give back
 *   wf/N/again, read wf/failed --Wf_N_CancelRetry_again (30)--> give back
 *   wf/N/retryI or wf/N/again, read turnPermit --Wf_N_DropRetry_&lt;stage&gt; (30)--> give back
 *   wf/J/from/P (one per predecessor, some read) + wf/J/idle --Wf_J_Run--> as above
 *   wf/J/incoming/P + wf/J/missing + wf/quiet --Wf_J_Arrive_P (40)--> wf/J/from/P + wf/quiet
 *   wf/edge/A->B + wf/budget/A->B + wf/quiet --Wf_Edge_A_B (10)--> B's place + wf/spent/A->B + wf/quiet
 *   wf/spent/A->B + turnPermit, read userIn --Wf_Refund_A_B--> wf/budget/A->B + turnPermit
 *   wf/edge/A->B + wf/quiet --Wf_Edge_A_B_Exhausted (-10)--> wf/failed + wf/quiet
 *   D/k + wf/quiet --Wf_Again_&lt;D/k&gt; (10)--> D + wf/quiet   (D a trigger, arrival or budgeted edge)
 *   wf/T/newOutput + wf/quiet --Wf_NewOutput_T (40), resets wf/T/terminalOutput--> wf/T/terminalOutput + wf/quiet
 *   wf/turnActive + wf/T/terminalOutput --Wf_EndTurnOutput_T (-100)--> eventOut + turnPermit
 *   wf/turnActive + 2 or more outputs --Wf_EndTurnConflict_T1_T2.. (-95)--> eventOut + turnPermit
 *   wf/turnActive --Wf_EndTurnEmpty (-100)--> eventOut + turnPermit
 *   wf/turnActive + wf/failed --Wf_EndTurnFailed (-90)--> eventOut + turnPermit
 *   turnAbort + wf/turnActive, read wf/quiet --Wf_AbortTurn (30)--> turnPermit
 *   each turn-scoped place but a budget (all of it), read turnPermit
 *       --Wf_DropStale_&lt;place, '/' as '_'&gt; (30)--> nothing
 *   wf/N/cancelled, read wf/failed --Wf_N_HandBack_Failed (30)--> give back
 *   wf/N/cancelled, read turnPermit --Wf_N_HandBack_Aborted (30)--> give back
 *   wf/J/rearm/P + wf/quiet --Wf_J_Rearm_P (10)--> wf/J/missing + wf/quiet
 *   turnAbort, read turnPermit, inhibited by userIn --Wf_DropAbort (30)--> nothing
 * </pre>
 *
 * Give back is the node's idle token [+ wf/concurrency]. A join's run also
 * rearms each arrival it took; cancellation never rearms a stopped turn.
 * Every transition that does a
 * turn's work (runs, retries, backoffs, edges, agains, new outputs, arrivals, rearms)
 * reads wf/turnActive and is inhibited by wf/failed and turnAbort. All ends
 * that emit a marker are inhibited by turnAbort; only the normal ends read
 * each wf/J/missing, so a ready join blocks normal finalization.
 * With a concurrency cap, new runs wait for the batch of edge and join
 * deliveries, including a delivery in flight, before competing for a permit.
 *
 * A destination is {@code wf/S/trigger}, {@code wf/S/incoming/N} for a join
 * (START arrives as {@code __START__}) or {@code wf/edge/N->S} for a budgeted
 * edge. On the default path every terminal run uses {@code useAsOutput}, so its event carries
 * its output for the workflow node too, as in a native run, and terminal
 * runs run at the same time, as natively; the turn's end gives the
 * workflow node the output of the terminal that has one, as ADK's
 * scheduler does, and two terminals with an output fail the turn with
 * ADK's {@link WorkflowConfigurationException}. A pending retry's token
 * stands for the node's idle token, which every turn end reads, so no turn
 * ends while a retry is pending. The first failure,
 * an exhausted budget included, cancels the node runs still in flight and
 * the retries pending, as ADK's scheduler does. An abort ({@code turnAbort},
 * which a disposed turn signals) ends the turn with no end marker: its
 * action cancels the runs in flight and starts none, as ADK cancels a
 * disposed run's children and pending retries, and the drops take what
 * those runs and retries leave once the permit is home, before
 * {@code Wf_Start}, which each drop's place inhibits, can start the next
 * turn. A drop whose name another transition has is numbered
 * ({@code _2}, {@code _3}), as in the Python port. The bookkeeping places and
 * transitions (budgets, unmatched selections, the again places,
 * {@code Wf_NewOutput_T}, the conflict ends, the retry loops) appear only in
 * a graph that needs them. In a graph with an interruptible node (named, or
 * a function node that requires confirmation) that node can
 * park instead of delivering an outcome. A waiting end keeps its work on
 * the net for a matching {@code wf/resumeIn}; a node that reruns on resume
 * then takes {@code wf/N/resume}, its idle token and any permit in
 * {@code Wf_N_ResumeRun}, with the outcomes of {@code Wf_N_Run}. Terminal events do not claim
 * the workflow's output in this mode; ADK emits it separately at successful
 * completion (ADR 0014 decision 8).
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

    /** The most route labels one node's edges may carry: the alternatives grow as 2^labels. */
    static final int MAX_LABELS = 10;
    /** The most terminal nodes: the conflict ends grow as 2^terminals. */
    static final int MAX_TERMINALS = 8;
    /** The most attempts a node's retry policy may give: each adds a place and two transitions. */
    static final int MAX_ATTEMPTS = 8;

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

    /**
     * A terminal node's output, and whether the terminal run's own event
     * carried it (false for an output ADK replayed from an earlier run in the
     * invocation), which decides how the turn's end records it, as ADK's
     * {@code Scheduler.finalizeRun} decides for a workflow.
     */
    public record NodeOutput(String node, @Nullable Object output, boolean carried) {
        /** An output its run's event carried. */
        public NodeOutput(String node, @Nullable Object output) {
            this(node, output, true);
        }
    }

    /** A node run that failed, and why; the error is rethrown as the turn's. */
    public record WorkflowFailure(String node, Throwable error) {}

    /**
     * A failed attempt of a node run that its retry policy retries: the
     * run's trigger, its run id, which each attempt runs under, and the
     * number of the attempt that failed.
     */
    public record Retry(WfToken trigger, String runId, int attempt) {
        public Retry {
            Objects.requireNonNull(trigger, "trigger");
            Objects.requireNonNull(runId, "runId");
        }
    }

    /** An input request from a node that is not configured to wait. */
    public static final class NotInterruptibleException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        NotInterruptibleException(String node) {
            super("Node '" + node + "' asked for input: declare it interruptible or run it as a native Workflow.");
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

    /** An arrival waiting for a slot. Only START writes its slot directly. */
    static Place<WfToken> incoming(String join, String predecessor) {
        return Place.of("wf/" + join + "/incoming/" + predecessor, WfToken.class);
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

    /** Credits already used, returned one by one only for a fresh input. */
    static Place<Void> spent(String from, String to) {
        return Place.of("wf/spent/" + from + "->" + to, Void.class);
    }

    static String refund(BackEdge e) {
        return "Wf_Refund_" + e.from() + "_" + e.to();
    }

    public static String runTransition(String node) {
        return "Wf_" + node + "_Run";
    }

    /** A failed attempt {@code i} of a node run, waiting out its backoff. */
    public static Place<Retry> retry(String node, int i) {
        return Place.of("wf/" + node + "/retry" + i, Retry.class);
    }

    /** A node run whose backoff is over, waiting to run its next attempt (Python's {@code wf/N/again}). */
    public static Place<Retry> nextAttempt(String node) {
        return Place.of("wf/" + node + "/again", Retry.class);
    }

    /** The transition that runs a node run's next attempt. */
    public static String retryTransition(String node) {
        return "Wf_" + node + "_Retry";
    }

    /** The timed transition that waits out the backoff after a node run's attempt {@code i}. */
    public static String backoffTransition(String node, int i) {
        return "Wf_" + node + "_Backoff" + i;
    }

    /** The transition that hands the node back when a failure cancels the retry on {@code stage}. */
    public static String cancelRetryTransition(String node, Place<Retry> stage) {
        return "Wf_" + node + "_CancelRetry_" + stage.name().substring(stage.name().lastIndexOf('/') + 1);
    }

    /**
     * The transition that hands the node back when no turn is active (its
     * turn was aborted), so the retry on {@code stage} never runs.
     */
    public static String dropRetryTransition(String node, Place<Retry> stage) {
        return "Wf_" + node + "_DropRetry_" + stage.name().substring(stage.name().lastIndexOf('/') + 1);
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
    /** Ends the turn in flight on {@link AdkColours#TURN_ABORT}, with no end marker. */
    public static final String ABORT_TURN = "Wf_AbortTurn";
    /** Drops an abort that finds no turn to end. */
    public static final String DROP_ABORT = "Wf_DropAbort";
    /** The prefix of the transitions that drain an aborted turn's leftovers ({@link #staleDrops}). */
    static final String DROP_STALE = "Wf_DropStale_";

    /** A node's hand-back place: the idle token (and permit) of a run that was cancelled or never started. */
    public static Place<Void> cancelled(String node) {
        return Place.of("wf/" + node + "/cancelled", Void.class);
    }

    /**
     * The transition that hands a cancelled run's idle token back: once the
     * turn fails ({@code failed}) or once its abort has ended it.
     */
    public static String handBackTransition(String node, boolean failed) {
        return "Wf_" + node + "_HandBack_" + (failed ? "Failed" : "Aborted");
    }

    /**
     * One token per unfilled slot after bookkeeping. Installing an arrival
     * takes one; a predecessor does not spend one to run.
     * A normal end requires at least one unfilled slot at each join.
     */
    public static Place<Void> missing(String join) {
        return Place.of("wf/" + join + "/missing", Void.class);
    }

    /**
     * A token for {@link #missing}, put down by {@code Wf_Start} for each
     * predecessor and by a run of the join for each arrival it took (one
     * transition puts one token on a place): {@link #rearmTransition} moves it.
     */
    public static Place<Void> rearm(String join, String predecessor) {
        return Place.of("wf/" + join + "/rearm/" + predecessor, Void.class);
    }

    public static String rearmTransition(String join, String predecessor) {
        return "Wf_" + join + "_Rearm_" + predecessor;
    }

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
     *                                      compile, every budget that names
     *                                      no edge or is outside 1..2147483646, and node
     *                                      names that would give two parts of
     *                                      the net one name
     * @throws IllegalStateException        if this ADK release moved a member
     *                                      the compiled net reads (ADR 0014)
     */
    public static CompiledWorkflow compile(Workflow workflow, Map<BackEdge, Integer> budgets) {
        return compile(workflow, budgets, Set.of());
    }

    /**
     * Compiles the workflow with the given budgets and named nodes allowed to
     * wait for the user. A resumed node passes its ADK-validated answer or
     * recorded route on without rerunning its body, unless it reruns on
     * resume, as an agent always does: then it runs again under its run id
     * once an answer to it is recorded, unless ADK replays a route it recorded
     * before it asked, and may ask again. A function node
     * that requires confirmation is interruptible without being named. Other
     * compile-time refusals still apply.
     *
     * @throws WorkflowTranslationException if a named node is unknown, or neither a function node nor an agent,
     *                                      or the workflow cannot be compiled
     * @throws IllegalStateException        if this ADK release moved a member
     *                                      the compiled net reads (ADR 0014)
     */
    public static CompiledWorkflow compile(Workflow workflow, Map<BackEdge, Integer> budgets,
                                           Set<String> interruptibleNodes) {
        return compile(workflow, budgets, interruptibleNodes, StateReads.REJECT);
    }

    /**
     * As {@link #compile(Workflow, Map, Set)}, with {@code stateReads} saying
     * whether an agent's instruction template may read session state.
     *
     * @throws WorkflowTranslationException listing every construct it does not compile
     * @throws IllegalStateException        if this ADK release moved a member
     *                                      the compiled net reads (ADR 0014)
     */
    public static CompiledWorkflow compile(Workflow workflow, Map<BackEdge, Integer> budgets,
                                           Set<String> interruptibleNodes, StateReads stateReads) {
        ChildRuns.check();
        var parking = new HashSet<>(interruptibleNodes);
        // A confirmation asks by construction, so its node is interruptible unnamed.
        workflow.edges().stream().flatMap(e -> Stream.of(e.from(), e.to()))
                .filter(WorkflowCompiler::requiresConfirmation).forEach(n -> parking.add(n.name()));
        Graph graph = plan(workflow, budgets, Set.copyOf(parking), stateReads);
        if (graph.canPark()) WorkflowResumes.check();
        PetriNet structure = structure(workflow, graph);
        refuseClashes(workflow, graph, structure);
        return new CompiledWorkflow(workflow, graph.order(), budgets, graph.interruptible(), structure);
    }

    // -- the graph ------------------------------------------------------------

    /**
     * A workflow's graph: each node's edges out and predecessors in edge order
     * (START included, as ADK's {@code Graph} keeps them), the nodes in
     * topological order of the graph without its DFS back edges, its
     * terminal nodes, the nodes that may run more than once a
     * turn, cycles no budget bounds (see
     * {@link CompiledWorkflow#unbudgetedCycles()}) and the caller's budgets.
     */
    record Graph(Map<Node, List<Edge>> out, Map<Node, List<Node>> preds, List<Node> order,
                 List<Node> terminals, Set<Node> repeats, List<List<Node>> unbudgeted,
                 Map<BackEdge, Integer> budgets, Set<String> interruptible) {

        boolean canPark() {
            return !interruptible.isEmpty();
        }

        boolean canPark(Node node) {
            return interruptible.contains(node.name());
        }

        /** Whether an answer runs {@code node} again, instead of passing on as its output. */
        boolean reruns(Node node) {
            return canPark(node) && node.rerunOnResume();
        }

        List<Edge> edgesOut(Node node) {
            return out.getOrDefault(node, List.of());
        }

        List<Node> predecessors(Node node) {
            return preds.getOrDefault(node, List.of());
        }

        boolean budgeted(Edge edge) {
            return budgets.containsKey(new BackEdge(edge.from().name(), edge.to().name()));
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
    static Graph graph(Workflow workflow, Map<BackEdge, Integer> budgets, Set<String> interruptible) {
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

        // Kahn's order over the reachable graph without its DFS back edges.
        // Budgeting a forward edge must not promote its target ahead of
        // earlier siblings competing for a permit. Every reached node but
        // START still has its tree edge, so START alone is initially ready.
        boolean[] back = new boolean[edges.size()];
        var reachable = new HashSet<Node>();
        walk(Start.INSTANCE, edges, outIndex, reachable, new HashSet<>(), back);
        var remaining = new HashMap<Node, Integer>();
        for (int i = 0; i < edges.size(); i++) {
            Edge e = edges.get(i);
            if (!back[i] && reachable.contains(e.from())) {
                remaining.merge(e.to(), 1, Integer::sum);
            }
        }
        var ready = new ArrayDeque<Node>(List.of(Start.INSTANCE));
        var order = new ArrayList<Node>();
        while (!ready.isEmpty()) {
            Node node = ready.poll();
            if (node != Start.INSTANCE) {
                order.add(node);
            }
            for (int i : outIndex.getOrDefault(node, List.of())) {
                if (!back[i] && remaining.merge(edges.get(i).to(), -1, Integer::sum) == 0) {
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
                cycles(unbudgeted), Map.copyOf(budgets), interruptible);
        return new Graph(unrepeated.out(), unrepeated.preds(), unrepeated.order(), terminals,
                Collections.unmodifiableSet(repeats(Start.INSTANCE, unrepeated.out(), e -> true)),
                unrepeated.unbudgeted(), unrepeated.budgets(), interruptible);
    }

    private static void walk(Node node, List<Edge> edges, Map<Node, List<Integer>> outIndex,
                             Set<Node> seen, Set<Node> onPath, boolean[] back) {
        seen.add(node);
        onPath.add(node);
        for (int i : outIndex.getOrDefault(node, List.of())) {
            Node to = edges.get(i).to();
            if (onPath.contains(to)) {
                back[i] = true;
            } else if (!seen.contains(to)) {
                walk(to, edges, outIndex, seen, onPath, back);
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
            } else if (isDefault(edge)) {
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

    private static boolean isDefault(Edge edge) {
        return edge.routes().contains(Route.Default.INSTANCE);
    }

    /** The distinct routes on a node's routed edges that are not DEFAULT edges, in edge order. */
    static List<Route> labels(List<Edge> out) {
        var labels = new LinkedHashSet<Route>();
        for (Edge edge : out) {
            if (!edge.isUnconditional() && !isDefault(edge)) {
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

    private static Graph plan(Workflow workflow, Map<BackEdge, Integer> budgets, Set<String> interruptible,
                              StateReads stateReads) {
        var problems = new ArrayList<WorkflowTranslationException.Problem>();
        refuseWorkflowOptions(workflow, problems);
        refuseBudgets(workflow, budgets, problems);
        refusePlaceClashes(workflow, budgets, problems);
        if (budgets.values().stream().anyMatch(Objects::isNull)) {
            throw new WorkflowTranslationException(workflow.name(), problems);
        }
        Graph graph = graph(workflow, budgets, interruptible);
        interruptible.stream().sorted().filter(n -> graph.order().stream().noneMatch(node ->
                node.name().equals(n) && (node instanceof FunctionNode<?, ?> || node instanceof LlmAgent)))
                .forEach(n -> problems.add(problem("interruptible", n,
                        "only a reachable FunctionNode or LlmAgent can be interruptible")));
        // ADK's validation refuses a routed edge from START, so START fires each of its edges.
        if (graph.edgesOut(Start.INSTANCE).isEmpty()) {
            problems.add(problem("empty", workflow.name(), "no edge leaves START"));
        }
        // Every node, in edge order: one ADK never reaches is checked too.
        for (Node node : graph.preds().keySet()) {
            refuseNode(node, graph, problems);
            if (stateReads == StateReads.REJECT) {
                refuseStateReads(node, problems);
            }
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

    /** The workflow's edges, as the budgets name them. */
    private static Set<BackEdge> edges(Workflow workflow) {
        var named = new HashSet<BackEdge>();
        workflow.edges().forEach(e -> named.add(new BackEdge(e.from().name(), e.to().name())));
        return named;
    }

    private static void refuseBudgets(Workflow workflow, Map<BackEdge, Integer> budgets,
                                      List<WorkflowTranslationException.Problem> out) {
        Set<BackEdge> named = edges(workflow);
        budgets.forEach((edge, k) -> {
            if (!named.contains(edge)) {
                out.add(problem("budget", edge.from(), "the budget of " + edge + " names no edge"));
            }
            if (k == null || k < 1) {
                out.add(problem("budget", edge.from(),
                        "the budget of " + edge + " is " + k + ", not at least 1"));
            } else if (k == Integer.MAX_VALUE) {
                out.add(problem("budget", edge.from(), "the budget of " + edge
                        + " exceeds " + (Integer.MAX_VALUE - 1) + ": its bound must admit a one-token overflow check"));
            }
        });
    }

    private static void refuseWorkflowOptions(Workflow wf, List<WorkflowTranslationException.Problem> out) {
        String n = wf.name();
        if (wf.maxConcurrency().orElse(0) == Integer.MAX_VALUE) {
            out.add(problem("maxConcurrency", n, "maxConcurrency exceeds " + (Integer.MAX_VALUE - 1)
                    + ": its bound must admit a one-token overflow check"));
        }
        // The workflow's own policy would apply to the compiled node, which
        // does not match the native workflow (ADR 0014 decision 5): ADK does
        // not retry a failure a node passes on from a child it runs, and a
        // compiled turn also waits at the session's turn gate.
        if (wf.config().retryConfig().isPresent()) {
            out.add(problem("retry", n, n + " has a retry policy: ADK does not retry a failure passed on"
                    + " from a child run, so the compiled workflow would not retry its nodes' own"
                    + " failures, where ADK reruns " + n + " replaying the nodes that finished"));
        }
        if (wf.config().timeout().isPresent()) {
            out.add(problem("timeout", n, n + " has a timeout: a compiled turn waits at the session's"
                    + " turn gate, so it may time out where " + n + " does not"));
        }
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
        if (node instanceof LlmAgent agent) {
            refuseLabels(node, graph, out);
            refuseAgent(agent, out);
            return;
        }
        if (!(node instanceof FunctionNode<?, ?>)) {
            String type = node.getClass().getSimpleName().isEmpty()
                    ? node.getClass().getName() : node.getClass().getSimpleName();
            out.add(problem("node type", n, n + " is a " + type
                    + (node.requiresAllPredecessors() ? " that requires all predecessors" : "")
                    + ", not a FunctionNode, JoinNode or single-turn LlmAgent"));
            return;
        }
        refuseLabels(node, graph, out);
        refuseRetries(node, out);
        if (node.waitForOutput()) {
            out.add(problem("waitForOutput", n, n + " waits for output"));
        }
    }

    /**
     * Whether {@code node} is a function node that asks the user to confirm
     * its run. ADK has no getter for it, but its public builder refuses
     * exactly such a node a {@code rerunOnResume} of false.
     */
    private static boolean requiresConfirmation(Node node) {
        if (!(node instanceof FunctionNode<?, ?> function) || !function.rerunOnResume()) {
            return false;
        }
        try {
            function.toBuilder().rerunOnResume(false).build();
            return false;
        } catch (WorkflowConfigurationException confirms) {
            return true;
        }
    }

    /** Admits an agent that answers once and is done: one that runs as {@code SINGLE_TURN}. */
    private static void refuseAgent(LlmAgent agent, List<WorkflowTranslationException.Problem> out) {
        String n = agent.name();
        if (agent.waitForOutput()) {
            // The mode an agent without one takes in a tree is chat, so name that case.
            out.add(problem("agent mode", n, n + " runs as a chat or task agent"
                    + (agent.mode().isEmpty() ? " (it has no mode, and a parent or sub-agents)" : "")
                    + ", which waits for the user across turns: use AgentMode.SINGLE_TURN"));
        }
        if (NodeAttempts.attempts(agent) > 1) {
            out.add(problem("retry", n, n + " is an agent with a retry policy: ADK has no way to copy an"
                    + " agent without its policy, so the net cannot run its attempts, and retries left"
                    + " with ADK would be a loop no proof sees"));
        }
    }

    /** Refuses {@code node} if it is an agent whose instructions read session state. */
    private static void refuseStateReads(Node node, List<WorkflowTranslationException.Problem> out) {
        if (node instanceof LlmAgent agent) {
            List<String> reads = StateReads.in(agent);
            if (!reads.isEmpty()) {
                out.add(problem("state", agent.name(), agent.name() + "'s instructions read session state "
                        + reads + ": the marking is the state; pass StateReads.LEGACY_READ to accept"));
            }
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

    private static void refuseRetries(Node node, List<WorkflowTranslationException.Problem> out) {
        int attempts = NodeAttempts.attempts(node);
        if (attempts == 1) {
            return;
        }
        // Only a node that retries reads the retry seams, so only it needs them.
        NodeAttempts.check();
        if (attempts > MAX_ATTEMPTS) {
            out.add(problem("retry", node.name(), node.name() + "'s retry policy gives " + attempts
                    + " attempts: a compiled workflow takes at most " + MAX_ATTEMPTS));
            return;
        }
        NodeAttempts.backoffs(node).stream().filter(d -> d.compareTo(Timing.MAX_DURATION) > 0).findFirst()
                .ifPresent(d -> out.add(problem("retry", node.name(), node.name() + "'s retry policy waits "
                        + d + ", longer than a net's timing allows (" + Timing.MAX_DURATION + ")")));
    }

    private static void refuseLabels(Node node, Graph graph, List<WorkflowTranslationException.Problem> out) {
        int labels = labels(graph.edgesOut(node)).size();
        if (labels > MAX_LABELS) {
            out.add(problem("routes", node.name(), node.name() + "'s edges carry " + labels
                    + " routes: a compiled workflow takes at most " + MAX_LABELS + " per node"));
        }
    }

    /**
     * Refuses a workflow whose node names make two transition names one.
     * ADK forbids only '/', '@' and '.' in a node name, so a node
     * {@code Edge_x} beside a budgeted edge {@code x->Run} both give
     * {@code Wf_Edge_x_Run} (and an {@code Edge_x} with a retry policy beside
     * {@code x->Retry} both give {@code Wf_Edge_x_Retry}), and the actions
     * bind by name. This runs after {@link #plan}, on the built net, so it
     * covers every transition name the compiler generates (libpetri keeps two
     * transitions of one name), and names each node whose name the clashing
     * name holds between underscores. Places are checked before the net is
     * built ({@link #refusePlaceClashes}), since libpetri merges two places
     * of one name and type.
     */
    private static void refuseClashes(Workflow workflow, Graph graph, PetriNet net) {
        var seen = new HashSet<String>();
        var clashes = new TreeSet<String>();
        net.transitions().forEach(t -> {
            if (!seen.add(t.name())) {
                clashes.add(t.name());
            }
        });
        if (clashes.isEmpty()) {
            return;
        }
        var problems = new ArrayList<WorkflowTranslationException.Problem>();
        for (String clash : clashes) {
            List<String> nodes = graph.preds().keySet().stream().map(Node::name)
                    .filter(n -> clash.contains("_" + n + "_") || clash.endsWith("_" + n))
                    .sorted().toList();
            problems.add(problem("names", workflow.name(), "the nodes " + nodes + " give two parts of"
                    + " the net the one name " + clash + ": rename one of them"));
        }
        throw new WorkflowTranslationException(workflow.name(), problems);
    }

    /**
     * Refuses two budgeted edges whose places would get one name. A
     * budgeted edge's places join its two node names with {@code ->}
     * ({@link #edge}, {@link #budget}), which a node name may hold, so the
     * edges {@code a -> b->c} and {@code a->b -> c} both give
     * {@code wf/edge/a->b->c}, and libpetri would make them one place. No
     * other place can clash: every other place name is {@code wf/} and one
     * node's name followed by a fixed {@code /}-led suffix (its join
     * arrivals too, {@code wf/J/from/P}), a destination's name with
     * {@code /k}, or a fixed name, and a node name holds no {@code /}. Only
     * a budget that names an edge counts: one that names none is refused
     * on its own ({@link #refuseBudgets}) and gets no place.
     */
    private static void refusePlaceClashes(Workflow workflow, Map<BackEdge, Integer> budgets,
                                           List<WorkflowTranslationException.Problem> out) {
        Set<BackEdge> named = edges(workflow);
        var byName = new TreeMap<String, List<BackEdge>>();
        budgets.keySet().stream().filter(named::contains).forEach(e -> byName.computeIfAbsent(
                edge(e.from(), e.to()).name(), k -> new ArrayList<>()).add(e));
        byName.forEach((name, edges) -> {
            if (edges.size() > 1) {
                List<String> described = edges.stream().map(e -> "'" + e.from() + "' to '" + e.to() + "'")
                        .sorted().toList();
                out.add(problem("names", workflow.name(), "the budgeted edges " + String.join(" and ", described)
                        + " give their places the one name " + name + ": rename one of the nodes"));
            }
        });
    }

    private static WorkflowTranslationException.Problem problem(String construct, String node,
                                                                String detail) {
        return new WorkflowTranslationException.Problem(construct, node, detail);
    }

    // -- structure ------------------------------------------------------------

    /** Where {@code to} takes an arrival from {@code from} on an unbudgeted edge. */
    static Place<WfToken> destination(Node from, Node to) {
        if (!to.requiresAllPredecessors()) {
            return trigger(to.name());
        }
        return from == Start.INSTANCE ? from(to.name(), from.name()) : incoming(to.name(), from.name());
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
        rearms(graph).forEach(r -> work.add(r.place()));
        deliveries(graph).forEach(d -> work.add(d.incoming()));
        WorkflowResumes.addWork(graph, work);
        return List.copyOf(work);
    }

    /**
     * Pending, not work: the join arrivals and the selections that fired no
     * edge. Like the Python port's, they never hold a turn open: once every
     * node is idle an arrival still waiting for its siblings can never be
     * joined. Their drops clear them before the next start.
     */
    static List<Place<?>> pending(Graph graph) {
        var pending = new ArrayList<Place<?>>(joinArrivals(graph));
        pending.addAll(unmatchedPlaces(graph));
        pending.addAll(missingPlaces(graph));
        WorkflowResumes.addWaiting(graph, pending);
        return List.copyOf(pending);
    }

    /** Every join's {@link #missing} place, joins in order. */
    private static List<Place<Void>> missingPlaces(Graph graph) {
        return graph.order().stream().filter(Node::requiresAllPredecessors).map(j -> missing(j.name())).toList();
    }

    /** An arrival waits for arming without delaying any of START's successors. */
    record Delivery(String join, String predecessor) {
        Place<WfToken> incoming() {
            return WorkflowCompiler.incoming(join, predecessor);
        }

        Place<WfToken> slot() {
            return from(join, predecessor);
        }

        String transition() {
            return "Wf_" + join + "_Arrive_" + predecessor;
        }
    }

    static List<Delivery> deliveries(Graph graph) {
        return graph.order().stream().filter(Node::requiresAllPredecessors)
                .flatMap(j -> graph.predecessors(j).stream().filter(q -> q != Start.INSTANCE)
                        .map(q -> new Delivery(j.name(), q.name())))
                .toList();
    }

    /** The predecessors whose arrival a run of {@code join} takes (not those it keeps). */
    private static List<Node> consumed(Node join, Graph graph) {
        List<Node> kept = graph.kept(join);
        return graph.predecessors(join).stream().filter(q -> !kept.contains(q)).toList();
    }

    /**
     * Every {@link #rearm} place with its join: one for each predecessor
     * {@code Wf_Start} arms (START's arrival is there from the start) and for
     * each arrival a run of the join takes, joins in order.
     */
    static List<Rearm> rearms(Graph graph) {
        var rearms = new LinkedHashSet<Rearm>();
        for (Node j : graph.order()) {
            if (!j.requiresAllPredecessors()) {
                continue;
            }
            graph.predecessors(j).stream().filter(q -> q != Start.INSTANCE)
                    .forEach(q -> rearms.add(new Rearm(j.name(), q.name())));
            consumed(j, graph).forEach(q -> rearms.add(new Rearm(j.name(), q.name())));
        }
        return List.copyOf(rearms);
    }

    /** A {@link #rearm} place of {@code join} for {@code predecessor}'s arrival, and its transition. */
    record Rearm(String join, String predecessor) {
        Place<Void> place() {
            return rearm(join, predecessor);
        }

        String transition() {
            return rearmTransition(join, predecessor);
        }
    }

    /** The {@link #rearm} places {@code Wf_Start} puts a token on: one for each join predecessor but START. */
    static List<Place<Void>> armed(Graph graph) {
        return deliveries(graph).stream().map(d -> rearm(d.join(), d.predecessor())).toList();
    }

    /** Every join's arrival places, joins in order. */
    private static List<Place<WfToken>> joinArrivals(Graph graph) {
        return graph.order().stream().filter(Node::requiresAllPredecessors)
                .flatMap(n -> arrivals(n, graph).stream()).toList();
    }

    /** The {@code wf/N/unmatched} places, for each node with a selection that fires no edge. */
    private static List<Place<WfToken>> unmatchedPlaces(Graph graph) {
        return graph.order().stream().filter(n -> unmatches(n, graph)).map(n -> unmatched(n.name())).toList();
    }

    /**
     * The places an aborted turn may leave tokens on, each with the
     * transition that drains it ({@code Wf_DropStale_<place>}, '/' as '_',
     * numbered when two places give one name), in the Python port's order:
     * work, terminal outputs, unmatched selections, {@code wf/failed}, join
     * arrivals, {@link #missing} tokens. An aborted turn leaves them as they
     * are, and a run still in flight when it ended may put tokens on them
     * after it; they drain while no turn is active, and {@code Wf_Start} is
     * inhibited by each of them, so they never reach the next turn. {@code taken} holds the names of
     * the net's other transitions. The map iterates in that order.
     */
    static Map<Place<?>, String> staleDrops(Graph graph, Set<String> taken) {
        var stale = new ArrayList<Place<?>>(work(graph));
        stale.addAll(List.of(terminalPlaces(graph.terminals())));
        stale.addAll(unmatchedPlaces(graph));
        stale.add(FAILED);
        stale.addAll(joinArrivals(graph));
        stale.addAll(missingPlaces(graph));
        WorkflowResumes.addWaiting(graph, stale);
        var names = new HashSet<String>(taken);
        var drops = new LinkedHashMap<Place<?>, String>();
        for (Place<?> place : stale) {
            String base = DROP_STALE + place.name().replace('/', '_');
            String name = base;
            for (int n = 2; names.contains(name); n++) {
                name = base + "_" + n;
            }
            names.add(name);
            drops.put(place, name);
        }
        return drops;
    }

    /** Whether some selection of {@code node} fires none of its edges. */
    private static boolean unmatches(Node node, Graph graph) {
        List<Edge> out = graph.edgesOut(node);
        return !out.isEmpty() && reachable(out, graph).contains(Set.of());
    }

    private static Place<?>[] terminalPlaces(List<Node> terminals) {
        return terminals.stream().map(n -> terminal(n.name())).toArray(Place<?>[]::new);
    }

    /** Where a budgeted edge's traversal arrives once its budget allows it. */
    private static Place<WfToken> target(BackEdge edge, Graph graph) {
        Node to = graph.order().stream().filter(n -> n.name().equals(edge.to())).findFirst().orElseThrow();
        if (!to.requiresAllPredecessors()) {
            return trigger(edge.to());
        }
        return edge.from().equals(Start.INSTANCE.name()) ? from(edge.to(), edge.from())
                : incoming(edge.to(), edge.from());
    }

    /** The terminals that may run more than once a turn: their runs go through {@link #newOutput}. */
    private static List<Node> repeatingTerminals(Graph graph) {
        return graph.terminals().stream().filter(graph.repeats()::contains).toList();
    }

    /**
     * In ADK a completion enqueues all its ready successors before the next
     * permit is assigned. A direct trigger must not overtake an earlier join
     * just because installing a slot needs another firing pass. No Java
     * join can receive a second arrival before it takes the first (refuseJoin),
     * so these deliveries never need a node to run in order to finish.
     */
    private static List<Place<?>> dispatch(Graph graph, boolean capped) {
        if (!capped) return List.of();
        var pending = new ArrayList<Place<?>>();
        rearms(graph).forEach(r -> pending.add(r.place()));
        deliveries(graph).forEach(d -> pending.add(d.incoming()));
        graph.budgets().keySet().forEach(e -> pending.add(edge(e.from(), e.to())));
        return pending;
    }

    /** All potential triggers in the order of {@link #fired}: DEFAULT edges come last. */
    private static List<Edge> triggerOrder(List<Edge> edges) {
        for (int i = 0; i < edges.size() - 1; i++) {
            if (isDefault(edges.get(i))) {
                return edges.stream().sorted(Comparator.comparing(WorkflowCompiler::isDefault)).toList();
            }
        }
        return edges;
    }

    /**
     * Declaration order breaks ties for a permit; no safety claim relies on it.
     * Kahn's order waits for every predecessor. ADK queues a function on
     * its first trigger, even if another sibling will trigger it again.
     * Walk the possible first triggers; only joins wait for all arrivals.
     * This static order cannot distinguish routes that queue the same nodes
     * in different orders. It does not change the public topological order.
     */
    private static Collection<Node> runOrder(Graph graph, boolean capped) {
        if (!capped) return graph.order();
        var ready = new ArrayDeque<Node>(List.of(Start.INSTANCE));
        var arrivals = new HashMap<Node, Integer>();
        var first = new LinkedHashSet<Node>();
        while (!ready.isEmpty()) {
            for (Edge edge : triggerOrder(graph.edgesOut(ready.remove()))) {
                Node to = edge.to();
                if (to.requiresAllPredecessors()
                        && arrivals.merge(to, 1, Integer::sum) < graph.predecessors(to).size()) {
                    continue;
                }
                if (first.add(to)) ready.add(to);
            }
        }
        // A join may depend on its own downstream work and never be ready.
        if (first.size() < graph.order().size()) first.addAll(graph.order());
        return first;
    }

    private static PetriNet structure(Workflow workflow, Graph graph) {
        boolean capped = workflow.maxConcurrency().isPresent();
        Place<?>[] idles = graph.order().stream().map(n -> idle(n.name())).toArray(Place<?>[]::new);
        Place<?>[] work = work(graph).toArray(Place<?>[]::new);
        Place<?>[] pending = pending(graph).toArray(Place<?>[]::new);
        Place<?>[] terminals = terminalPlaces(graph.terminals());
        Place<?>[] endReads = concat(new Place<?>[] {QUIET}, idles);
        Place<?>[] missings = missingPlaces(graph).toArray(Place<?>[]::new);
        var startDests = new LinkedHashSet<Place<?>>(List.of(TURN_ACTIVE));
        startDests.addAll(placesOf(fired(graph.edgesOut(Start.INSTANCE), List.of()), graph).keySet());
        startDests.addAll(armed(graph));

        var net = PetriNet.builder("Workflow_" + workflow.name());
        var start = Transition.builder(START)
                .inputs(Arc.In.one(INPUT), Arc.In.one(AdkColours.TURN_PERMIT))
                .outputs(Arc.Out.and(startDests.toArray(Place<?>[]::new)))
                .reads(idles)
                .inhibitors(concat(concat(work, pending), concat(terminals, new Place<?>[] {FAILED})));
        graph.budgets().keySet().forEach(e -> start.inhibitor(spent(e.from(), e.to())));
        if (graph.canPark()) start.reset(WorkflowResumes.FINISHED);
        net.transition(start.build());
        var dispatch = dispatch(graph, capped);
        for (Node node : runOrder(graph, capped)) {
            net.transition(runStructure(node, graph, capped, dispatch));
            if (graph.reruns(node)) net.transition(resumeRunStructure(node, graph, capped, dispatch));
            retryStructure(node, graph, capped).forEach(net::transition);
            handBackStructure(node, capped).forEach(net::transition);
        }
        rearms(graph).forEach(r -> net.transition(
                Transition.builder(r.transition())
                        .inputs(Arc.In.one(r.place()), Arc.In.one(QUIET))
                        .outputs(Arc.Out.and(missing(r.join()), QUIET))
                        .read(TURN_ACTIVE)
                        .inhibitor(FAILED)
                        .inhibitor(AdkColours.TURN_ABORT)
                        .priority(10)
                        .build()));
        deliveries(graph).forEach(d -> net.transition(Transition.builder(d.transition())
                .inputs(Arc.In.one(d.incoming()), Arc.In.one(missing(d.join())), Arc.In.one(QUIET))
                .outputs(Arc.Out.and(d.slot(), QUIET))
                .read(TURN_ACTIVE)
                .inhibitor(FAILED)
                .inhibitor(AdkColours.TURN_ABORT)
                .priority(40)
                .build()));
        for (BackEdge e : graph.budgets().keySet()) {
            // IO-016 counts one output per place. Start with K real credits;
            // a refund holds the permit until its credit has landed.
            net.transition(Transition.builder(refund(e))
                    .inputs(Arc.In.one(spent(e.from(), e.to())), Arc.In.one(AdkColours.TURN_PERMIT))
                    .read(INPUT)
                    .outputs(Arc.Out.and(budget(e.from(), e.to()), AdkColours.TURN_PERMIT))
                    .build());
            net.transition(Transition.builder(edgeTransition(e.from(), e.to()))
                    .inputs(Arc.In.one(edge(e.from(), e.to())), Arc.In.one(budget(e.from(), e.to())),
                            Arc.In.one(QUIET))
                    .read(TURN_ACTIVE)
                    .inhibitor(FAILED)
                    .inhibitor(AdkColours.TURN_ABORT)
                    .outputs(Arc.Out.and(target(e, graph), spent(e.from(), e.to()), QUIET))
                    .priority(10)
                    .build());
            net.transition(Transition.builder(exhaustedTransition(e.from(), e.to()))
                    .inputs(Arc.In.one(edge(e.from(), e.to())), Arc.In.one(QUIET))
                    .read(TURN_ACTIVE)
                    .inhibitor(FAILED)
                    .inhibitor(AdkColours.TURN_ABORT)
                    .outputs(Arc.Out.and(FAILED, QUIET))
                    .inhibitor(budget(e.from(), e.to()))
                    .priority(-10)
                    .build());
        }
        againPlaces(graph).forEach((again, destination) -> net.transition(
                Transition.builder(againTransition(again))
                        .inputs(Arc.In.one(again), Arc.In.one(QUIET))
                        .read(TURN_ACTIVE)
                        .inhibitor(FAILED)
                        .inhibitor(AdkColours.TURN_ABORT)
                        .outputs(Arc.Out.and(destination, QUIET))
                        .priority(10)
                        .build()));
        for (Node t : repeatingTerminals(graph)) {
            net.transition(Transition.builder(newOutputTransition(t.name()))
                    .inputs(Arc.In.one(newOutput(t.name())), Arc.In.one(QUIET))
                    .read(TURN_ACTIVE)
                    .inhibitor(FAILED)
                    .inhibitor(AdkColours.TURN_ABORT)
                    .outputs(Arc.Out.and(terminal(t.name()), QUIET))
                    .reset(terminal(t.name()))
                    .priority(40)
                    .build());
        }
        // Incomplete joins drain between turns. Credits wait for a fresh input.
        Place<?>[] doneReads = concat(endReads, missings);
        for (Node t : graph.terminals()) {
            net.transition(end(endOutput(t.name()), List.of(t), graph, doneReads, work, -100));
        }
        for (List<Node> outputs : conflicts(graph)) {
            net.transition(end(endConflict(outputs.stream().map(Node::name).toList()), outputs, graph,
                    doneReads, work, -95));
        }
        net.transition(end(END_EMPTY, List.of(), graph, doneReads, work, -100));
        if (graph.canPark()) WorkflowResumes.structure(net, graph, doneReads, work);
        // A failed turn runs nothing more, so it does not wait for its joins.
        net.transition(Transition.builder(END_FAILED)
                .inputs(Arc.In.one(TURN_ACTIVE), Arc.In.atLeast(1, FAILED))
                .outputs(Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT))
                .reads(endReads)
                .inhibitor(AdkColours.TURN_ABORT)
                .priority(-90)
                .build());
        abortStructure(graph, net);
        return oneTypePerName(net.build());
    }

    /**
     * {@code net}, unless two of its places share a name. libpetri tells
     * places apart by type too, and the verifier by name alone, so an arc
     * with the wrong type would be proved on one place and run on another.
     */
    static PetriNet oneTypePerName(PetriNet net) {
        var types = new HashMap<String, Class<?>>();
        for (Place<?> p : net.places()) {
            Class<?> other = types.put(p.name(), p.tokenType());
            if (other != null && other != p.tokenType()) {
                throw new IllegalStateException("place " + p.name() + " has two token types, " + other.getName()
                        + " and " + p.tokenType().getName() + ": its proofs would not be about the net that runs");
            }
        }
        return net;
    }

    /**
     * The abort family, as the Python port compiles it: an abort
     * ({@link AdkColours#TURN_ABORT}, from the node's dispose path) ends the
     * turn in flight with no end marker. A pending abort inhibits new turn
     * work and all marker-producing ends. The abort waits for bookkeeping
     * in flight, not node idles. Leftover work, including anything a run
     * still in flight deposits after the abort, drains while no turn is
     * active ({@link #staleDrops}). With no active turn, {@code Wf_DropAbort}
     * drops a stray signal only if no input is queued. A queued input starts
     * and is then aborted before any node runs. A cancelled run hands its node back through
     * {@code Wf_N_HandBack_Aborted} ({@link #handBackStructure}), a pending
     * retry through {@code Wf_N_DropRetry_*} ({@link #retryStructure}).
     */
    private static void abortStructure(Graph graph, PetriNet.Builder net) {
        // It reads wf/quiet, as every turn end does: a bookkeeping firing
        // still in flight (Wf_Edge_*, Wf_Again_*, Wf_NewOutput_T) deposits
        // into the turn before the abort. Without the read its token could
        // land after a next Wf_Start, in the next turn (a join on a cycle
        // then takes two arrivals from one node). The abort resets nothing.
        net.transition(Transition.builder(ABORT_TURN)
                .inputs(Arc.In.one(AdkColours.TURN_ABORT), Arc.In.one(TURN_ACTIVE))
                .outputs(Arc.Out.and(AdkColours.TURN_PERMIT))
                .read(QUIET)
                .priority(30)
                .build());
        // The names so far, from a build of the net as it stands, as the
        // Python port numbers a drop's name against every earlier transition.
        var taken = new HashSet<String>();
        net.build().transitions().forEach(t -> taken.add(t.name()));
        Set<String> retained = WorkflowResumes.retained(graph);
        staleDrops(graph, taken).forEach((place, name) -> {
            var drop = Transition.builder(name).inputs(Arc.In.atLeast(1, place))
                    .read(AdkColours.TURN_PERMIT).priority(30);
            if (retained.contains(place.name())) drop.inhibitor(WorkflowResumes.PARKED);
            net.transition(drop.build());
        });
        var dropAbort = Transition.builder(DROP_ABORT).inputs(Arc.In.one(AdkColours.TURN_ABORT))
                .read(AdkColours.TURN_PERMIT).inhibitor(INPUT).priority(30);
        if (graph.canPark()) dropAbort.inhibitor(WorkflowResumes.INPUT);
        net.transition(dropAbort.build());
    }

    /** A turn end once no work is left, the terminals in {@code outputs} with an output and no other. */
    private static Transition end(String name, List<Node> outputs, Graph graph, Place<?>[] endReads,
                                  Place<?>[] work, int priority) {
        var inputs = new ArrayList<Arc.In>(List.of(Arc.In.one(TURN_ACTIVE)));
        outputs.forEach(t -> inputs.add(Arc.In.one(terminal(t.name()))));
        Place<?>[] others = terminalPlaces(graph.terminals().stream().filter(t -> !outputs.contains(t)).toList());
        var end = Transition.builder(name)
                .inputs(inputs.toArray(Arc.In[]::new))
                .outputs(graph.canPark() && name.equals(END_EMPTY)
                        ? Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT, WorkflowResumes.FINISHED)
                        : Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT))
                .reads(endReads)
                .inhibitors(concat(concat(work, others), new Place<?>[] {FAILED}))
                .inhibitor(AdkColours.TURN_ABORT)
                .priority(priority);
        graph.order().stream().filter(graph::canPark).forEach(n -> end.inhibitor(WorkflowResumes.parked(n.name())));
        return end.build();
    }

    /**
     * What a node run takes as it starts and holds while it runs: its idle
     * token and, if capped, a permit.
     */
    private static List<Place<Void>> holds(Node node, boolean capped) {
        return capped ? List.of(idle(node.name()), CONCURRENCY) : List.of(idle(node.name()));
    }

    /**
     * What a node run hands back as it ends with no arrival: what it holds,
     * and for a join a {@link #rearm} token for each arrival it took.
     */
    private static List<Place<Void>> giveBack(Node node, Graph graph, boolean capped) {
        var back = new ArrayList<Place<Void>>(holds(node, capped));
        if (node.requiresAllPredecessors()) {
            consumed(node, graph).forEach(q -> back.add(rearm(node.name(), q.name())));
        }
        return List.copyOf(back);
    }

    private static Place<?>[] array(List<Place<Void>> places) {
        return places.toArray(Place<?>[]::new);
    }

    /**
     * A cancelled run's hand-back, as the Python port compiles it: a run
     * cancelled because its turn failed, or ended by an abort, or one that
     * never started because the turn is failing, puts its node on
     * {@code wf/N/cancelled}, which {@code Wf_N_HandBack_Failed} hands back
     * once the failure is down and {@code Wf_N_HandBack_Aborted} once no turn
     * is active, so the node is never handed back to a turn that could still
     * run it.
     */
    private static List<Transition> handBackStructure(Node node, boolean capped) {
        // Failure and abort both disable the join. Only its resources survive.
        Place<?>[] back = array(holds(node, capped));
        return List.of(
                Transition.builder(handBackTransition(node.name(), true))
                        .inputs(Arc.In.one(cancelled(node.name())))
                        .outputs(Arc.Out.and(back))
                        .read(FAILED)
                        .priority(30)
                        .build(),
                Transition.builder(handBackTransition(node.name(), false))
                        .inputs(Arc.In.one(cancelled(node.name())))
                        .outputs(Arc.Out.and(back))
                        .read(AdkColours.TURN_PERMIT)
                        .priority(30)
                        .build());
    }

    private static Transition runStructure(Node node, Graph graph, boolean capped, List<Place<?>> dispatch) {
        String n = node.name();
        List<Place<Void>> back = giveBack(node, graph, capped);
        List<Node> kept = graph.kept(node);
        var inputs = new ArrayList<Arc.In>();
        arrivals(node, graph).stream().filter(p -> !keptPlaces(node, kept).contains(p))
                .forEach(p -> inputs.add(Arc.In.one(p)));
        for (Place<Void> p : holds(node, capped)) {
            inputs.add(Arc.In.one(p));
        }
        List<Place<Retry>> retries = NodeAttempts.attempts(node) > 1 ? List.of(retry(n, 1)) : List.of();
        var run = Transition.builder(runTransition(n))
                .inputs(inputs.toArray(Arc.In[]::new))
                .outputs(Arc.Out.xor(branches(node, graph, back, retries).toArray(Arc.Out[]::new)))
                .read(TURN_ACTIVE)
                .inhibitor(FAILED)
                .inhibitor(AdkColours.TURN_ABORT);
        if (!kept.isEmpty()) {
            run.reads(keptPlaces(node, kept).toArray(Place<?>[]::new));
        }
        boolean pausesWithQueuedInput = graph.canPark(node) && graph.repeats().contains(node);
        if (!dispatch.isEmpty() || pausesWithQueuedInput) run.read(QUIET);
        dispatch.forEach(run::inhibitor);
        if (pausesWithQueuedInput) {
            run.inhibitors(WorkflowResumes.parking(n), WorkflowResumes.parked(n),
                    WorkflowResumes.ready(node, graph));
        }
        return run.build();
    }

    /**
     * The run of a parked node that reruns on resume, once an answer to it
     * has been recorded. It takes what a first run takes, with the parked
     * run in place of the trigger, and ends as a first run does: it may
     * retry, or ask again and park. Under a concurrency cap it too waits for
     * the deliveries in progress ({@link #dispatch}).
     */
    private static Transition resumeRunStructure(Node node, Graph graph, boolean capped, List<Place<?>> dispatch) {
        String n = node.name();
        List<Place<Retry>> retries = NodeAttempts.attempts(node) > 1 ? List.of(retry(n, 1)) : List.of();
        var inputs = new ArrayList<Arc.In>(List.of(Arc.In.one(WorkflowResumes.rerun(n))));
        holds(node, capped).forEach(p -> inputs.add(Arc.In.one(p)));
        var run = Transition.builder(WorkflowResumes.resumeRun(n))
                .inputs(inputs.toArray(Arc.In[]::new))
                .outputs(Arc.Out.xor(branches(node, graph, holds(node, capped), retries).toArray(Arc.Out[]::new)))
                .read(TURN_ACTIVE)
                .inhibitor(FAILED)
                .inhibitor(AdkColours.TURN_ABORT);
        if (!dispatch.isEmpty()) run.read(QUIET);
        dispatch.forEach(run::inhibitor);
        return run.build();
    }

    /**
     * The retry loop of a node whose policy gives A > 1 attempts, as the
     * Python port compiles it: a failure the policy retries puts the run on
     * {@code wf/N/retryI}, whose {@code Wf_N_BackoffI} waits ADK's delay and
     * moves it to {@code wf/N/again}, where {@code Wf_N_Retry} runs the next
     * attempt with the same outputs as {@code Wf_N_Run}. The retry token
     * stands for the idle token (and permit) the run took, so the loop takes
     * neither again; {@code Wf_N_CancelRetry_*} hands them back once a
     * failure stops the turn, and {@code Wf_N_DropRetry_*} once an abort
     * ended it (no turn is active: the permit is home). No arc of the loop reads {@code wf/quiet}: a
     * timed transition that another firing disables restarts its clock
     * (libpetri TIME-012), and no turn end can fire while the idle token is
     * out anyway.
     */
    private static List<Transition> retryStructure(Node node, Graph graph, boolean capped) {
        int attempts = NodeAttempts.attempts(node);
        if (attempts == 1) {
            return List.of();
        }
        String n = node.name();
        List<Place<Void>> back = giveBack(node, graph, capped);
        var loop = new ArrayList<Transition>();
        var later = new ArrayList<Place<Retry>>();
        for (int i = 2; i < attempts; i++) {
            later.add(retry(n, i));
        }
        var again = Transition.builder(retryTransition(n))
                .inputs(Arc.In.one(nextAttempt(n)))
                .outputs(Arc.Out.xor(branches(node, graph, back, later).toArray(Arc.Out[]::new)))
                .read(TURN_ACTIVE)
                .inhibitor(FAILED)
                .inhibitor(AdkColours.TURN_ABORT);
        loop.add(again.build());
        List<Duration> backoffs = NodeAttempts.backoffs(node);
        for (int i = 1; i < attempts; i++) {
            loop.add(Transition.builder(backoffTransition(n, i))
                    .inputs(Arc.In.one(retry(n, i)))
                    .outputs(Arc.Out.and(nextAttempt(n)))
                    .read(TURN_ACTIVE)
                    .inhibitor(FAILED)
                    .inhibitor(AdkColours.TURN_ABORT)
                    .timing(Timing.delayed(backoffs.get(i - 1)))
                    .build());
        }
        var release = Arc.Out.and(array(holds(node, capped)));
        for (Place<Retry> stage : retryChain(node)) {
            loop.add(Transition.builder(dropRetryTransition(n, stage))
                    .inputs(Arc.In.one(stage))
                    .outputs(release)
                    .read(AdkColours.TURN_PERMIT)
                    .priority(30)
                    .build());
            loop.add(Transition.builder(cancelRetryTransition(n, stage))
                    .inputs(Arc.In.one(stage))
                    .outputs(release)
                    .read(FAILED)
                    .priority(30)
                    .build());
        }
        return loop;
    }

    /** A node's retry places, in order, {@code wf/N/again} last: none with one attempt. */
    static List<Place<Retry>> retryChain(Node node) {
        int attempts = NodeAttempts.attempts(node);
        if (attempts == 1) {
            return List.of();
        }
        var chain = new ArrayList<Place<Retry>>();
        for (int i = 1; i < attempts; i++) {
            chain.add(retry(node.name(), i));
        }
        chain.add(nextAttempt(node.name()));
        return List.copyOf(chain);
    }

    /** Where a terminal run's output goes: its own place, or {@link #newOutput} if it may run again. */
    static Place<NodeOutput> outputPlace(Node terminal, Graph graph) {
        return graph.repeats().contains(terminal) ? newOutput(terminal.name()) : terminal(terminal.name());
    }

    private static List<Place<WfToken>> keptPlaces(Node join, List<Node> kept) {
        return kept.stream().map(q -> from(join.name(), q.name())).toList();
    }

    /**
     * A run's outputs: each destination set it may reach, with {@code back};
     * each retry place, without it (the retry token holds it); then none and
     * a failure, with {@code back}.
     */
    private static List<Arc.Out> branches(Node node, Graph graph, List<Place<Void>> back,
                                          List<Place<Retry>> retries) {
        var branches = new ArrayList<Arc.Out>();
        Place<?>[] all = array(back);
        if (graph.terminals().contains(node)) {
            branches.add(Arc.Out.and(concat(all, new Place<?>[] {outputPlace(node, graph)})));
            branches.add(Arc.Out.and(all));  // a terminal run with no output
        } else {
            for (Set<Place<?>> dests : reachable(graph.edgesOut(node), graph)) {
                branches.add(Arc.Out.and(concat(all, dests.isEmpty()
                        ? new Place<?>[] {unmatched(node.name())} : dests.toArray(Place<?>[]::new))));
            }
        }
        retries.forEach(r -> branches.add(Arc.Out.and(r)));
        if (graph.canPark(node)) {
            branches.add(Arc.Out.and(concat(all, new Place<?>[] {WorkflowResumes.parking(node.name())})));
        }
        branches.add(Arc.Out.and(cancelled(node.name())));
        branches.add(Arc.Out.and(concat(all, new Place<?>[] {FAILED})));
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

    /**
     * {@code net} with its retry loops folded away, as the Python port's
     * verification net: no {@link Retry} place, no transition that takes
     * from one, and no output branch that puts on one. It is the net the
     * workflow compiles to with one attempt per node, since a run's
     * hand-back branch already stands for a retried run that a failure
     * cancels, and a pending retry for the run still in flight
     * ({@code WorkflowCompilerTest} pins the fold, and checks that both
     * nets prove the same claims on sample workflows).
     */
    static PetriNet fold(PetriNet net) {
        var folded = PetriNet.builder(net.name());
        net.places().stream().filter(p -> p.tokenType() != Retry.class).forEach(folded::place);
        net.terminals().forEach(folded::terminal);
        for (Transition t : net.transitions()) {
            if (t.inputSpecs().stream().anyMatch(in -> in.place().tokenType() == Retry.class)) {
                continue;
            }
            if (!(t.outputSpec() instanceof Arc.Out.Xor xor) || xor.children().stream().noneMatch(
                    WorkflowCompiler::retries)) {
                folded.transition(t);
                continue;
            }
            var kept = xor.children().stream().filter(b -> !retries(b)).toArray(Arc.Out[]::new);
            var b = Transition.builder(t.name()).inputs(t.inputSpecs().toArray(Arc.In[]::new))
                    .outputs(Arc.Out.xor(kept)).timing(t.timing()).priority(t.priority());
            t.reads().forEach(b::readArc);
            t.inhibitors().forEach(b::inhibitorArc);
            t.resets().forEach(b::resetArc);
            folded.transition(b.build());
        }
        return folded.build();
    }

    /** Whether the output branch {@code out} puts a token on a {@link Retry} place. */
    private static boolean retries(Arc.Out out) {
        return switch (out) {
            case Arc.Out.Place p -> p.place().tokenType() == Retry.class;
            case Arc.Out.And and -> and.children().stream().anyMatch(WorkflowCompiler::retries);
            case Arc.Out.Xor xor -> xor.children().stream().anyMatch(WorkflowCompiler::retries);
            case Arc.Out.Timeout timeout -> retries(timeout.child());
            case Arc.Out.ForwardInput forward -> forward.to().tokenType() == Retry.class;
        };
    }

    private static Place<?>[] concat(Place<?>[] a, Place<?>[] b) {
        var out = new Place<?>[a.length + b.length];
        System.arraycopy(a, 0, out, 0, a.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }

    /**
     * The roles of {@code structure}'s transitions and places in a turn
     * ({@link TurnModel.Roles}), by the names this compiler gives them. A
     * transition of no role but the start, the abort and the dropped abort
     * is refused, so a transition added later must be given one.
     */
    static TurnModel.Roles turnRoles(Graph graph, PetriNet structure, boolean capped, boolean folded) {
        var work = new LinkedHashSet<String>();
        var exits = new LinkedHashSet<String>();
        for (Node node : graph.order()) {
            String n = node.name();
            work.add(runTransition(n));
            if (graph.reruns(node)) work.add(WorkflowResumes.resumeRun(n));
            int attempts = NodeAttempts.attempts(node);
            if (attempts > 1) {
                work.add(retryTransition(n));
                for (int i = 1; i < attempts; i++) {
                    work.add(backoffTransition(n, i));
                }
            }
            for (Place<Retry> stage : retryChain(node)) {
                exits.add(dropRetryTransition(n, stage));
                exits.add(cancelRetryTransition(n, stage));
            }
            exits.add(handBackTransition(n, true));
            exits.add(handBackTransition(n, false));
        }
        graph.budgets().keySet().forEach(e -> {
            work.add(edgeTransition(e.from(), e.to()));
            work.add(exhaustedTransition(e.from(), e.to()));
        });
        againPlaces(graph).keySet().forEach(a -> work.add(againTransition(a)));
        repeatingTerminals(graph).forEach(t -> work.add(newOutputTransition(t.name())));
        rearms(graph).forEach(r -> work.add(r.transition()));
        deliveries(graph).forEach(d -> work.add(d.transition()));
        var ends = new LinkedHashSet<String>();
        graph.terminals().forEach(t -> ends.add(endOutput(t.name())));
        conflicts(graph).forEach(o -> ends.add(endConflict(o.stream().map(Node::name).toList())));
        ends.add(END_EMPTY);
        ends.add(END_FAILED);
        var others = new HashSet<>(Set.of(START, ABORT_TURN, DROP_ABORT));
        graph.budgets().keySet().forEach(e -> others.add(refund(e)));
        TurnModel.Resume resume = WorkflowResumes.roles(graph, work, ends, others);
        addDropExits(structure, work, ends, exits, others);
        var spanning = new LinkedHashSet<String>(List.of(AdkColours.TURN_PERMIT.name(),
                AdkColours.EVENT_OUT.name(), QUIET.name(), CONCURRENCY.name()));
        graph.order().forEach(n -> spanning.add(idle(n.name()).name()));
        graph.budgets().keySet().forEach(e -> {
            spanning.add(budget(e.from(), e.to()).name());
            spanning.add(spent(e.from(), e.to()).name());
        });
        if (graph.canPark()) spanning.add(WorkflowResumes.FINISHED.name());
        var outputs = new LinkedHashSet<String>();
        graph.terminals().forEach(t -> outputs.add(terminal(t.name()).name()));
        // The graph, not the arcs under test, specifies what a join and an
        // exhaustion decision must wait for.
        var joins = new LinkedHashMap<String, List<String>>();
        graph.order().stream().filter(Node::requiresAllPredecessors).forEach(j ->
                joins.put(runTransition(j.name()), arrivals(j, graph).stream().map(Place::name).toList()));
        var exhaustion = new LinkedHashMap<String, String>();
        graph.budgets().keySet().forEach(e -> exhaustion.put(exhaustedTransition(e.from(), e.to()),
                budget(e.from(), e.to()).name()));
        var refunds = new LinkedHashMap<String, String>();
        graph.budgets().keySet().forEach(e -> refunds.put(refund(e), spent(e.from(), e.to()).name()));
        return new TurnModel.Roles(work, ends, exits, spanning, outputs, START, ABORT_TURN, joins, exhaustion,
                refunds, transfers(graph, capped, folded), queues(graph),
                dispatch(graph, capped).stream().map(Place::name).toList(), resume);
    }

    /**
     * The token transfers required by the graph, independently of the arc
     * builders. A reserved node must be returned, delegated to a retry, or
     * handed back on cancellation. Each route, including an unmatched one,
     * must be deliverable, not just some subset of the successful routes.
     * {@code *} denotes a nonempty drain instead of one token.
     */
    private static Map<String, TurnModel.Flow> transfers(Graph graph, boolean capped, boolean folded) {
        var flows = new LinkedHashMap<String, TurnModel.Flow>();
        String permit = AdkColours.TURN_PERMIT.name();
        String active = TURN_ACTIVE.name();
        String quiet = QUIET.name();
        var starts = new HashSet<>(Set.of(active));
        placesOf(fired(graph.edgesOut(Start.INSTANCE), List.of()), graph).keySet().forEach(p -> starts.add(p.name()));
        deliveries(graph).forEach(d -> {
            starts.add(rearm(d.join(), d.predecessor()).name());
            flows.put(d.transition(), flow(Set.of(d.incoming().name(), missing(d.join()).name(), quiet),
                    d.slot().name(), quiet));
        });
        flows.put(START, new TurnModel.Flow(Set.of(INPUT.name(), permit), Set.of(starts)));
        graph.order().forEach(node -> nodeTransfers(flows, graph, node, capped, folded));
        rearms(graph).forEach(r -> flows.put(r.transition(), flow(Set.of(r.place().name(), quiet),
                missing(r.join()).name(), quiet)));
        againPlaces(graph).forEach((a, dest) -> flows.put(againTransition(a),
                flow(Set.of(a.name(), quiet), dest.name(), quiet)));
        repeatingTerminals(graph).forEach(t -> flows.put(newOutputTransition(t.name()),
                flow(Set.of(newOutput(t.name()).name(), quiet), terminal(t.name()).name(), quiet)));
        for (BackEdge e : graph.budgets().keySet()) {
            String request = edge(e.from(), e.to()).name();
            String credit = budget(e.from(), e.to()).name();
            String debit = spent(e.from(), e.to()).name();
            flows.put(edgeTransition(e.from(), e.to()), flow(Set.of(request, credit, quiet),
                    target(e, graph).name(), debit, quiet));
            flows.put(exhaustedTransition(e.from(), e.to()), flow(Set.of(request, quiet), FAILED.name(), quiet));
            flows.put(refund(e), flow(Set.of(debit, permit), credit, permit));
        }
        String event = AdkColours.EVENT_OUT.name();
        flows.put(END_EMPTY, graph.canPark() ? flow(Set.of(active), event, permit, WorkflowResumes.FINISHED.name())
                : flow(Set.of(active), event, permit));
        flows.put(END_FAILED, flow(Set.of(active, "*" + FAILED.name()), event, permit));
        graph.terminals().forEach(t -> flows.put(endOutput(t.name()),
                flow(Set.of(active, terminal(t.name()).name()), event, permit)));
        for (var subset : conflicts(graph)) {
            var inputs = new HashSet<>(Set.of(active));
            subset.forEach(t -> inputs.add(terminal(t.name()).name()));
            flows.put(endConflict(subset.stream().map(Node::name).toList()), flow(inputs, event, permit));
        }
        flows.put(ABORT_TURN, flow(Set.of(AdkColours.TURN_ABORT.name(), active), permit));
        WorkflowResumes.transfers(graph, flows);
        staleDrops(graph, flows.keySet()).forEach((p, n) -> flows.put(n, flow(Set.of("*" + p.name()))));
        flows.put(DROP_ABORT, flow(Set.of(AdkColours.TURN_ABORT.name())));
        return flows;
    }

    private static void addDropExits(PetriNet structure, Set<String> work, Set<String> ends,
                                     Set<String> exits, Set<String> others) {
        for (Transition t : structure.transitions()) {
            String n = t.name();
            if (work.contains(n) || ends.contains(n) || exits.contains(n) || others.contains(n)) {
                continue;
            }
            if (!n.startsWith(DROP_STALE)) {
                throw new IllegalStateException("transition " + n + " has no role in a turn");
            }
            exits.add(n);
        }
    }

    static TurnModel.Flow flow(Set<String> takes, String... gives) {
        return new TurnModel.Flow(takes, Set.of(Set.of(gives)));
    }

    private static void nodeTransfers(Map<String, TurnModel.Flow> flows, Graph graph, Node node,
                                      boolean capped, boolean folded) {
        String n = node.name();
        var held = capped ? Set.of(idle(n).name(), CONCURRENCY.name()) : Set.of(idle(n).name());
        var takes = new HashSet<>(held);
        var back = new HashSet<>(held);
        if (node.requiresAllPredecessors()) {
            for (Node pred : consumed(node, graph)) {
                takes.add(from(n, pred.name()).name());
                back.add(rearm(n, pred.name()).name());
            }
        } else {
            takes.add(trigger(n).name());
        }
        Set<Set<String>> outcomes = nodeOutcomes(graph, node, back);
        var release = new TurnModel.Flow(Set.of(cancelled(n).name()), Set.of(held));
        flows.put(handBackTransition(n, true), release);
        flows.put(handBackTransition(n, false), release);
        int attempts = folded ? 1 : NodeAttempts.attempts(node);
        if (attempts > 1) {
            var later = new HashSet<>(outcomes);
            for (int i = 1; i < attempts; i++) {
                String stage = retry(n, i).name();
                (i == 1 ? outcomes : later).add(Set.of(stage));
                flows.put(backoffTransition(n, i), flow(Set.of(stage), nextAttempt(n).name()));
            }
            flows.put(retryTransition(n), new TurnModel.Flow(Set.of(nextAttempt(n).name()), later));
            for (var stage : retryChain(node)) {
                var stopped = new TurnModel.Flow(Set.of(stage.name()), Set.of(held));
                flows.put(dropRetryTransition(n, stage), stopped);
                flows.put(cancelRetryTransition(n, stage), stopped);
            }
        }
        flows.put(runTransition(n), new TurnModel.Flow(takes, outcomes));
        if (graph.reruns(node)) {
            flows.put(WorkflowResumes.resumeRun(n),
                    new TurnModel.Flow(with(held, WorkflowResumes.rerun(n).name()), outcomes));
        }
    }

    private static Set<Set<String>> nodeOutcomes(Graph graph, Node node, Set<String> back) {
        Set<Set<String>> outcomes = new HashSet<>();
        if (graph.terminals().contains(node)) {
            outcomes.add(back);
            outcomes.add(with(back, outputPlace(node, graph).name()));
        } else {
            for (var route : reachable(graph.edgesOut(node), graph)) {
                var delivered = new HashSet<>(back);
                if (route.isEmpty()) {
                    delivered.add(unmatched(node.name()).name());
                }
                route.forEach(p -> delivered.add(p.name()));
                outcomes.add(delivered);
            }
        }
        outcomes.add(with(back, FAILED.name()));
        if (graph.canPark(node)) outcomes.add(with(back, WorkflowResumes.parking(node.name()).name()));
        outcomes.add(Set.of(cancelled(node.name()).name()));
        return outcomes;
    }

    private static Set<String> with(Set<String> places, String extra) {
        var result = new HashSet<>(places);
        result.add(extra);
        return result;
    }

    /** Only unbudgeted cycles can feed queues without a finite firing bound. */
    static Set<String> queues(Graph graph) {
        if (graph.unbudgeted().isEmpty()) {
            return Set.of();
        }
        var queues = new HashSet<String>();
        for (var node : graph.repeats()) {
            if (!node.requiresAllPredecessors()) {
                queues.add(trigger(node.name()).name());
            }
        }
        graph.budgets().keySet().forEach(e -> queues.add(edge(e.from(), e.to()).name()));
        againPlaces(graph).keySet().forEach(p -> queues.add(p.name()));
        repeatingTerminals(graph).forEach(t -> queues.add(newOutput(t.name()).name()));
        unmatchedPlaces(graph).forEach(p -> queues.add(p.name()));
        graph.order().stream().filter(graph::canPark).filter(graph.repeats()::contains)
                .forEach(n -> queues.add(WorkflowResumes.deferred(n.name()).name()));
        return queues;
    }

    // -- actions --------------------------------------------------------------

    /** The run net: {@code compiled}'s structure with each transition's action bound to {@code scope}. */
    static PetriNet bind(CompiledWorkflow compiled, TurnScope scope) {
        return bind(compiled.structure(), compiled, scope, false);
    }

    /**
     * The verification net: {@code compiled}'s structure {@link #fold folded},
     * with its actions bound; its runs' actions are the run net's, which the
     * verifier never runs.
     */
    static PetriNet bindFolded(CompiledWorkflow compiled, TurnScope scope) {
        return bind(fold(compiled.structure()), compiled, scope, true);
    }

    private static PetriNet bind(PetriNet structure, CompiledWorkflow compiled, TurnScope scope,
                                 boolean folded) {
        Workflow workflow = compiled.workflow();
        Graph graph = compiled.graph();
        boolean capped = workflow.maxConcurrency().isPresent();
        var actions = new LinkedHashMap<String, TransitionAction>();
        List<Edge> startEdges = fired(graph.edgesOut(Start.INSTANCE), List.of());
        var startPlaces = placesOf(startEdges, graph).keySet();
        var armed = armed(graph);
        Map<BackEdge, Integer> budgets = graph.budgets();
        actions.put(START, ctx -> {
            WfToken input = ctx.input(INPUT);
            ctx.output(TURN_ACTIVE, (Void) null);
            // ADK gives each of several START successors its own sub-branch.
            var token = new WfToken(input.input(), null, startEdges.size() > 1);
            startPlaces.forEach(place -> ctx.output(place, token));
            output(ctx, armed);
            return CompletableFuture.completedFuture(null);
        });
        for (Node node : graph.order()) {
            actions.put(runTransition(node.name()), run(node, graph, capped, scope, Attempt.FIRST));
            if (graph.reruns(node)) {
                actions.put(WorkflowResumes.resumeRun(node.name()), run(node, graph, capped, scope, Attempt.RESUMED));
            }
            if (!folded) {
                retryActions(node, graph, capped, scope, actions);
            }
            List<Place<Void>> held = holds(node, capped);
            TransitionAction handBack = ctx -> {
                output(ctx, held);
                return CompletableFuture.completedFuture(null);
            };
            actions.put(handBackTransition(node.name(), true), handBack);
            actions.put(handBackTransition(node.name(), false), handBack);
        }
        rearms(graph).forEach(r -> actions.put(r.transition(), ctx -> {
            ctx.output(missing(r.join()), (Void) null);
            ctx.output(QUIET, (Void) null);
            return CompletableFuture.completedFuture(null);
        }));
        deliveries(graph).forEach(d -> actions.put(d.transition(), ctx -> {
            ctx.output(d.slot(), ctx.input(d.incoming()));
            ctx.output(QUIET, (Void) null);
            return CompletableFuture.completedFuture(null);
        }));
        budgets.forEach((e, k) -> {
            Place<WfToken> target = target(e, graph);
            actions.put(refund(e), ctx -> {
                ctx.output(budget(e.from(), e.to()), (Void) null);
                ctx.output(AdkColours.TURN_PERMIT, (Void) null);
                return CompletableFuture.completedFuture(null);
            });
            actions.put(edgeTransition(e.from(), e.to()), ctx -> {
                ctx.output(target, ctx.input(edge(e.from(), e.to())));
                ctx.output(spent(e.from(), e.to()), (Void) null);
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
            actions.put(endOutput(t.name()), ctx -> {
                // The workflow node's output, as ADK's Scheduler.finalizeRun gives a workflow its own.
                NodeOutput out = ctx.input(terminal(t.name()));
                if (graph.canPark()) scope.complete(out.output());
                else scope.output(out.output(), out.carried());
                return end(name).execute(ctx);
            });
        }
        for (List<Node> outputs : conflicts(graph)) {
            actions.put(endConflict(outputs.stream().map(Node::name).toList()), ctx -> {
                // ADK's own failure, raised once everything ran (Scheduler.finalizeRun).
                scope.fail(new WorkflowConfigurationException(String.format(
                        "Workflow '%s': multiple terminal nodes produced output (%d). A workflow"
                                + " must have at most one terminal output.", name, outputs.size())));
                scope.output(null, false);
                return end(name).execute(ctx);
            });
        }
        actions.put(END_EMPTY, ctx -> {
            scope.output(null, false);
            if (graph.canPark()) ctx.output(WorkflowResumes.FINISHED, WorkflowResumes.Origin.of(scope.context()));
            return end(name).execute(ctx);
        });
        actions.put(END_FAILED, ctx -> {
            // The first failure is the turn's, as ADK's scheduler stops at it.
            List<WorkflowFailure> failures = ctx.inputs(FAILED);
            scope.fail(failures.get(0).error());
            scope.output(null, false);
            return end(name).execute(ctx);
        });
        WorkflowResumes.actions(graph, scope, end(name), actions);
        abortActions(structure, scope, actions);
        return SubnetActions.bindComposed(structure, actions);
    }

    /** The actions of the abort family ({@link #abortStructure}). */
    private static void abortActions(PetriNet structure, TurnScope scope, Map<String, TransitionAction> actions) {
        actions.put(ABORT_TURN, ctx -> {
            // The caller has gone: the runs in flight are cancelled and hand
            // back only their idle tokens, and no end marker is sent.
            scope.abort();
            ctx.output(AdkColours.TURN_PERMIT, (Void) null);
            return CompletableFuture.completedFuture(null);
        });
        TransitionAction drop = ctx -> CompletableFuture.completedFuture(null);
        actions.put(DROP_ABORT, drop);
        // By shape, not by name alone: a node named DropStale_x has its own
        // Wf_DropStale_x_Run, which puts tokens down.
        for (Transition t : structure.transitions()) {
            if (t.name().startsWith(DROP_STALE) && t.outputSpec() == null && t.inputSpecs().size() == 1
                    && t.reads().stream().map(r -> r.place().name()).toList()
                            .equals(List.of(AdkColours.TURN_PERMIT.name()))) {
                actions.put(t.name(), drop);  // left over from an aborted turn: the arc takes it
            }
        }
    }

    /** The actions of {@code node}'s retry loop ({@link #retryStructure}), if it has one. */
    private static void retryActions(Node node, Graph graph, boolean capped, TurnScope scope,
                                     Map<String, TransitionAction> actions) {
        int attempts = NodeAttempts.attempts(node);
        if (attempts == 1) {
            return;
        }
        String n = node.name();
        actions.put(retryTransition(n), run(node, graph, capped, scope, Attempt.RETRY));
        for (int i = 1; i < attempts; i++) {
            Place<Retry> waiting = retry(n, i);
            actions.put(backoffTransition(n, i), ctx -> {
                ctx.output(nextAttempt(n), ctx.input(waiting));
                return CompletableFuture.completedFuture(null);
            });
        }
        var held = holds(node, capped);
        for (Place<Retry> stage : retryChain(node)) {
            // A failure stopped the turn, or an abort ended it: the next
            // attempt never runs, as ADK cancels a pending retry with its run.
            TransitionAction drop = ctx -> {
                ctx.input(stage);
                output(ctx, held);
                return CompletableFuture.completedFuture(null);
            };
            actions.put(dropRetryTransition(n, stage), drop);
            actions.put(cancelRetryTransition(n, stage), drop);
        }
    }

    private static void output(TransitionContext ctx, List<Place<Void>> places) {
        places.forEach(p -> ctx.output(p, (Void) null));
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

    /** The input and config of a run from {@code trigger}: a node that is not a join. */
    private static Call call(WfToken trigger, boolean useAsOutput) {
        return new Call(trigger.input(), RunNodeConfig.builder().useAsOutput(useAsOutput)
                .useSubBranch(trigger.useSubBranch()).overrideBranch(trigger.branch()).build());
    }

    /** A join run's input and config, from every arrival. */
    private static Call joinCall(TransitionContext ctx, Node node, Graph graph, boolean useAsOutput,
                                 Context turn, TurnRuns runs) {
        var config = RunNodeConfig.builder().useAsOutput(useAsOutput);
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
     * What an attempt goes on from: a trigger or arrivals, the attempt that
     * failed ({@code wf/N/again}), or a parked run with an answer
     * ({@code wf/N/resume}).
     */
    private enum Attempt { FIRST, RETRY, RESUMED }

    /**
     * Runs one attempt of {@code node} as a child of the turn's workflow
     * node: the first from its trigger or arrivals, a retry or a resumed run
     * under the run id of the run it goes on from. ADK looks up what that
     * run id recorded and hands the child its answers, on a resumed run and
     * on each retry of one; a resumed run counts its attempts from 1. The action never blocks: it subscribes to ADK's run and
     * completes when it settles, writing its outputs first. A failure the
     * node's policy retries puts the run on its retry place and hands
     * nothing back; any other failure is the turn's first or comes after
     * it. The turn's first failure cancels its other runs in flight, which
     * hand their idle token back with no outputs ({@link TurnRuns}).
     */
    private static TransitionAction run(Node node, Graph graph, boolean capped, TurnScope scope,
                                        Attempt from) {
        String name = node.name();
        // A candidate terminal must not put an output on the workflow's path until it finishes.
        // Otherwise ADK can replay that output instead of reentering a waiting workflow on its last answer.
        boolean useAsOutput = !graph.canPark() && graph.terminals().contains(node);
        int attempts = NodeAttempts.attempts(node);
        List<Place<Void>> back = giveBack(node, graph, capped);
        return ctx -> {
            TurnRuns runs = scope.runs();
            Retry retried = from == Attempt.RETRY ? ctx.input(nextAttempt(name)) : null;
            WorkflowResumes.Wait resumed = from == Attempt.RESUMED ? ctx.input(WorkflowResumes.rerun(name)) : null;
            int attempt = retried == null ? 1 : retried.attempt() + 1;
            // Only a pending retry keeps what the run took.
            TurnRuns.Run run = runs.run(() -> ctx.output(cancelled(name), (Void) null));
            Context turn;
            WfToken trigger;
            Call call;
            Node attemptNode;
            try {
                turn = scope.context();
                trigger = retried != null ? retried.trigger()
                        : resumed != null ? resumed.trigger()
                        : node.requiresAllPredecessors() ? null : ctx.input(trigger(name));
                call = trigger != null ? call(trigger, useAsOutput)
                        : joinCall(ctx, node, graph, useAsOutput, turn, runs);
                attemptNode = attempts == 1 ? node
                        : NodeAttempts.attempt((FunctionNode<?, ?>) node, attempt, runs);
            } catch (RuntimeException refused) {
                // What throws here is a scope with no turn open: it fails the
                // node like any error, and no action of this net throws.
                run.fail(() -> {
                    output(ctx, back);
                    ctx.output(FAILED, new WorkflowFailure(name, refused));
                });
                return run.done();
            }
            Object outputLock = useAsOutput ? runs.outputLock() : null;
            boolean started = run.start(() -> {
                String runId = retried != null ? retried.runId()
                        : resumed != null ? resumed.runId() : ChildRuns.reserve(turn, name);
                return offThread(node, turn, ChildRuns.run(turn, attemptNode, call.input(), call.config(),
                        runId, outputLock)).subscribe(
                                result -> completeRun(ctx, node, graph, back, runs, run, trigger, result),
                                error -> settle(run, name, error,
                                        () -> attempt < attempts && NodeAttempts.retries(node, error,
                                                ChildRuns.path(turn, name, runId), attempt),
                                        () -> ctx.output(retry(name, attempt), new Retry(trigger, runId, attempt)),
                                        failure -> {
                                            output(ctx, back);
                                            ctx.output(FAILED, failure);
                                        }));
            });
            if (!started) {
                run.cancelled();  // the turn is failing: run nothing
            }
            return run.done();
        };
    }

    /**
     * {@code child}, started on the invocation's scheduler if {@code node} is
     * an agent. ADK moves only a function node's body off the caller's
     * thread, so an agent whose model or callback blocks would hold up the
     * session's whole net on the orchestrator thread. ADK's own scheduler
     * starts every node behind the same {@code completeOn}: a cancel stops
     * the start but does not interrupt the thread of a run under way.
     */
    private static Single<ChildRuns.Result> offThread(Node node, Context turn, Single<ChildRuns.Result> child) {
        return node instanceof LlmAgent
                ? Completable.timer(0, TimeUnit.NANOSECONDS, turn.invocationContext().scheduler()).andThen(child)
                : child;
    }

    private static void completeRun(TransitionContext ctx, Node node, Graph graph, List<Place<Void>> back,
                                    TurnRuns runs, TurnRuns.Run run, @Nullable WfToken trigger,
                                    ChildRuns.Result result) {
        if (result.interrupts().isEmpty()) {
            run.end(() -> sendOn(ctx, node, graph, back, runs, result));
        } else if (graph.canPark(node)) {
            run.end(() -> {
                output(ctx, back);
                ctx.output(WorkflowResumes.parking(node.name()), new WorkflowResumes.Wait(trigger, result));
            });
        } else {
            run.fail(() -> {
                output(ctx, back);
                ctx.output(FAILED, new WorkflowFailure(node.name(), new NotInterruptibleException(node.name())));
            });
        }
    }

    /**
     * Ends {@code run} of node {@code name} on its child's {@code error}: a
     * cancel with no outputs; a failure that {@code retries} says the node's
     * policy retries by holding the run with the {@code retry} token; any
     * other failure by failing the turn with it. It never throws, as no
     * action of this net throws: a decision that throws (a moved ADK
     * member) fails the turn with that throw, where it would otherwise land
     * only in RxJava's error handler and leave the run, and so the turn,
     * open for good.
     */
    static void settle(TurnRuns.Run run, String name, Throwable error, BooleanSupplier retries,
                       Runnable retry, Consumer<WorkflowFailure> failed) {
        if (error instanceof CancellationException) {
            run.cancelled();
            return;
        }
        boolean retried;
        try {
            retried = retries.getAsBoolean();
        } catch (RuntimeException decision) {
            run.fail(() -> failed.accept(new WorkflowFailure(name, decision)));
            return;
        }
        if (retried) {
            run.hold(retry);
        } else {
            run.fail(() -> failed.accept(new WorkflowFailure(name, failure(name, error))));
        }
    }

    /**
     * A finished run's outputs: a terminal's output, or a token for each
     * successor the selection fires, carrying the output (or no input) as
     * ADK's scheduler passes it, or {@code wf/N/unmatched} when it fires none.
     */
    static void sendOn(TransitionContext ctx, Node node, Graph graph, List<Place<Void>> back,
                       TurnRuns runs, ChildRuns.Result result) {
        String name = node.name();
        if (result.output() != null && graph.feedsAJoin(node)) {
            runs.recordOutput(name, result.output());
        }
        if (graph.terminals().contains(node)) {
            output(ctx, back);
            if (result.output() != null) {
                ctx.output(outputPlace(node, graph), new NodeOutput(name, result.output(), result.carried()));
            }
            return;
        }
        List<Edge> fired = fired(graph.edgesOut(node), result.routes().isPresent()
                ? result.routes().get() : List.of());
        Set<Place<WfToken>> dests = placesOf(fired, graph).keySet();
        output(ctx, back);
        if (fired.isEmpty()) {
            ctx.output(unmatched(name), new WfToken(result.output(), result.branch(), false));
        }
        var token = new WfToken(result.output(), result.branch(), fired.size() > 1);
        dests.forEach(place -> ctx.output(place, token));
    }

    /** A resumed node passes on its answer or replays its recorded route. */
    static Set<Set<Place<?>>> resumeDestinations(Node node, Graph graph) {
        var places = new LinkedHashSet<Set<Place<?>>>();
        for (var destination : reachable(graph.edgesOut(node), graph)) {
            places.add(destination.isEmpty() ? Set.of(unmatched(node.name())) : destination);
        }
        return places;
    }

    private static Throwable failure(String node, Throwable error) {
        // A child's failure (DynamicNodeFailedException) is rethrown as is, so
        // ADK takes it as this node's own and records no second error event.
        return NodeRunner.isWaitSignal(error) ? new NotInterruptibleException(node) : error;
    }
}
