package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.adk.agents.AgentMode;
import com.google.adk.agents.LlmAgent;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.JoinNode;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.NodeConfig;
import com.google.adk.workflow.RetryConfig;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import com.google.genai.types.Schema;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.core.Arc;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Timing;
import org.libpetri.core.Transition;
import org.libpetri.smt.SmtVerificationResult;
import org.libpetri.smt.SmtVerifier;

/**
 * The compiler's net for a linear workflow and for a join, arc for arc; its refusals, one
 * construct each; and the Z3 proofs {@link PetriWorkflow#verify(int)} runs.
 */
class WorkflowCompilerTest {

    static boolean z3Available() {
        return SmtVerifier.z3Available();
    }

    static FunctionNode<String, String> fn(String name) {
        return FunctionNodes.of(name, String.class, String.class, (ctx, in) -> in);
    }

    static FunctionNode<String, String> fn(String name, UnaryOperator<FunctionNode.Builder<String, String>> tweak) {
        return tweak.apply(FunctionNodes.builder(String.class, String.class).name(name)
                .body((ctx, in) -> in)).build();
    }

    static Workflow chain(Node... nodes) {
        var b = Workflow.builder().name("wf");
        var edges = new java.util.ArrayList<Edge>();
        Node prev = Start.INSTANCE;
        for (Node n : nodes) {
            edges.add(new Edge(prev, n));
            prev = n;
        }
        return b.edges(edges).build();
    }

    // -- structure ------------------------------------------------------------

    @Test
    void a_linear_net_has_the_python_compilers_names_and_arcs() {
        PetriNet net = WorkflowCompiler.compile(chain(fn("a"), fn("b"))).structure();
        assertThat(net.name()).isEqualTo("Workflow_wf");
        Map<String, Transition> t = net.transitions().stream()
                .collect(Collectors.toMap(Transition::name, x -> x));
        assertThat(t.keySet()).containsExactly(
                "Wf_Start", "Wf_a_Run", "Wf_a_HandBack_Failed", "Wf_a_HandBack_Aborted", "Wf_b_Run",
                "Wf_b_HandBack_Failed", "Wf_b_HandBack_Aborted",
                "Wf_EndTurnOutput_b", "Wf_EndTurnEmpty", "Wf_EndTurnFailed",
                "Wf_AbortTurn", "Wf_DropStale_wf_a_trigger", "Wf_DropStale_wf_b_trigger",
                "Wf_DropStale_wf_b_terminalOutput", "Wf_DropStale_wf_failed", "Wf_DropAbort");

        var a = WorkflowCompiler.idle("a");
        var b = WorkflowCompiler.idle("b");
        var ta = WorkflowCompiler.trigger("a");
        var tb = WorkflowCompiler.trigger("b");
        var out = WorkflowCompiler.terminal("b");
        var failed = WorkflowCompiler.FAILED;
        var active = WorkflowCompiler.TURN_ACTIVE;
        var quiet = WorkflowCompiler.QUIET;
        var abort = AdkColours.TURN_ABORT;

        assertArcs(t.get("Wf_Start"), 0,
                List.of(WorkflowCompiler.INPUT, AdkColours.TURN_PERMIT), List.of(a, b),
                List.of(ta, tb, out, failed), List.of());
        assertThat(t.get("Wf_Start").outputSpec()).isEqualTo(Arc.Out.and(active, ta));
        // A run does its turn's work only in a live turn: it reads the turn
        // and is inhibited by its failure and its abort; a cancelled run goes
        // on wf/N/cancelled, which hands the node back.
        assertArcs(t.get("Wf_a_Run"), 0, List.of(ta, a), List.of(active), List.of(failed, abort), List.of());
        assertThat(t.get("Wf_a_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(a, tb), Arc.Out.and(WorkflowCompiler.cancelled("a")), Arc.Out.and(a, failed)));
        assertArcs(t.get("Wf_b_Run"), 0, List.of(tb, b), List.of(active), List.of(failed, abort), List.of());
        assertThat(t.get("Wf_b_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(b, out), Arc.Out.and(b), Arc.Out.and(WorkflowCompiler.cancelled("b")),
                Arc.Out.and(b, failed)));
        var end = Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT);
        assertArcs(t.get("Wf_EndTurnOutput_b"), -100, List.of(active, out), List.of(quiet, a, b),
                List.of(ta, tb, failed, abort), List.of());
        assertArcs(t.get("Wf_EndTurnEmpty"), -100, List.of(active), List.of(quiet, a, b),
                List.of(ta, tb, out, failed, abort), List.of());
        assertArcs(t.get("Wf_EndTurnFailed"), -90, List.of(active, failed), List.of(quiet, a, b),
                List.of(abort), List.of());
        for (String e : List.of("Wf_EndTurnOutput_b", "Wf_EndTurnEmpty", "Wf_EndTurnFailed")) {
            assertThat(t.get(e).outputSpec()).isEqualTo(end);
        }
        assertAbortFamily(t, List.of(ta, tb, out, failed));
        assertHandBack(t, "a", Arc.Out.and(a));
        assertHandBack(t, "b", Arc.Out.and(b));
    }

    /**
     * A cancelled run of {@code node} hands {@code back} once its turn's
     * failure is down, or once no turn is active.
     */
    static void assertHandBack(Map<String, Transition> t, String node, Arc.Out back) {
        var cancelled = WorkflowCompiler.cancelled(node);
        assertThat(cancelled.name()).isEqualTo("wf/" + node + "/cancelled");
        for (var why : List.of(true, false)) {
            var hand = t.get(WorkflowCompiler.handBackTransition(node, why));
            assertArcs(hand, 30, List.of(cancelled), List.of(why ? WorkflowCompiler.FAILED : AdkColours.TURN_PERMIT),
                    List.of(), List.of());
            assertThat(hand.outputSpec()).isEqualTo(back);
        }
    }

    /**
     * The abort family, with the Python compiler's names, arcs and
     * priorities ({@code compiler.py}'s {@code Wf_AbortTurn},
     * {@code Wf_DropStale_*}, {@code Wf_DropAbort}): the abort ends the
     * active turn with no end marker or resets;
     * each place in {@code stale} drains on its own while the permit is home
     * and inhibits {@code Wf_Start}; an abort with no turn active waits for
     * its turn's input.
     */
    static void assertAbortFamily(Map<String, Transition> t, List<Place<?>> stale) {
        var abort = AdkColours.TURN_ABORT;
        var permit = AdkColours.TURN_PERMIT;
        var active = WorkflowCompiler.TURN_ACTIVE;
        assertArcs(t.get("Wf_AbortTurn"), 30, List.of(abort, active), List.of(WorkflowCompiler.QUIET), List.of(),
                List.of());
        assertThat(t.get("Wf_AbortTurn").outputSpec()).isEqualTo(Arc.Out.and(permit));
        for (Place<?> place : stale) {
            var drop = t.get("Wf_DropStale_" + place.name().replace('/', '_'));
            assertWithMessage("the drop of %s", place.name()).that(drop).isNotNull();
            assertArcs(drop, 30, List.of(place), List.of(permit), List.of(), List.of());
            assertThat(drop.inputSpecs()).containsExactly(Arc.In.atLeast(1, place));
            assertThat(drop.outputSpec()).isNull();
        }
        assertThat(t.keySet().stream().filter(n -> n.startsWith("Wf_DropStale_")).count())
                .isEqualTo(stale.size());
        assertThat(t.get("Wf_Start").inhibitors().stream().map(Arc.Inhibitor::place).toList())
                .containsExactlyElementsIn(stale);
        assertArcs(t.get("Wf_DropAbort"), 30, List.of(abort), List.of(permit), List.of(WorkflowCompiler.INPUT),
                List.of());
        assertThat(t.get("Wf_DropAbort").outputSpec()).isNull();
    }

    /** START -> (a, j); a -> j; j -> t, capped at one run: arrivals, permits and START's fan-out. */
    @Test
    void a_join_net_takes_one_arrival_per_predecessor_and_a_permit_per_run() {
        var a = fn("a");
        var join = JoinNode.create("j");
        var last = fn("t");
        PetriNet net = WorkflowCompiler.compile(Workflow.builder().name("wf").maxConcurrency(1)
                .edges(new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, join),
                        new Edge(a, join), new Edge(join, last)).build()).structure();
        Map<String, Transition> t = net.transitions().stream()
                .collect(Collectors.toMap(Transition::name, x -> x));
        assertThat(t.keySet()).containsExactly("Wf_Start", "Wf_a_Run", "Wf_j_Run", "Wf_t_Run",
                "Wf_a_HandBack_Failed", "Wf_a_HandBack_Aborted", "Wf_j_HandBack_Failed", "Wf_j_HandBack_Aborted",
                "Wf_t_HandBack_Failed", "Wf_t_HandBack_Aborted", "Wf_j_Rearm_a", "Wf_j_Rearm___START__",
                "Wf_j_Arrive_a", "Wf_EndTurnOutput_t", "Wf_EndTurnEmpty", "Wf_EndTurnFailed", "Wf_AbortTurn",
                "Wf_DropStale_wf_a_trigger", "Wf_DropStale_wf_t_trigger", "Wf_DropStale_wf_j_rearm_a",
                "Wf_DropStale_wf_j_rearm___START__", "Wf_DropStale_wf_j_incoming_a", "Wf_DropStale_wf_t_terminalOutput",
                "Wf_DropStale_wf_failed", "Wf_DropStale_wf_j_from___START__", "Wf_DropStale_wf_j_from_a",
                "Wf_DropStale_wf_j_missing", "Wf_DropAbort");
        var fromStart = WorkflowCompiler.from("j", "__START__");
        var fromA = WorkflowCompiler.from("j", "a");
        var incomingA = WorkflowCompiler.incoming("j", "a");
        assertThat(fromStart.name()).isEqualTo("wf/j/from/__START__");
        assertThat(incomingA.name()).isEqualTo("wf/j/incoming/a");
        var permit = WorkflowCompiler.CONCURRENCY;
        assertThat(permit.name()).isEqualTo("wf/concurrency");
        var missing = WorkflowCompiler.missing("j");
        var rearmA = WorkflowCompiler.rearm("j", "a");
        var rearmStart = WorkflowCompiler.rearm("j", "__START__");
        assertThat(List.of(missing.name(), rearmA.name(), WorkflowCompiler.rearmTransition("j", "a")))
                .containsExactly("wf/j/missing", "wf/j/rearm/a", "Wf_j_Rearm_a").inOrder();
        var ia = WorkflowCompiler.idle("a");
        var ij = WorkflowCompiler.idle("j");
        var it = WorkflowCompiler.idle("t");
        var ta = WorkflowCompiler.trigger("a");
        var tt = WorkflowCompiler.trigger("t");
        var out = WorkflowCompiler.terminal("t");
        var failed = WorkflowCompiler.FAILED;
        var active = WorkflowCompiler.TURN_ACTIVE;
        var abort = AdkColours.TURN_ABORT;
        var quiet = WorkflowCompiler.QUIET;
        var work = List.<Place<?>>of(ta, tt, rearmA, rearmStart, incomingA);
        var pending = List.<Place<?>>of(fromStart, fromA, missing);

        // Wf_Start arms a's arrival (START's is down already).
        assertThat(t.get("Wf_Start").outputSpec())
                .isEqualTo(Arc.Out.and(active, ta, fromStart, rearmA));
        assertArcs(t.get("Wf_Start"), 0, List.of(WorkflowCompiler.INPUT, AdkColours.TURN_PERMIT),
                List.of(ia, ij, it), concatAll(concatAll(work, pending), List.of(out, failed)), List.of());
        // Every contender waits for the whole dispatch batch. Only delivery spends a missing token.
        var dispatch = List.<Place<?>>of(failed, abort, rearmA, rearmStart, incomingA);
        assertArcs(t.get("Wf_a_Run"), 0, List.of(ta, ia, permit), List.of(active, quiet), dispatch, List.of());
        assertThat(t.get("Wf_a_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(ia, permit, incomingA), Arc.Out.and(WorkflowCompiler.cancelled("a")),
                Arc.Out.and(ia, permit, failed)));
        assertHandBack(t, "a", Arc.Out.and(ia, permit));
        var arrive = t.get("Wf_j_Arrive_a");
        assertArcs(arrive, 40, List.of(incomingA, missing, quiet), List.of(active), List.of(failed, abort), List.of());
        assertThat(arrive.inputSpecs()).containsExactly(Arc.In.one(incomingA), Arc.In.one(missing), Arc.In.one(quiet));
        assertThat(arrive.outputSpec()).isEqualTo(Arc.Out.and(fromA, quiet));
        // j's run rearms each arrival it took.
        assertArcs(t.get("Wf_j_Run"), 0, List.of(fromStart, fromA, ij, permit), List.of(active, quiet),
                dispatch, List.of());
        assertThat(t.get("Wf_j_Run").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(ij, permit, rearmStart, rearmA, tt), Arc.Out.and(WorkflowCompiler.cancelled("j")),
                Arc.Out.and(ij, permit, rearmStart, rearmA, failed)));
        assertHandBack(t, "j", Arc.Out.and(ij, permit));
        for (var r : List.of(rearmA, rearmStart)) {
            var rearm = t.get(WorkflowCompiler.rearmTransition("j", r.name().substring("wf/j/rearm/".length())));
            assertArcs(rearm, 10, List.of(r, quiet), List.of(active), List.of(failed, abort), List.of());
            assertThat(rearm.outputSpec()).isEqualTo(Arc.Out.and(missing, quiet));
        }
        // No end but the failed one while j is ready: each reads wf/j/missing.
        assertArcs(t.get("Wf_EndTurnEmpty"), -100, List.of(active),
                List.of(quiet, ia, ij, it, missing), concatAll(work, List.of(out, failed, abort)), List.of());
        assertArcs(t.get("Wf_EndTurnOutput_t"), -100, List.of(active, out),
                List.of(quiet, ia, ij, it, missing), concatAll(work, List.of(failed, abort)), List.of());
        assertArcs(t.get("Wf_EndTurnFailed"), -90, List.of(active, failed),
                List.of(quiet, ia, ij, it), List.of(abort), List.of());
        assertAbortFamily(t, concatAll(concatAll(work, pending), List.of(out, failed)));
    }

    /**
     * Two places whose names differ only in '/' and '_' each get their own
     * drop, the later one numbered, as in the Python port
     * ({@code test_places_that_differ_only_in_slash_and_underscore_compile}):
     * {@code wf/x_from_y/trigger} and {@code wf/x/from/y_trigger}. A node
     * named like a drop keeps its own run, whose name has a suffix.
     */
    @Test
    void places_that_differ_only_in_slash_and_underscore_get_their_own_drops() {
        var y = fn("y_trigger");
        var z = fn("z");
        var join = JoinNode.create("x");
        var other = fn("x_from_y");
        var named = fn("DropStale_wf_q");
        PetriNet net = WorkflowCompiler.compile(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, y),
                new Edge(Start.INSTANCE, z), new Edge(y, join), new Edge(z, join), new Edge(join, other),
                new Edge(other, named)).build()).structure();
        Map<String, Transition> t = net.transitions().stream()
                .collect(Collectors.toMap(Transition::name, x -> x));
        assertThat(t.get("Wf_DropStale_wf_x_from_y_trigger").inputSpecs())
                .containsExactly(Arc.In.atLeast(1, WorkflowCompiler.trigger("x_from_y")));
        assertThat(t.get("Wf_DropStale_wf_x_from_y_trigger_2").inputSpecs())
                .containsExactly(Arc.In.atLeast(1, WorkflowCompiler.from("x", "y_trigger")));
        assertThat(t.get("Wf_DropStale_wf_q_Run").outputSpec()).isNotNull();
    }

    @Test
    void common_branch_prefix_follows_adks_scheduler() {
        assertThat(WorkflowCompiler.commonBranchPrefix(java.util.Arrays.asList("a@1.c@1", "a@1.d@1")))
                .isEqualTo("a@1");
        assertThat(WorkflowCompiler.commonBranchPrefix(java.util.Arrays.asList("a@1", "x@1"))).isNull();
        assertThat(WorkflowCompiler.commonBranchPrefix(java.util.Arrays.asList(null, "a@1"))).isNull();
        assertThat(WorkflowCompiler.commonBranchPrefix(java.util.Arrays.asList("p", "p.a@1", "p.b@1")))
                .isEqualTo("p");
        assertThat(WorkflowCompiler.commonBranchPrefix(java.util.Arrays.asList("ab.c", "a.c"))).isNull();
    }

    static List<Place<?>> concatAll(List<Place<?>> a, List<Place<?>> b) {
        var out = new java.util.ArrayList<Place<?>>(a);
        out.addAll(b);
        return out;
    }

    static void assertArcs(Transition t, int priority, List<Place<?>> inputs,
                                   List<Place<?>> reads, List<Place<?>> inhibitors,
                                   List<Place<?>> resets) {
        assertThat(t.priority()).isEqualTo(priority);
        assertThat(t.inputSpecs().stream().map(Arc.In::place).toList())
                .containsExactlyElementsIn(inputs);
        assertThat(t.reads().stream().map(Arc.Read::place).toList()).containsExactlyElementsIn(reads);
        assertThat(t.inhibitors().stream().map(Arc.Inhibitor::place).toList())
                .containsExactlyElementsIn(inhibitors);
        assertThat(t.resets().stream().map(Arc.Reset::place).toList()).containsExactlyElementsIn(resets);
    }

    // -- refusals -------------------------------------------------------------

    /** The one refused construct of {@code workflow}. */
    static String refused(Workflow workflow) {
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(workflow));
        assertThat(e.problems()).hasSize(1);
        return e.problems().get(0).construct();
    }

    /** A node of its own that waits for every predecessor is not a {@link JoinNode}. */
    @Test
    void a_custom_join_node_is_refused() {
        var custom = new com.google.adk.workflow.BaseNode("j", "", false, false,
                NodeConfig.builder().build(), null, null, null) {
            @Override
            public boolean requiresAllPredecessors() {
                return true;
            }

            @Override
            public io.reactivex.rxjava3.core.Flowable<?> runNode(com.google.adk.agents.Context ctx, Object in) {
                return io.reactivex.rxjava3.core.Flowable.just(in);
            }
        };
        var a = fn("a");
        var b = fn("b");
        assertThat(refused(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                new Edge(Start.INSTANCE, b), new Edge(a, custom), new Edge(b, custom)).build()))
                .isEqualTo("node type");
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                        new Edge(Start.INSTANCE, b), new Edge(a, custom), new Edge(b, custom)).build()));
        assertThat(e.problems().get(0).detail()).isEqualTo("j is a " + custom.getClass().getName()
                + " that requires all predecessors, not a FunctionNode, JoinNode or single-turn LlmAgent");
    }

    /** A node with ADK's policy of {@code attempts} attempts, 10 ms doubling, no jitter. */
    private static FunctionNode<String, String> retried(String name, int attempts) {
        return fn(name, b -> b.config(NodeConfig.builder().retryConfig(RetryConfig.builder()
                .maxAttempts(attempts).initialDelay(Duration.ofMillis(10)).backoffFactor(2).jitter(0).build())
                .timeout(Duration.ofSeconds(1)).build()));
    }

    /**
     * A retry is a loop in the net with timed backoff, under the Python
     * port's names: {@code Wf_N_Run} and {@code Wf_N_Retry} put a failure
     * the policy retries on {@code wf/N/retryI} without handing back the
     * idle token, {@code Wf_N_BackoffI} waits ADK's delay, and
     * {@code Wf_N_CancelRetry_*} hands the idle token back once the turn
     * fails. The loop's places are no turn's work and no end's.
     */
    @Test
    void a_retry_is_a_loop_in_the_net_with_timed_backoff() {
        CompiledWorkflow compiled = WorkflowCompiler.compile(chain(retried("flaky", 3), fn("t")));
        var t = compiled.structure().transitions().stream()
                .collect(Collectors.toMap(Transition::name, x -> x));
        assertThat(t.keySet().stream().filter(n -> n.startsWith("Wf_flaky_")).sorted().toList()).containsExactly(
                "Wf_flaky_Backoff1", "Wf_flaky_Backoff2", "Wf_flaky_CancelRetry_again",
                "Wf_flaky_CancelRetry_retry1", "Wf_flaky_CancelRetry_retry2", "Wf_flaky_DropRetry_again",
                "Wf_flaky_DropRetry_retry1", "Wf_flaky_DropRetry_retry2", "Wf_flaky_HandBack_Aborted",
                "Wf_flaky_HandBack_Failed", "Wf_flaky_Retry", "Wf_flaky_Run");
        var idle = WorkflowCompiler.idle("flaky");
        var next = WorkflowCompiler.trigger("t");
        var failed = WorkflowCompiler.FAILED;
        var retry1 = WorkflowCompiler.retry("flaky", 1);
        var retry2 = WorkflowCompiler.retry("flaky", 2);
        var again = WorkflowCompiler.nextAttempt("flaky");
        assertThat(List.of(retry1.name(), retry2.name(), again.name()))
                .containsExactly("wf/flaky/retry1", "wf/flaky/retry2", "wf/flaky/again").inOrder();
        var cancelled = WorkflowCompiler.cancelled("flaky");
        var live = List.<Place<?>>of(failed, AdkColours.TURN_ABORT);
        assertThat(t.get("Wf_flaky_Run").outputSpec()).isEqualTo(Arc.Out.xor(Arc.Out.and(idle, next),
                Arc.Out.and(retry1), Arc.Out.and(cancelled), Arc.Out.and(idle, failed)));
        // A retry holds the node: the retry transition takes no idle token.
        var retry = t.get("Wf_flaky_Retry");
        assertThat(retry.inputSpecs()).containsExactly(Arc.In.one(again));
        assertThat(retry.outputSpec()).isEqualTo(Arc.Out.xor(Arc.Out.and(idle, next),
                Arc.Out.and(retry2), Arc.Out.and(cancelled), Arc.Out.and(idle, failed)));
        assertThat(retry.inhibitors().stream().map(Arc.Inhibitor::place).toList()).containsExactlyElementsIn(live);
        assertThat(retry.reads().stream().map(Arc.Read::place).toList())
                .containsExactly(WorkflowCompiler.TURN_ACTIVE);
        // The last attempt has no retry place to fail to.
        var last = t.get("Wf_flaky_Retry").outputSpec().toString();
        assertThat(last).doesNotContain("wf/flaky/retry3");
        for (int i = 1; i <= 2; i++) {
            var backoff = t.get("Wf_flaky_Backoff" + i);
            assertThat(backoff.inputSpecs()).containsExactly(Arc.In.one(WorkflowCompiler.retry("flaky", i)));
            assertThat(backoff.outputSpec()).isEqualTo(Arc.Out.and(again));
            assertThat(backoff.timing()).isEqualTo(Timing.delayed(Duration.ofMillis(10L << (i - 1))));
            assertThat(backoff.inhibitors().stream().map(Arc.Inhibitor::place).toList())
                    .containsExactlyElementsIn(live);
            assertThat(backoff.reads().stream().map(Arc.Read::place).toList())
                    .containsExactly(WorkflowCompiler.TURN_ACTIVE);
        }
        for (var stage : List.of(retry1, retry2, again)) {
            var cancel = t.get("Wf_flaky_CancelRetry_" + stage.name().substring("wf/flaky/".length()));
            assertThat(cancel.inputSpecs()).containsExactly(Arc.In.one(stage));
            assertThat(cancel.outputSpec()).isEqualTo(Arc.Out.and(idle));
            assertThat(cancel.reads().stream().map(Arc.Read::place).toList()).containsExactly(failed);
            assertThat(cancel.priority()).isEqualTo(30);
            // Once an abort ended the turn (the permit is home), the retry is dropped the same way.
            var drop = t.get("Wf_flaky_DropRetry_" + stage.name().substring("wf/flaky/".length()));
            assertThat(drop.inputSpecs()).containsExactly(Arc.In.one(stage));
            assertThat(drop.outputSpec()).isEqualTo(Arc.Out.and(idle));
            assertThat(drop.reads().stream().map(Arc.Read::place).toList()).containsExactly(AdkColours.TURN_PERMIT);
            assertThat(drop.inhibitors()).isEmpty();
            assertThat(drop.priority()).isEqualTo(30);
        }
        var loop = List.<Place<?>>of(retry1, retry2, again);
        assertThat(compiled.initialMarking().keySet()).containsNoneIn(loop);
        assertThat(compiled.sinks()).containsNoneIn(loop);
        for (var end : t.values().stream().filter(x -> x.name().startsWith("Wf_EndTurn")).toList()) {
            assertThat(end.inhibitors().stream().map(Arc.Inhibitor::place).toList()).containsNoneIn(loop);
            assertThat(end.resets().stream().map(Arc.Reset::place).toList()).containsNoneIn(loop);
        }
        // A pending retry holds the idle token: the abort leaves it to the drops, which hand it back.
        assertThat(t.get("Wf_AbortTurn").resets().stream().map(Arc.Reset::place).toList()).containsNoneIn(loop);
        assertThat(t.values().stream().filter(x -> x.name().startsWith("Wf_DropStale_"))
                .flatMap(x -> x.inputPlaces().stream()).toList()).containsNoneIn(loop);
        // A retried terminal that runs once a turn resets nothing: its output is empty while it runs.
        var terminal = WorkflowCompiler.compile(chain(fn("a"), retried("t", 2))).structure().transitions()
                .stream().collect(Collectors.toMap(Transition::name, x -> x));
        assertThat(terminal.get("Wf_t_Run").resets()).isEmpty();
        assertThat(terminal.get("Wf_t_Retry").resets()).isEmpty();
        // One attempt compiles no loop: the run and its hand-backs.
        assertThat(WorkflowCompiler.compile(chain(retried("flaky", 1), fn("t"))).structure().transitions()
                .stream().map(Transition::name).filter(n -> n.startsWith("Wf_flaky_")).toList())
                .containsExactly("Wf_flaky_Run", "Wf_flaky_HandBack_Failed", "Wf_flaky_HandBack_Aborted");
    }

    /**
     * The fold leaves exactly the net the workflow compiles to with one
     * attempt per node: the same places, and each transition with the same
     * arcs, priority and timing.
     */
    @Test
    void the_folded_net_is_the_net_with_one_attempt_per_node() {
        java.util.function.IntFunction<Workflow> wf = attempts -> {
            var a = retried("a", attempts);
            var t = retried("t", attempts);
            return Workflow.builder().name("wf").maxConcurrency(2).edges(new Edge(Start.INSTANCE, a),
                    new Edge(Start.INSTANCE, fn("b")), new Edge(a, t)).build();
        };
        PetriNet folded = WorkflowCompiler.fold(WorkflowCompiler.compile(wf.apply(3)).structure());
        PetriNet once = WorkflowCompiler.compile(wf.apply(1)).structure();
        assertThat(arcs(folded)).containsExactlyElementsIn(arcs(once));
        assertThat(folded.places()).containsExactlyElementsIn(once.places());
        assertThat(arcs(folded)).isNotEqualTo(arcs(WorkflowCompiler.compile(wf.apply(3)).structure()));
    }

    /** Each transition with every arc, its priority and timing. */
    private static List<String> arcs(PetriNet net) {
        return net.transitions().stream().map(t -> String.join(" ", t.name(),
                t.inputSpecs().toString(), String.valueOf(t.outputSpec()), t.inhibitors().toString(),
                t.reads().toString(), t.resets().toString(), String.valueOf(t.priority()),
                t.timing().toString())).toList();
    }

    /** A capped workflow's retry token holds the permit too, and its cancel hands both back. */
    @Test
    void a_capped_retry_holds_the_permit_and_its_cancel_hands_it_back() {
        CompiledWorkflow compiled = WorkflowCompiler.compile(Workflow.builder().name("wf").maxConcurrency(2)
                .edges(new Edge(Start.INSTANCE, retried("a", 2))).build());
        var t = compiled.structure().transitions().stream()
                .collect(Collectors.toMap(Transition::name, x -> x));
        var idle = WorkflowCompiler.idle("a");
        var permit = WorkflowCompiler.CONCURRENCY;
        assertThat(t.get("Wf_a_Run").inputSpecs()).containsAtLeast(Arc.In.one(idle), Arc.In.one(permit));
        // The retry branch puts the retry token alone: it keeps the permit as it keeps the idle token.
        var output = WorkflowCompiler.terminal("a");
        assertThat(t.get("Wf_a_Run").outputSpec()).isEqualTo(Arc.Out.xor(Arc.Out.and(idle, permit, output),
                Arc.Out.and(idle, permit), Arc.Out.and(WorkflowCompiler.retry("a", 1)),
                Arc.Out.and(WorkflowCompiler.cancelled("a")), Arc.Out.and(idle, permit, WorkflowCompiler.FAILED)));
        assertHandBack(t, "a", Arc.Out.and(idle, permit));
        assertThat(t.get("Wf_a_CancelRetry_again").outputSpec()).isEqualTo(Arc.Out.and(idle, permit));
        assertThat(t.get("Wf_a_Retry").inputSpecs()).containsExactly(Arc.In.one(WorkflowCompiler.nextAttempt("a")));
    }

    /**
     * With four attempts, {@code Wf_N_Retry} offers both later retry places:
     * the attempt number is in the retry token, not in the topology, so the
     * net cannot tell attempt 2's failure from attempt 3's and the action
     * picks the place ({@code WorkflowCompiler.run}). The clock test pins
     * that pick ({@code each_backoff_waits_exactly_adks_delay}).
     */
    @Test
    void with_four_attempts_the_retry_offers_both_later_retry_places() {
        var t = WorkflowCompiler.compile(chain(retried("a", 4), fn("t"))).structure().transitions().stream()
                .collect(Collectors.toMap(Transition::name, x -> x));
        var idle = WorkflowCompiler.idle("a");
        var cancelled = Arc.Out.and(WorkflowCompiler.cancelled("a"));
        assertThat(t.get("Wf_a_Run").outputSpec()).isEqualTo(Arc.Out.xor(Arc.Out.and(idle, WorkflowCompiler.trigger("t")),
                Arc.Out.and(WorkflowCompiler.retry("a", 1)), cancelled,
                Arc.Out.and(idle, WorkflowCompiler.FAILED)));
        assertThat(t.get("Wf_a_Retry").outputSpec()).isEqualTo(Arc.Out.xor(
                Arc.Out.and(idle, WorkflowCompiler.trigger("t")),
                Arc.Out.and(WorkflowCompiler.retry("a", 2)), Arc.Out.and(WorkflowCompiler.retry("a", 3)),
                cancelled, Arc.Out.and(idle, WorkflowCompiler.FAILED)));
        for (int i = 1; i <= 3; i++) {
            assertThat(t.get("Wf_a_Backoff" + i).inputSpecs())
                    .containsExactly(Arc.In.one(WorkflowCompiler.retry("a", i)));
        }
        assertThat(t).doesNotContainKey("Wf_a_Backoff4");
    }

    /**
     * Node names that make two generated names one are refused, naming the
     * nodes: a node {@code Edge_x} and a budgeted edge {@code x->Retry} both
     * give {@code Wf_Edge_x_Retry}, as {@code x->Run} gives
     * {@code Wf_Edge_x_Run}. Actions bind by name, so the net would bind one
     * action to both.
     */
    @Test
    void generated_names_that_clash_are_refused_naming_the_nodes() {
        for (String to : List.of("Retry", "Run")) {
            var x = fn("x");
            var target = fn(to);
            var wf = Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, retried("Edge_x", 2)),
                    new Edge(Start.INSTANCE, x), new Edge(x, target)).build();
            var e = assertThrows(WorkflowTranslationException.class,
                    () -> WorkflowCompiler.compile(wf, Map.of(new CompiledWorkflow.BackEdge("x", to), 1)));
            assertThat(e.problems()).hasSize(1);
            assertThat(e.problems().get(0).construct()).isEqualTo("names");
            assertThat(e.problems().get(0).detail()).isEqualTo("the nodes [Edge_x, " + to + ", x] give two"
                    + " parts of the net the one name Wf_Edge_x_" + to + ": rename one of them");
        }
        // Without the budget there is no edge transition, so nothing clashes.
        var x = fn("x");
        WorkflowCompiler.compile(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, retried("Edge_x", 2)),
                new Edge(Start.INSTANCE, x), new Edge(x, fn("Retry"))).build());
        // x->Run clashes with no retry policy: every node has a Wf_N_Run.
        var y = fn("x");
        var run = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, fn("Edge_x")),
                        new Edge(Start.INSTANCE, y), new Edge(y, fn("Run"))).build(),
                Map.of(new CompiledWorkflow.BackEdge("x", "Run"), 1)));
        assertThat(run.problems().get(0).detail()).contains("the one name Wf_Edge_x_Run");
    }

    /**
     * Two budgeted edges whose places would get one name are refused before
     * libpetri merges the places: {@code a -> b->c} and {@code a->b -> c}
     * both give {@code wf/edge/a->b->c} and {@code wf/budget/a->b->c}. Their
     * transitions differ, so only the place check catches it.
     */
    @Test
    void budgeted_edges_whose_places_clash_are_refused_naming_the_edges() {
        var a = fn("a");
        var ab = fn("a->b");
        var bc = fn("b->c");
        var c = fn("c");
        var wf = Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, ab),
                new Edge(a, bc), new Edge(ab, c)).build();
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(wf,
                Map.of(new CompiledWorkflow.BackEdge("a", "b->c"), 1, new CompiledWorkflow.BackEdge("a->b", "c"), 1)));
        assertThat(e.problems()).hasSize(1);
        assertThat(e.problems().get(0).construct()).isEqualTo("names");
        assertThat(e.problems().get(0).detail()).isEqualTo("the budgeted edges 'a' to 'b->c' and 'a->b' to"
                + " 'c' give their places the one name wf/edge/a->b->c: rename one of the nodes");
        // One of the two budgeted alone compiles, its places its own.
        var one = WorkflowCompiler.compile(wf, Map.of(new CompiledWorkflow.BackEdge("a", "b->c"), 1));
        assertThat(one.structure().places().stream().map(Place::name).toList()).contains("wf/edge/a->b->c");
    }

    /**
     * Two mistyped budgets that would clash, on a workflow without their
     * nodes: each is refused as naming no edge, and nothing more, since a
     * budget that names no edge gets no place.
     */
    @Test
    void mistyped_budgets_that_would_clash_are_refused_only_as_naming_no_edge() {
        var wf = Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, fn("x"))).build();
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(wf,
                Map.of(new CompiledWorkflow.BackEdge("a", "b->c"), 1, new CompiledWorkflow.BackEdge("a->b", "c"), 1)));
        assertThat(e.problems().stream().map(p -> p.construct() + ": " + p.detail()).toList()).containsExactly(
                "budget: the budget of a->b->c names no edge", "budget: the budget of a->b->c names no edge");
    }

    /** More than eight attempts, or a delay past a net's timing, are refused naming the node. */
    @Test
    void a_retry_policy_past_the_nets_limits_is_refused() {
        var e = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                chain(retried("a", WorkflowCompiler.MAX_ATTEMPTS + 1))));
        assertThat(e.problems().get(0).construct()).isEqualTo("retry");
        assertThat(e.problems().get(0).node()).isEqualTo("a");
        assertThat(e.problems().get(0).detail()).isEqualTo(
                "a's retry policy gives 9 attempts: a compiled workflow takes at most 8");
        assertThat(WorkflowCompiler.compile(chain(retried("a", WorkflowCompiler.MAX_ATTEMPTS))).structure()
                .transitions().stream().map(Transition::name).toList()).contains("Wf_a_Backoff7");
        var slow = fn("a", b -> b.config(NodeConfig.builder().retryConfig(RetryConfig.builder().maxAttempts(2)
                .initialDelay(Duration.ofDays(365 * 200)).maxDelay(Duration.ofDays(365 * 300)).jitter(0)
                .build()).build()));
        var late = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(chain(slow)));
        assertThat(late.problems().get(0).construct()).isEqualTo("retry");
        assertThat(late.problems().get(0).detail()).startsWith("a's retry policy waits PT1752000H, longer");
    }

    @Test
    void workflow_options_are_refused() {
        var a = fn("a");
        var timed = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                        .config(NodeConfig.builder().timeout(Duration.ofSeconds(1)).build()).build()));
        assertThat(timed.problems().get(0).construct()).isEqualTo("timeout");
        assertThat(timed.problems().get(0).detail()).contains("turn gate");
        assertThat(refused(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                .outputSchema(Schema.builder().type("STRING").build()).build()))
                .isEqualTo("outputSchema");
        assertThat(refused(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                .rerunOnResume(false).build())).isEqualTo("rerunOnResume");
        assertThat(refused(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                .waitForOutput(true).build())).isEqualTo("waitForOutput");
        var retried = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a))
                        .config(NodeConfig.builder().retryConfig(RetryConfig.builder().build()).build())
                        .build()));
        assertThat(retried.problems().get(0).construct()).isEqualTo("retry");
        assertThat(retried.problems().get(0).detail()).contains("would not retry");
    }

    @Test
    void a_confirmation_is_interruptible_unnamed_and_a_plain_rerun_only_when_named() {
        assertThat(WorkflowCompiler.compile(chain(fn("a", b -> b.requireConfirmation(true)))).interruptibleNodes())
                .containsExactly("a");
        var rerun = WorkflowCompiler.compile(chain(fn("a", b -> b.rerunOnResume(true))));
        assertThat(rerun.interruptibleNodes()).isEmpty();
        assertThat(rerun.structure().transitions().stream().map(Transition::name).toList())
                .doesNotContain("Wf_a_ResumeRun");
    }

    /** The verifier names places, the executor types them too: a twin place would be proved but not run. */
    @Test
    void a_net_with_two_types_for_one_place_name_is_refused() {
        var twins = org.libpetri.core.PetriNet.builder("twins")
                .place(org.libpetri.core.Place.of("p", String.class))
                .place(org.libpetri.core.Place.of("p", Integer.class)).build();
        assertThat(assertThrows(IllegalStateException.class, () -> WorkflowCompiler.oneTypePerName(twins)))
                .hasMessageThat().contains("place p has two token types");
    }

    @Test
    void waiting_nodes_are_refused() {
        assertThat(refused(chain(fn("a", b -> b.waitForOutput(true))))).isEqualTo("waitForOutput");
    }

    @Test
    void parallel_and_nested_workflow_nodes_are_refused() {
        assertThat(refused(chain(com.google.adk.workflow.ParallelWorkers.parallelNode(fn("each")))))
                .isEqualTo("node type");
        assertThat(refused(chain(Workflow.builder().name("inner")
                .edges(new Edge(Start.INSTANCE, fn("x"))).build()))).isEqualTo("node type");
    }

    private static LlmAgent.Builder agent(String name) {
        return LlmAgent.builder().name(name).model("fake");
    }

    /** An agent compiles to a function node's transitions, and only if it answers once and is done. */
    @Test
    void only_a_single_turn_agent_with_no_retry_policy_compiles() {
        var single = WorkflowCompiler.compile(chain(agent("a").build())).structure();
        var function = WorkflowCompiler.compile(chain(fn("a"))).structure();
        assertThat(single.transitions().stream().map(Transition::name).toList())
                .containsExactlyElementsIn(function.transitions().stream().map(Transition::name).toList());
        WorkflowCompiler.compile(chain(agent("a").mode(AgentMode.SINGLE_TURN)
                .subAgents(agent("helper").build()).build()));

        assertThat(refused(chain(agent("a").mode(AgentMode.TASK).build()))).isEqualTo("agent mode");
        assertThat(refused(chain(agent("a").mode(AgentMode.CHAT).build()))).isEqualTo("agent mode");
        var tree = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(
                chain(agent("a").subAgents(agent("helper").build()).build())));
        assertThat(tree.problems().get(0).detail()).contains("no mode, and a parent or sub-agents");
        assertThat(refused(chain(agent("a").nodeConfig(NodeConfig.builder()
                .retryConfig(RetryConfig.builder().maxAttempts(2).build()).build()).build()))).isEqualTo("retry");
        // One attempt is no loop, and a timeout stays with ADK's node runner.
        WorkflowCompiler.compile(chain(agent("a").nodeConfig(NodeConfig.builder().timeout(Duration.ofSeconds(9))
                .retryConfig(RetryConfig.builder().maxAttempts(1).build()).build()).build()));
    }

    @Test
    void an_instruction_that_reads_session_state_is_refused_unless_accepted() {
        var reader = chain(agent("a").instruction("Hi { user:name? }, {{city}}, {not a name}, {artifact.x}").build());
        var problem = assertThrows(WorkflowTranslationException.class, () -> WorkflowCompiler.compile(reader))
                .problems().get(0);
        assertThat(problem.construct()).isEqualTo("state");
        assertThat(problem.detail()).contains("[a {user:name}, a {city}]");
        WorkflowCompiler.compile(reader, Map.of(), Set.of(), StateReads.LEGACY_READ);

        // A transfer target runs inside the agent's transition, so its reads count too.
        assertThat(refused(chain(agent("a").mode(AgentMode.SINGLE_TURN)
                .subAgents(agent("helper").instruction("{city}").build()).build()))).isEqualTo("state");
        assertThat(refused(chain(agent("a").globalInstruction("{city}").build()))).isEqualTo("state");

        // The node's builder checks on build(), whichever other options it has.
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var builder = PetriWorkflow.builder(reader).orchestratorExecutor(executor);
            assertThrows(WorkflowTranslationException.class, builder::build);
            builder.stateReads(StateReads.LEGACY_READ).build().close();
            var budgeted = PetriWorkflow.builder(reader).orchestratorExecutor(executor)
                    .backEdgeBudget("nope", "a", 1);
            assertThat(assertThrows(WorkflowTranslationException.class, budgeted::build).problems().stream()
                    .map(WorkflowTranslationException.Problem::construct).toList()).contains("state");
        }
    }

    @Test
    void an_empty_workflow_is_refused() {
        assertThat(refused(Workflow.builder().name("wf").build())).isEqualTo("empty");
    }

    // -- proofs ---------------------------------------------------------------

    @Test
    @EnabledIf("z3Available")
    void a_compiled_linear_workflow_proves_every_claim() {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = PetriWorkflow.builder(chain(fn("a"), fn("b"), fn("c")))
                    .orchestratorExecutor(executor).build().verify(2);
            var claims = new java.util.ArrayList<>(List.of(
                    "one turn at a time", "the permit never doubles", "one terminal output",
                    "a is serial", "b is serial", "c is serial"));
            claims.addAll(TurnModel.claims().keySet());
            claims.addAll(List.of("deadlock free, aborted only for a cancelled run", "recovers from an abort",
                    "one end or abort per input"));
            assertThat(results.keySet()).containsExactlyElementsIn(claims).inOrder();
            results.forEach((claim, result) ->
                    assertWithMessage("%s: %s", claim, result.report()).that(result.isProven()).isTrue());
        }
    }

    /**
     * The folded and run nets prove the same safety and turn claims at
     * k = 1 and 2, despite the run net's retry loops.
     * Each run net is checked to hold the loops of its retried nodes, so the
     * run net really is the one verified. Mirrors the Python port's
     * test_folding_the_retry_loop_keeps_the_verdicts, on three shapes: one
     * retried node, a capped fan-out whose retried node feeds a terminal,
     * and a join of two retried predecessors. (A retried node on a budgeted
     * loop proves too, but its run net takes about 40 s at k = 1 and two
     * minutes at k = 2, too slow for the suite.) Both nets proven cannot
     * show a fold that drops behaviour:
     * {@link #the_folded_net_is_the_net_with_one_attempt_per_node} pins that.
     */
    @Test
    @EnabledIf("z3Available")
    void folding_the_retry_loop_keeps_the_verdicts() {
        var a = retried("a", 3);
        var capped = Workflow.builder().name("wf").maxConcurrency(1).edges(
                new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, fn("b")), new Edge(a, fn("t"))).build();
        var ja = retried("a", 3);
        var jb = retried("b", 2);
        var j = JoinNode.create("j");
        var join = Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, ja), new Edge(Start.INSTANCE, jb),
                new Edge(ja, j), new Edge(jb, j), new Edge(j, fn("t"))).build();
        record Shape(Workflow workflow, List<String> retried) {}
        for (var shape : List.of(new Shape(Workflow.builder().name("retrying")
                        .edges(new Edge(Start.INSTANCE, retried("flaky", 3))).build(), List.of("flaky")),
                new Shape(capped, List.of("a")), new Shape(join, List.of("a", "b")))) {
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                var node = PetriWorkflow.builder(shape.workflow()).orchestratorExecutor(executor).build();
                PetriNet run = node.net(false);
                PetriNet proved = node.net(true);
                for (String n : shape.retried()) {
                    var loopNames = List.of("Wf_" + n + "_Retry", "Wf_" + n + "_Backoff1");
                    assertThat(run.transitions().stream().map(Transition::name).toList()).containsAtLeastElementsIn(
                            loopNames);
                    assertThat(run.places().stream().map(Place::name).toList()).contains("wf/" + n + "/retry1");
                    assertThat(proved.transitions().stream().map(Transition::name).toList()).containsNoneIn(
                            loopNames);
                }
                for (int k = 1; k <= 2; k++) {
                    assertSameProvenClaims(shape.workflow().name(), k, node.verify(run, k), node.verify(proved, k));
                    assertSameProvenClaims(shape.workflow().name(), k,
                            node.turnClaims(run, k), node.turnClaims(proved, k, false, true));
                }
            }
        }
    }

    private static void assertSameProvenClaims(String workflow, int k, Map<String, SmtVerificationResult> run,
                                               Map<String, SmtVerificationResult> folded) {
        assertThat(run.keySet()).containsExactlyElementsIn(folded.keySet()).inOrder();
        for (var claim : run.keySet()) {
            for (var result : List.of(run.get(claim), folded.get(claim))) {
                assertWithMessage("%s k=%s %s: %s", workflow, k, claim, result.report())
                        .that(result.verdict()).isInstanceOf(SmtVerificationResult.Verdict.Proven.class);
            }
        }
    }

    /**
     * The nested fan-out of the parity test plus an edge START -> j2, capped
     * at two runs: every claim proven.
     */
    @Test
    @EnabledIf("z3Available")
    void a_compiled_dag_with_joins_and_a_cap_proves_every_claim() {
        var a = fn("a");
        var x = fn("x");
        var c = fn("c");
        var d = fn("d");
        var j = JoinNode.create("j");
        var j2 = JoinNode.create("j2");
        var t = FunctionNodes.of("t", Object.class, String.class, (ctx, in) -> "t");
        var wf = Workflow.builder().name("wf").maxConcurrency(2).edges(new Edge(Start.INSTANCE, a),
                new Edge(Start.INSTANCE, x), new Edge(Start.INSTANCE, j2), new Edge(a, c),
                new Edge(a, d), new Edge(c, j), new Edge(d, j), new Edge(j, j2), new Edge(x, j2),
                new Edge(j2, t)).build();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = PetriWorkflow.builder(wf).orchestratorExecutor(executor).build().verify(2);
            assertThat(results.keySet()).containsAtLeast("j takes one arrival from c",
                    "j takes one arrival from d", "j2 takes one arrival from __START__",
                    "j2 takes one arrival from j", "j2 takes one arrival from x", "t is serial",
                    "deadlock free, aborted only for a cancelled run", "one end or abort per input");
            results.forEach((claim, result) ->
                    assertWithMessage("%s: %s", claim, result.report()).that(result.isProven()).isTrue());
        }
    }

    /** START -> (a, b) -> j -> t, uncapped: no permit arcs, every claim proven. */
    @Test
    @EnabledIf("z3Available")
    void a_compiled_diamond_proves_every_claim() {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = PetriWorkflow.builder(diamond(b -> b)).orchestratorExecutor(executor).build().verify(2);
            assertThat(results.keySet()).containsAtLeast("j takes one arrival from a",
                    "j takes one arrival from b", "deadlock free, aborted only for a cancelled run", "one end or abort per input");
            assertThat(results.keySet().stream().filter(k -> k.startsWith("the permits")).toList()).isEmpty();
            results.forEach((claim, result) ->
                    assertWithMessage("%s: %s", claim, result.report()).that(result.isProven()).isTrue());
        }
    }

    /**
     * The DAG claims catch the nets that break them: a run that mints a
     * permit, and an arrival {@code Wf_Start} injects. The injected arrival
     * is a non-vacuity check of the join-arrival claim; the topology probe
     * ({@code WorkflowTopologyProbeTest}) shows that each of the net's own
     * guards is needed.
     */
    @Test
    @EnabledIf("z3Available")
    void each_dag_claim_catches_the_net_that_breaks_it() {
        CompiledWorkflow compiled = WorkflowCompiler.compile(diamond(b -> b.maxConcurrency(1)));
        // A turn starts with a's slot already filled; delivery can put a second token there.
        assertViolated(mutant(compiled, WorkflowCompiler.START, t -> rebuilt(t, inputsOf(t), Arc.Out.and(
                WorkflowCompiler.TURN_ACTIVE, WorkflowCompiler.trigger("a"), WorkflowCompiler.trigger("b"),
                WorkflowCompiler.rearm("j", "a"), WorkflowCompiler.rearm("j", "b"),
                WorkflowCompiler.from("j", "a")), p -> true)), "j takes one arrival from a");
        // j takes no permit but gives one back: the permits multiply.
        String runJ = WorkflowCompiler.runTransition("j");
        assertViolated(mutant(compiled, runJ, t -> rebuilt(t, t.inputSpecs().stream()
                .filter(in -> !in.place().equals(WorkflowCompiler.CONCURRENCY)).toArray(Arc.In[]::new),
                t.outputSpec(), p -> true)), "the permits never exceed 1");
    }

    /** START -> (a, b) -> j -> t. */
    private static Workflow diamond(UnaryOperator<Workflow.Builder> tweak) {
        var a = fn("a");
        var b = fn("b");
        var j = JoinNode.create("j");
        var t = FunctionNodes.of("t", Object.class, String.class, (ctx, in) -> "t");
        return tweak.apply(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a),
                new Edge(Start.INSTANCE, b), new Edge(a, j), new Edge(b, j), new Edge(j, t))).build();
    }

    /**
     * The claims catch a broken net: each mutant breaks one guard of the
     * compiled net, and the claim that guard upholds is violated. Without
     * these, a vacuous proof (wrong sinks, an environment that admits no
     * input) would pass as well as a real one.
     */
    @Test
    @EnabledIf("z3Available")
    void each_claim_catches_the_net_that_breaks_it() {
        CompiledWorkflow compiled = WorkflowCompiler.compile(chain(fn("a"), fn("b")));
        String runA = WorkflowCompiler.runTransition("a");
        // a hands b a second idle token: b could run twice at once.
        var cancelledA = Arc.Out.and(WorkflowCompiler.cancelled("a"));
        assertViolated(mutant(compiled, runA, t -> rebuilt(t, inputsOf(t), Arc.Out.xor(
                Arc.Out.and(WorkflowCompiler.idle("a"), WorkflowCompiler.trigger("b"), WorkflowCompiler.idle("b")),
                cancelledA, Arc.Out.and(WorkflowCompiler.idle("a"), WorkflowCompiler.FAILED)), p -> true)),
                "b is serial");
        // a mints a permit: a second turn could start while this one runs.
        assertViolated(mutant(compiled, runA, t -> rebuilt(t, inputsOf(t), Arc.Out.xor(
                Arc.Out.and(WorkflowCompiler.idle("a"), WorkflowCompiler.trigger("b"), AdkColours.TURN_PERMIT),
                cancelledA, Arc.Out.and(WorkflowCompiler.idle("a"), WorkflowCompiler.FAILED)), p -> true)),
                "the permit never doubles");
        // A turn starts without the permit: two turns at once.
        assertViolated(mutant(compiled, WorkflowCompiler.START, t -> rebuilt(t,
                new Arc.In[] {Arc.In.one(WorkflowCompiler.INPUT)}, t.outputSpec(), p -> true)),
                "one turn at a time");
        // The empty end no longer waits for idle nodes: it fires while a node
        // runs. The turn model sees the early end itself, on the full net,
        // though the stale drops would drain what the run leaves.
        CompiledWorkflow early = mutant(compiled, WorkflowCompiler.END_EMPTY, t -> rebuilt(t, inputsOf(t),
                t.outputSpec(), p -> !p.name().endsWith("/idle")));
        assertViolated(early, "a turn ends once its work is done, by the end its outputs call for");
    }

    /**
     * The abort claims catch the nets that break the abort family: an abort
     * that leaves the turn active (the safety claims hear aborts), and
     * aborts or stale outputs that nothing drains ("recovers from an
     * abort"). The topology probe also removes each retry drop; the clock
     * test checks that disposal does not wait for the delay.
     */
    @Test
    @EnabledIf("z3Available")
    void each_abort_claim_catches_the_net_that_breaks_it() {
        CompiledWorkflow compiled = WorkflowCompiler.compile(chain(fn("a"), fn("b")));
        // The abort hands the permit back but leaves the turn active: it
        // reads wf/turnActive instead of taking it, its other arcs kept.
        assertViolated(mutant(compiled, WorkflowCompiler.ABORT_TURN, t -> {
            var b = Transition.builder(t.name()).inputs(Arc.In.one(AdkColours.TURN_ABORT))
                    .outputs(t.outputSpec()).read(WorkflowCompiler.TURN_ACTIVE)
                    .timing(t.timing()).priority(t.priority());
            t.reads().forEach(b::readArc);
            t.inhibitors().forEach(b::inhibitorArc);
            t.resets().forEach(b::resetArc);
            return b.build();
        }), "one turn at a time");
        // An abort that finds no turn stays on its place.
        assertViolatedWithout(compiled, n -> n.equals(WorkflowCompiler.DROP_ABORT), "recovers from an abort");
        // A terminal output a run in flight puts down after the abort stays, and no turn starts again.
        assertViolatedWithout(compiled, n -> n.equals("Wf_DropStale_wf_b_terminalOutput"),
                "recovers from an abort");
    }

    /**
     * As {@link #assertViolated}, on {@code compiled}'s verified net without
     * the transitions whose names {@code drop} admits (dropped once their
     * actions are bound, since binding needs every one).
     */
    static void assertViolatedWithout(CompiledWorkflow compiled, java.util.function.Predicate<String> drop,
                                      String... claims) {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var node = PetriWorkflow.builder(compiled).orchestratorExecutor(executor).build();
            PetriNet full = node.net(false);
            var net = PetriNet.builder(full.name());
            full.places().forEach(net::place);
            full.transitions().stream().filter(t -> !drop.test(t.name())).forEach(net::transition);
            PetriNet mutant = net.build();
            var results = node.turnClaims(mutant, 2);
            for (String claim : claims) {
                assertWithMessage("%s: %s", claim, results.get(claim).report())
                        .that(results.get(claim).isViolated()).isTrue();
            }
        }
    }

    static Arc.In[] inputsOf(Transition t) {
        return t.inputSpecs().toArray(Arc.In[]::new);
    }

    /** {@code t} with the given inputs and outputs and only the reads {@code keepRead} admits. */
    static Transition rebuilt(Transition t, Arc.In[] inputs, Arc.Out outputs,
                                      java.util.function.Predicate<Place<?>> keepRead) {
        var b = Transition.builder(t.name()).inputs(inputs).outputs(outputs)
                .timing(t.timing()).priority(t.priority());
        t.reads().stream().filter(r -> keepRead.test(r.place())).forEach(b::readArc);
        t.inhibitors().forEach(b::inhibitorArc);
        t.resets().forEach(b::resetArc);
        return b.build();
    }

    /** {@code compiled} with its transition {@code name} replaced by {@code change}'s. */
    static CompiledWorkflow mutant(CompiledWorkflow compiled, String name,
                                           UnaryOperator<Transition> change) {
        var net = PetriNet.builder(compiled.structure().name());
        compiled.structure().places().forEach(net::place);
        compiled.structure().terminals().forEach(net::terminal);
        for (Transition t : compiled.structure().transitions()) {
            net.transition(t.name().equals(name) ? change.apply(t) : t);
        }
        return new CompiledWorkflow(compiled.workflow(), compiled.nodes(), compiled.budgets(), net.build());
    }

    // Ask the named property on the same model as verify(2). A broken
    // safety guard can make the unrelated turn graph unbounded.
    static void assertViolated(CompiledWorkflow mutant, String claim) {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var node = PetriWorkflow.builder(mutant).orchestratorExecutor(executor).build();
            var graph = mutant.graph();
            var bound = node.safetyClaims(graph).get(claim);
            var result = bound == null ? node.turnClaims(2).get(claim)
                    : node.verifier(node.net(true), 2, graph).property(bound).verify();
            assertWithMessage("%s: %s", claim, result.report()).that(result.isViolated()).isTrue();
        }
    }
}
