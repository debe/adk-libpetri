package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.assertSameTurns;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.fn;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.outcomes;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.router;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.tag;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.text;

import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.JoinNode;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.NodeConfig;
import com.google.adk.workflow.NodeTimeoutException;
import com.google.adk.workflow.RetryConfig;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import com.google.adk.workflow.WorkflowConfigurationException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.libpetri.adk.runner.SessionKey;
import org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.Outcome;
import org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.Trace;

/**
 * Retries and timeouts (slice 4): a node's retry loop is the net's, as in
 * the Python port. Each attempt is one ADK child run of the node without
 * its policy, its timeout kept, under the run's id; ADK's own policy decides
 * each retry, and the net waits ADK's delay. Each test runs the workflow
 * natively and compiled from a supplier, so each side's counters start
 * fresh, and compares each turn's events as a multiset with the error.
 */
class PetriWorkflowRetryParityTest {

    @RegisterExtension
    final NetHealth health = new NetHealth();

    private ExecutorService executor;
    private PetriWorkflow petri;

    @BeforeEach
    void setUp() {
        executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    @AfterEach
    void tearDown() {
        if (petri != null) {
            petri.close();
        }
        executor.shutdown();
    }

    private List<Outcome> compiled(Workflow workflow, String... turns) {
        petri = PetriWorkflow.builder(workflow).orchestratorExecutor(executor).executorFactory(health.factory()).build();
        return outcomes(petri, turns);
    }

    private void assertSameAsNative(Supplier<Workflow> wf, String... turns) {
        var nativeTurns = outcomes(wf.get(), turns);
        // Two empty turns would compare equal while testing nothing.
        nativeTurns.forEach(turn -> assertThat(turn.traces()).isNotEmpty());
        assertSameTurns(compiled(wf.get(), turns), nativeTurns);
    }

    private static NodeConfig retry(int attempts, long delayMs) {
        return NodeConfig.builder().retryConfig(RetryConfig.builder().maxAttempts(attempts)
                .initialDelay(Duration.ofMillis(delayMs)).maxDelay(Duration.ofMillis(delayMs)).jitter(0)
                .build()).build();
    }

    private static NodeConfig timeout(long ms) {
        return NodeConfig.builder().timeout(Duration.ofMillis(ms)).build();
    }

    /** A node that fails its first {@code failures} runs, then answers with its attempt. */
    private static Node failing(String name, int failures, NodeConfig config) {
        return failingLogged(name, failures, config, new ConcurrentLinkedQueue<>());
    }

    /** A node whose first run sleeps {@code ms}, then answers with its attempt. */
    private static Node sleeping(String name, long ms, NodeConfig config) {
        var runs = new AtomicInteger();
        return FunctionNodes.builder(Object.class, String.class).name(name).config(config).body((ctx, in) -> {
            if (runs.getAndIncrement() == 0) {
                Thread.sleep(ms);
            }
            return name + "(" + text(in) + ") attempt " + ctx.attemptCount();
        }).build();
    }

    private static Workflow chain(NodeConfig config, Node... nodes) {
        var edges = new ArrayList<Edge>();
        Node prev = Start.INSTANCE;
        for (Node n : nodes) {
            edges.add(new Edge(prev, n));
            prev = n;
        }
        return Workflow.builder().name("wf").config(config).edges(edges).build();
    }

    private static List<Object> outputs(Outcome turn) {
        return turn.traces().stream().map(Trace::output).toList();
    }

    @Test
    void a_node_that_fails_once_is_retried_as_natively() {
        Supplier<Workflow> wf = () -> chain(NodeConfig.builder().build(),
                failing("a", 1, retry(3, 20)), fn("t"));
        var nativeTurns = outcomes(wf.get(), "x", "y");
        assertSameTurns(compiled(wf.get(), "x", "y"), nativeTurns);
        assertThat(outputs(nativeTurns.get(0))).contains("t(a(x) attempt 2)");
        assertThat(outputs(nativeTurns.get(1))).contains("t(a(y) attempt 1)");
    }

    @Test
    void a_node_out_of_attempts_fails_the_turn_as_natively_and_the_next_turn_runs() {
        Supplier<Workflow> wf = () -> chain(NodeConfig.builder().build(),
                failing("a", 2, retry(2, 10)), fn("t"));
        var nativeTurns = outcomes(wf.get(), "x", "y");
        assertSameTurns(compiled(wf.get(), "x", "y"), nativeTurns);
        assertThat(nativeTurns.get(0).error()).isNotNull();
        assertThat(nativeTurns.get(1).error()).isNull();
    }

    /**
     * ADK's policy decides each retry: a failure of a type the policy does
     * not name fails the turn on the first attempt, natively and compiled,
     * and one it names is retried.
     */
    @Test
    void a_failure_the_policy_does_not_name_is_not_retried_as_natively() {
        java.util.function.Function<Class<? extends Exception>, Supplier<Workflow>> on = type -> () -> chain(
                NodeConfig.builder().build(), failing("a", 1, NodeConfig.builder().retryConfig(RetryConfig
                        .builder().maxAttempts(3).initialDelay(Duration.ofMillis(10)).jitter(0)
                        .exceptionClasses(List.of(type)).build()).build()), fn("t"));
        var unnamed = outcomes(on.apply(IllegalArgumentException.class).get(), "x");
        assertSameTurns(compiled(on.apply(IllegalArgumentException.class).get(), "x"), unnamed);
        assertThat(unnamed.get(0).error()).hasMessageThat().isEqualTo("a fails 1");
        petri.close();
        var named = outcomes(on.apply(IllegalStateException.class).get(), "x");
        assertSameTurns(compiled(on.apply(IllegalStateException.class).get(), "x"), named);
        assertThat(named.get(0).error()).isNull();
        assertThat(outputs(named.get(0))).contains("t(a(x) attempt 2)");
    }

    @Test
    void a_timeout_fails_the_node_as_natively_and_a_retry_runs_it_again() {
        Supplier<Workflow> timesOut = () -> chain(NodeConfig.builder().build(),
                sleeping("a", 2_000, timeout(400)), fn("t"));
        var nativeTurns = outcomes(timesOut.get(), "x", "y");
        assertSameTurns(compiled(timesOut.get(), "x", "y"), nativeTurns);
        assertThat(nativeTurns.get(0).error()).isInstanceOf(NodeTimeoutException.class);
        petri.close();

        Supplier<Workflow> retried = () -> chain(NodeConfig.builder().build(), sleeping("a", 2_000,
                NodeConfig.builder().timeout(Duration.ofMillis(400)).retryConfig(retry(2, 10).retryConfig()
                        .orElseThrow()).build()), fn("t"));
        var nativeRetried = outcomes(retried.get(), "x");
        assertSameTurns(compiled(retried.get(), "x"), nativeRetried);
        assertThat(outputs(nativeRetried.get(0))).contains("t(a(x) attempt 2)");
    }

    /**
     * Known difference (ADR 0014 decision 5): the node's timeout does not
     * bound the decoding of its input. Natively a function node decodes its
     * input inside the attempt, under its timeout, so a decoding slower
     * than the timeout fails the node; compiled, ADK decodes it in the
     * caller as it starts the child, before the child's timeout starts, so
     * the node answers.
     */
    @Test
    void a_slow_input_decoding_times_out_natively_but_not_compiled() {
        Supplier<Workflow> wf = () -> chain(NodeConfig.builder().build(), FunctionNodes.builder(
                Slow.class, String.class).name("a").config(timeout(200)).body((ctx, in) -> "a" + in.n()).build());
        var nativeTurn = outcomes(wf.get(), "{\"n\": 1}").get(0);
        assertThat(nativeTurn.error()).isInstanceOf(NodeTimeoutException.class);
        var petriTurn = compiled(wf.get(), "{\"n\": 1}").get(0);
        assertThat(petriTurn.error()).isNull();
        assertThat(outputs(petriTurn)).contains("a1");
    }

    /** A port type whose every read takes 600 ms. */
    record Slow(int n) {
        Slow {
            try {
                Thread.sleep(600);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * A retried terminal keeps its output, alone and beside another; two
     * with an output fail the turn. In the first run p retries alone (turn
     * "x"); in the second it retries in the "xy" turn while q runs beside it.
     */
    @Test
    void retried_terminals_keep_their_outputs_as_natively() {
        assertSameAsNative(() -> chain(NodeConfig.builder().build(), fn("a"), failing("t", 1, retry(3, 10))),
                "x");
        petri.close();
        Supplier<Workflow> routed = () -> {
            var r = router("r", PetriWorkflowRouteParityTest::byLetters);
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, r),
                    new Edge(r, failing("p", 1, retry(3, 10)), tag("x")), new Edge(r, fn("q"), tag("y"))).build();
        };
        var alone = outcomes(routed.get(), "x", "y", "xy");
        assertSameTurns(compiled(routed.get(), "x", "y", "xy"), alone);
        assertThat(outputs(alone.get(0))).contains("p(r!) attempt 2");
        petri.close();
        var beside = outcomes(routed.get(), "xy", "x", "y");
        assertSameTurns(compiled(routed.get(), "xy", "x", "y"), beside);
        assertThat(beside.get(0).error()).isInstanceOf(WorkflowConfigurationException.class);
        assertThat(outputs(beside.get(0))).contains("p(r!) attempt 2");
    }

    @Test
    void a_join_waits_for_a_retried_predecessor_as_natively() {
        assertSameAsNative(() -> {
            var a = failing("a", 1, retry(3, 10));
            var b = fn("b");
            var j = JoinNode.create("j");
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, b),
                    new Edge(a, j), new Edge(b, j), new Edge(j, fn("t"))).build();
        }, "x");
    }

    /**
     * Under {@code maxConcurrency(1)} a node waiting to retry keeps its
     * slot, natively and compiled: its sibling runs only once it answered,
     * so the events come in the native order.
     */
    @Test
    void a_capped_node_keeps_its_slot_through_its_backoff_as_natively() {
        Supplier<Workflow> wf = () -> {
            var a = failing("a", 1, retry(2, 100));
            var b = fn("b");
            var j = JoinNode.create("j");
            return Workflow.builder().name("wf").maxConcurrency(1).edges(new Edge(Start.INSTANCE, a),
                    new Edge(Start.INSTANCE, b), new Edge(a, j), new Edge(b, j), new Edge(j, fn("t"))).build();
        };
        var nativeTurns = outcomes(wf.get(), "x");
        var petriTurns = compiled(wf.get(), "x");
        assertThat(petriTurns.get(0).traces()).containsExactlyElementsIn(nativeTurns.get(0).traces()).inOrder();
        assertThat(petriTurns.get(0).error()).isNull();
        assertThat(nativeTurns.get(0).paths().stream().distinct().toList()).containsExactly(
                "wf@1/a@1", "wf@1/b@1", "wf@1/j@1", "wf@1/t@1").inOrder();
    }

    /**
     * Retried nodes on a cycle: the router's routes and each node's run id
     * are those of the attempt that answered, as natively. b fails the
     * first attempt of each of its runs, routes again on its first answer
     * and done on its second; a fails the first attempt of its second run.
     */
    @Test
    void retried_nodes_on_a_cycle_keep_their_run_ids_and_routes_as_natively() {
        Supplier<Workflow> wf = () -> {
            var aCalls = new AtomicInteger();
            var a = FunctionNodes.builder(Object.class, String.class).name("a").config(retry(2, 10))
                    .body((ctx, in) -> {
                        if (aCalls.getAndIncrement() == 1) {
                            throw new IllegalStateException("a fails");
                        }
                        return "a(" + text(in) + ")";
                    }).build();
            var bCalls = new AtomicInteger();
            var b = FunctionNodes.builder(Object.class, String.class).name("b").config(retry(2, 10))
                    .body((ctx, in) -> {
                        int call = bCalls.getAndIncrement();
                        if (call % 2 == 0) {
                            // A failing attempt's routes must not be the ones taken.
                            ctx.routes(List.of(tag(call == 0 ? "done" : "again")));
                            throw new IllegalStateException("b fails " + call);
                        }
                        ctx.routes(List.of(tag(call == 1 ? "again" : "done")));
                        return "b(" + text(in) + ") attempt " + ctx.attemptCount();
                    }).build();
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(a, b),
                    new Edge(b, a, tag("again")), new Edge(b, fn("t"), tag("done"))).build();
        };
        var nativeTurns = outcomes(wf.get(), "x");
        var petriTurns = compiled(wf.get(), "x");
        // A loop runs one node at a time: the order is the native order.
        assertThat(petriTurns.get(0).traces()).containsExactlyElementsIn(nativeTurns.get(0).traces()).inOrder();
        assertThat(petriTurns.get(0).error()).isNull();
        assertThat(nativeTurns.get(0).traces().stream().map(Trace::path).distinct().toList()).containsExactly(
                "wf@1/a@1", "wf@1/b@1", "wf@1/a@2", "wf@1/b@2", "wf@1/t@1").inOrder();
        assertThat(outputs(nativeTurns.get(0))).contains("t(b(a(b(a(x)) attempt 2)) attempt 2)");
    }

    /**
     * A sibling's failure cancels a node waiting to retry: its next attempt
     * never runs. b fails once a's first attempt's error event is stored,
     * so a is in its backoff, and each side waits past that backoff before
     * checking.
     */
    @Test
    void a_sibling_failure_cancels_a_node_waiting_to_retry() throws InterruptedException {
        var log = new ConcurrentLinkedQueue<String>();
        Supplier<Workflow> wf = () -> {
            var a = failingLogged("a", 1, retry(3, BACKOFF_MS), log);
            var b = FunctionNodes.builder(Object.class, String.class).name("b").body((ctx, in) -> {
                awaitErrorStored(ctx, "a");
                throw new IllegalStateException("b fails");
            }).build();
            return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, b),
                    new Edge(a, fn("ta")), new Edge(b, fn("tb"))).build();
        };
        var nativeTurns = outcomes(wf.get(), "x");
        pastTheBackoff();
        assertThat(log).containsExactly("a attempt 1");
        assertThat(nativeTurns.get(0).traces()).contains(
                new Trace("wf@1/a@1", "a@1", List.of(), null, null, "IllegalStateException"));
        log.clear();
        assertSameTurns(compiled(wf.get(), "x"), nativeTurns);
        pastTheBackoff();
        assertThat(log).containsExactly("a attempt 1");
    }

    /**
     * Known difference 1 (ADR 0014 decision 5) under a retry: ADK checks a
     * child's input in its caller. Natively each attempt rejects the input
     * at the node's path and is retried; compiled, the net retries the
     * rejection under ADK's policy too, each attempt reading the input
     * afresh, and the turn fails with one error event at the workflow's
     * path. The error, and the number of reads, match.
     */
    @Test
    void a_rejected_input_is_retried_by_the_net_with_its_events_at_the_workflows_path() {
        Supplier<Workflow> wf = () -> chain(NodeConfig.builder().build(), FunctionNodes.builder(
                Counted.class, String.class).name("count").config(retry(3, 10)).body((ctx, in) -> "n" + in)
                .build());
        Counted.READS.set(0);
        var nativeTurn = outcomes(wf.get(), "{\"n\": 1}").get(0);
        assertThat(Counted.READS.get()).isEqualTo(3);
        Counted.READS.set(0);
        var petriTurn = compiled(wf.get(), "{\"n\": 1}").get(0);
        assertThat(Counted.READS.get()).isEqualTo(3);
        var rejected = new Trace("wf@1/count@1", null, List.of(), null, null, "NodeInputValidationException");
        assertThat(nativeTurn.traces()).containsExactly(rejected, rejected, rejected);
        assertThat(petriTurn.traces()).containsExactly(
                new Trace("wf@1", null, List.of(), null, null, "NodeInputValidationException"));
        assertSameError(petriTurn, nativeTurn);
    }

    /**
     * The sibling case of the difference above: a rejected attempt the net
     * retries leaves no event. a's input is rejected on every read, and b
     * fails while a waits out its first backoff. Natively the turn has a's
     * rejection at a's path and b's failure; compiled it has b's failure
     * only, and nothing at the workflow's path, since the rejection did not
     * end the turn. The error, and the one read each, match.
     */
    @Test
    void a_rejected_attempt_the_net_retries_leaves_no_event() {
        // b fails once a waits in its backoff. Natively the rejection's error
        // event shows it; compiled the rejection leaves no event, so the
        // net's marking does: a's first retry place holds a's run.
        Function<Predicate<com.google.adk.agents.Context>, Workflow> wf = aWaits -> {
            var a = FunctionNodes.builder(Counted.class, String.class).name("a").config(retry(3, BACKOFF_MS))
                    .body((ctx, in) -> "n" + in).build();
            var b = FunctionNodes.builder(Object.class, String.class).name("b").body((ctx, in) -> {
                await(() -> aWaits.test(ctx), "a's backoff");
                throw new IllegalStateException("b fails");
            }).build();
            return twoTerminals(a, b);
        };
        Counted.READS.set(0);
        var nativeTurn = outcomes(wf.apply(ctx -> errorStored(ctx, "a")), "{\"n\": 1}").get(0);
        assertThat(Counted.READS.get()).isEqualTo(1);
        Counted.READS.set(0);
        var petriTurn = compiled(wf.apply(ctx -> retryHeld("a")), "{\"n\": 1}").get(0);
        assertThat(Counted.READS.get()).isEqualTo(1);
        assertThat(errorPaths(nativeTurn)).containsExactly("wf@1/a@1 NodeInputValidationException",
                "wf@1/b@1 IllegalStateException");
        assertThat(errorPaths(petriTurn)).containsExactly("wf@1/b@1 IllegalStateException");
        assertSameError(petriTurn, nativeTurn);
        assertThat(petriTurn.error()).hasMessageThat().isEqualTo("b fails");
    }

    /** Each error event of {@code turn}: its path and its error code. */
    private static List<String> errorPaths(Outcome turn) {
        return turn.traces().stream().filter(t -> t.errorCode() != null).map(t -> t.path() + " " + t.errorCode())
                .toList();
    }

    /** A port type whose every read fails, counting the reads. */
    record Counted(int n) {
        static final AtomicInteger READS = new AtomicInteger();

        Counted {
            READS.incrementAndGet();
            throw new IllegalArgumentException("never read");
        }
    }

    /**
     * Terminal runs run at the same time, as natively: b fails while a
     * waits in its backoff, which cancels a's retry. Both turns have a's
     * first error event and b's, the same error, and no second attempt of a.
     */
    @Test
    void a_terminals_failure_cancels_its_siblings_retry_as_natively() throws InterruptedException {
        var log = new ConcurrentLinkedQueue<String>();
        Supplier<Workflow> wf = () -> twoTerminals(failingLogged("a", 1, retry(3, BACKOFF_MS), log),
                failsInBackoffOf("b", "a", log));
        var nativeTurns = outcomes(wf.get(), "x");
        pastTheBackoff();
        assertThat(log).containsExactly("a attempt 1", "b attempt 1", "b fails");
        log.clear();
        var petriTurns = compiled(wf.get(), "x");
        assertSameTurns(petriTurns, nativeTurns);
        pastTheBackoff();
        assertThat(log).containsExactly("a attempt 1", "b attempt 1", "b fails");
        assertThat(nativeTurns.get(0).error()).hasMessageThat().isEqualTo("b fails 1");
        assertThat(nativeTurns.get(0).traces()).contains(
                new Trace("wf@1/a@1", "a@1", List.of(), null, null, "IllegalStateException"));
    }

    /**
     * The turn's first failure decides its error, as natively: a terminal
     * that runs out of attempts fails the turn while its sibling terminal
     * still runs, and the sibling is cancelled. a's last attempt fails only
     * once b runs, and b runs until it is cancelled.
     */
    @Test
    void a_terminal_out_of_attempts_fails_the_turn_before_its_sibling_as_natively()
            throws InterruptedException {
        var log = new ConcurrentLinkedQueue<String>();
        Supplier<Workflow> wf = () -> {
            var runs = new AtomicInteger();
            var a = FunctionNodes.builder(Object.class, String.class).name("a").config(retry(2, 10))
                    .body((ctx, in) -> {
                        log.add("a attempt " + ctx.attemptCount());
                        if (runs.incrementAndGet() == 2) {
                            awaitLogged(log, "b attempt 1");
                        }
                        throw new IllegalStateException("a fails " + runs.get());
                    }).build();
            var b = FunctionNodes.builder(Object.class, String.class).name("b").body((ctx, in) -> {
                log.add("b attempt " + ctx.attemptCount());
                try {
                    new CountDownLatch(1).await(5, TimeUnit.SECONDS);  // bounded, so a failed test ends
                } catch (InterruptedException e) {
                    log.add("b cancelled");
                    throw e;
                }
                log.add("b fails");
                throw new IllegalStateException("b fails 1");
            }).build();
            return twoTerminals(a, b);
        };
        var nativeTurns = outcomes(wf.get(), "x");
        assertThat(nativeTurns.get(0).error()).hasMessageThat().isEqualTo("a fails 2");
        // b was running when a failed the turn, and was cancelled.
        awaitLogged(log, "b cancelled");
        assertThat(log).doesNotContain("b fails");
        log.clear();
        var petriTurns = compiled(wf.get(), "x");
        assertSameTurns(petriTurns, nativeTurns);
        awaitLogged(log, "b cancelled");
        assertThat(log).doesNotContain("b fails");
    }

    /**
     * A node that fails, logging it, once {@code sibling}'s first attempt
     * has failed: its error event is stored, so the sibling waits in its
     * backoff.
     */
    private static Node failsInBackoffOf(String name, String sibling, ConcurrentLinkedQueue<String> log) {
        return FunctionNodes.builder(Object.class, String.class).name(name).body((ctx, in) -> {
            log.add(name + " attempt " + ctx.attemptCount());
            awaitErrorStored(ctx, sibling);
            log.add(name + " fails");
            throw new IllegalStateException(name + " fails 1");
        }).build();
    }

    /**
     * The backoff of the tests where a sibling fails during a's backoff. The
     * sibling fails as soon as a waits in it (an explicit signal: a's error
     * event stored, or compiled a's retry place held), so a's next attempt
     * would start {@code BACKOFF_MS} later at the earliest.
     */
    private static final long BACKOFF_MS = 1_000;

    /**
     * Waits past a's backoff, plus a margin, before the checks that a's next
     * attempt never ran. A fixed wait, since it bounds a negative assertion.
     */
    private static void pastTheBackoff() throws InterruptedException {
        Thread.sleep(BACKOFF_MS + 400);
    }

    /** Waits until {@code sibling}'s first attempt has failed: its error event is in the session. */
    private static void awaitErrorStored(com.google.adk.agents.Context ctx, String sibling)
            throws InterruptedException {
        await(() -> errorStored(ctx, sibling), sibling + "'s error event");
    }

    /** Whether the session holds an error event of {@code sibling}'s first run, beside {@code ctx}'s node. */
    private static boolean errorStored(com.google.adk.agents.Context ctx, String sibling) {
        String path = ctx.requireNodeState().nodePath();
        String at = path.substring(0, path.lastIndexOf('/') + 1) + sibling + "@1";
        return ctx.invocationContext().session().immutableEvents().stream().anyMatch(e ->
                e.errorCode().isPresent() && e.nodeInfo().map(i -> i.path().equals(at)).orElse(false));
    }

    /** Whether the compiled net holds {@code node}'s run in its first retry place. */
    private boolean retryHeld(String node) {
        return petri.runner(new SessionKey("app", "u", "s")).map(r -> r.snapshot().marking().get(
                "wf/" + node + "/retry1") instanceof List<?> tokens && !tokens.isEmpty()).orElse(false);
    }

    /** Waits, in real time and at most 5 s, until {@code ready} holds. */
    private static void await(BooleanSupplier ready, String what) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!ready.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError(what + " never came");
            }
            Thread.sleep(2);
        }
    }

    private static void awaitLogged(ConcurrentLinkedQueue<String> log, String entry) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!log.contains(entry)) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError(entry + " was never logged");
            }
            Thread.sleep(5);
        }
    }

    /** START to the terminals a and b. */
    private static Workflow twoTerminals(Node a, Node b) {
        return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, b)).build();
    }

    private static void assertSameError(Outcome petri, Outcome expected) {
        assertThat(petri.error()).isNotNull();
        assertThat(petri.error().getClass()).isEqualTo(expected.error().getClass());
        assertThat(petri.error()).hasMessageThat().isEqualTo(expected.error().getMessage());
    }

    /** As {@link #failing}, logging each attempt to {@code log}. */
    private static Node failingLogged(String name, int failures, NodeConfig config,
                                      ConcurrentLinkedQueue<String> log) {
        var runs = new AtomicInteger();
        return FunctionNodes.builder(Object.class, String.class).name(name).config(config).body((ctx, in) -> {
            log.add(name + " attempt " + ctx.attemptCount());
            if (runs.getAndIncrement() < failures) {
                throw new IllegalStateException(name + " fails " + runs.get());
            }
            return name + "(" + text(in) + ") attempt " + ctx.attemptCount();
        }).build();
    }
}
