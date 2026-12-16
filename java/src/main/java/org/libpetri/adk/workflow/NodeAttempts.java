package org.libpetri.adk.workflow;

import com.google.adk.agents.Context;
import com.google.adk.workflow.DynamicNodeFailedException;
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.NodeBody;
import com.google.adk.workflow.NodeExecutionState;
import com.google.adk.workflow.NodeInputValidationException;
import com.google.adk.workflow.RetryConfig;
import com.google.adk.workflow.WorkflowConfigurationException;
import java.lang.invoke.MethodHandle;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ConcurrentMap;
import javax.annotation.Nullable;

/**
 * A node's retry policy as the net runs it: one ADK child run per attempt,
 * the net's retry loop between them (ADR 0014 decision 5), as the Python
 * port runs it. ADK Java 2.0 retries a node only inside its own runner, so
 * this class reads, through reflection for the time being (ADR 0014
 * decision 7), what an attempt run on its own lacks:
 * <ul>
 *   <li>{@code RetryConfig.shouldRetry(Exception, int)} and
 *       {@code delayFor(int, Random)}, package-private: the net retries
 *       exactly when ADK's runner would, and waits ADK's delay with its
 *       random draw fixed at 0.5 (see {@link #backoffs});</li>
 *   <li>the private {@code FunctionNode.body}: each attempt runs a copy of
 *       the node with no retry policy (its timeout kept, so ADK times out
 *       each attempt's run, though not the decoding of its input, which
 *       ADK does in the caller before the run starts: a known difference,
 *       ADR 0014 decision 5), whose body first sets what ADK's runner sets
 *       for a later attempt;</li>
 *   <li>the private final {@code NodeExecutionState.attemptCount}, written
 *       so the body's {@code ctx.attemptCount()} counts the attempts, as the
 *       Python port writes {@code _attempt_count} (JDK 26's JEP 500 warns
 *       on such a write, and a later JDK may refuse it);</li>
 *   <li>the private {@code NodeExecutionState.childRunCounts} and
 *       {@code childRuns}: ADK's attempts of a node share them, so the
 *       children a body runs with {@code ctx.runNode} take run ids after
 *       those of the attempt before. No compiled workflow reaches this
 *       carry yet: {@code ctx.runNode} needs a caller that reruns on
 *       resume, which the compiler refuses, so only {@code AdkSeamsTest}
 *       runs it. It is there for the nodes that will (ADR 0014 roadmap).</li>
 * </ul>
 * Every member is resolved once, through {@link AdkMembers}, which checks
 * its types; {@link #check()} fails with the member's name when an ADK
 * release moved one or changed its type. The compiler calls it only for a
 * workflow with a node that retries, so a workflow without retries never
 * depends on these members. A write that fails inside an attempt fails the
 * attempt with a {@code WorkflowConfigurationException} naming the member,
 * which no retry policy retries. {@code AdkSeamsTest} pins them.
 */
final class NodeAttempts {

    private static final Seams SEAMS = Seams.resolve();

    /**
     * The draw at the middle of ADK's jitter range: {@code 2r - 1 = 0}, so
     * no spread (ADK's cap still divides by {@code 1 + jitter}).
     */
    private static final Random UNDRAWN = new Random() {
        private static final long serialVersionUID = 1L;

        @Override
        public double nextDouble() {
            return 0.5;
        }
    };

    private NodeAttempts() {}

    /** Throws {@link IllegalStateException} naming the ADK member this class could not reach. */
    static void check() {
        SEAMS.require();
    }

    /**
     * The attempts ADK's runner gives a run of {@code node}: its policy's
     * {@code maxAttempts}, at least 1, or 1 with no policy. ADK gives a
     * {@code JoinNode} no policy.
     */
    static int attempts(Node node) {
        return node.config().retryConfig().map(p -> Math.max(1, p.maxAttempts())).orElse(1);
    }

    /**
     * The wait after each failed attempt but the last, in order: ADK's
     * {@code delayFor(failed, random)}, as ADK's runner asks it before
     * attempt {@code failed + 1}, with the draw fixed at 0.5, which spreads
     * nothing. With no jitter that is ADK's exact delay. With a jitter of at
     * most 1 it is the middle of ADK's range; a larger jitter clamps the
     * range at 0, so its middle is later. Where the cap binds it is
     * {@code maxDelay / (1 + jitter)}, as ADK caps before it spreads. The
     * Python port waits the delay with no spread too, but rounded to whole
     * milliseconds with a 1 ms floor (a zero delay waits 1 ms there), and
     * for a jitter above 1 that delay, not the later middle.
     */
    static List<Duration> backoffs(Node node) {
        int attempts = attempts(node);
        if (attempts == 1) {
            return List.of();
        }
        SEAMS.require();
        var delays = new ArrayList<Duration>();
        RetryConfig policy = node.config().retryConfig().orElseThrow();
        for (int failed = 1; failed < attempts; failed++) {
            delays.add(SEAMS.delayFor(policy, failed));
        }
        return List.copyOf(delays);
    }

    /**
     * Whether ADK's runner would run {@code node} again after its attempt
     * {@code attempt}, at {@code path}, failed with {@code error}: only on
     * the node's own failure (a failure passed on from a child its body ran
     * is not retried, as ADK's {@code childFailed}), or on its input
     * rejected in the caller, which natively fails the attempt itself, and
     * as its policy's {@code shouldRetry} decides.
     */
    static boolean retries(Node node, Throwable error, String path, int attempt) {
        Optional<RetryConfig> policy = node.config().retryConfig();
        if (policy.isEmpty()) {
            return false;
        }
        Exception failure;
        if (error instanceof DynamicNodeFailedException failed) {
            if (!failed.errorNodePath().equals(path)) {
                return false;
            }
            failure = failed.error();
        } else if (error instanceof NodeInputValidationException rejected) {
            failure = rejected;
        } else {
            return false;
        }
        return SEAMS.shouldRetry(policy.get(), failure, attempt);
    }

    /**
     * A copy of {@code node} that runs one attempt: no retry policy, its
     * timeout kept, and a body that first sets the attempt's number and, for
     * a later attempt, continues the child runs of {@code runs}' earlier
     * attempt at the same path.
     */
    static FunctionNode<?, ?> attempt(FunctionNode<?, ?> node, int attempt, TurnRuns runs) {
        SEAMS.require();
        return copy(node, attempt, runs, SEAMS);
    }

    /**
     * {@link #attempt(FunctionNode, int, TurnRuns)}, a later attempt's state
     * written through {@code writes}: the compiler's are ADK's reflective
     * writes, and {@code AdkSeamsTest} hands in writes the JDK refuses.
     */
    static FunctionNode<?, ?> attempt(FunctionNode<?, ?> node, int attempt, TurnRuns runs, Writes writes) {
        SEAMS.require();
        return copy(node, attempt, runs, writes);
    }

    private static <I, O> FunctionNode<I, O> copy(FunctionNode<I, O> node, int attempt, TurnRuns runs,
                                                  Writes writes) {
        NodeBody<? super I, ? extends O> body = SEAMS.body(node);
        NodeBody<I, O> once = (Context ctx, @Nullable I input) -> {
            NodeExecutionState state = ctx.requireNodeState();
            NodeExecutionState earlier = runs.attempted(state.nodePath(), state);
            if (attempt > 1) {
                continueFrom(writes, state, attempt, earlier);
            }
            return body.apply(ctx, input);
        };
        return node.toBuilder()
                .config(node.config().toBuilder().retryConfig(null).build())
                .body(once)
                .build();
    }

    /**
     * Runs {@code write}, a reflective write of ADK's {@code member} inside
     * an attempt's body. A failure becomes a
     * {@link WorkflowConfigurationException} naming the member: the attempt
     * fails with it, and no retry policy retries it ({@code shouldRetry}
     * never does), so the turn fails at once with the name, not after every
     * backoff with a raw reflection error.
     */
    static void written(String member, Write write) {
        try {
            write.run();
        } catch (VirtualMachineError e) {
            throw e;
        } catch (Throwable e) {
            var refused = new WorkflowConfigurationException("ADK's " + member + " could not be "
                    + "written (" + e + "): this JDK or ADK release refuses a member a compiled "
                    + "workflow writes; re-check the reflective seams in ADR 0014");
            refused.initCause(e);
            throw refused;
        }
    }

    /**
     * Makes {@code state} attempt {@code attempt}, and gives it the child
     * runs of the earlier attempt, as ADK's runner builds a later attempt's
     * state from the one before. A write that fails fails the attempt
     * ({@link #written}).
     */
    private static void continueFrom(Writes writes, NodeExecutionState state, int attempt,
                                     @Nullable NodeExecutionState earlier) {
        written("NodeExecutionState.attemptCount", () -> writes.count(state, attempt));
        if (earlier != null) {
            written("NodeExecutionState.childRunCounts and NodeExecutionState.childRuns",
                    () -> writes.carry(state, earlier));
        }
    }

    /**
     * The writes that make an attempt's state a later attempt's: its count,
     * and the carry of the earlier attempt's child runs. Each may throw
     * whatever a reflective write throws.
     */
    interface Writes {
        void count(NodeExecutionState state, int attempt) throws Throwable;

        void carry(NodeExecutionState state, NodeExecutionState earlier) throws Throwable;
    }

    /** A reflective write, which may throw anything a method handle throws. */
    @FunctionalInterface
    interface Write {
        void run() throws Throwable;
    }

    /** The reflective handles, or the first member that could not be reached. */
    private record Seams(@Nullable MethodHandle shouldRetry, @Nullable MethodHandle delayFor,
                         @Nullable MethodHandle body, @Nullable Field attemptCount,
                         @Nullable MethodHandle childRunCounts, @Nullable MethodHandle childRuns,
                         @Nullable String missing) implements Writes {

        static Seams resolve() {
            var r = new AdkMembers();
            try {
                var should = r.handle("RetryConfig.shouldRetry(Exception, int)", RetryConfig.class,
                        "shouldRetry", boolean.class, Exception.class, int.class);
                var delay = r.handle("RetryConfig.delayFor(int, Random)", RetryConfig.class, "delayFor",
                        Duration.class, int.class, Random.class);
                var body = r.getter("FunctionNode.body", FunctionNode.class, "body", NodeBody.class);
                var count = r.field("NodeExecutionState.attemptCount", NodeExecutionState.class,
                        "attemptCount", int.class);
                // A record's fields cannot be written; JEP 500's denial can only show at the write.
                if (Modifier.isStatic(count.getModifiers()) || NodeExecutionState.class.isRecord()) {
                    throw new NoSuchFieldException(r.at() + " can no longer be written");
                }
                var counts = r.getter("NodeExecutionState.childRunCounts", NodeExecutionState.class,
                        "childRunCounts", ConcurrentMap.class);
                var runs = r.getter("NodeExecutionState.childRuns", NodeExecutionState.class,
                        "childRuns", ConcurrentMap.class);
                return new Seams(should, delay, body, count, counts, runs, null);
            } catch (ReflectiveOperationException | RuntimeException e) {
                return new Seams(null, null, null, null, null, null, r.at() + " (" + e + ")");
            }
        }

        void require() {
            if (missing != null) {
                throw AdkMembers.unreachable(missing);
            }
        }

        boolean shouldRetry(RetryConfig policy, Exception failure, int attempt) {
            try {
                return (boolean) shouldRetry.invoke(policy, failure, attempt);
            } catch (Throwable e) {
                throw AdkMembers.rethrown(e);
            }
        }

        Duration delayFor(RetryConfig policy, int failed) {
            try {
                return (Duration) delayFor.invoke(policy, failed, UNDRAWN);
            } catch (Throwable e) {
                throw AdkMembers.rethrown(e);
            }
        }

        @SuppressWarnings("unchecked")
        <I, O> NodeBody<? super I, ? extends O> body(FunctionNode<I, O> node) {
            try {
                return (NodeBody<? super I, ? extends O>) body.invoke(node);
            } catch (Throwable e) {
                throw AdkMembers.rethrown(e);
            }
        }

        @Override
        public void count(NodeExecutionState state, int attempt) throws IllegalAccessException {
            attemptCount.setInt(state, attempt);
        }

        @Override
        @SuppressWarnings("unchecked")
        public void carry(NodeExecutionState state, NodeExecutionState earlier) throws Throwable {
            ((Map<Object, Object>) childRunCounts.invoke(state))
                    .putAll((Map<Object, Object>) childRunCounts.invoke(earlier));
            ((Map<Object, Object>) childRuns.invoke(state))
                    .putAll((Map<Object, Object>) childRuns.invoke(earlier));
        }
    }
}
