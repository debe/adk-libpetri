package org.libpetri.adk.workflow;

import com.google.adk.agents.Context;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.NodeExecutionState;
import com.google.adk.workflow.NodeRunner;
import com.google.adk.workflow.Route;
import com.google.adk.workflow.RunNodeConfig;
import com.google.common.collect.ImmutableList;
import io.reactivex.rxjava3.core.Maybe;
import io.reactivex.rxjava3.core.Single;
import io.reactivex.rxjava3.subjects.SingleSubject;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodType;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;

/**
 * Runs a node as a child of a workflow node, as {@code Context.runNode} does,
 * one attempt at a time, and reports what the child left behind: its run id,
 * its branch, the routes it selected and whether an event carried its output.
 * ADK Java 2.0 has no public API for those, so this class reads them from
 * ADK's own classes through reflection, for the time being (ADR 0014
 * decision 7; an upstream request for a public seam is drafted):
 * <ul>
 *   <li>{@code NodeExecutionState.nextChildRunId(String)} reserves the run id,
 *       as ADK's own handoffs do;</li>
 *   <li>the private {@code NodeRunner.startChild(Context, Node, Object,
 *       RunNodeConfig, String)} runs the child under that id, through the
 *       checks {@code Context.runNode} makes: it claims the caller's output
 *       and reads the input at once, and returns a lazy run;</li>
 *   <li>{@code NodeExecutionState.childRuns()} and the private
 *       {@code SharedChildRun.result} give the child's {@link Context} once
 *       it succeeded: ADK keeps a successful run's entry, so a later call
 *       with the same id shares it, and drops a failed one, so a later call
 *       runs it again;</li>
 *   <li>the private {@code NodeExecutionState.outputState} and
 *       {@code NO_OUTPUT} (its type the private nested
 *       {@code NodeExecutionState.OutputState}, by binary name), with the package-private {@code outputEmitted()},
 *       {@code markOutputEmitted()} and {@code isDelegatedToANode()}: ADK lets
 *       a node that is not a {@code Workflow} delegate its output to one
 *       {@code useAsOutput} child at a time, so each terminal attempt clears
 *       the caller's output first, and the net writes the turn's output at
 *       its end, as ADK's {@code Scheduler.finalizeRun} writes a workflow's;</li>
 * </ul>
 * A node's retries read more of ADK ({@link NodeAttempts}), checked only
 * for a workflow with a node that retries. Every member is resolved once,
 * through {@link AdkMembers}, which checks its types; {@link #check()}
 * fails with the member's name when an ADK release moved one or changed
 * its type. {@code AdkSeamsTest} pins them.
 */
final class ChildRuns {

    /**
     * A child run's outcome: its output (null if none), where it ran, and
     * whether one of its events carried the output (false for an output
     * replayed from an earlier attempt of the caller).
     */
    record Result(@Nullable Object output, String runId, @Nullable String branch,
                  Optional<ImmutableList<Route>> routes, boolean carried, Set<String> interrupts) {
        Result(@Nullable Object output, String runId, @Nullable String branch,
               Optional<ImmutableList<Route>> routes, boolean carried) {
            this(output, runId, branch, routes, carried, Set.of());
        }
    }

    private static final Seams SEAMS = Seams.resolve();

    private static final System.Logger LOG = System.getLogger(ChildRuns.class.getName());

    private ChildRuns() {}

    /** Throws {@link IllegalStateException} naming the ADK member this class could not reach. */
    static void check() {
        SEAMS.require();
    }

    /** Reserves the next run id of {@code name} under {@code parent}, as ADK's handoffs do. */
    static String reserve(Context parent, String name) {
        SEAMS.require();
        return SEAMS.reserve(parent.requireNodeState(), name);
    }

    /**
     * The node path of {@code name}'s run {@code runId} under {@code parent}:
     * where its events sit, and where a failure of its own is raised.
     */
    static String path(Context parent, String name, String runId) {
        return parent.requireNodeState().nodePath() + "/" + key(name, runId);
    }

    private static String key(String name, String runId) {
        return name + "@" + runId;
    }

    /**
     * Runs {@code node} as a child of {@code parent} under {@code runId}: a
     * run id ADK reserved, again for each later attempt of the run (ADK runs
     * a failed run id again). The result emits once the child succeeded,
     * with or without an output; a failure or a wait fails it as
     * {@code Context.runNode} does. The child reads its input when this is
     * subscribed: a rejected input fails the result with ADK's raw
     * {@code NodeInputValidationException}. With {@code outputLock} (one lock
     * per turn), a {@code useAsOutput} child first clears the output an
     * earlier terminal attempt gave {@code parent} and claims it, under the
     * lock, so terminal runs may overlap. ADK reads the child's input as it
     * claims, on the subscribing thread. That is the invocation's scheduler
     * for an agent, and the net's one orchestrator thread for any other
     * node, whose slow input decoding (user code: the input type's
     * constructor or conversion) therefore holds up the
     * whole session's net until it returns, where ADK's scheduler starts
     * each run off its loop thread. The decoding also runs before the
     * child's own runner, so the node's timeout does not bound it, where
     * natively it does (ADR 0014 decision 5). The lock can
     * be contended only by a terminal agent's claim, off that thread.
     * The lock orders only these claims: ADK withdraws a claim off it when
     * a sibling's attempt fails, and records a sibling's emitted
     * output on {@code parent} off it too. Either may land between a
     * replayed child's claim and ADK's adoption of its replayed output,
     * which then finds no claim and fails; the result is then the replayed
     * output all the same ({@link #replayed}), since the net writes the
     * turn's output itself ({@link #finishTurn}). Without a lock, the child
     * claims as {@code Context.runNode}'s does: once per run of
     * {@code parent}.
     */
    static Single<Result> run(Context parent, Node node, @Nullable Object input, RunNodeConfig config,
                              String runId, @Nullable Object outputLock) {
        SEAMS.require();
        return Single.defer(() -> {
            NodeExecutionState parentState = parent.requireNodeState();
            Maybe<Object> child;
            if (config.useAsOutput() && outputLock != null) {
                synchronized (outputLock) {
                    SEAMS.outputState(parentState).set(SEAMS.noOutput());
                    child = SEAMS.startChild(parent, node, input, config, runId);
                }
            } else {
                child = SEAMS.startChild(parent, node, input, config, runId);
            }
            return child.map(Optional::of)
                    .defaultIfEmpty(Optional.empty())
                    .onErrorResumeNext(error -> outputLock != null && error instanceof IllegalStateException
                            ? replayed(parentState, node.name(), runId, error) : Single.error(error))
                    .map(output -> {
                        Context ran = SEAMS.child(parentState, node.name(), runId);
                        NodeExecutionState state = ran.requireNodeState();
                        return new Result(output.orElse(null), runId,
                                ran.invocationContext().branch().orElse(null), state.selectedRoutes(),
                                output.isPresent() && SEAMS.outputEmitted(state));
                    })
                    .onErrorResumeNext(error -> NodeRunner.isWaitSignal(error)
                            ? waiting(parentState, node.name(), runId, error) : Single.error(error));
        });
    }

    /** A requestInput wait is a finished, retained ADK run with interrupt IDs and no outcome. */
    private static Single<Result> waiting(NodeExecutionState parent, String name, String id, Throwable error) {
        Context ran = SEAMS.finished(parent, name, id);
        if (ran == null || ran.requireNodeState().interruptIds().isEmpty()) {
            return Single.error(error);
        }
        return Single.just(new Result(null, id, ran.invocationContext().branch().orElse(null), Optional.empty(),
                false, ran.requireNodeState().interruptIds()));
    }

    /**
     * The output of {@code name}'s run {@code runId} if ADK holds it as
     * finished with an output no event carried, a replay: ADK failed only
     * its adoption on {@code parent} ({@code adoptReplayedOutput}, an
     * {@code IllegalStateException}), because a sibling withdrew or filled
     * the claim first. Any other {@code error} is passed on. ADK keeps only
     * a successful run's entry, so the run did not fail. A taken-over error
     * is logged at {@code DEBUG} on this class's logger, since nothing else
     * reports it.
     */
    private static Single<Optional<Object>> replayed(NodeExecutionState parent, String name, String runId,
                                                     Throwable error) {
        Context ran = SEAMS.finished(parent, name, runId);
        if (ran == null) {
            return Single.error(error);
        }
        NodeExecutionState state = ran.requireNodeState();
        Optional<Object> output = state.output();
        if (output.isEmpty() || SEAMS.outputEmitted(state)) {
            return Single.error(error);
        }
        LOG.log(System.Logger.Level.DEBUG, () -> "took the replayed output of " + key(name, runId) + " under "
                + parent.nodePath() + " after ADK's adoption failed: " + error.getMessage());
        return Single.just(output);
    }

    /**
     * Writes the turn's output on the turn's node, as ADK's
     * {@code Scheduler.finalizeRun} writes a workflow's: none, or the
     * terminal's {@code output}, recorded as sent unless no event carried it
     * and a node above takes it, whose runner then sends it.
     */
    static void finishTurn(Context turn, @Nullable Object output, boolean carried) {
        SEAMS.require();
        NodeExecutionState state = turn.requireNodeState();
        SEAMS.outputState(state).set(SEAMS.noOutput());
        if (output != null) {
            state.produceOutput(output);
            if (carried || !SEAMS.isDelegatedToANode(state)) {
                SEAMS.markOutputEmitted(state);
            }
        }
    }

    /** The reflective handles, or the first member that could not be reached. */
    private static final class Seams {
        private @Nullable String missing;
        private MethodHandle nextChildRunId;
        private MethodHandle startChild;
        private MethodHandle childRuns;
        private MethodHandle result;
        private MethodHandle outputState;
        private Object noOutput;
        private MethodHandle outputEmitted;
        private MethodHandle markOutputEmitted;
        private MethodHandle isDelegatedToANode;

        static Seams resolve() {
            var seams = new Seams();
            var r = new AdkMembers();
            try {
                seams.resolveRuns(r);
                seams.resolveOutput(r);
            } catch (ReflectiveOperationException | RuntimeException e) {
                seams.missing = r.at() + " (" + e + ")";
            }
            return seams;
        }

        private void resolveRuns(AdkMembers r) throws ReflectiveOperationException {
            nextChildRunId = r.handle("NodeExecutionState.nextChildRunId(String)",
                    NodeExecutionState.class, "nextChildRunId", String.class, String.class);
            startChild = r.handle("NodeRunner.startChild(Context, Node, Object, RunNodeConfig, String)",
                    NodeRunner.class, "startChild", Maybe.class, Context.class, Node.class, Object.class,
                    RunNodeConfig.class, String.class);
            childRuns = r.handle("NodeExecutionState.childRuns()", NodeExecutionState.class, "childRuns",
                    ConcurrentMap.class);
            var shared = r.type("NodeRunner.SharedChildRun", NodeRunner.class.getName() + "$SharedChildRun");
            result = r.getter("NodeRunner.SharedChildRun.result", shared, "result", SingleSubject.class)
                    .asType(MethodType.methodType(Object.class, Object.class));
        }

        private void resolveOutput(AdkMembers r) throws ReflectiveOperationException {
            outputState = r.getter("NodeExecutionState.outputState", NodeExecutionState.class,
                    "outputState", AtomicReference.class);
            Field none = r.field("NodeExecutionState.NO_OUTPUT", NodeExecutionState.class, "NO_OUTPUT",
                    r.type("NodeExecutionState.OutputState", NodeExecutionState.class.getName() + "$OutputState"));
            if (!Modifier.isStatic(none.getModifiers())) {
                throw new NoSuchFieldException("NodeExecutionState.NO_OUTPUT is no longer static");
            }
            noOutput = Objects.requireNonNull(none.get(null), "NodeExecutionState.NO_OUTPUT");
            outputEmitted = r.handle("NodeExecutionState.outputEmitted()", NodeExecutionState.class,
                    "outputEmitted", boolean.class);
            markOutputEmitted = r.handle("NodeExecutionState.markOutputEmitted()", NodeExecutionState.class,
                    "markOutputEmitted", void.class);
            isDelegatedToANode = r.handle("NodeExecutionState.isDelegatedToANode()",
                    NodeExecutionState.class, "isDelegatedToANode", boolean.class);
        }

        void require() {
            if (missing != null) {
                throw AdkMembers.unreachable(missing);
            }
        }

        Object noOutput() {
            return noOutput;
        }

        @SuppressWarnings("unchecked")
        AtomicReference<Object> outputState(NodeExecutionState state) {
            try {
                return (AtomicReference<Object>) outputState.invoke(state);
            } catch (Throwable e) {
                throw AdkMembers.rethrown(e);
            }
        }

        boolean outputEmitted(NodeExecutionState state) {
            try {
                return (boolean) outputEmitted.invoke(state);
            } catch (Throwable e) {
                throw AdkMembers.rethrown(e);
            }
        }

        void markOutputEmitted(NodeExecutionState state) {
            try {
                markOutputEmitted.invoke(state);
            } catch (Throwable e) {
                throw AdkMembers.rethrown(e);
            }
        }

        boolean isDelegatedToANode(NodeExecutionState state) {
            try {
                return (boolean) isDelegatedToANode.invoke(state);
            } catch (Throwable e) {
                throw AdkMembers.rethrown(e);
            }
        }

        String reserve(NodeExecutionState state, String name) {
            try {
                return (String) nextChildRunId.invoke(state, name);
            } catch (Throwable e) {
                throw AdkMembers.rethrown(e);
            }
        }

        @SuppressWarnings("unchecked")
        Maybe<Object> startChild(Context parent, Node node, @Nullable Object input,
                                 RunNodeConfig config, String runId) {
            try {
                return (Maybe<Object>) startChild.invoke(parent, node, input, config, runId);
            } catch (Throwable e) {
                throw AdkMembers.rethrown(e);
            }
        }

        Context child(NodeExecutionState parent, String name, String runId) {
            Context child = finished(parent, name, runId);
            if (child == null) {
                throw new IllegalStateException("ADK holds no finished run " + key(name, runId) + " under "
                        + parent.nodePath() + ": re-check the reflective seams in ADR 0014");
            }
            return child;
        }

        /** The context of {@code name}'s run {@code runId} under {@code parent}, if it finished. */
        @SuppressWarnings("unchecked")
        @Nullable Context finished(NodeExecutionState parent, String name, String runId) {
            try {
                Object shared = ((Map<String, ?>) childRuns.invoke(parent)).get(key(name, runId));
                return shared == null ? null : ((SingleSubject<Context>) result.invoke(shared)).getValue();
            } catch (Throwable e) {
                throw AdkMembers.rethrown(e);
            }
        }
    }
}
