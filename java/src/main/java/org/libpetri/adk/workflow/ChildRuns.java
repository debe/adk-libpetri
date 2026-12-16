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
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.AccessibleObject;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nullable;

/**
 * Runs a node as a child of a workflow node, as {@code Context.runNode} does,
 * and also reports what the child left behind: its run id, its branch and
 * the routes it selected. ADK Java 2.0 has no public API for those, so this
 * class reads them from ADK's own classes through reflection, for the time
 * being (ADR 0014; an upstream request for a public seam is drafted):
 * <ul>
 *   <li>{@code NodeExecutionState.nextChildRunId(String)} reserves the run id,
 *       as ADK's own handoffs do;</li>
 *   <li>{@code NodeRunner.runChild(Context, Node, Object, RunNodeConfig, String)}
 *       runs the child under that id, through the same checks
 *       {@code Context.runNode} makes;</li>
 *   <li>{@code NodeExecutionState.childRuns()} and the private
 *       {@code SharedChildRun.result} give the child's {@link Context} once
 *       it succeeded: ADK keeps a successful run's entry, so a later call
 *       with the same id shares it.</li>
 * </ul>
 * Every member is resolved once; {@link #check()} fails with the member's
 * name when an ADK release moved one. {@code AdkSeamsTest} pins them.
 */
final class ChildRuns {

    /** A child run's outcome: its output (null if none), and where it ran. */
    record Result(@Nullable Object output, String runId, @Nullable String branch,
                  Optional<ImmutableList<Route>> routes) {}

    private static final Seams SEAMS = Seams.resolve();

    private ChildRuns() {}

    /** Throws {@link IllegalStateException} naming the ADK member this class could not reach. */
    static void check() {
        SEAMS.require();
    }

    /**
     * Runs {@code node} as a child of {@code parent}. The result emits once the
     * child succeeded, with or without an output; a failure or a wait fails it
     * as {@code Context.runNode} does.
     */
    static Single<Result> run(Context parent, Node node, @Nullable Object input, RunNodeConfig config) {
        SEAMS.require();
        // Deferred, as runNode's Maybe is: the run id is taken on subscription.
        return Single.defer(() -> {
            NodeExecutionState parentState = parent.requireNodeState();
            String runId = SEAMS.reserve(parentState, node.name());
            return SEAMS.runChild(parent, node, input, config, runId)
                    .map(Optional::of)
                    .defaultIfEmpty(Optional.empty())
                    .map(output -> {
                        Context ran = SEAMS.child(parentState, node.name(), runId);
                        return new Result(output.orElse(null), runId,
                                ran.invocationContext().branch().orElse(null),
                                ran.requireNodeState().selectedRoutes());
                    });
        });
    }

    /** The reflective handles, or the first member that could not be reached. */
    private record Seams(@Nullable MethodHandle nextChildRunId, @Nullable MethodHandle runChild,
                         @Nullable MethodHandle childRuns, @Nullable MethodHandle result,
                         @Nullable String missing) {

        static Seams resolve() {
            String member = "NodeExecutionState.nextChildRunId(String)";
            try {
                var lookup = MethodHandles.lookup();
                var next = NodeExecutionState.class.getDeclaredMethod("nextChildRunId", String.class);
                member = "NodeRunner.runChild(Context, Node, Object, RunNodeConfig, String)";
                var run = NodeRunner.class.getDeclaredMethod("runChild", Context.class, Node.class,
                        Object.class, RunNodeConfig.class, String.class);
                member = "NodeExecutionState.childRuns()";
                var runs = NodeExecutionState.class.getDeclaredMethod("childRuns");
                member = "NodeRunner.SharedChildRun.result";
                var shared = Class.forName(NodeRunner.class.getName() + "$SharedChildRun");
                var field = shared.getDeclaredField("result");
                AccessibleObject.setAccessible(
                        new AccessibleObject[] {next, run, runs, field}, true);
                MethodHandle result = lookup.unreflectGetter(field)
                        .asType(MethodType.methodType(Object.class, Object.class));
                return new Seams(lookup.unreflect(next), lookup.unreflect(run),
                        lookup.unreflect(runs), result, null);
            } catch (ReflectiveOperationException | RuntimeException e) {
                return new Seams(null, null, null, null, member + " (" + e + ")");
            }
        }

        void require() {
            if (missing != null) {
                throw new IllegalStateException("ADK's " + missing + " is not reachable: this ADK "
                        + "release moved a member a compiled workflow reads; re-check the "
                        + "reflective seams in ADR 0014");
            }
        }

        String reserve(NodeExecutionState state, String name) {
            try {
                return (String) nextChildRunId.invoke(state, name);
            } catch (Throwable e) {
                throw rethrown(e);
            }
        }

        @SuppressWarnings("unchecked")
        Maybe<Object> runChild(Context parent, Node node, @Nullable Object input,
                               RunNodeConfig config, String runId) {
            try {
                return (Maybe<Object>) runChild.invoke(parent, node, input, config, runId);
            } catch (Throwable e) {
                throw rethrown(e);
            }
        }

        @SuppressWarnings("unchecked")
        Context child(NodeExecutionState parent, String name, String runId) {
            String key = name + "@" + runId;
            Object shared;
            try {
                shared = ((Map<String, ?>) childRuns.invoke(parent)).get(key);
                if (shared != null) {
                    Context child = ((SingleSubject<Context>) result.invoke(shared)).getValue();
                    if (child != null) {
                        return child;
                    }
                }
            } catch (Throwable e) {
                throw rethrown(e);
            }
            throw new IllegalStateException("ADK holds no finished run " + key + " under "
                    + parent.nodePath() + ": re-check the reflective seams in ADR 0014");
        }

        private static RuntimeException rethrown(Throwable e) {
            if (e instanceof RuntimeException runtime) {
                return runtime;
            }
            if (e instanceof Error error) {
                throw error;
            }
            return new IllegalStateException(e);
        }
    }
}
