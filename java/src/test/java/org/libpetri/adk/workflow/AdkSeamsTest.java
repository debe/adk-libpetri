package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.adk.agents.Context;
import com.google.adk.agents.RunConfig;
import com.google.adk.apps.App;
import com.google.adk.events.Event;
import com.google.adk.runner.Runner;
import com.google.adk.sessions.InMemorySessionService;
import com.google.adk.workflow.BaseNode;
import com.google.adk.workflow.DynamicNodeFailedException;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.NodeConfig;
import com.google.adk.workflow.NodeRunner;
import com.google.adk.workflow.Route;
import com.google.adk.workflow.RunNodeConfig;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import io.reactivex.rxjava3.core.Flowable;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Pins each ADK Java 2.0 behaviour {@link NetNodeBase} and the compiler rely
 * on, with a bare custom node and no net, so an ADK change fails here first
 * (ADR 0014; the Java side of the Python port's {@code test_adk_seams}).
 */
class AdkSeamsTest {

    private final ExecutorService foreign = Executors.newSingleThreadExecutor(
            r -> new Thread(r, "foreign-orchestrator"));

    @AfterEach
    void tearDown() {
        foreign.shutdownNow();
    }

    /** A node whose body is a lambda; {@code rerunOnResume} as given. */
    static final class Probe extends BaseNode {
        private final BiFunction<Context, Object, Flowable<?>> body;

        Probe(String name, boolean rerunOnResume, BiFunction<Context, Object, Flowable<?>> body) {
            super(name, "", rerunOnResume, false, NodeConfig.builder().build(), null, null, null);
            this.body = body;
        }

        @Override
        public Flowable<?> runNode(Context context, @Nullable Object nodeInput) {
            return body.apply(context, nodeInput);
        }
    }

    private static final Node CHILD = FunctionNodes.of("child", Content.class, String.class,
            (ctx, in) -> "child saw " + in.text());

    private static List<Event> run(Node root) {
        var runner = Runner.builder()
                .app(App.builder().name("app").rootNode(root).build())
                .sessionService(new InMemorySessionService())
                .build();
        var session = runner.sessionService()
                .createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        return runner.runAsync("u", session.id(),
                        Content.builder().role("user").parts(List.of(Part.fromText("hi"))).build(),
                        RunConfig.builder().build())
                .toList().timeout(10, TimeUnit.SECONDS).blockingGet();
    }

    @Test
    void a_child_run_with_useAsOutput_gives_the_caller_its_output_on_the_childs_event() {
        var events = run(new Probe("p", true, (ctx, in) -> ctx.runNode(CHILD, in,
                RunNodeConfig.builder().useAsOutput(true).build()).ignoreElement().toFlowable()));
        assertThat(events).hasSize(1);
        Event e = events.get(0);
        assertThat(e.nodeInfo().orElseThrow().path()).isEqualTo("p@1/child@1");
        assertThat(e.nodeInfo().orElseThrow().outputFor()).containsExactly("p@1/child@1", "p@1").inOrder();
        assertThat(e.output()).hasValue("child saw hi");
    }

    @Test
    void a_caller_that_does_not_rerun_on_resume_cannot_run_children() {
        var error = assertThrows(RuntimeException.class, () -> run(new Probe("p", false,
                (ctx, in) -> ctx.runNode(CHILD, in).toFlowable())));
        assertThat(error).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void children_inherit_the_author_set_before_they_start() {
        var events = run(new Probe("p", true, (ctx, in) -> {
            ctx.eventAuthor("wf");
            return ctx.runNode(CHILD, in).ignoreElement().toFlowable();
        }));
        assertThat(events.get(0).author()).isEqualTo("wf");
        var own = run(new Probe("p", true, (ctx, in) -> ctx.runNode(CHILD, in).ignoreElement().toFlowable()));
        assertThat(own.get(0).author()).isNotEqualTo("wf");
    }

    @Test
    void run_node_may_be_subscribed_from_a_foreign_thread_while_the_caller_is_open() {
        var events = run(new Probe("p", true, (ctx, in) -> Flowable.defer(() -> {
            var done = new CompletableFuture<Object>();
            foreign.execute(() -> ctx.runNode(CHILD, in).subscribe(done::complete,
                    done::completeExceptionally, () -> done.complete("empty")));
            return Flowable.fromCompletionStage(done).ignoreElements().toFlowable();
        })));
        assertThat(events.get(0).nodeInfo().orElseThrow().path()).isEqualTo("p@1/child@1");
    }

    @Test
    void run_node_after_the_caller_has_ended_is_cancelled() throws Exception {
        var caller = new CompletableFuture<Context>();
        run(new Probe("p", true, (ctx, in) -> {
            caller.complete(ctx);
            return Flowable.empty();
        }));
        // run(...) has returned, so the invocation, and the caller with it, has ended.
        var later = new CompletableFuture<Throwable>();
        caller.getNow(null).runNode(CHILD, null).subscribe(v -> later.complete(null),
                later::complete, () -> later.complete(null));
        assertThat(later.get(5, TimeUnit.SECONDS))
                .isInstanceOf(java.util.concurrent.CancellationException.class);
    }

    @Test
    void a_caller_delegates_its_output_once_per_run() {
        var second = new CompletableFuture<Throwable>();
        var useAsOutput = RunNodeConfig.builder().useAsOutput(true).build();
        assertThrows(RuntimeException.class, () -> run(new Probe("p", true, (ctx, in) -> Flowable.defer(() -> {
            ctx.runNode(CHILD, in, useAsOutput).blockingGet();
            try {
                return ctx.runNode(CHILD, in, useAsOutput).toFlowable();
            } catch (RuntimeException e) {
                second.complete(e);
                throw e;
            }
        }).doOnError(second::complete))));
        assertThat(second.getNow(null)).isInstanceOf(IllegalStateException.class);
        assertThat(second.getNow(null)).hasMessageThat().contains("already delegated its output");
    }

    /** A custom root node that is {@link AutoCloseable} and records a close. */
    static final class ClosableProbe extends BaseNode implements AutoCloseable {
        volatile boolean closed;

        ClosableProbe() {
            super("p", "", true, false, NodeConfig.builder().build(), null, null, null);
        }

        @Override
        public Flowable<?> runNode(Context context, @Nullable Object nodeInput) {
            return Flowable.empty();
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    /** {@code Runner.close()} closes agents and plugins only: a net node's runners are its caller's to close. */
    @Test
    void runner_close_does_not_close_a_custom_root_node() {
        var root = new ClosableProbe();
        var runner = Runner.builder()
                .app(App.builder().name("app").rootNode(root).build())
                .sessionService(new InMemorySessionService())
                .build();
        runner.close().blockingAwait();
        assertThat(root.closed).isFalse();
    }

    @Test
    void a_child_that_fails_fails_the_call_with_dynamic_node_failed() {
        var failing = FunctionNodes.of("child", Content.class, String.class, (ctx, in) -> {
            throw new IllegalArgumentException("bad input");
        });
        var seen = new CompletableFuture<Throwable>();
        assertThrows(RuntimeException.class, () -> run(new Probe("p", true,
                (ctx, in) -> ctx.runNode(failing, in).doOnError(seen::complete).toFlowable())));
        assertThat(seen.getNow(null)).isInstanceOf(DynamicNodeFailedException.class);
        var failed = (DynamicNodeFailedException) seen.getNow(null);
        assertThat(failed.error()).hasMessageThat().isEqualTo("bad input");
        assertThat(failed.errorNodePath()).isEqualTo("p@1/child@1");
    }

    @Test
    void a_child_asking_for_input_fails_the_call_with_the_wait_signal() {
        var asking = FunctionNodes.of("child", Content.class, String.class,
                (ctx, in) -> FunctionNodes.requestInput("q1", "name?", null, null));
        var seen = new CompletableFuture<Throwable>();
        run(new Probe("p", true, (ctx, in) -> ctx.runNode(asking, in)
                .doOnError(seen::complete).onErrorComplete().toFlowable()));
        assertThat(NodeRunner.isWaitSignal(seen.getNow(null))).isTrue();
    }

    @Test
    void a_digits_only_run_id_is_refused() {
        assertThrows(IllegalArgumentException.class, () -> RunNodeConfig.builder().runId("1").build());
    }

    // -- reflective seams (ChildRuns, ADR 0014) ---------------------------------

    @Test
    void the_reflective_members_a_compiled_workflow_reads_resolve() {
        ChildRuns.check();
    }

    @Test
    void a_child_run_reports_its_output_run_id_branch_and_routes() {
        var routing = FunctionNodes.of("child", Content.class, String.class, (ctx, in) -> {
            ctx.routes(List.of(new Route.Tag("left"), new Route.Tag("right")));
            return "routed " + in.text();
        });
        var results = new java.util.concurrent.CopyOnWriteArrayList<ChildRuns.Result>();
        var sub = RunNodeConfig.builder().useSubBranch(true).build();
        var events = run(new Probe("p", true, (ctx, in) -> ChildRuns.run(ctx, routing, in, sub)
                .doOnSuccess(results::add)
                .flatMap(first -> ChildRuns.run(ctx, routing, in,
                        RunNodeConfig.builder().overrideBranch("lane").build()))
                .doOnSuccess(results::add)
                .ignoreElement().toFlowable()));
        assertThat(results).hasSize(2);
        var first = results.get(0);
        assertThat(first.output()).isEqualTo("routed hi");
        assertThat(first.runId()).isEqualTo("1");
        assertThat(first.branch()).isEqualTo("child@1");
        assertThat(first.routes()).hasValue(List.of(new Route.Tag("left"), new Route.Tag("right")));
        var second = results.get(1);
        assertThat(second.runId()).isEqualTo("2");
        assertThat(second.branch()).isEqualTo("lane");
        // The same events as Context.runNode: the child's output, then its route event.
        assertThat(events.stream().map(e -> e.nodeInfo().orElseThrow().path()).distinct().toList())
                .containsExactly("p@1/child@1", "p@1/child@2").inOrder();
        assertThat(events.stream().flatMap(e -> e.actions().route().stream()).toList())
                .containsExactly(List.of(new Route.Tag("left"), new Route.Tag("right")),
                        List.of(new Route.Tag("left"), new Route.Tag("right")));
    }

    @Test
    void a_child_with_no_output_and_no_route_reports_neither() {
        var silent = FunctionNodes.of("child", Content.class, String.class, (ctx, in) -> null);
        var result = new CompletableFuture<ChildRuns.Result>();
        run(new Probe("p", true, (ctx, in) -> ChildRuns.run(ctx, silent, in, RunNodeConfig.builder().build())
                .doOnSuccess(result::complete).ignoreElement().toFlowable()));
        var r = result.getNow(null);
        assertThat(r.output()).isNull();
        assertThat(r.routes()).isEmpty();
        assertThat(r.branch()).isNull();
    }

    /**
     * The fifth seam: a reclaiming child clears the output an earlier
     * {@code useAsOutput} child gave the caller, so it delegates again, also
     * after one that ended with no output; a plain claim after them is
     * refused. The output kept after a child with none is pinned end to end
     * by {@code PetriWorkflowRouteParityTest}.
     */
    @Test
    void a_reclaiming_child_run_delegates_again_and_a_plain_claim_is_refused() {
        var useAsOutput = RunNodeConfig.builder().useAsOutput(true).build();
        var silent = FunctionNodes.of("silent", Content.class, String.class, (ctx, in) -> null);
        var plain = new CompletableFuture<Throwable>();
        var events = run(new Probe("p", true, (ctx, in) -> ChildRuns.run(ctx, CHILD, in, useAsOutput, true)
                .flatMap(r -> ChildRuns.run(ctx, CHILD, in, useAsOutput, true))
                .flatMap(r -> ChildRuns.run(ctx, silent, in, useAsOutput, true))
                .flatMap(r -> ChildRuns.run(ctx, CHILD, in, useAsOutput, false))
                .doOnError(plain::complete)
                .onErrorReturnItem(new ChildRuns.Result(null, "", null, java.util.Optional.empty()))
                .ignoreElement().toFlowable()));
        assertThat(events.stream().filter(e -> e.output().isPresent())
                .map(e -> List.copyOf(e.nodeInfo().orElseThrow().outputFor())).toList())
                .containsExactly(List.of("p@1/child@1", "p@1"), List.of("p@1/child@2", "p@1")).inOrder();
        assertThat(plain.getNow(null)).isInstanceOf(IllegalStateException.class);
        assertThat(plain.getNow(null)).hasMessageThat().contains("already delegated its output");
    }

    /**
     * The edge and route members the compiler reads, and the graph checks it
     * leans on: no routed edge from START, a second edge on a pair only with
     * disjoint routes, DEFAULT alone on its edge.
     */
    @Test
    void edges_routes_and_the_graph_checks_the_compiler_relies_on() {
        Node a = FunctionNodes.of("a", Object.class, String.class, (ctx, in) -> "a");
        Node b = FunctionNodes.of("b", Object.class, String.class, (ctx, in) -> "b");
        var start = com.google.adk.workflow.Start.INSTANCE;
        assertThat(new com.google.adk.workflow.Edge(a, b).isUnconditional()).isTrue();
        var routed = new com.google.adk.workflow.Edge(a, b, new Route.Tag("x"));
        assertThat(routed.isUnconditional()).isFalse();
        assertThat(routed.routes()).containsExactly(new Route.Tag("x"));
        assertThat(new Route.Num(3)).isEqualTo(new Route.Num(3));
        assertThat(new Route.Num(3)).isNotEqualTo(new Route.Tag("3"));
        assertThat(new Route.Flag(true)).isEqualTo(new Route.Flag(true));
        // A tag cannot stand for DEFAULT: only Route.Default.INSTANCE is the default route.
        assertThrows(IllegalArgumentException.class, () -> new Route.Tag("__DEFAULT__"));
        java.util.function.Function<List<com.google.adk.workflow.Edge>, Throwable> build = edges -> {
            try {
                com.google.adk.workflow.Workflow.builder().name("wf").edges(edges).build();
                return null;
            } catch (RuntimeException e) {
                return e;
            }
        };
        assertThat(build.apply(List.of(new com.google.adk.workflow.Edge(start, a, new Route.Tag("x")))))
                .isNotNull();
        assertThat(build.apply(List.of(new com.google.adk.workflow.Edge(start, a),
                new com.google.adk.workflow.Edge(a, b), new com.google.adk.workflow.Edge(a, b)))).isNotNull();
        assertThat(build.apply(List.of(new com.google.adk.workflow.Edge(start, a),
                new com.google.adk.workflow.Edge(a, b, new Route.Tag("x")),
                new com.google.adk.workflow.Edge(a, b, new Route.Tag("x"))))).isNotNull();
        assertThat(build.apply(List.of(new com.google.adk.workflow.Edge(start, a),
                new com.google.adk.workflow.Edge(a, b, new Route.Tag("x")),
                new com.google.adk.workflow.Edge(a, b, new Route.Tag("y"))))).isNull();
        assertThat(build.apply(List.of(new com.google.adk.workflow.Edge(start, a),
                new com.google.adk.workflow.Edge(a, b, com.google.common.collect.ImmutableList.of(
                        Route.Default.INSTANCE, new Route.Tag("x")))))).isNotNull();
    }

    @Test
    void a_child_run_that_fails_fails_like_run_node() {
        var failing = FunctionNodes.of("child", Content.class, String.class, (ctx, in) -> {
            throw new IllegalArgumentException("bad input");
        });
        var seen = new CompletableFuture<Throwable>();
        assertThrows(RuntimeException.class, () -> run(new Probe("p", true,
                (ctx, in) -> ChildRuns.run(ctx, failing, in, RunNodeConfig.builder().build())
                        .doOnError(seen::complete).toFlowable())));
        assertThat(seen.getNow(null)).isInstanceOf(DynamicNodeFailedException.class);
    }
}
