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
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.NodeExecutionState;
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
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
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
        NodeAttempts.check();
    }

    /**
     * A workflow without retries does not depend on the retry seams: with
     * ADK's {@code RetryConfig.shouldRetry} renamed (in a copy of ADK's and
     * this package's classes in a class loader of their own), it compiles,
     * and one whose node retries fails to compile naming the member.
     */
    @Test
    void a_workflow_without_retries_compiles_when_a_retry_seam_moved() throws Exception {
        try (var moved = new MovedSeam("com.google.adk.workflow.RetryConfig", "shouldRetry", "shouldRetrX")) {
            assertThat(moved.compile(false)).isNull();
            assertThat(moved.compile(true)).contains("RetryConfig.shouldRetry(Exception, int)");
        }
    }

    /** A moved child-run seam fails every compile, naming the member. */
    @Test
    void a_moved_child_run_seam_fails_the_compile_naming_it() throws Exception {
        try (var moved = new MovedSeam("com.google.adk.workflow.NodeExecutionState",
                "isDelegatedToANode", "isDelegatedToANodX")) {
            assertThat(moved.compile(false)).contains("ADK's NodeExecutionState.isDelegatedToANode() (");
        }
    }

    /** Builds a one-node workflow, its node retried or not, and compiles it: null, or what it threw. */
    static final class Compiles {
        private Compiles() {}

        static @Nullable String compile(boolean retried) {
            var config = NodeConfig.builder();
            if (retried) {
                config.retryConfig(com.google.adk.workflow.RetryConfig.builder().maxAttempts(2).build());
            }
            var a = FunctionNodes.builder(Content.class, String.class).name("a").config(config.build())
                    .body((ctx, in) -> "a").build();
            try {
                WorkflowCompiler.compile(com.google.adk.workflow.Workflow.builder().name("wf")
                        .edges(new com.google.adk.workflow.Edge(com.google.adk.workflow.Start.INSTANCE, a))
                        .build());
                return null;
            } catch (IllegalStateException e) {
                return e.getMessage();
            }
        }
    }

    /**
     * Loads ADK's and this package's classes itself, with the member
     * {@code from} of ADK's class {@code owner} renamed to {@code to}: a
     * release that moved it. Everything else comes from the test's class
     * loader.
     */
    private static final class MovedSeam extends ClassLoader implements AutoCloseable {
        private final String owner;
        private final String from;
        private final String to;

        MovedSeam(String owner, String from, String to) {
            super(AdkSeamsTest.class.getClassLoader());
            this.owner = owner;
            this.from = from;
            this.to = to;
        }

        /** {@link Compiles#compile} on this loader's classes. */
        @Nullable String compile(boolean retried) throws ReflectiveOperationException {
            var compile = loadClass(Compiles.class.getName()).getDeclaredMethod("compile", boolean.class);
            compile.setAccessible(true);
            return (String) compile.invoke(null, retried);
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (!name.startsWith("com.google.adk.") && !name.startsWith("org.libpetri.adk.")) {
                return super.loadClass(name, resolve);
            }
            synchronized (getClassLoadingLock(name)) {
                Class<?> loaded = findLoadedClass(name);
                if (loaded == null) {
                    loaded = define(name);
                }
                if (resolve) {
                    resolveClass(loaded);
                }
                return loaded;
            }
        }

        private Class<?> define(String name) throws ClassNotFoundException {
            try (var in = getParent().getResourceAsStream(name.replace('.', '/') + ".class")) {
                if (in == null) {
                    throw new ClassNotFoundException(name);
                }
                byte[] bytes = in.readAllBytes();
                if (name.equals(owner)) {
                    bytes = renamed(bytes, from, to);
                }
                return defineClass(name, bytes, 0, bytes.length);
            } catch (java.io.IOException e) {
                throw new ClassNotFoundException(name, e);
            }
        }

        /** {@code bytes} with each {@code from} replaced by {@code to}, of the same length. */
        private static byte[] renamed(byte[] bytes, String from, String to) {
            byte[] a = from.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            byte[] b = to.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            int found = 0;
            for (int i = 0; i + a.length <= bytes.length; i++) {
                if (java.util.Arrays.equals(bytes, i, i + a.length, a, 0, a.length)) {
                    System.arraycopy(b, 0, bytes, i, b.length);
                    found++;
                }
            }
            assertThat(found).isGreaterThan(0);
            return bytes;
        }

        @Override
        public void close() {
            // Nothing to release: the classes go with the loader.
        }
    }

    /**
     * A release that changed a seam's return type or a field's type has moved
     * it, as a renamed one has, for both classes' members.
     */
    @Test
    void a_seam_whose_type_changed_counts_as_moved() throws Exception {
        var state = NodeExecutionState.class;
        assertThat(new AdkMembers().method("outputEmitted()", state, "outputEmitted", boolean.class)
                .getName()).isEqualTo("outputEmitted");
        var r = new AdkMembers();
        var moved = assertThrows(NoSuchMethodException.class,
                () -> r.method("NodeExecutionState.outputEmitted()", state, "outputEmitted", int.class));
        assertThat(moved).hasMessageThat().contains("NodeExecutionState.outputEmitted() returns boolean, not int");
        assertThat(r.at()).isEqualTo("NodeExecutionState.outputEmitted()");
        assertThrows(NoSuchMethodException.class, () -> new AdkMembers().method("delayFor",
                com.google.adk.workflow.RetryConfig.class, "delayFor", long.class, int.class,
                java.util.Random.class));
        var retyped = assertThrows(NoSuchFieldException.class, () -> new AdkMembers().field("FunctionNode.body",
                FunctionNode.class, "body", java.util.function.BiFunction.class));
        assertThat(retyped).hasMessageThat().contains("FunctionNode.body is a com.google.adk.workflow.NodeBody");
    }

    /**
     * A reflective write that fails inside an attempt's body fails the
     * attempt with a {@code WorkflowConfigurationException} naming the
     * member, which ADK's {@code shouldRetry} never retries: the net does not
     * wait out the backoffs of a failure that comes back every time. Attempt
     * 2 runs for real after attempt 1, under one run id, so its body writes
     * both the attempt count and the carry of attempt 1's child runs, here
     * through writes the JDK refuses, one at a time (handed to this attempt
     * only). Beside them, an attempt 2 on ADK's own writes counts 2 and is
     * retried.
     */
    @Test
    void a_write_refused_inside_an_attempt_names_the_seam_and_is_not_retried() {
        var counted = new java.util.concurrent.atomic.AtomicInteger();
        var parent = FunctionNodes.builder(Content.class, String.class).name("a")
                .config(NodeConfig.builder().retryConfig(com.google.adk.workflow.RetryConfig.builder()
                        .maxAttempts(3).build()).build())
                .body((ctx, in) -> {
                    counted.set(ctx.attemptCount());
                    throw new IllegalStateException("flaky");
                }).build();
        var count = new Refusing(true);
        var carry = new Refusing(false);
        for (var writes : List.of(count, carry)) {
            counted.set(0);
            DynamicNodeFailedException refused = secondAttempt(parent, writes);
            assertThat(counted.get()).isEqualTo(1);  // attempt 1 ran; attempt 2's body did not
            assertThat(refused.error()).isInstanceOf(com.google.adk.workflow.WorkflowConfigurationException.class);
            assertThat(refused.error()).hasMessageThat().contains("ADK's " + writes.member() + " could not be written");
            assertThat(refused.error()).hasCauseThat().isInstanceOf(IllegalAccessException.class);
            assertThat(NodeAttempts.retries(parent, refused, refused.errorNodePath(), 2)).isFalse();
        }
        assertThat(count.carried).isFalse();
        assertThat(carry.counted).isTrue();  // the count goes first, then the carry

        DynamicNodeFailedException flaky = secondAttempt(parent, null);
        assertThat(counted.get()).isEqualTo(2);
        assertThat(flaky.error()).hasMessageThat().isEqualTo("flaky");
        assertThat(NodeAttempts.retries(parent, flaky, flaky.errorNodePath(), 2)).isTrue();
    }

    /** Writes the JDK refuses: the attempt count, or else the carry of child runs. */
    private static final class Refusing implements NodeAttempts.Writes {
        private final boolean count;
        volatile boolean counted;
        volatile boolean carried;

        Refusing(boolean count) {
            this.count = count;
        }

        String member() {
            return count ? "NodeExecutionState.attemptCount"
                    : "NodeExecutionState.childRunCounts and NodeExecutionState.childRuns";
        }

        @Override
        public void count(NodeExecutionState state, int attempt) throws IllegalAccessException {
            counted = true;
            if (count) {
                throw new IllegalAccessException("final field");
            }
        }

        @Override
        public void carry(NodeExecutionState state, NodeExecutionState earlier) throws IllegalAccessException {
            carried = true;
            throw new IllegalAccessException("final field");
        }
    }

    /**
     * Runs attempts 1 and 2 of {@code node} under one run id as children of
     * a probe, attempt 2 through {@code writes} (ADK's own when null), and
     * returns how attempt 2 failed.
     */
    private DynamicNodeFailedException secondAttempt(FunctionNode<Content, String> node,
                                                     @Nullable NodeAttempts.Writes writes) {
        var failed = new AtomicReference<DynamicNodeFailedException>();
        run(new Probe("p", true, (ctx, in) -> Flowable.defer(() -> {
            String runId = ChildRuns.reserve(ctx, "a");
            var runs = new TurnRuns();
            var config = RunNodeConfig.builder().build();
            assertThrows(DynamicNodeFailedException.class, () -> ChildRuns.run(ctx,
                    NodeAttempts.attempt(node, 1, runs), in, config, runId, null).blockingGet());
            var second = writes == null ? NodeAttempts.attempt(node, 2, runs)
                    : NodeAttempts.attempt(node, 2, runs, writes);
            try {
                ChildRuns.run(ctx, second, in, config, runId, null).blockingGet();
            } catch (DynamicNodeFailedException e) {
                assertThat(e.errorNodePath()).isEqualTo(ChildRuns.path(ctx, "a", runId));
                failed.set(e);
            }
            return Flowable.empty();
        })));
        return Objects.requireNonNull(failed.get(), "attempt 2 did not fail");
    }

    /**
     * The compiled backoffs are the waits of ADK's own runner, which asks
     * {@code delayFor(attempt - 1)} before attempt {@code attempt}: a native
     * retried node on a virtual scheduler, with a backoff factor of 3 so the
     * index shows, starts each attempt exactly
     * {@link NodeAttempts#backoffs} after the one before failed.
     */
    @Test
    void the_compiled_backoffs_are_the_waits_of_adks_own_runner() {
        var clock = new io.reactivex.rxjava3.schedulers.TestScheduler();
        var starts = new java.util.concurrent.CopyOnWriteArrayList<Long>();
        var node = FunctionNodes.builder(Content.class, String.class).name("a")
                .config(NodeConfig.builder().retryConfig(com.google.adk.workflow.RetryConfig.builder()
                        .maxAttempts(3).initialDelay(java.time.Duration.ofMillis(100)).backoffFactor(3)
                        .maxDelay(java.time.Duration.ofSeconds(10)).jitter(0).build()).build())
                .body((ctx, in) -> {
                    starts.add(clock.now(TimeUnit.MILLISECONDS));
                    if (starts.size() < 3) {
                        throw new IllegalStateException("a fails");
                    }
                    return "a";
                }).build();
        var runner = Runner.builder()
                .app(App.builder().name("app").rootNode(com.google.adk.workflow.Workflow.builder().name("wf")
                        .edges(new com.google.adk.workflow.Edge(com.google.adk.workflow.Start.INSTANCE, node))
                        .build()).build())
                .sessionService(new InMemorySessionService())
                .scheduler(clock)
                .build();
        runner.sessionService().createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        var turn = runner.runAsync("u", "s", Content.builder().role("user").parts(List.of(Part.fromText("hi")))
                .build(), RunConfig.builder().build()).test();
        for (int ms = 0; ms < 1000 && starts.size() < 3; ms++) {
            clock.triggerActions();
            clock.advanceTimeBy(1, TimeUnit.MILLISECONDS);
        }
        clock.triggerActions();
        turn.awaitDone(5, TimeUnit.SECONDS).assertComplete();
        assertThat(List.of(java.time.Duration.ofMillis(starts.get(1) - starts.get(0)),
                java.time.Duration.ofMillis(starts.get(2) - starts.get(1))))
                .containsExactlyElementsIn(NodeAttempts.backoffs(node)).inOrder();
        assertThat(NodeAttempts.backoffs(node)).containsExactly(
                java.time.Duration.ofMillis(100), java.time.Duration.ofMillis(300)).inOrder();
    }

    /**
     * {@code node} run as a child of {@code parent} under the next run id,
     * claiming as {@code Context.runNode} does (no output lock).
     */
    private static io.reactivex.rxjava3.core.Single<ChildRuns.Result> runChild(Context parent, Node node,
            @Nullable Object input, RunNodeConfig config) {
        return io.reactivex.rxjava3.core.Single.defer(() ->
                ChildRuns.run(parent, node, input, config, ChildRuns.reserve(parent, node.name()), null));
    }

    @Test
    void a_child_run_reports_its_output_run_id_branch_and_routes() {
        var routing = FunctionNodes.of("child", Content.class, String.class, (ctx, in) -> {
            ctx.routes(List.of(new Route.Tag("left"), new Route.Tag("right")));
            return "routed " + in.text();
        });
        var results = new java.util.concurrent.CopyOnWriteArrayList<ChildRuns.Result>();
        var sub = RunNodeConfig.builder().useSubBranch(true).build();
        var events = run(new Probe("p", true, (ctx, in) -> runChild(ctx, routing, in, sub)
                .doOnSuccess(results::add)
                .flatMap(first -> runChild(ctx, routing, in,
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
        run(new Probe("p", true, (ctx, in) -> runChild(ctx, silent, in, RunNodeConfig.builder().build())
                .doOnSuccess(result::complete).ignoreElement().toFlowable()));
        var r = result.getNow(null);
        assertThat(r.output()).isNull();
        assertThat(r.routes()).isEmpty();
        assertThat(r.branch()).isNull();
    }

    /**
     * The output seams: a child run with an output lock clears the output an
     * earlier {@code useAsOutput} child gave the caller and claims it again,
     * also after one that ended with no output; a run without the lock claims
     * as {@code Context.runNode} does and is refused after them. Each output
     * event carries the output for the caller too, as natively.
     */
    @Test
    void a_child_run_with_the_output_lock_claims_again_and_a_plain_claim_is_refused() {
        var useAsOutput = RunNodeConfig.builder().useAsOutput(true).build();
        var silent = FunctionNodes.of("silent", Content.class, String.class, (ctx, in) -> null);
        var lock = new Object();
        var plain = new CompletableFuture<Throwable>();
        var carried = new java.util.concurrent.CopyOnWriteArrayList<Boolean>();
        var events = run(new Probe("p", true, (ctx, in) -> ChildRuns.run(ctx, CHILD, in, useAsOutput,
                        ChildRuns.reserve(ctx, "child"), lock)
                .doOnSuccess(r -> carried.add(r.carried()))
                .flatMap(r -> ChildRuns.run(ctx, CHILD, in, useAsOutput, ChildRuns.reserve(ctx, "child"), lock))
                .doOnSuccess(r -> carried.add(r.carried()))
                .flatMap(r -> ChildRuns.run(ctx, silent, in, useAsOutput, ChildRuns.reserve(ctx, "silent"), lock))
                .doOnSuccess(r -> carried.add(r.carried()))
                .flatMap(r -> runChild(ctx, CHILD, in, useAsOutput))
                .doOnError(plain::complete)
                .onErrorReturnItem(new ChildRuns.Result(null, "", null, java.util.Optional.empty(), false))
                .ignoreElement().toFlowable()));
        assertThat(events.stream().filter(e -> e.output().isPresent())
                .map(e -> List.copyOf(e.nodeInfo().orElseThrow().outputFor())).toList())
                .containsExactly(List.of("p@1/child@1", "p@1"), List.of("p@1/child@2", "p@1")).inOrder();
        assertThat(carried).containsExactly(true, true, false).inOrder();
        assertThat(plain.getNow(null)).isInstanceOf(IllegalStateException.class);
        assertThat(plain.getNow(null)).hasMessageThat().contains("already delegated its output");
    }

    /**
     * The retry seams ({@link NodeAttempts}): a node's attempts run one child
     * run at a time, under one run id, give the same events as ADK's own
     * retry loop. Each attempt counts up in {@code ctx.attemptCount()}, and a
     * body's own children take the next run ids, as the attempts of ADK's
     * loop share them. ADK reruns a failed run id; its policy's
     * {@code shouldRetry} decides. (A compiled workflow refuses a node that
     * reruns on resume, which {@code ctx.runNode} requires, so only this test
     * reaches the children's run ids.)
     */
    @Test
    void attempts_run_one_at_a_time_give_the_events_of_adks_own_retry_loop() {
        var nativeEvents = run(new Probe("p", true, (ctx, in) -> ctx.runNode(retriedParent(), in)
                .ignoreElement().toFlowable()));
        var attempts = new java.util.concurrent.CopyOnWriteArrayList<Integer>();
        var oneAtATime = run(new Probe("p", true, (ctx, in) -> Flowable.defer(() -> {
            var parent = retriedParent();
            var runs = new TurnRuns();
            String runId = ChildRuns.reserve(ctx, parent.name());
            for (int attempt = 1; ; attempt++) {
                attempts.add(attempt);
                try {
                    ChildRuns.run(ctx, NodeAttempts.attempt(parent, attempt, runs), in,
                            RunNodeConfig.builder().build(), runId, null).blockingGet();
                    return Flowable.empty();
                } catch (DynamicNodeFailedException e) {
                    if (!NodeAttempts.retries(parent, e, ChildRuns.path(ctx, parent.name(), runId), attempt)) {
                        throw e;
                    }
                }
            }
        })));
        java.util.function.Function<List<Event>, List<String>> shape = events -> events.stream()
                .map(e -> e.nodeInfo().orElseThrow().path() + " " + e.output().orElse(null) + " "
                        + e.errorCode().map(Object::toString).orElse(null))
                .toList();
        assertThat(shape.apply(oneAtATime)).containsExactlyElementsIn(shape.apply(nativeEvents)).inOrder();
        assertThat(shape.apply(nativeEvents)).containsExactly(
                "p@1/a@1/child@1 child saw hi null", "p@1/a@1 null IllegalStateException",
                "p@1/a@1/child@2 child saw hi null", "p@1/a@1 a attempt 2 null").inOrder();
        assertThat(attempts).containsExactly(1, 2).inOrder();
    }

    /**
     * Only a node's own failure is its retry: a child's failure that its
     * body passes on carries the child's path, and ADK does not retry it
     * (its {@code childFailed}), nor does the net.
     */
    @Test
    void a_childs_failure_passed_on_is_not_the_nodes_own() {
        var failingChild = FunctionNodes.of("child", Content.class, String.class, (ctx, in) -> {
            throw new IllegalStateException("child fails");
        });
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var parent = FunctionNodes.builder(Content.class, String.class).name("a").rerunOnResume(true)
                .config(NodeConfig.builder().retryConfig(com.google.adk.workflow.RetryConfig.builder()
                        .maxAttempts(3).initialDelay(java.time.Duration.ofMillis(10)).jitter(0).build()).build())
                .body((ctx, in) -> {
                    calls.incrementAndGet();
                    return String.valueOf(ctx.runNode(failingChild, in).blockingGet());
                }).build();
        var seen = new CompletableFuture<Boolean>();
        run(new Probe("p", true, (ctx, in) -> Flowable.defer(() -> {
            String runId = ChildRuns.reserve(ctx, "a");
            try {
                ChildRuns.run(ctx, NodeAttempts.attempt(parent, 1, new TurnRuns()), in,
                        RunNodeConfig.builder().build(), runId, null).blockingGet();
            } catch (DynamicNodeFailedException e) {
                assertThat(e.errorNodePath()).isEqualTo("p@1/a@1/child@1");
                seen.complete(NodeAttempts.retries(parent, e, ChildRuns.path(ctx, "a", runId), 1));
            }
            return Flowable.empty();
        })));
        assertThat(seen.getNow(null)).isFalse();
        calls.set(0);
        run(new Probe("p", true, (ctx, in) -> ctx.runNode(parent, in).onErrorComplete().ignoreElement()
                .toFlowable()));
        assertThat(calls.get()).isEqualTo(1);
    }

    /** A node that runs CHILD, fails its first attempt, and retries once more. */
    private static FunctionNode<Content, String> retriedParent() {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        return FunctionNodes.builder(Content.class, String.class).name("a").rerunOnResume(true)
                .config(NodeConfig.builder().retryConfig(com.google.adk.workflow.RetryConfig.builder()
                        .maxAttempts(3).initialDelay(java.time.Duration.ofMillis(10)).jitter(0).build()).build())
                .body((ctx, in) -> {
                    ctx.runNode(CHILD, in).blockingGet();
                    if (calls.getAndIncrement() == 0) {
                        throw new IllegalStateException("a fails");
                    }
                    return "a attempt " + ctx.attemptCount();
                }).build();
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
                (ctx, in) -> runChild(ctx, failing, in, RunNodeConfig.builder().build())
                        .doOnError(seen::complete).toFlowable())));
        assertThat(seen.getNow(null)).isInstanceOf(DynamicNodeFailedException.class);
    }
}
