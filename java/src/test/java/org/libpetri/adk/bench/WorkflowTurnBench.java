package org.libpetri.adk.bench;

import com.google.adk.agents.RunConfig;
import com.google.adk.apps.App;
import com.google.adk.runner.Runner;
import com.google.adk.sessions.InMemorySessionService;
import com.google.adk.sessions.Session;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.libpetri.adk.runner.SessionKey;
import org.libpetri.adk.workflow.PetriWorkflow;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Turn cost of a {@link Workflow} run natively by ADK's scheduler, against
 * the same workflow compiled into a net and run as a {@link PetriWorkflow}
 * (ADR 0014), for two shapes: {@code linear} (two function nodes in a chain)
 * and {@code diamond} (START fans out to two function nodes, a
 * {@code JoinNode} joins them, a function node reads the join). Both are
 * the root node of an {@code App} under the stock {@code Runner}.
 *
 * <p>Hand-run, not part of CI:
 *
 * <pre>
 * ./mvnw -q test-compile dependency:build-classpath -Dmdep.outputFile=target/cp.txt
 * java -cp target/test-classes:target/classes:$(cat target/cp.txt) \
 *     org.openjdk.jmh.Main WorkflowTurnBench -prof gc -rf json -rff target/bench-workflow.json
 * </pre>
 *
 * <p>Each operation opens a session, runs {@code turns} turns, then closes the
 * session's net (compiled only) and deletes the ADK session.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(2)
public class WorkflowTurnBench {

    @Param({"native", "compiled"})
    public String runtime;

    @Param({"1", "10"})
    public int turns;

    @Param({"linear", "diamond"})
    public String shape;

    private ExecutorService executor;
    private PetriWorkflow petri;
    private Runner runner;
    private final AtomicLong sessions = new AtomicLong();

    @Setup(Level.Trial)
    public void setUp() {
        FunctionNode<Content, String> greet = FunctionNodes.of("greet", Content.class, String.class,
                (ctx, in) -> "hello " + in.text());
        FunctionNode<String, String> shout = FunctionNodes.of("shout", String.class, String.class,
                (ctx, in) -> in.toUpperCase(Locale.ROOT));
        Workflow workflow = shape.equals("linear")
                ? Workflow.builder().name("wf")
                        .edges(new Edge(Start.INSTANCE, greet), new Edge(greet, shout))
                        .build()
                : diamond();
        Node root = workflow;
        if (runtime.equals("compiled")) {
            executor = Executors.newVirtualThreadPerTaskExecutor();
            petri = PetriWorkflow.builder(workflow).orchestratorExecutor(executor).build();
            root = petri;
        }
        runner = Runner.builder()
                .app(App.builder().name("app").rootNode(root).build())
                .sessionService(new InMemorySessionService())
                .build();
    }

    private static Workflow diamond() {
        FunctionNode<Content, String> a = FunctionNodes.of("a", Content.class, String.class,
                (ctx, in) -> "a " + in.text());
        FunctionNode<Content, String> b = FunctionNodes.of("b", Content.class, String.class,
                (ctx, in) -> "b " + in.text());
        var join = com.google.adk.workflow.JoinNode.create("j");
        FunctionNode<Map<String, Object>, String> last = FunctionNodes.of("t",
                new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {}, String.class,
                (ctx, in) -> in.get("a") + " " + in.get("b"));
        return Workflow.builder().name("wf")
                .edges(new Edge(Start.INSTANCE, a), new Edge(Start.INSTANCE, b), new Edge(a, join),
                        new Edge(b, join), new Edge(join, last))
                .build();
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        if (petri != null) {
            petri.close();
            executor.shutdown();
        }
    }

    /** Session start, {@code turns} turns, session end. */
    @Benchmark
    public int session() {
        Session session = runner.sessionService()
                .createSession("app", "u", (Map<String, Object>) null, "s" + sessions.incrementAndGet())
                .blockingGet();
        int events = 0;
        for (int i = 0; i < turns; i++) {
            events += runner.runAsync("u", session.id(),
                            Content.builder().role("user").parts(List.of(Part.fromText("hi " + i))).build(),
                            RunConfig.builder().build())
                    .toList().blockingGet().size();
        }
        if (petri != null) {
            petri.close(new SessionKey("app", "u", session.id()));
        }
        runner.sessionService().deleteSession("app", "u", session.id()).blockingAwait();
        return events;
    }
}
