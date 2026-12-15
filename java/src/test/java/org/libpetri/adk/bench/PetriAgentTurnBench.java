package org.libpetri.adk.bench;

import com.google.adk.agents.RunConfig;
import com.google.adk.models.BaseLlm;
import com.google.adk.models.BaseLlmConnection;
import com.google.adk.models.LlmRequest;
import com.google.adk.models.LlmResponse;
import com.google.adk.runner.InMemoryRunner;
import com.google.adk.sessions.Session;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import io.reactivex.rxjava3.core.Flowable;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.runner.PetriAgent;
import org.libpetri.adk.runner.PetriRunner;
import org.libpetri.adk.runner.SessionExecutorRegistry;
import org.libpetri.adk.runner.SessionKey;
import org.libpetri.adk.subnet.LlmAgentSubnet;
import org.libpetri.core.PetriNet;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Turn cost of a {@link PetriAgent} driven by ADK's stock {@code InMemoryRunner},
 * with a constant fake LLM, so the numbers are ADK's runner path plus the net.
 *
 * <p>Hand-run, not part of CI. Used to compare ADK versions (the ADK 2.0 bump,
 * ADR 0013) on the same machine. {@code PetriAgent} itself calls ADK 2.0 API,
 * so the 1.15 baseline runs from the last 1.15 revision, in a worktree with
 * this class and the JMH bits of {@code pom.xml} copied in:
 *
 * <pre>
 * # this revision, ADK 2.0.0
 * ./mvnw -q test-compile dependency:build-classpath -Dmdep.outputFile=target/cp.txt
 * java -cp target/test-classes:target/classes:$(cat target/cp.txt) \
 *     org.openjdk.jmh.Main PetriAgentTurnBench -prof gc -rf json -rff target/bench-2.0.json
 * # the baseline: git worktree add ../wt-1.15 aa26437, copy the bench and the
 * # pom's jmh property, dependency, annotation processor and surefire excludes
 * cd ../wt-1.15/java
 * ./mvnw -q test-compile dependency:build-classpath -Dmdep.outputFile=target/cp.txt
 * java -cp target/test-classes:target/classes:$(cat target/cp.txt) \
 *     org.openjdk.jmh.Main PetriAgentTurnBench -prof gc -rf json -rff target/bench-1.15.json
 * </pre>
 *
 * <p>Each measured operation opens a fresh session, runs {@code turns} turns in
 * it, closes the session's runner and deletes the ADK session, so neither the
 * in-net conversation nor the session store grows across operations.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(2)
public class PetriAgentTurnBench {

    private ExecutorService executor;
    private SessionExecutorRegistry registry;
    private InMemoryRunner adkRunner;
    private final AtomicLong sessions = new AtomicLong();

    @Setup(Level.Trial)
    public void setUp() {
        executor = Executors.newVirtualThreadPerTaskExecutor();
        registry = SessionExecutorRegistry.strongOwned();
        BaseLlm llm = new BaseLlm("constant") {
            @Override
            public Flowable<LlmResponse> generateContent(LlmRequest request, boolean stream) {
                return Flowable.just(LlmResponse.builder()
                        .content(Content.builder().role("model")
                                .parts(List.of(Part.fromText("ok"))).build())
                        .build());
            }

            @Override
            public BaseLlmConnection connect(LlmRequest request) {
                throw new UnsupportedOperationException();
            }
        };
        var agent = PetriAgent.builder("bench", registry, key -> runner(llm)).build();
        adkRunner = new InMemoryRunner(agent);
    }

    private PetriRunner runner(BaseLlm llm) {
        var config = LlmAgentSubnet.Config.builder("bench", "fake-model")
                .dispatchExecutor(executor)
                .build();
        var net = PetriNet.builder("bench-net")
                .compose(LlmAgentSubnet.DEF)
                .build()
                .bindActions(LlmAgentSubnet.actionBindings(llm, config));
        return PetriRunner.builder(net)
                .environmentPlace(AdkColours.USER_IN)
                .orchestratorExecutor(executor)
                .start();
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        registry.closeAll();
        executor.shutdown();
    }

    private int session(int turns) {
        Session session = adkRunner.sessionService()
                .createSession(adkRunner.appName(), "u", (Map<String, Object>) null,
                        "s" + sessions.incrementAndGet())
                .blockingGet();
        int events = 0;
        for (int i = 0; i < turns; i++) {
            events += adkRunner.runAsync(session.userId(), session.id(),
                            Content.builder().role("user")
                                    .parts(List.of(Part.fromText("hi " + i))).build(),
                            RunConfig.builder().build())
                    .toList().blockingGet().size();
        }
        registry.close(SessionKey.from(session));
        adkRunner.sessionService().deleteSession(session.appName(), session.userId(), session.id())
                .blockingAwait();
        return events;
    }

    /** Session start, one turn, session close. */
    @Benchmark
    public int oneTurnSession() {
        return session(1);
    }

    /** Session start, ten turns, session close. */
    @Benchmark
    public int tenTurnSession() {
        return session(10);
    }
}
