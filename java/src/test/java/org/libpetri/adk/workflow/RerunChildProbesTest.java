package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.user;

import com.google.adk.agents.Context;
import com.google.adk.agents.LlmAgent;
import com.google.adk.agents.RunConfig;
import com.google.adk.apps.App;
import com.google.adk.events.Event;
import com.google.adk.models.BaseLlm;
import com.google.adk.models.BaseLlmConnection;
import com.google.adk.models.LlmRequest;
import com.google.adk.models.LlmResponse;
import com.google.adk.runner.Runner;
import com.google.adk.sessions.InMemorySessionService;
import com.google.adk.tools.LongRunningFunctionTool;
import com.google.adk.workflow.BaseNode;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.NodeConfig;
import com.google.adk.workflow.RetryConfig;
import com.google.adk.workflow.RunNodeConfig;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import com.google.genai.types.Content;
import com.google.genai.types.FunctionResponse;
import com.google.genai.types.Part;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.core.Single;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;

/**
 * What ADK Java 2.0 does with an agent or a rerun-on-resume node run through
 * {@link ChildRuns}, the seam a compiled node runs through, next to a native
 * {@link Workflow} (ADR 0014, slice 7). No net here: a driver node starts the
 * children, so an ADK change fails here first.
 */
class RerunChildProbesTest {

    private static final RunConfig RUN = RunConfig.builder().build();

    /** A model whose reply is a function of the request; it keeps each request's texts. */
    static final class Scripted extends BaseLlm {
        final List<List<String>> prompts = new CopyOnWriteArrayList<>();
        private final Function<LlmRequest, Content> reply;

        Scripted(Function<LlmRequest, Content> reply) {
            super("scripted");
            this.reply = reply;
        }

        @Override
        public Flowable<LlmResponse> generateContent(LlmRequest request, boolean stream) {
            return Flowable.fromCallable(() -> {
                prompts.add(request.contents().stream().map(RerunChildProbesTest::render).toList());
                return LlmResponse.builder().content(reply.apply(request)).build();
            });
        }

        @Override
        public BaseLlmConnection connect(LlmRequest request) {
            throw new UnsupportedOperationException();
        }
    }

    private static String render(Content content) {
        return content.role().orElse("") + ":" + content.parts().orElse(List.of()).stream()
                .map(p -> p.text().or(() -> p.functionCall().map(c -> "call " + c.name().orElse("")))
                        .or(() -> p.functionResponse().map(r -> "response " + r.response().orElse(Map.of())))
                        .orElse("?")).toList();
    }

    static Content model(String text) {
        return Content.builder().role("model").parts(List.of(Part.fromText(text))).build();
    }

    static LlmAgent agent(String name, Scripted llm, Object... tools) {
        return LlmAgent.builder().name(name).model(llm).instruction("Reply.").tools(tools).build();
    }

    /** Runs {@code body} as a workflow-like caller named {@code wf}. */
    private static Node driver(BiFunction<Context, Object, Single<?>> body) {
        return new BaseNode("wf", "", true, false, NodeConfig.builder().build(), null, null, null) {
            @Override
            public Flowable<?> runNode(Context context, @Nullable Object input) {
                return Flowable.defer(() -> {
                    context.eventAuthor("wf");
                    return body.apply(context, input).ignoreElement().toFlowable();
                });
            }
        };
    }

    private static Single<ChildRuns.Result> child(Context ctx, Node node, @Nullable Object input, boolean lane,
                                                  boolean output, String id) {
        return ChildRuns.run(ctx, node, input,
                RunNodeConfig.builder().useSubBranch(lane).useAsOutput(output).build(), id, new Object());
    }

    static Runner runner(Node root) {
        var r = Runner.builder().app(App.builder().name("app").rootNode(root).build())
                .sessionService(new InMemorySessionService()).build();
        r.sessionService().createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        return r;
    }

    static List<Event> turn(Runner r, Content message) {
        return r.runAsync("u", "s", message, RUN).toList().timeout(10, TimeUnit.SECONDS).blockingGet();
    }

    /** What a client and the next turn's history see of an event. */
    record Seen(String author, String path, @Nullable String branch, List<String> outputFor,
                @Nullable Object output, String content, int openCalls) {
        static Seen of(Event e) {
            return new Seen(e.author(), e.nodeInfo().map(i -> i.path()).orElse(""), e.branch().orElse(null),
                    e.nodeInfo().map(i -> List.copyOf(i.outputFor())).orElse(List.of()), e.output().orElse(null),
                    e.content().map(RerunChildProbesTest::render).orElse(""),
                    e.longRunningToolIds().map(java.util.Set::size).orElse(0));
        }
    }

    static List<Seen> seen(List<Event> events) {
        return events.stream().map(Seen::of).toList();
    }

    static FunctionNode<Content, String> greet() {
        return FunctionNodes.of("greet", Content.class, String.class, (ctx, in) -> "hello " + in.text());
    }

    static String last(LlmRequest request) {
        return request.contents().getLast().text();
    }

    /** P1: function, agent, function, and an agent as the terminal, over two turns. */
    @Test
    void a_single_turn_agent_gives_the_native_events_prompts_and_output() {
        Function<LlmRequest, Content> echo = req -> model("[" + last(req) + "]");
        var nativeLlm = new Scripted(echo);
        var nativeEnd = new Scripted(echo);
        var a = agent("writer", nativeLlm);
        var b = agent("editor", nativeEnd);
        var g = greet();
        var nativeRunner = runner(Workflow.builder().name("wf")
                .edges(new Edge(Start.INSTANCE, g), new Edge(g, a), new Edge(a, b)).build());
        var llm = new Scripted(echo);
        var end = new Scripted(echo);
        var a2 = agent("writer", llm);
        var b2 = agent("editor", end);
        var g2 = greet();
        var driven = runner(driver((ctx, in) -> child(ctx, g2, in, false, false, "1")
                .flatMap(r -> child(ctx, a2, r.output(), false, false, "1"))
                .flatMap(r -> child(ctx, b2, r.output(), false, true, "1"))));

        for (String said : List.of("ada", "bob")) {
            var expected = seen(turn(nativeRunner, user(said)));
            // ADK drops a message's output field from the stored event; the text is the output.
            assertThat(expected.getLast().content()).contains("[[hello " + said + "]]");
            assertThat(seen(turn(driven, user(said)))).containsExactlyElementsIn(expected).inOrder();
        }
        assertThat(llm.prompts).isEqualTo(nativeLlm.prompts);
        assertThat(end.prompts).isEqualTo(nativeEnd.prompts);
    }

    /** P2: two agents on lanes, their model calls overlapping: neither sees the other's input. */
    @Test
    void sibling_agents_at_once_see_the_prompts_they_see_natively() {
        var prompts = new java.util.ArrayList<List<List<String>>>();
        for (boolean compiled : new boolean[] {false, true}) {
            var both = new CyclicBarrier(2);
            Function<LlmRequest, Content> reply = req -> {
                try {
                    both.await(5, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
                return model("ok");
            };
            var left = new Scripted(reply);
            var right = new Scripted(reply);
            var l = agent("left", left);
            var r = agent("right", right);
            var toLeft = FunctionNodes.of("toLeft", Object.class, String.class, (ctx, in) -> "for left");
            var toRight = FunctionNodes.of("toRight", Object.class, String.class, (ctx, in) -> "for right");
            Node root = compiled
                    ? driver((ctx, in) -> Single.zip(
                            child(ctx, toLeft, in, true, false, "1").flatMap(x -> on(ctx, l, x)),
                            child(ctx, toRight, in, true, false, "1").flatMap(x -> on(ctx, r, x)), List::of))
                    : Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, toLeft),
                            new Edge(Start.INSTANCE, toRight), new Edge(toLeft, l), new Edge(toRight, r)).build();
            try {
                turn(runner(root), user("go"));
            } catch (RuntimeException conflict) {
                // natively two terminals with an output conflict, after both ran
                assertThat(compiled).isFalse();
            }
            prompts.add(List.of(left.prompts.getFirst(), right.prompts.getFirst()));
        }
        assertThat(prompts.get(1)).isEqualTo(prompts.get(0));
        assertThat(prompts.get(1).get(0).toString()).doesNotContain("for right");
        assertThat(prompts.get(1).get(1).toString()).doesNotContain("for left");
    }

    /** Off the caller's thread, as the compiler starts an agent: ADK's child run does not hop for one. */
    private static Single<ChildRuns.Result> on(Context ctx, Node node, ChildRuns.Result from) {
        return Completable.timer(0, TimeUnit.NANOSECONDS, ctx.invocationContext().scheduler()).andThen(ChildRuns.run(ctx, node, from.output(),
                RunNodeConfig.builder().overrideBranch(from.branch()).build(), "1", new Object()));
    }

    /** Public, or ADK cannot invoke the tool and hands the model an error to loop on. */
    public static final class Tools {
        /** A tool whose answer comes from the user later. */
        public static @Nullable Map<String, Object> approve(
                @com.google.adk.tools.Annotations.Schema(name = "what") String what) {
            return null;
        }
    }

    static Content reply(Event call, String id, Object value) {
        String name = call.functionCalls().stream().filter(c -> c.id().orElse("").equals(id))
                .findFirst().orElseThrow().name().orElseThrow();
        return Content.builder().role("user").parts(List.of(Part.builder().functionResponse(FunctionResponse.builder()
                .id(id).name(name).response(Map.of("result", value)).build()).build())).build();
    }

    static Event asking(List<Event> events) {
        return events.stream().filter(e -> e.longRunningToolIds().map(s -> !s.isEmpty()).orElse(false))
                .findFirst().orElseThrow();
    }

    /** P3: a long-running tool interrupts the agent; the answer reruns it under its run id, and it may ask again. */
    @Test
    void an_agent_waiting_on_a_long_running_tool_resumes_and_asks_again_as_natively() {
        var traces = new java.util.ArrayList<List<List<Seen>>>();
        var asked = new java.util.ArrayList<List<List<String>>>();
        for (boolean compiled : new boolean[] {false, true}) {
            // Asks until it has two answers, however often ADK calls it.
            var llm = new Scripted(req -> {
                String said = req.contents().stream().map(RerunChildProbesTest::render).toList().toString();
                return said.contains("yes1") ? model("done")
                        : Content.builder().role("model").parts(List.of(Part.fromFunctionCall("approve",
                                Map.of("what", said.contains("yes0") ? "second" : "first")))).build();
            });
            var a = agent("asker", llm, LongRunningFunctionTool.create(Tools.class, "approve"));
            var after = FunctionNodes.of("after", String.class, String.class, (ctx, in) -> "after " + in);
            var waits = new CopyOnWriteArrayList<Integer>();
            Node root = compiled
                    ? driver((ctx, in) -> child(ctx, a, in, false, false, "1").flatMap(r -> {
                        waits.add(r.interrupts().size());
                        return r.interrupts().isEmpty() ? child(ctx, after, r.output(), false, true, "1")
                                : Single.just(r);
                    }))
                    : Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, a), new Edge(a, after)).build();
            var r = runner(root);
            var turns = new java.util.ArrayList<List<Seen>>();
            var events = turn(r, user("go"));
            turns.add(seen(events));
            for (int i = 0; i < 2; i++) {
                var call = asking(events);
                events = turn(r, reply(call, call.longRunningToolIds().orElseThrow().iterator().next(), "yes" + i));
                turns.add(seen(events));
            }
            traces.add(turns);
            asked.add(llm.prompts);
            if (compiled) {
                assertThat(waits).containsExactly(1, 1, 0).inOrder();
            }
        }
        assertThat(traces.get(1)).isEqualTo(traces.get(0));
        assertThat(asked.get(1)).isEqualTo(asked.get(0));
    }

    /** P4: a resumed run that fails and is run again under its id gets the same answers. */
    @Test
    void a_resumed_run_that_fails_gets_its_answers_again_on_the_next_attempt() {
        var bodies = new java.util.ArrayList<List<String>>();
        for (boolean compiled : new boolean[] {false, true}) {
            var log = new CopyOnWriteArrayList<String>();
            FunctionNode<Object, String> plain = FunctionNodes.of("ask", Object.class, String.class, (ctx, in) -> {
                log.add(ctx.resumeInputs() + " in=" + (in == null ? "null" : "set"));
                if (ctx.resumeInputs().isEmpty()) {
                    return FunctionNodes.requestInput("q", "?");
                }
                if (log.size() < 3) {
                    throw new IllegalStateException("flaky");
                }
                return "ok";
            });
            var retry = RetryConfig.builder().maxAttempts(3).initialDelay(Duration.ofMillis(1)).build();
            FunctionNode<Object, String> ask = plain.toBuilder().rerunOnResume(true)
                    .config(compiled ? NodeConfig.builder().build() : NodeConfig.builder().retryConfig(retry).build())
                    .build();
            Node root = compiled
                    ? driver((ctx, in) -> child(ctx, ask, in, false, true, "1")
                            .onErrorResumeNext(e -> child(ctx, ask, in, false, true, "1")))
                    : Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, ask)).build();
            var r = runner(root);
            var call = asking(turn(r, user("go")));
            var out = turn(r, reply(call, "q", "A"));
            assertThat(out.stream().flatMap(e -> e.output().stream()).toList()).contains("ok");
            bodies.add(List.copyOf(log));
        }
        assertThat(bodies.get(1)).isEqualTo(bodies.get(0));
    }

    /** P5: attempts of a body with children: the next attempt continues the run ids of the one before. */
    @Test
    void a_retried_body_with_children_numbers_and_replays_them_as_natively() {
        var paths = new java.util.ArrayList<List<String>>();
        for (boolean compiled : new boolean[] {false, true}) {
            var attempts = new AtomicInteger();
            var kid = FunctionNodes.of("kid", String.class, String.class, (ctx, in) -> "kid " + in);
            var retry = RetryConfig.builder().maxAttempts(3).initialDelay(Duration.ofMillis(1)).build();
            FunctionNode<Object, String> parent = FunctionNodes.<Object, String>of("parent", Object.class,
                    String.class, (ctx, in) -> {
                        int n = attempts.incrementAndGet();
                        Object got = ctx.runNode(kid, "x" + n).blockingGet();
                        if (n == 1) {
                            throw new IllegalStateException("flaky");
                        }
                        return got + " attempt " + ctx.attemptCount();
                    }).toBuilder().rerunOnResume(true)
                    .config(NodeConfig.builder().retryConfig(retry).build()).build();
            var runs = new TurnRuns();
            Node root = compiled
                    ? driver((ctx, in) -> child(ctx, NodeAttempts.attempt(parent, 1, runs), in, false, true, "1")
                            .onErrorResumeNext(e -> child(ctx, NodeAttempts.attempt(parent, 2, runs), in, false,
                                    true, "1")))
                    : Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, parent)).build();
            var out = turn(runner(root), user("go"));
            paths.add(out.stream().map(e -> Seen.of(e).path() + "=" + e.output().orElse("-")).toList());
        }
        assertThat(paths.get(1)).isEqualTo(paths.get(0));
    }

    /** P6: which resumes rerun a node that has only part of its answers, natively. */
    @Test
    void natively_any_recorded_answer_reruns_a_waiting_node_even_with_nothing_new() {
        var asks = new CopyOnWriteArrayList<String>();
        var sides = new CopyOnWriteArrayList<String>();
        var r = runner(Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, twoQuestions("ask", "q", asks)),
                new Edge(Start.INSTANCE, twoQuestions("side", "s", sides))).build());
        var first = turn(r, user("go"));
        turn(r, answerTo(first, "s1"));
        assertThat(asks).containsExactly("{}");
        var third = turn(r, answerTo(first, "q1"));
        // Its only answer came a turn earlier.
        assertThat(sides).containsExactly("{}", "{s1=S1}", "{s1=S1}").inOrder();
        r.runAsync("u", "s", first.getFirst().invocationId(), null, RUN, null).toList().blockingGet();
        turn(r, answerTo(third, "q2"));
        assertThat(asks).containsExactly("{}", "{q1=Q1}", "{q1=Q1}", "{q1=Q1, q2=Q2}").inOrder();
        assertThat(sides).hasSize(5);
    }

    /** A rerunning node that asks {@code id}1, then {@code id}2, and logs the answers each run has. */
    static FunctionNode<Object, Object> twoQuestions(String name, String id, List<String> log) {
        return FunctionNodes.of(name, Object.class, Object.class, (ctx, in) -> {
            var answers = new java.util.TreeMap<>(ctx.resumeInputs());
            log.add(answers.toString());
            return answers.size() == 2 ? name + answers
                    : FunctionNodes.requestInput(id + (answers.isEmpty() ? 1 : 2), "?");
        }).toBuilder().rerunOnResume(true).build();
    }

    static Content answerTo(List<Event> events, String id) {
        return events.stream().filter(e -> e.functionCalls().stream().anyMatch(c -> c.id().orElse("").equals(id)))
                .findFirst().map(e -> reply(e, id, id.toUpperCase(java.util.Locale.ROOT))).orElseThrow();
    }
}
