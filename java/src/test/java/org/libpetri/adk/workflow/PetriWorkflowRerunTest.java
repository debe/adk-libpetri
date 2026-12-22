package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.tag;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.text;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.user;
import static org.libpetri.adk.workflow.RerunChildProbesTest.agent;
import static org.libpetri.adk.workflow.RerunChildProbesTest.answerTo;
import static org.libpetri.adk.workflow.RerunChildProbesTest.asking;
import static org.libpetri.adk.workflow.RerunChildProbesTest.model;
import static org.libpetri.adk.workflow.RerunChildProbesTest.reply;
import static org.libpetri.adk.workflow.RerunChildProbesTest.runner;
import static org.libpetri.adk.workflow.RerunChildProbesTest.turn;
import static org.libpetri.adk.workflow.RerunChildProbesTest.twoQuestions;

import com.google.adk.agents.RunConfig;
import com.google.adk.events.Event;
import com.google.adk.runner.Runner;
import com.google.adk.tools.BaseTool;
import com.google.adk.tools.LongRunningFunctionTool;
import com.google.adk.tools.ToolContext;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.NodeBody;
import com.google.adk.workflow.NodeConfig;
import com.google.adk.workflow.RetryConfig;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import com.google.genai.types.Content;
import com.google.genai.types.FunctionDeclaration;
import com.google.genai.types.Part;
import io.reactivex.rxjava3.core.Single;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.libpetri.adk.runner.SessionKey;
import org.libpetri.adk.workflow.RerunChildProbesTest.Scripted;
import org.libpetri.adk.workflow.RerunChildProbesTest.Seen;
import org.libpetri.adk.workflow.RerunChildProbesTest.Tools;

/** Interruptible nodes that run again on their answers, next to the native {@link Workflow} (ADR 0014, slice 7). */
@Timeout(60)
class PetriWorkflowRerunTest {

    @RegisterExtension
    final NetHealth health = new NetHealth();

    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private PetriWorkflow petri;

    @AfterEach
    void tearDown() {
        if (petri != null) {
            petri.close();
        }
        executor.shutdown();
    }

    private PetriWorkflow.Builder compile(Workflow workflow, String... interruptible) {
        return PetriWorkflow.builder(workflow).interruptible(interruptible)
                .orchestratorExecutor(executor).executorFactory(health.factory());
    }

    private static Workflow workflow(Edge... edges) {
        return Workflow.builder().name("wf").edges(edges).build();
    }

    private static FunctionNode<Object, String> rerun(String name, NodeBody<Object, String> body) {
        return FunctionNodes.of(name, Object.class, String.class, body).toBuilder().rerunOnResume(true).build();
    }

    /** What the nodes themselves sent: an interruptible workflow emits its own output apart (ADR 0014). */
    private static List<String> children(List<Event> events) {
        return events.stream().map(Seen::of).filter(e -> e.path().startsWith("wf@1/"))
                .map(e -> e.author() + " " + e.path() + " on " + e.branch() + ": " + e.output() + " "
                        + e.content() + " open=" + e.openCalls()).sorted().toList();
    }

    /**
     * Runs {@code script} natively and compiled, each on its own workflow,
     * and compares what every turn sent and what the bodies logged. A step
     * maps the turns so far to the next message.
     */
    @SafeVarargs
    private List<String> assertNative(Function<List<String>, Workflow> build, List<String> interruptible,
                                      Function<List<List<Event>>, Content>... script) {
        var expected = new CopyOnWriteArrayList<String>();
        var log = new CopyOnWriteArrayList<String>();
        var nativeRunner = runner(build.apply(expected));
        petri = compile(build.apply(log), interruptible.toArray(String[]::new)).build();
        var compiled = runner(petri);
        var nativeTurns = new ArrayList<List<Event>>();
        var turns = new ArrayList<List<Event>>();
        for (var step : script) {
            nativeTurns.add(turn(nativeRunner, step.apply(nativeTurns)));
            turns.add(turn(compiled, step.apply(turns)));
            assertWithMessage("turn %s", turns.size()).that(children(turns.getLast()))
                    .isEqualTo(children(nativeTurns.getLast()));
        }
        assertThat(log.stream().sorted().toList()).isEqualTo(expected.stream().sorted().toList());
        restsClean();
        return log;
    }

    private void restsClean() {
        var marking = PetriWorkflowParityTest.restingMarking(
                petri.runner(new SessionKey("app", "u", "s")).orElseThrow());
        assertThat(marking.keySet().stream().filter(p -> !p.endsWith("/idle") && !p.equals("wf/concurrency")).toList())
                .containsExactly("turnPermit", "wf/quiet");
    }

    private static Function<List<List<Event>>, Content> say(String text) {
        return turns -> user(text);
    }

    /** Answers {@code id} with itself in capitals, wherever it was asked. */
    private static Function<List<List<Event>>, Content> answer(String id) {
        return turns -> answerTo(turns.stream().flatMap(List::stream).toList(), id);
    }

    @Test
    void a_node_reruns_on_each_answer_under_its_run_id_and_sends_on_once_it_has_both() {
        var log = assertNative(seen -> {
            var ask = twoQuestions("ask", "q", seen);
            return workflow(new Edge(Start.INSTANCE, ask), new Edge(ask, FunctionNodes.of("after", Object.class,
                    String.class, (ctx, in) -> "after " + in)));
        }, List.of("ask"), say("go"), answer("q1"), answer("q2"));
        assertThat(log).containsExactly("{}", "{q1=Q1}", "{q1=Q1, q2=Q2}").inOrder();
    }

    /** Which runs a sibling's answer brings back: those with any answer recorded, new or not. */
    @Test
    void a_sibling_s_answer_reruns_what_it_reruns_natively() {
        assertNative(seen -> {
            var ask = twoQuestions("ask", "q", seen);
            var side = twoQuestions("side", "s", seen);
            var drop = FunctionNodes.of("drop", Object.class, String.class, (ctx, in) -> null);
            var end = FunctionNodes.of("end", Object.class, String.class, (ctx, in) -> "end " + in);
            return workflow(new Edge(Start.INSTANCE, ask), new Edge(Start.INSTANCE, side), new Edge(ask, end),
                    new Edge(side, drop));
        }, List.of("ask", "side"), say("go"), answer("s1"), answer("q1"), answer("q2"), answer("s2"));
    }

    @Test
    void a_resumed_run_retries_with_its_answers_and_counts_its_attempts_from_one() {
        var log = assertNative(seen -> {
            var retry = RetryConfig.builder().maxAttempts(3).initialDelay(Duration.ofMillis(1)).build();
            var ask = rerun("ask", (ctx, in) -> {
                seen.add(ctx.resumeInputs() + " attempt " + ctx.attemptCount() + " of " + text((Content) in));
                if (ctx.resumeInputs().isEmpty()) {
                    if (ctx.attemptCount() == 1) {
                        throw new IllegalStateException("flaky before asking");
                    }
                    return FunctionNodes.requestInput("q", "?");
                }
                if (ctx.attemptCount() < 3) {
                    throw new IllegalStateException("flaky after the answer");
                }
                return "ok";
            }).toBuilder().config(NodeConfig.builder().retryConfig(retry).build()).build();
            return workflow(new Edge(Start.INSTANCE, ask), new Edge(ask, FunctionNodes.of("after", String.class,
                    String.class, (ctx, in) -> "after " + in)));
        }, List.of("ask"), say("go"), answer("q"));
        assertThat(log).containsExactly("{} attempt 1 of go", "{} attempt 2 of go", "{q=Q} attempt 1 of go",
                "{q=Q} attempt 2 of go", "{q=Q} attempt 3 of go").inOrder();
    }

    /** Not interruptible: a rerunning node runs once, and its retried body's children are numbered on. */
    @Test
    void a_body_that_runs_children_retries_as_natively_without_opting_in() {
        assertNative(seen -> {
            var kid = FunctionNodes.of("kid", String.class, String.class, (ctx, in) -> "kid " + in);
            var retry = RetryConfig.builder().maxAttempts(3).initialDelay(Duration.ofMillis(1)).build();
            var parent = rerun("parent", (ctx, in) -> {
                Object got = ctx.runNode(kid, "x" + ctx.attemptCount()).blockingGet();
                seen.add(got.toString());
                if (ctx.attemptCount() == 1) {
                    throw new IllegalStateException("flaky");
                }
                return got.toString();
            }).toBuilder().config(NodeConfig.builder().retryConfig(retry).build()).build();
            return workflow(new Edge(Start.INSTANCE, parent), new Edge(parent, FunctionNodes.of("after", String.class,
                    String.class, (ctx, in) -> "after " + in)));
        }, List.of(), say("go"));
    }

    @Test
    void a_child_the_body_runs_can_ask_for_it() {
        assertNative(seen -> {
            var kid = FunctionNodes.of("kid", String.class, String.class,
                    (ctx, in) -> FunctionNodes.requestInput("k", in));
            var parent = rerun("parent", (ctx, in) -> {
                seen.add("parent " + ctx.resumeInputs().size());
                return "got " + ctx.runNode(kid, "name?").blockingGet();
            });
            return workflow(new Edge(Start.INSTANCE, parent), new Edge(parent, FunctionNodes.of("after", String.class,
                    String.class, (ctx, in) -> "after " + in)));
        }, List.of("parent"), say("go"), answer("k"));
    }

    /** ADK replays a route recorded before the question; the answered run's child replays, and no body runs. */
    @Test
    void a_route_recorded_before_the_question_is_replayed_without_a_rerun() {
        var log = assertNative(seen -> {
            var ask = rerun("ask", (ctx, in) -> {
                seen.add("ask " + ctx.resumeInputs());
                ctx.routes(List.of(tag(ctx.resumeInputs().isEmpty() ? "no" : "yes")));
                return ctx.resumeInputs().isEmpty() ? FunctionNodes.requestInput("q", "?") : "chosen";
            });
            BiFunction<String, String, FunctionNode<String, String>> end = (name, out) ->
                    FunctionNodes.of(name, String.class, String.class, (ctx, in) -> out + in);
            return workflow(new Edge(Start.INSTANCE, ask), new Edge(ask, end.apply("yes", "y "), tag("yes")),
                    new Edge(ask, end.apply("no", "n "), tag("no")));
        }, List.of("ask"), say("go"), answer("q"));
        assertThat(log).containsExactly("ask {}");
    }

    @Test
    void a_rerun_picks_its_route_on_the_answer() {
        assertNative(seen -> {
            var ask = rerun("ask", (ctx, in) -> {
                if (ctx.resumeInputs().isEmpty()) {
                    return FunctionNodes.requestInput("q", "?");
                }
                ctx.routes(List.of(tag("yes")));
                return "chosen";
            });
            return workflow(new Edge(Start.INSTANCE, ask), new Edge(ask, FunctionNodes.of("yes", String.class,
                    String.class, (ctx, in) -> "y " + in), tag("yes")), new Edge(ask, FunctionNodes.of("no",
                    String.class, String.class, (ctx, in) -> "n " + in), tag("no")));
        }, List.of("ask"), say("go"), answer("q"));
    }

    @Test
    void a_rerun_joins_a_sibling_that_finished_before_the_wait() {
        assertNative(seen -> {
            var ask = twoQuestions("ask", "q", seen);
            var early = FunctionNodes.of("early", Object.class, String.class, (ctx, in) -> "early");
            var join = com.google.adk.workflow.JoinNode.create("join");
            return Workflow.builder().name("wf").maxConcurrency(1).edges(new Edge(Start.INSTANCE, ask),
                    new Edge(Start.INSTANCE, early), new Edge(ask, join), new Edge(early, join),
                    new Edge(join, FunctionNodes.of("after", Object.class, String.class,
                            (ctx, in) -> "after " + in))).build();
        }, List.of("ask"), say("go"), answer("q1"), answer("q2"));
    }

    /** Without an answer of its own a parked node stays parked: no child run, no permit. */
    @Test
    void a_sibling_s_answer_starts_no_run_of_a_node_without_one() {
        var fired = new CopyOnWriteArrayList<String>();
        petri = compile(workflow(new Edge(Start.INSTANCE, twoQuestions("ask", "q", new ArrayList<>())),
                new Edge(Start.INSTANCE, twoQuestions("side", "s", new ArrayList<>()))), "ask", "side")
                .executorFactory(health.recording(fired::add)).build();
        var r = runner(petri);
        turn(r, answerTo(turn(r, user("go")), "s1"));
        assertThat(fired).contains("Wf_side_ResumeRun");
        assertThat(fired).contains("Wf_Match_ask");
        assertThat(fired).doesNotContain("Wf_ask_ResumeRun");
    }

    /** A second trigger waits for the run that asked, through its reruns. */
    @Test
    void a_queued_trigger_waits_until_the_resumed_run_is_done_under_one_permit() {
        assertNative(seen -> {
            var fork = FunctionNodes.of("fork", Object.class, String.class, (ctx, in) -> {
                ctx.routes(List.of(tag("x"), tag("y")));
                return "forked";
            });
            var ask = rerun("ask", (ctx, in) -> {
                String path = ctx.requireNodeState().nodePath();
                seen.add(path + " " + ctx.resumeInputs());
                String id = "q" + path.substring(path.lastIndexOf('@') + 1);
                return ctx.resumeInputs().isEmpty() ? FunctionNodes.requestInput(id, "?") : "done " + id;
            });
            return Workflow.builder().name("wf").maxConcurrency(1).edges(new Edge(Start.INSTANCE, fork),
                    new Edge(fork, ask, tag("x")), new Edge(fork, ask, tag("y"))).build();
        }, List.of("ask"), say("go"), answer("q1"), answer("q2"));
    }

    /**
     * A known difference (ADR 0014): ADK reads a node's progress from its
     * events, so natively a rerunning node that ended on its answer with no
     * output and no event of its own runs again at every later resume, even if
     * a child of its body sent one. The marking knows it ended.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void a_run_that_ended_silently_is_not_run_again_by_a_later_answer_as_it_is_natively(boolean childSends) {
        Function<List<String>, Workflow> build = seen -> {
            var kid = FunctionNodes.of("kid", String.class, String.class, (ctx, in) -> in);
            var quiet = rerun("quiet", (ctx, in) -> {
                seen.add("quiet " + ctx.resumeInputs());
                if (ctx.resumeInputs().isEmpty()) {
                    return FunctionNodes.requestInput("a", "?");
                }
                if (childSends) {
                    ctx.runNode(kid, "sent").blockingGet();
                }
                return null;
            });
            return workflow(new Edge(Start.INSTANCE, quiet), new Edge(Start.INSTANCE, rerun("side",
                    (ctx, in) -> ctx.resumeInputs().isEmpty() ? FunctionNodes.requestInput("b", "?") : "side")));
        };
        var expected = new CopyOnWriteArrayList<String>();
        var log = new CopyOnWriteArrayList<String>();
        petri = compile(build.apply(log), "quiet", "side").build();
        for (Runner r : List.of(runner(build.apply(expected)), runner(petri))) {
            var first = turn(r, user("go"));
            turn(r, answerTo(first, "a"));
            turn(r, answerTo(first, "b"));
        }
        assertThat(expected).containsExactly("quiet {}", "quiet {a=A}", "quiet {a=A}");
        assertThat(log).containsExactly("quiet {}", "quiet {a=A}").inOrder();
    }

    /** A tool that ends its agent on the tool's own response, with no closing text. */
    private static final class Finish extends BaseTool {
        Finish() {
            super("finish", "Ends the agent.");
        }

        @Override
        public Optional<FunctionDeclaration> declaration() {
            return Optional.of(FunctionDeclaration.builder().name("finish").description("Ends the agent.").build());
        }

        @Override
        public Single<Map<String, Object>> runAsync(Map<String, Object> args, ToolContext ctx) {
            ctx.actions().setSkipSummarization(true);
            return Single.just(Map.of("done", true));
        }
    }

    /** The same known difference for an agent: its last event is a tool's response, which closes nothing. */
    @Test
    void an_agent_that_ended_on_a_tool_response_is_not_run_again_as_it_is_natively() {
        Function<List<String>, Workflow> build = seen -> {
            var llm = new Scripted(req -> {
                boolean answered = req.contents().toString().contains("yes");
                seen.add(answered ? "answered" : "asked");
                return Content.builder().role("model").parts(List.of(answered
                        ? Part.fromFunctionCall("finish", Map.of())
                        : Part.fromFunctionCall("approve", Map.of("what", "it")))).build();
            });
            return workflow(new Edge(Start.INSTANCE, agent("quiet", llm,
                    LongRunningFunctionTool.create(Tools.class, "approve"), new Finish())),
                    new Edge(Start.INSTANCE, rerun("side", (ctx, in) -> ctx.resumeInputs().isEmpty()
                            ? FunctionNodes.requestInput("b", "?") : "side")));
        };
        var expected = new CopyOnWriteArrayList<String>();
        var log = new CopyOnWriteArrayList<String>();
        petri = compile(build.apply(log), "quiet", "side").build();
        for (Runner r : List.of(runner(build.apply(expected)), runner(petri))) {
            var first = turn(r, user("go"));
            var call = first.stream().filter(e -> e.functionCalls().stream()
                    .anyMatch(c -> c.name().orElse("").equals("approve"))).findFirst().orElseThrow();
            turn(r, reply(call, call.functionCalls().getFirst().id().orElseThrow(), "yes"));
            turn(r, answerTo(first, "b"));
        }
        assertThat(expected).containsExactly("asked", "answered", "answered").inOrder();
        assertThat(log).containsExactly("asked", "answered").inOrder();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void a_confirmation_is_asked_and_read_without_opting_in(boolean confirmed) {
        assertNative(seen -> {
            var pay = FunctionNodes.of("pay", Object.class, Object.class, (ctx, in) -> {
                seen.add("paid");
                return "paid";
            }).toBuilder().requireConfirmation(true).build();
            return workflow(new Edge(Start.INSTANCE, pay), new Edge(pay, FunctionNodes.of("after", Object.class,
                    String.class, (ctx, in) -> "after " + in)));
        }, List.of(), say("go"), turns -> {
            var call = asking(turns.getLast());
            var asked = call.functionCalls().getFirst();
            return Content.builder().role("user").parts(List.of(Part.builder().functionResponse(
                    com.google.genai.types.FunctionResponse.builder().id(asked.id().orElseThrow())
                            .name(asked.name().orElseThrow()).response(Map.of("confirmed", confirmed)).build())
                    .build())).build();
        });
    }

    @Test
    void an_agent_waits_on_a_long_running_tool_asks_again_and_answers() {
        assertNative(seen -> {
            var llm = new Scripted(req -> {
                String said = req.contents().toString();
                seen.add(req.contents().size() + " contents");
                return said.contains("yes1") ? model("done") : Content.builder().role("model")
                        .parts(List.of(Part.fromFunctionCall("approve",
                                Map.of("what", said.contains("yes0") ? "second" : "first")))).build();
            });
            var a = agent("asker", llm, LongRunningFunctionTool.create(Tools.class, "approve"));
            return workflow(new Edge(Start.INSTANCE, a), new Edge(a, FunctionNodes.of("after", String.class,
                    String.class, (ctx, in) -> "after " + in)));
        }, List.of("asker"), say("go"), toTool("yes0"), toTool("yes1"));
    }

    private static Function<List<List<Event>>, Content> toTool(String said) {
        return turns -> {
            var call = asking(turns.getLast());
            return reply(call, call.longRunningToolIds().orElseThrow().iterator().next(), said);
        };
    }

    /** A known difference (ADR 0014): natively the same answer can be sent again after the failure. */
    @Test
    void a_resumed_run_that_fails_ends_its_wait_where_natively_the_answer_can_be_sent_again() {
        Function<List<String>, Workflow> build = seen -> workflow(new Edge(Start.INSTANCE, rerun("ask", (ctx, in) -> {
            if (ctx.resumeInputs().isEmpty()) {
                return FunctionNodes.requestInput("q", "?");
            }
            seen.add("run");
            if (seen.size() == 1) {
                throw new IllegalStateException("once");
            }
            return "ok";
        })));
        petri = compile(build.apply(new CopyOnWriteArrayList<>()), "ask").build();
        var nativeRunner = runner(build.apply(new CopyOnWriteArrayList<>()));
        var compiled = runner(petri);
        for (Runner r : List.of(nativeRunner, compiled)) {
            var first = turn(r, user("go"));
            assertThrows(RuntimeException.class, () -> turn(r, answerTo(first, "q")));
            if (r == nativeRunner) {
                assertThat(children(turn(r, answerTo(first, "q"))).toString()).contains("ok");
            } else {
                assertThrows(UnsupportedOperationException.class, () -> turn(r, answerTo(first, "q")));
            }
        }
    }

    @Test
    void a_resumed_run_that_fails_fails_its_turn_and_the_session_goes_on() {
        var ask = rerun("ask", (ctx, in) -> {
            if (!ctx.resumeInputs().isEmpty()) {
                throw new IllegalStateException("after the answer");
            }
            return text((Content) in).equals("fresh") ? "fresh" : FunctionNodes.requestInput("q", "?");
        });
        petri = compile(workflow(new Edge(Start.INSTANCE, ask)), "ask").build();
        var r = runner(petri);
        var first = turn(r, user("go"));
        var failed = assertThrows(RuntimeException.class, () -> turn(r, answerTo(first, "q")));
        assertThat(String.valueOf(failed)).contains("after the answer");
        assertThat(children(turn(r, user("fresh"))).toString()).contains("fresh");
    }

    /** A disposed resume: in the rerun's body, or while its next attempt waits out a long backoff. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void disposing_a_resumed_run_frees_the_session_at_once(boolean inBackoff) throws Exception {
        var started = new CountDownLatch(1);
        var gate = new CountDownLatch(1);
        var runs = new CopyOnWriteArrayList<String>();
        var retry = RetryConfig.builder().maxAttempts(3).initialDelay(Duration.ofMinutes(5)).build();
        var ask = rerun("ask", (ctx, in) -> {
            runs.add(ctx.resumeInputs().toString());
            if (text((Content) in).equals("fresh")) {
                return "fresh";
            }
            if (ctx.resumeInputs().isEmpty()) {
                return FunctionNodes.requestInput("q", "?");
            }
            started.countDown();
            if (inBackoff) {
                throw new IllegalStateException("retry me in five minutes");
            }
            gate.await();
            return "late";
        }).toBuilder().config(NodeConfig.builder().retryConfig(retry).build()).build();
        petri = compile(workflow(new Edge(Start.INSTANCE, ask)), "ask").build();
        Runner r = runner(petri);
        var first = turn(r, user("go"));
        var resumed = r.runAsync("u", "s", answerTo(first, "q"), RunConfig.builder().build()).test();
        try {
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
            resumed.cancel();
            var next = children(turn(r, user("fresh")));
            assertThat(next.toString()).contains("fresh");
            assertThat(next.toString()).doesNotContain("late");
            assertThat(runs).containsExactly("{}", "{q=Q}", "{}").inOrder();
        } finally {
            resumed.cancel();
            gate.countDown();
        }
    }
}
