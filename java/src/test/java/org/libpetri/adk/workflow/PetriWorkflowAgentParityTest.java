package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.tag;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.user;
import static org.libpetri.adk.workflow.RerunChildProbesTest.agent;
import static org.libpetri.adk.workflow.RerunChildProbesTest.greet;
import static org.libpetri.adk.workflow.RerunChildProbesTest.last;
import static org.libpetri.adk.workflow.RerunChildProbesTest.model;
import static org.libpetri.adk.workflow.RerunChildProbesTest.runner;
import static org.libpetri.adk.workflow.RerunChildProbesTest.seen;
import static org.libpetri.adk.workflow.RerunChildProbesTest.turn;

import com.google.adk.agents.AgentMode;
import com.google.adk.agents.LlmAgent;
import com.google.adk.agents.RunConfig;
import com.google.adk.models.BaseLlm;
import com.google.adk.models.BaseLlmConnection;
import com.google.adk.models.LlmRequest;
import com.google.adk.models.LlmResponse;
import com.google.adk.tools.LongRunningFunctionTool;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.JoinNode;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import io.reactivex.rxjava3.core.Flowable;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.libpetri.adk.runner.SessionKey;
import org.libpetri.adk.workflow.RerunChildProbesTest.Scripted;
import org.libpetri.adk.workflow.RerunChildProbesTest.Seen;
import org.libpetri.smt.SmtVerifier;

/** Single-turn agents as nodes of a compiled workflow, next to the native {@link Workflow} (ADR 0014, slice 7). */
class PetriWorkflowAgentParityTest {

    private static final Function<LlmRequest, Content> ECHO = req -> model("[" + last(req) + "]");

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

    static boolean z3Available() {
        return SmtVerifier.z3Available();
    }

    private PetriWorkflow.Builder compile(Workflow workflow) {
        return PetriWorkflow.builder(workflow).orchestratorExecutor(executor).executorFactory(health.factory());
    }

    private static Workflow workflow(Edge... edges) {
        return Workflow.builder().name("wf").edges(edges).build();
    }

    /** A turn as its events and, if it failed, its error's text. */
    private static List<Object> outcome(com.google.adk.runner.Runner r, String said) {
        return r.runAsync("u", "s", user(said), RunConfig.builder().build()).materialize()
                .map(n -> n.isOnNext() ? Seen.of(n.getValue()) : n.isOnError() ? String.valueOf(n.getError()) : "end")
                .toList().timeout(10, TimeUnit.SECONDS).blockingGet();
    }

    private void restsClean() {
        var marking = PetriWorkflowParityTest.restingMarking(
                petri.runner(new SessionKey("app", "u", "s")).orElseThrow());
        assertThat(marking.keySet().stream().filter(p -> !p.endsWith("/idle")).toList())
                .containsExactly("turnPermit", "wf/quiet");
    }

    private static Workflow chain(Scripted writer, Scripted editor) {
        var g = greet();
        var a = agent("writer", writer);
        var b = agent("editor", editor);
        return workflow(new Edge(Start.INSTANCE, g), new Edge(g, a), new Edge(a, b));
    }

    @Test
    void function_and_agent_nodes_in_a_chain_match_native_over_two_turns() {
        var nativeWriter = new Scripted(ECHO);
        var nativeEditor = new Scripted(ECHO);
        var writer = new Scripted(ECHO);
        var editor = new Scripted(ECHO);
        var nativeRunner = runner(chain(nativeWriter, nativeEditor));
        petri = compile(chain(writer, editor)).build();
        var compiled = runner(petri);
        for (String said : List.of("ada", "bob")) {
            var expected = seen(turn(nativeRunner, user(said)));
            assertThat(expected.getLast().content()).contains("[[hello " + said + "]]");
            assertThat(seen(turn(compiled, user(said)))).containsExactlyElementsIn(expected).inOrder();
        }
        assertThat(writer.prompts).isEqualTo(nativeWriter.prompts);
        assertThat(editor.prompts).isEqualTo(nativeEditor.prompts);
        restsClean();
    }

    /** START straight into an agent: ADK does not add the recorded user message twice. */
    @Test
    void an_agent_that_takes_the_users_message_sees_it_once() {
        var nativeLlm = new Scripted(ECHO);
        var llm = new Scripted(ECHO);
        var expected = seen(turn(runner(workflow(new Edge(Start.INSTANCE, agent("a", nativeLlm)))), user("hi")));
        petri = compile(workflow(new Edge(Start.INSTANCE, agent("a", llm)))).build();
        assertThat(seen(turn(runner(petri), user("hi")))).containsExactlyElementsIn(expected).inOrder();
        assertThat(llm.prompts).containsExactly(List.of("user:[hi]"));
        assertThat(llm.prompts).isEqualTo(nativeLlm.prompts);
    }

    private static Workflow fan(Scripted left, Scripted right, Scripted end) {
        var g = greet();
        var l = agent("left", left);
        var r = agent("right", right);
        var join = JoinNode.create("join");
        var e = agent("end", end);
        return workflow(new Edge(Start.INSTANCE, g), new Edge(g, l), new Edge(g, r), new Edge(l, join),
                new Edge(r, join), new Edge(join, e));
    }

    @Test
    void agents_on_fan_out_lanes_join_with_the_native_events_and_prompts() {
        var nativeEnd = new Scripted(ECHO);
        var end = new Scripted(ECHO);
        var nativeLeft = new Scripted(req -> model("L"));
        var left = new Scripted(req -> model("L"));
        var expected = seen(turn(runner(fan(nativeLeft, new Scripted(req -> model("R")), nativeEnd)), user("go")));
        petri = compile(fan(left, new Scripted(req -> model("R")), end)).build();
        var events = seen(turn(runner(petri), user("go")));
        assertThat(events).containsExactlyElementsIn(expected);  // the lanes race, as natively
        assertThat(events.getLast()).isEqualTo(expected.getLast());
        assertThat(left.prompts).isEqualTo(nativeLeft.prompts);
        assertThat(end.prompts).isEqualTo(nativeEnd.prompts);
        assertThat(end.prompts.toString()).contains("\"left\":\"L\"");
        restsClean();
    }

    /**
     * A model that blocks its thread, as a synchronous client does, holds up
     * neither its sibling nor the net: both calls meet at a barrier, and
     * neither runs on the orchestrator's thread.
     */
    @RepeatedTest(20)
    @Timeout(20)
    void a_blocking_model_call_holds_up_neither_its_sibling_nor_the_net() {
        var both = new CyclicBarrier(2);
        var threads = new CopyOnWriteArrayList<String>();
        Function<LlmRequest, Content> blocking = req -> {
            threads.add(Thread.currentThread().getName());
            try {
                both.await(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new IllegalStateException("the sibling never started", e);
            }
            return model("ok");
        };
        try (var orchestrator = Executors.newSingleThreadExecutor(r -> new Thread(r, "orchestrator"))) {
            var wf = fan(new Scripted(blocking), new Scripted(blocking), new Scripted(ECHO));
            petri = PetriWorkflow.builder(wf).orchestratorExecutor(orchestrator)
                    .executorFactory(health.factory()).build();
            assertThat(turn(runner(petri), user("go"))).isNotEmpty();
            assertThat(threads).hasSize(2);
            assertThat(threads).doesNotContain("orchestrator");
            petri.close();
            petri = null;
        }
    }

    private static Workflow loop(Scripted llm) {
        var writer = agent("writer", llm);
        var judge = FunctionNodes.of("judge", String.class, String.class, (ctx, in) -> {
            ctx.routes(List.of(tag(in.length() < 8 ? "again" : "done")));
            return in;
        });
        var finish = FunctionNodes.of("finish", String.class, String.class, (ctx, in) -> "final " + in);
        return workflow(new Edge(Start.INSTANCE, writer), new Edge(writer, judge),
                new Edge(judge, writer, tag("again")), new Edge(judge, finish, tag("done")));
    }

    @Test
    void an_agent_on_a_budgeted_cycle_runs_again_as_natively() {
        var nativeLlm = new Scripted(ECHO);
        var llm = new Scripted(ECHO);
        var expected = seen(turn(runner(loop(nativeLlm)), user("abc")));
        petri = compile(loop(llm)).backEdgeBudget("judge", "writer", 5).build();
        assertThat(seen(turn(runner(petri), user("abc")))).containsExactlyElementsIn(expected).inOrder();
        assertThat(expected.getLast().output()).isEqualTo("final [[[abc]]]");
        assertThat(llm.prompts).isEqualTo(nativeLlm.prompts);
    }

    @Test
    void a_failing_model_fails_the_turn_as_natively_and_the_next_turn_answers() {
        Function<LlmRequest, Content> flaky = req -> {
            if (last(req).contains("ada")) {
                throw new IllegalStateException("model down");
            }
            return model("fine");
        };
        var nativeRunner = runner(chain(new Scripted(flaky), new Scripted(ECHO)));
        petri = compile(chain(new Scripted(flaky), new Scripted(ECHO))).build();
        var compiled = runner(petri);
        for (String said : List.of("ada", "bob")) {
            var expected = outcome(nativeRunner, said);
            assertThat(expected.toString().contains("model down")).isEqualTo(said.equals("ada"));
            assertThat(outcome(compiled, said)).containsExactlyElementsIn(expected).inOrder();
        }
        restsClean();
    }

    /** A single-turn agent hands off inside its own run, so the net sees one node. */
    @Test
    void a_transfer_to_a_sub_agent_stays_inside_the_agents_transition() {
        var runs = new java.util.ArrayList<List<Seen>>();
        for (boolean compiled : new boolean[] {false, true}) {
            var helper = agent("helper", new Scripted(req -> model("from helper")));
            var front = LlmAgent.builder().name("front").mode(AgentMode.SINGLE_TURN).subAgents(helper)
                    .model(new Scripted(req -> Content.builder().role("model").parts(List.of(Part.fromFunctionCall(
                            "transfer_to_agent", Map.of("agent_name", "helper")))).build())).build();
            var after = FunctionNodes.of("after", String.class, String.class, (ctx, in) -> "after " + in);
            var wf = workflow(new Edge(Start.INSTANCE, front), new Edge(front, after));
            Node root = wf;
            if (compiled) {
                petri = compile(wf).build();
                root = petri;
            }
            runs.add(seen(turn(runner(root), user("go"))));
        }
        assertThat(runs.get(0).getLast().output()).isEqualTo("after from helper");
        assertThat(runs.get(1)).containsExactlyElementsIn(runs.get(0)).inOrder();
    }

    /** Waiting is opt-in per node, so an unnamed agent fails the turn instead of losing the wait. */
    @Test
    void an_agent_that_waits_on_a_long_running_tool_fails_the_turn_by_name() {
        var asker = agent("asker", new Scripted(req -> last(req).equals("go")
                        ? Content.builder().role("model").parts(List.of(Part.fromFunctionCall("approve",
                                Map.of("what", "x")))).build() : model("ok")),
                LongRunningFunctionTool.create(RerunChildProbesTest.Tools.class, "approve"));
        petri = compile(workflow(new Edge(Start.INSTANCE, asker))).build();
        var r = runner(petri);
        var refused = assertThrows(RuntimeException.class, () -> turn(r, user("go")));
        assertThat(refused.toString()).contains("'asker' asked for input");
        assertThat(turn(r, user("plain"))).isNotEmpty();
        restsClean();
    }

    /** Its first call never answers; {@code disposed} opens when ADK lets go of it. */
    private static final class HeldLlm extends BaseLlm {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch disposed = new CountDownLatch(1);

        HeldLlm() {
            super("held");
        }

        @Override
        public Flowable<LlmResponse> generateContent(LlmRequest request, boolean stream) {
            return entered.getCount() == 0
                    ? Flowable.just(LlmResponse.builder().content(RerunChildProbesTest.model("answered")).build())
                    : Flowable.<LlmResponse>never().doOnSubscribe(s -> entered.countDown())
                            .doOnCancel(disposed::countDown);
        }

        @Override
        public BaseLlmConnection connect(LlmRequest request) {
            throw new UnsupportedOperationException();
        }
    }

    @Test
    void a_turn_disposed_during_a_model_call_cancels_it_and_the_next_turn_answers() throws Exception {
        var llm = new HeldLlm();
        petri = compile(workflow(new Edge(Start.INSTANCE, LlmAgent.builder().name("a").model(llm).build()))).build();
        var r = runner(petri);
        var first = r.runAsync("u", "s", user("one"), RunConfig.builder().build()).test();
        assertThat(llm.entered.await(5, TimeUnit.SECONDS)).isTrue();
        first.cancel();
        assertThat(llm.disposed.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(seen(turn(r, user("two"))).getLast().content()).contains("answered");
        restsClean();
    }

    @Test
    @EnabledIf("z3Available")
    void a_workflow_of_agents_proves_every_claim() {
        petri = compile(fan(new Scripted(ECHO), new Scripted(ECHO), new Scripted(ECHO))).build();
        petri.verify(2).forEach((claim, result) ->
                assertWithMessage("%s: %s", claim, result.report()).that(result.isProven()).isTrue());
    }
}
