package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.tag;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.text;
import static org.libpetri.adk.workflow.PetriWorkflowRouteParityTest.user;

import com.google.adk.agents.RunConfig;
import com.google.adk.apps.App;
import com.google.adk.events.Event;
import com.google.adk.runner.Runner;
import com.google.adk.sessions.InMemorySessionService;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.JoinNode;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.RequestInput;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import com.google.genai.types.Content;
import com.google.genai.types.FunctionResponse;
import com.google.genai.types.Part;
import com.google.genai.types.Schema;
import io.reactivex.rxjava3.core.Flowable;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.libpetri.adk.runner.PetriRunner;
import org.libpetri.adk.runner.SessionKey;
import org.libpetri.event.EventStore;
import org.libpetri.event.NetEvent;
import org.libpetri.runtime.PetriNetExecutor;

/** RequestInput round trips via stock ADK Runner, with app resumability left off. */
class PetriWorkflowResumeTest {

    private static final SessionKey KEY = new SessionKey("app", "u", "s");
    private static final RunConfig RUN = RunConfig.builder().build();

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

    private static Runner runner(Node root) {
        var r = Runner.builder().app(App.builder().name("app").rootNode(root).build())
                .sessionService(new InMemorySessionService()).build();
        r.sessionService().createSession("app", "u", (Map<String, Object>) null, "s").blockingGet();
        return r;
    }

    private static Flowable<Event> turn(Runner r, Content message) {
        return r.runAsync("u", "s", message, RUN);
    }

    private static List<Event> events(Flowable<Event> turn) {
        return turn.toList().timeout(5, TimeUnit.SECONDS).blockingGet();
    }

    private static List<Event> byId(Runner r, String invocation) {
        return events(r.runAsync("u", "s", invocation, null, RUN, null));
    }

    private static List<Event> history(Runner r) {
        return r.sessionService().getSession("app", "u", "s", Optional.empty()).blockingGet().events();
    }

    private static Part response(String interruptId, @Nullable Object value) {
        return Part.builder().functionResponse(FunctionResponse.builder()
                .id(interruptId).name(RequestInput.FUNCTION_CALL_NAME)
                .response(Collections.singletonMap("result", value)).build()).build();
    }

    private static Content answers(Part... responses) {
        return Content.builder().role("user").parts(List.of(responses)).build();
    }

    private static Content answer(String interruptId, @Nullable Object value) {
        return answers(response(interruptId, value));
    }

    private static Event request(List<Event> events, String interruptId) {
        return events.stream().filter(e -> e.functionCalls().stream().anyMatch(call ->
                call.name().orElse("").equals(RequestInput.FUNCTION_CALL_NAME)
                        && call.id().orElse("").equals(interruptId))).findFirst().orElseThrow();
    }

    private static Event storedAnswer(Runner r, Event request, String interruptId) {
        var event = history(r).stream().filter(e -> e.functionResponses().stream().anyMatch(response ->
                response.id().orElse("").equals(interruptId))).findFirst().orElseThrow();
        assertThat(event.author()).isEqualTo("user");
        assertThat(event.nodeInfo()).isEmpty();
        assertThat(event.invocationId()).isEqualTo(request.invocationId());
        assertThat(event.branch()).isEqualTo(request.branch());
        return event;
    }

    private static List<Object> outputs(List<Event> events) {
        return events.stream().flatMap(e -> e.output().stream()).toList();
    }

    private static String path(Event event) {
        return event.nodeInfo().map(info -> info.path()).orElse("");
    }

    /** Opt-in terminal events carry a candidate; only completion emits it for the workflow itself. */
    private static List<Event> childEvents(List<Event> events) {
        return events.stream().filter(e -> path(e).startsWith("wf@1/")).toList();
    }

    private static Workflow workflow(Edge... edges) {
        return Workflow.builder().name("wf").edges(edges).build();
    }

    private static Workflow typedRequest(List<String> bodies) {
        var prepare = FunctionNodes.of("prepare", Content.class, String.class, (ctx, in) -> {
            bodies.add("prepare");
            return text(in);
        });
        var ask = FunctionNodes.of("ask", String.class, Integer.class, (ctx, in) -> {
            bodies.add("ask");
            return FunctionNodes.requestInput("count", "How many?", Map.of("item", in),
                    Schema.builder().type("INTEGER").build());
        });
        var finish = FunctionNodes.of("finish", Integer.class, String.class, (ctx, in) -> {
            bodies.add("finish");
            return "total=" + (in + 1);
        });
        return workflow(new Edge(Start.INSTANCE, prepare), new Edge(prepare, ask), new Edge(ask, finish));
    }

    @Test
    void a_schema_answer_resumes_like_native_without_replaying_bodies() {
        var nativeBodies = new CopyOnWriteArrayList<String>();
        var compiledBodies = new CopyOnWriteArrayList<String>();
        var nativeRunner = runner(typedRequest(nativeBodies));
        petri = compile(typedRequest(compiledBodies), "ask").build();
        var r = runner(petri);

        var first = events(turn(r, user("tickets")));
        var call = request(first, "count");
        var nativeCall = request(events(turn(nativeRunner, user("tickets"))), "count");
        assertThat(PetriWorkflowRouteParityTest.Trace.of(call))
                .isEqualTo(PetriWorkflowRouteParityTest.Trace.of(nativeCall));
        assertThat(call.nodeInfo().orElseThrow().path()).isEqualTo("wf@1/ask@1");
        assertThat(call.functionCalls()).containsExactlyElementsIn(nativeCall.functionCalls());
        assertThat(call.longRunningToolIds()).isEqualTo(nativeCall.longRunningToolIds());
        assertThat(call.content().orElseThrow().role()).hasValue("model");
        assertThat(compiledBodies).containsExactly("prepare", "ask").inOrder();

        var response = answer("count", "41");
        var resumed = events(turn(r, response));
        var nativeResumed = events(turn(nativeRunner, response));
        var child = childEvents(resumed);
        assertThat(child.stream().map(PetriWorkflowResumeTest::path).toList())
                .isEqualTo(nativeResumed.stream().map(PetriWorkflowResumeTest::path).toList());
        assertThat(child.stream().map(Event::branch).toList())
                .isEqualTo(nativeResumed.stream().map(Event::branch).toList());
        assertThat(outputs(child)).containsExactlyElementsIn(outputs(nativeResumed));
        assertThat(outputs(resumed.stream().filter(e -> path(e).equals("wf@1")).toList()))
                .containsExactly("total=42");
        assertThat(resumed.stream().map(Event::invocationId).distinct().toList()).containsExactly(call.invocationId());
        storedAnswer(r, call, "count");
        storedAnswer(nativeRunner, nativeCall, "count");
        assertThat(compiledBodies).containsExactly("prepare", "ask", "finish").inOrder();
        assertThat(compiledBodies).isEqualTo(nativeBodies);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void independent_answers_preserve_join_arrivals_whether_sent_together_or_apart(boolean partialBatch) {
        var left = FunctionNodes.of("left", Object.class, String.class,
                (ctx, in) -> FunctionNodes.requestInput("left-q", "Left?"));
        var right = FunctionNodes.of("right", Object.class, String.class,
                (ctx, in) -> FunctionNodes.requestInput("right-q", "Right?"));
        var before = FunctionNodes.of("before", Object.class, String.class, (ctx, in) -> "retained");
        var leftDone = FunctionNodes.of("leftDone", Object.class, String.class,
                (ctx, in) -> "left=" + in);
        var rightDone = FunctionNodes.of("rightDone", Object.class, String.class,
                (ctx, in) -> in == null ? "right=null" : "wrong: " + in);
        var join = JoinNode.create("join");
        petri = compile(workflow(new Edge(Start.INSTANCE, left), new Edge(Start.INSTANCE, right),
                new Edge(Start.INSTANCE, before), new Edge(left, leftDone), new Edge(right, rightDone),
                new Edge(leftDone, join), new Edge(rightDone, join), new Edge(before, join)),
                "left", "right").build();
        var r = runner(petri);
        var initial = events(turn(r, user("start")));
        var leftCall = request(initial, "left-q");
        var rightCall = request(initial, "right-q");
        assertThat(leftCall.branch().orElseThrow()).isNotEqualTo(rightCall.branch().orElseThrow());
        assertThat(outputs(initial)).containsExactly("retained");
        assertThat(byId(r, leftCall.invocationId())).isEmpty();
        assertThrows(IllegalArgumentException.class, () -> events(turn(r, answer("missing", "wrong"))));

        List<Event> leftTurn;
        List<Event> resumed;
        var joined = Map.of("before", "retained", "leftDone", "left=L", "rightDone", "right=null");
        if (partialBatch) {
            leftTurn = events(turn(r, answer("left-q", "L")));
            assertThat(outputs(leftTurn)).containsExactly("left=L");
            assertThat(events(turn(r, answer("left-q", "ignore this repeat")))).isEmpty();
            assertThat(byId(r, leftCall.invocationId())).isEmpty();

            resumed = events(turn(r, answer("right-q", null)));
            assertThat(outputs(childEvents(resumed))).containsExactly("right=null", joined).inOrder();
            storedAnswer(r, rightCall, "right-q");
        } else {
            resumed = events(turn(r, answers(response("left-q", "L"), response("right-q", null))));
            leftTurn = resumed;
            assertThat(outputs(childEvents(resumed))).containsExactly("left=L", "right=null", joined);
        }
        var continuedLeft = leftTurn.stream().filter(e -> path(e).equals("wf@1/leftDone@1"))
                .findFirst().orElseThrow();
        var continuedRight = resumed.stream().filter(e -> path(e).equals("wf@1/rightDone@1"))
                .findFirst().orElseThrow();
        assertThat(continuedLeft.branch()).isEqualTo(leftCall.branch());
        assertThat(continuedRight.branch()).isEqualTo(rightCall.branch());
        var persisted = storedAnswer(r, leftCall, "left-q");
        if (!partialBatch) {
            // ADK persists one user event on the first answer's branch, not one event per branch.
            assertThat(persisted.functionResponses().stream().map(a -> a.id().orElseThrow()).toList())
                    .containsExactly("left-q", "right-q").inOrder();
        }
        assertThat(history(r).stream().flatMap(e -> e.functionCalls().stream()).map(c -> c.id().orElseThrow())
                .toList()).containsExactly("left-q", "right-q");
    }

    @Test
    void a_nested_resume_finishes_with_the_terminal_output_earned_before_parking() {
        var keptRuns = new AtomicInteger();
        var kept = FunctionNodes.of("kept", Object.class, String.class, (ctx, in) -> {
            keptRuns.incrementAndGet();
            return "saved";
        });
        var askRuns = new AtomicInteger();
        var ask = FunctionNodes.of("ask", Object.class, String.class, (ctx, in) -> {
            askRuns.incrementAndGet();
            return FunctionNodes.requestInput("nested-q", "Continue?");
        });
        var checked = new CopyOnWriteArrayList<String>();
        var record = FunctionNodes.of("record", String.class, String.class, (ctx, in) -> {
            checked.add(in);
            return null;
        });
        petri = compile(workflow(new Edge(Start.INSTANCE, kept), new Edge(Start.INSTANCE, ask),
                new Edge(ask, record)), "ask").build();
        var finish = FunctionNodes.of("finish", String.class, String.class, (ctx, in) -> "outer:" + in);
        var outer = Workflow.builder().name("outer").edges(new Edge(Start.INSTANCE, petri), new Edge(petri, finish)).build();
        var r = runner(outer);

        var initial = events(turn(r, user("start")));
        var call = request(initial, "nested-q");
        assertThat(call.nodeInfo().orElseThrow().path()).isEqualTo("outer@1/wf@1/ask@1");
        assertThat(outputs(initial)).containsExactly("saved");
        assertThat(checked).isEmpty();

        var resumed = events(turn(r, answer("nested-q", "checked")));
        assertThat(outputs(resumed)).contains("outer:saved");
        assertThat(resumed.stream().map(Event::invocationId).distinct().toList()).containsExactly(call.invocationId());
        storedAnswer(r, call, "nested-q");
        assertThat(checked).containsExactly("checked");
        assertThat(keptRuns.get()).isEqualTo(1);
        assertThat(askRuns.get()).isEqualTo(1);
    }

    @Test
    void resuming_a_routed_request_replays_its_route_before_the_answer() {
        var calls = new AtomicInteger();
        var ask = FunctionNodes.of("ask", Object.class, String.class, (ctx, in) -> {
            calls.incrementAndGet();
            ctx.routes(List.of(tag("chosen")));
            return FunctionNodes.requestInput("route-q", "Continue?");
        });
        var chosen = FunctionNodes.of("chosen", String.class, String.class,
                (ctx, in) -> in == null ? "selected" : "wrong: " + in);
        var other = FunctionNodes.of("other", String.class, String.class, (ctx, in) -> "wrong route");
        var wf = workflow(new Edge(Start.INSTANCE, ask), new Edge(ask, chosen, tag("chosen")),
                new Edge(ask, other, tag("other")));
        petri = compile(wf, "ask").build();
        var r = runner(petri);
        var nativeRunner = runner(wf);
        assertThat(outputs(events(turn(r, user("start"))))).isEmpty();
        assertThat(outputs(events(turn(nativeRunner, user("start"))))).isEmpty();

        var reply = answer("route-q", "reply");
        var resumed = childEvents(events(turn(r, reply)));
        assertThat(outputs(resumed)).containsExactly("selected");
        assertThat(outputs(resumed)).containsExactlyElementsIn(outputs(events(turn(nativeRunner, reply))));
        assertThat(calls.get()).isEqualTo(2); // one body run per runtime, neither on the reply
    }

    @Test
    void consecutive_requests_have_distinct_run_ids_and_share_the_back_edge_budget() {
        var runs = new AtomicInteger();
        var ask = FunctionNodes.of("ask", Object.class, String.class,
                (ctx, in) -> FunctionNodes.requestInput("cycle-" + runs.incrementAndGet(), "Again?"));
        var judge = FunctionNodes.of("judge", String.class, String.class, (ctx, in) -> {
            ctx.routes(List.of(tag(in)));
            return "route=" + in;
        });
        var finish = FunctionNodes.of("finish", String.class, String.class, (ctx, in) -> "finished");
        var wf = workflow(new Edge(Start.INSTANCE, ask), new Edge(ask, judge),
                new Edge(judge, ask, tag("again")), new Edge(judge, finish, tag("done")));
        petri = compile(wf, "ask").backEdgeBudget("judge", "ask", 1).build();
        var r = runner(petri);

        var first = request(events(turn(r, user("start"))), "cycle-1");
        var second = request(events(turn(r, answer("cycle-1", "again"))), "cycle-2");
        assertThat(first.nodeInfo().orElseThrow().path()).isEqualTo("wf@1/ask@1");
        assertThat(second.nodeInfo().orElseThrow().path()).isEqualTo("wf@1/ask@2");
        assertThat(second.invocationId()).isEqualTo(first.invocationId());
        assertThat(events(turn(r, answer("cycle-1", "done")))).isEmpty();

        assertThrows(LoopBudgetExhaustedException.class, () -> events(turn(r, answer("cycle-2", "again"))));
        assertThat(runs.get()).isEqualTo(2);
    }

    @Test
    void a_parked_node_keeps_its_already_queued_trigger_for_the_next_run() {
        var calls = new AtomicInteger();
        var route = FunctionNodes.of("route", Object.class, String.class, (ctx, in) -> {
            ctx.routes(List.of(tag("first"), tag("second")));
            return "two runs";
        });
        var ask = FunctionNodes.of("ask", String.class, String.class,
                (ctx, in) -> FunctionNodes.requestInput("queued-" + calls.incrementAndGet(), in));
        petri = compile(workflow(new Edge(Start.INSTANCE, route), new Edge(route, ask, tag("first")),
                new Edge(route, ask, tag("second"))), "ask").build();
        var r = runner(petri);
        var first = request(events(turn(r, user("start"))), "queued-1");
        assertThat(calls.get()).isEqualTo(1);

        var partial = events(turn(r, answer("queued-1", "first answer")));
        var second = request(partial, "queued-2");
        assertThat(outputs(partial)).isEmpty();
        assertThat(path(first)).isEqualTo("wf@1/ask@1");
        assertThat(path(second)).isEqualTo("wf@1/ask@2");
        assertThat(second.invocationId()).isEqualTo(first.invocationId());
        assertThat(outputs(events(turn(r, answer("queued-2", "last answer"))))).containsExactly("last answer");
        assertThat(calls.get()).isEqualTo(2);
    }

    @Test
    void a_reply_goes_only_to_adks_owner_when_two_runs_ask_with_the_same_id() {
        var earlier = FunctionNodes.of("earlier", Object.class, String.class,
                (ctx, in) -> FunctionNodes.requestInput("same", "Earlier?"));
        var later = FunctionNodes.of("later", Object.class, String.class,
                (ctx, in) -> FunctionNodes.requestInput("same", "Later?"));
        var earlyResult = FunctionNodes.of("earlyResult", String.class, String.class, (ctx, in) -> "early:" + in);
        var lateResult = FunctionNodes.of("lateResult", String.class, String.class, (ctx, in) -> "late:" + in);
        var wf = Workflow.builder().name("wf").maxConcurrency(1).edges(new Edge(Start.INSTANCE, earlier),
                new Edge(Start.INSTANCE, later), new Edge(earlier, earlyResult), new Edge(later, lateResult)).build();
        petri = compile(wf, "earlier", "later").build();
        var r = runner(petri);
        var first = events(turn(r, user("start")));
        assertThat(first.stream().map(PetriWorkflowResumeTest::path).toList())
                .containsExactly("wf@1/earlier@1", "wf@1/later@1").inOrder();
        assertThat(outputs(events(turn(r, answer("same", "answer"))))).containsExactly("late:answer");
        assertThat(byId(r, first.getFirst().invocationId())).isEmpty();
    }

    @Test
    void a_fresh_turn_supersedes_the_old_owner_without_consuming_the_new_request() {
        var ask = FunctionNodes.of("ask", Object.class, String.class,
                (ctx, in) -> FunctionNodes.requestInput("q-" + text(in), "Continue?"));
        var finish = FunctionNodes.of("finish", String.class, String.class, (ctx, in) -> "accepted:" + in);
        petri = compile(workflow(new Edge(Start.INSTANCE, ask), new Edge(ask, finish)), "ask").build();
        var r = runner(petri);

        var old = request(events(turn(r, user("old"))), "q-old");
        var current = request(events(turn(r, user("current"))), "q-current");
        assertThat(old.invocationId()).isNotEqualTo(current.invocationId());
        assertThat(old.nodeInfo().orElseThrow().path()).isEqualTo(current.nodeInfo().orElseThrow().path());
        assertThrows(IllegalArgumentException.class, () -> events(turn(r,
                answers(response("q-old", "stale"), response("q-current", "not yet")))));
        assertThrows(UnsupportedOperationException.class, () -> events(turn(r, answer("q-old", "stale"))));
        assertThrows(UnsupportedOperationException.class, () -> byId(r, old.invocationId()));

        var resumed = events(turn(r, answer("q-current", "now")));
        assertThat(outputs(childEvents(resumed))).containsExactly("accepted:now");
        assertThat(resumed.stream().map(Event::invocationId).distinct().toList()).containsExactly(current.invocationId());
    }

    @Test
    void closing_the_runner_loses_a_parked_continuation_without_replaying_it() {
        var calls = new AtomicInteger();
        var ask = FunctionNodes.of("ask", Object.class, String.class, (ctx, in) -> {
            calls.incrementAndGet();
            return text(in).equals("fresh") ? "new" : FunctionNodes.requestInput("closed-q", "Continue?");
        });
        petri = compile(workflow(new Edge(Start.INSTANCE, ask)), "ask").build();
        var r = runner(petri);
        var first = request(events(turn(r, user("start"))), "closed-q");

        assertThat(petri.close(KEY)).isTrue();
        // ADK itself waits on an unanswered invocation; an actual answer reaches the net.
        assertThat(byId(r, first.invocationId())).isEmpty();
        assertThrows(UnsupportedOperationException.class, () -> events(turn(r, answer("closed-q", "old"))));
        assertThat(calls.get()).isEqualTo(1);
        assertThat(outputs(childEvents(events(turn(r, user("fresh")))))).containsExactly("new");
        assertThat(calls.get()).isEqualTo(2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void disposal_before_resume_dispatch_only_discards_a_claimed_continuation(boolean claimed) throws Exception {
        String phase = (claimed ? WorkflowResumes.SCAN : WorkflowResumes.UNCLAIMED).name();
        String abort = claimed ? WorkflowResumes.ABORT_SCAN : WorkflowResumes.ABORT_UNCLAIMED;
        var held = new ResumeHold(phase, abort);
        var ask = FunctionNodes.of("ask", Object.class, String.class, (ctx, in) -> {
            String prompt = text(in);
            return prompt.equals("fresh") ? "fresh" : FunctionNodes.requestInput("hold-" + prompt, "Continue?");
        });
        var finish = FunctionNodes.of("finish", String.class, String.class, (ctx, in) -> "done:" + in);
        petri = compile(workflow(new Edge(Start.INSTANCE, ask), new Edge(ask, finish)), "ask")
                .executorFactory(health.factory(held::build)).build();
        var r = runner(petri);
        request(events(turn(r, user("old"))), "hold-old");
        var current = request(events(turn(r, user("current"))), "hold-current");
        var live = petri.runner(KEY).orElseThrow();
        var reply = turn(r, answer(claimed ? "hold-current" : "hold-old", "not delivered")).test();
        try {
            assertThat(held.reached.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            reply.cancel();
            held.release.countDown();
        }
        assertThat(held.aborted.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(reply.values()).isEmpty();
        if (claimed) {
            assertThrows(UnsupportedOperationException.class, () -> byId(r, current.invocationId()));
            assertThat(outputs(childEvents(events(turn(r, user("fresh"))))))
                    .containsExactly("fresh", "done:fresh").inOrder();
        } else {
            assertThat(outputs(childEvents(events(turn(r, answer("hold-current", "kept"))))))
                    .containsExactly("done:kept");
        }
        assertThat(petri.runner(KEY).orElseThrow()).isSameInstanceAs(live);
    }

    private static final class ResumeHold {
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch aborted = new CountDownLatch(1);
        private final String phase;
        private final String abort;

        ResumeHold(String phase, String abort) {
            this.phase = phase;
            this.abort = abort;
        }

        private PetriNetExecutor build(PetriRunner.ExecutorSpec spec) {
            var delegate = spec.eventStore();
            EventStore store = new EventStore() {
                @Override
                public void append(NetEvent event) {
                    if (event instanceof NetEvent.TokenAdded added && added.placeName().equals(phase)) {
                        reached.countDown();
                        try {
                            if (!release.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("resume gate timed out");
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(e);
                        }
                    }
                    delegate.append(event);
                    if (event instanceof NetEvent.TransitionCompleted completed && completed.transitionName().equals(abort)) {
                        aborted.countDown();
                    }
                }

                @Override
                public List<NetEvent> events() {
                    return delegate.events();
                }

                @Override
                public boolean isEnabled() {
                    return delegate.isEnabled();
                }
            };
            return PetriRunner.ExecutorFactory.bitmap().build(new PetriRunner.ExecutorSpec(spec.net(), spec.initialMarking(),
                    spec.restore(), spec.envPlaces(), store, spec.orchestratorExecutor(), spec.contextProvider(),
                    spec.executionScope(), spec.environment(), spec.deadlineTolerance()));
        }
    }

    @Test
    void an_aborted_resume_cannot_revive_its_invocation() throws Exception {
        var started = new CountDownLatch(1);
        var gate = new CountDownLatch(1);
        var ask = FunctionNodes.of("ask", Object.class, String.class, (ctx, in) -> text(in).equals("fresh")
                ? "fresh" : FunctionNodes.requestInput("abort-q", "Continue?"));
        var finish = FunctionNodes.of("finish", String.class, String.class, (ctx, in) -> {
            if (in.equals("blocked")) {
                started.countDown();
                gate.await();
            }
            return "finished:" + in;
        });
        petri = compile(workflow(new Edge(Start.INSTANCE, ask), new Edge(ask, finish)), "ask").build();
        var r = runner(petri);
        var call = request(events(turn(r, user("start"))), "abort-q");
        var resumed = turn(r, answer("abort-q", "blocked")).test();
        try {
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
            resumed.cancel();
            assertThrows(UnsupportedOperationException.class, () -> byId(r, call.invocationId()));
            assertThat(outputs(childEvents(events(turn(r, user("fresh"))))))
                    .containsExactly("fresh", "finished:fresh").inOrder();
            assertThat(gate.getCount()).isEqualTo(1);
        } finally {
            resumed.cancel();
            gate.countDown();
        }
    }

    @Test
    void resuming_the_latest_successful_empty_invocation_by_id_is_a_no_op() {
        var calls = new AtomicInteger();
        var ask = FunctionNodes.of("ask", Object.class, String.class, (ctx, in) -> {
            calls.incrementAndGet();
            return FunctionNodes.requestInput("empty-q", "Continue?");
        });
        var finished = new AtomicInteger();
        var finish = FunctionNodes.of("finish", String.class, String.class, (ctx, in) -> {
            finished.incrementAndGet();
            return null;
        });
        petri = compile(workflow(new Edge(Start.INSTANCE, ask), new Edge(ask, finish)), "ask").build();
        var r = runner(petri);
        var call = request(events(turn(r, user("start"))), "empty-q");
        var live = petri.runner(KEY).orElseThrow();
        assertThat(events(turn(r, answer("empty-q", "yes")))).isEmpty();
        assertThat(finished.get()).isEqualTo(1);
        var after = List.copyOf(history(r));

        assertThat(byId(r, call.invocationId())).isEmpty();
        assertThat(history(r)).containsExactlyElementsIn(after).inOrder();
        assertThat(petri.runner(KEY).orElseThrow()).isSameInstanceAs(live);
        assertThat(calls.get()).isEqualTo(1);
        assertThat(finished.get()).isEqualTo(1);
    }
}
