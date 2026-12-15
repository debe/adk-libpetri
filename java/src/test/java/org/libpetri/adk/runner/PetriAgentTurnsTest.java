package org.libpetri.adk.runner;

import static com.google.common.truth.Truth.assertThat;

import com.google.adk.agents.RunConfig;
import com.google.adk.events.Event;
import com.google.adk.models.BaseLlm;
import com.google.adk.models.BaseLlmConnection;
import com.google.adk.models.LlmRequest;
import com.google.adk.models.LlmResponse;
import com.google.adk.runner.InMemoryRunner;
import com.google.adk.runner.Runner;
import com.google.adk.sessions.InMemorySessionService;
import com.google.adk.sessions.Session;
import com.google.adk.tools.BaseTool;
import com.google.adk.tools.ToolContext;
import com.google.genai.types.FunctionCall;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.core.Single;
import io.reactivex.rxjava3.subscribers.TestSubscriber;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.subnet.LlmAgentSubnet;
import org.libpetri.adk.subnet.LlmStepSubnet;
import org.libpetri.adk.subnet.SubnetActions;
import org.libpetri.core.Arc;
import org.libpetri.core.EnvironmentPlace;
import org.libpetri.core.SubnetDef;
import org.libpetri.core.Transition;
import org.libpetri.core.TransitionAction;
import org.libpetri.core.Instance;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Token;
import org.libpetri.runtime.PetriNetExecutor;

/**
 * {@link PetriAgent}'s turns under what a live server does to them, through
 * the stock ADK {@link InMemoryRunner}.
 *
 * <p>Two invocations can run on one session at once: ADK's {@code Runner}
 * (1.15) sequences a session's runs per {@code Runner} instance only, so two
 * runners serving one session (one per request handler, say) do not wait for
 * each other. And a server disposes an invocation's {@code Flowable} when the
 * client goes or a timeout fires. The net must answer every turn with that turn's own reply and keep
 * serving the session: an aborted turn's late model reply never reaches the
 * next turn. The model answers {@code "reply-to:<said>"}; a message starting
 * with {@code slow} is held until the test releases it, so no case depends on
 * timing.
 */
class PetriAgentTurnsTest {

    private static final String AGENT = "agent";
    private static ExecutorService EXECUTOR;

    private final SessionExecutorRegistry registry = SessionExecutorRegistry.strongOwned();

    @BeforeAll
    static void setupExecutor() {
        EXECUTOR = Executors.newVirtualThreadPerTaskExecutor();
    }

    @AfterAll
    static void shutdownExecutor() {
        EXECUTOR.shutdown();
    }

    // Bounded: a turn whose work never returns would otherwise keep the
    // close waiting, and a failing test would hang instead of failing.
    @AfterEach
    @Timeout(20)
    void closeRegistry() {
        registry.closeAll();
    }

    /**
     * The second invocation starts, through a second {@code Runner} over the
     * same session service and agent, while the first one's model call is in
     * flight. Both used to listen on the session's one egress, so the second
     * took the first one's answer. Now the second waits for the first to end.
     */
    @Test
    void two_invocations_on_one_session_each_get_their_own_reply() throws Exception {
        var llm = new HeldLlm();
        var agent = agent(llm);
        var sessions = new InMemorySessionService();
        var one = Runner.builder().agent(agent).appName("app").sessionService(sessions).build();
        var other = Runner.builder().agent(agent).appName("app").sessionService(sessions).build();
        var session = sessions.createSession("app", "user-1", (Map<String, Object>) null, "session-1")
                .blockingGet();

        var first = turn(one, session, "slow-1");
        assertThat(llm.slowEntered.await(5, TimeUnit.SECONDS)).isTrue();
        var second = turn(other, session, "fast-2");
        llm.releaseSlow();

        assertThat(replyOf(first)).isEqualTo("reply-to:slow-1");
        assertThat(replyOf(second)).isEqualTo("reply-to:fast-2");
    }

    /**
     * The first invocation is disposed while its model call is in flight (a
     * client gone). The next two turns each answer with their own reply, and
     * the late one never appears. Disposing used to tell the net nothing, so
     * the next turn, listening already, took the old turn's late answer; and
     * the net's abort used to hand the permit on at once, so the late answer
     * waited for the turn after.
     */
    @Test
    void a_turn_disposed_mid_model_call_never_answers_into_the_next_ones() throws Exception {
        var llm = new HeldLlm();
        var adk = new InMemoryRunner(agent(llm));
        var session = session(adk);

        var gone = turn(adk, session, "slow-1");
        assertThat(llm.slowEntered.await(5, TimeUnit.SECONDS)).isTrue();
        gone.cancel();

        var second = turn(adk, session, "fast-2");
        llm.releaseSlow();
        assertThat(replyOf(second)).isEqualTo("reply-to:fast-2");
        assertThat(replyOf(turn(adk, session, "fast-3"))).isEqualTo("reply-to:fast-3");

        var stored = adk.sessionService().getSession(adk.appName(), session.userId(), session.id(),
                java.util.Optional.empty()).blockingGet();
        assertThat(stored.events().stream().map(PetriAgentTurnsTest::textOf).toList())
                .doesNotContain("reply-to:slow-1");
        awaitOnlyThePermit(registry.find(SessionKey.from(session)).orElseThrow());
    }

    /**
     * A turn's model call fails; the next turn, subscribed right behind it,
     * answers with its own reply. The failure is signalled on
     * {@code TURN_ABORT} and {@code TURN_FAILED}, and the failed turn admits
     * the next only once the net has taken both: an abort left beside the
     * next turn's input would be read as that input's own and withdraw it.
     */
    @Test
    void a_failed_turn_is_followed_by_a_turn_that_answers_itself() throws Exception {
        var llm = new HeldLlm();
        var adk = new InMemoryRunner(agent(llm));
        var session = session(adk);

        var failing = turn(adk, session, "fail-1");
        var next = turn(adk, session, "fast-2");

        assertThat(failing.await(5, TimeUnit.SECONDS)).isTrue();
        failing.assertError(Throwable.class);
        assertThat(replyOf(next)).isEqualTo("reply-to:fast-2");
        assertThat(replyOf(turn(adk, session, "fast-3"))).isEqualTo("reply-to:fast-3");
        awaitOnlyThePermit(registry.find(SessionKey.from(session)).orElseThrow());
    }

    /**
     * An instantiated agent with its {@code turnAbort} port bound to the
     * net-wide {@link AdkColours#TURN_ABORT} and its {@code turnFailed} port
     * left unbound, so the failure place is the instance's own
     * {@code billing/turnFailed}. Its model call fails; the next turn answers
     * with its own reply. Signalling only the net-wide places aborted the
     * failed turn but never told it its work was gone, so it waited for good
     * on a result that would never land, holding the permit.
     */
    @Test
    void an_instance_recovers_from_its_own_failure_on_its_own_turn_failed_place() throws Exception {
        var llm = new HeldLlm();
        var billing = instance("billing", llm);
        var net = PetriNet.builder("host")
                .compose(billing, b -> b.bindPort("userIn", AdkColours.USER_IN)
                        .bindPort("turnAbort", AdkColours.TURN_ABORT)
                        .bindPort("eventOut", AdkColours.EVENT_OUT))
                .build();
        var permit = LlmAgentSubnet.turnPermitOf(billing);
        var adk = new InMemoryRunner(agent(net, Map.of(permit, List.of(Token.unit()))));
        var session = session(adk);

        var failing = turn(adk, session, "fail-1");
        assertThat(failing.await(5, TimeUnit.SECONDS)).isTrue();
        failing.assertError(Throwable.class);

        assertThat(replyOf(turn(adk, session, "fast-2"))).isEqualTo("reply-to:fast-2");
        var runner = registry.find(SessionKey.from(session)).orElseThrow();
        assertThat(runner.declaresEnvironmentPlace(Place.of("billing/turnFailed", Void.class))).isTrue();
        awaitOnly(runner, permit.name());
    }

    /**
     * Two instantiated agents, an idle one composed first and a busy one,
     * each with its {@code turnAbort} left unbound. A turn disposed while the
     * busy agent's model call is in flight reaches the busy agent on its own
     * {@code busy/turnAbort}, so the next turn answers with its own reply and
     * the late one is dropped. With one shared abort place the idle agent's
     * {@code DropAbort} took it ahead of the busy agent's {@code AbortTurn},
     * and the late answer reached the next turn.
     */
    @Test
    void an_abort_reaches_the_busy_agent_beside_an_idle_one() throws Exception {
        var llm = new HeldLlm();
        var idle = instance("idle", new HeldLlm());
        var busy = instance("busy", llm);
        var net = PetriNet.builder("host")
                .place(NEVER)
                .compose(idle, b -> b.bindPort("userIn", NEVER)
                        .bindPort("eventOut", AdkColours.EVENT_OUT))
                .compose(busy, b -> b.bindPort("userIn", AdkColours.USER_IN)
                        .bindPort("eventOut", AdkColours.EVENT_OUT))
                .build();
        var adk = new InMemoryRunner(agent(net, Map.of(
                LlmAgentSubnet.turnPermitOf(idle), List.of(Token.unit()),
                LlmAgentSubnet.turnPermitOf(busy), List.of(Token.unit()))));
        var session = session(adk);

        var gone = turn(adk, session, "slow-1");
        assertThat(llm.slowEntered.await(5, TimeUnit.SECONDS)).isTrue();
        gone.cancel();

        var second = turn(adk, session, "fast-2");
        llm.releaseSlow();
        assertThat(replyOf(second)).isEqualTo("reply-to:fast-2");
        assertThat(replyOf(turn(adk, session, "fast-3"))).isEqualTo("reply-to:fast-3");

        var stored = adk.sessionService().getSession(adk.appName(), session.userId(), session.id(),
                java.util.Optional.empty()).blockingGet();
        assertThat(stored.events().stream().map(PetriAgentTurnsTest::textOf).toList())
                .doesNotContain("reply-to:slow-1");
    }

    /**
     * A turn whose model call never returns is disposed (a client gone). The
     * abort used to leave that call's chain owing its result for good, so the
     * aborted turn never handed its permit on and every later turn queued
     * behind it. {@code AbortTurn} now cancels the call, which lands on the
     * step's error branch, where the aborted turn drops it.
     */
    @Test
    void an_abort_cancels_a_model_call_that_never_returns() throws Exception {
        var llm = new HeldLlm();
        var adk = new InMemoryRunner(agent(llm));
        var session = session(adk);

        var gone = turn(adk, session, "hang-1");
        assertThat(llm.hangEntered.await(5, TimeUnit.SECONDS)).isTrue();
        gone.cancel();

        assertThat(replyOf(turn(adk, session, "fast-2"))).isEqualTo("reply-to:fast-2");
        awaitOnlyThePermit(registry.find(SessionKey.from(session)).orElseThrow());
    }

    /**
     * The same for a tool that never returns: the abort interrupts it, and
     * the round lands as one error result per call, which the aborted turn
     * drops.
     */
    @Test
    void an_abort_cancels_a_tool_that_never_returns() throws Exception {
        var llm = new HeldLlm();
        var toolEntered = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var hanging = new BaseTool(HANGING_TOOL, "never returns") {
            @Override
            public Single<Map<String, Object>> runAsync(Map<String, Object> args, ToolContext c) {
                return Single.fromCallable(() -> {
                    toolEntered.countDown();
                    try {
                        new CountDownLatch(1).await();
                    } catch (InterruptedException e) {
                        interrupted.countDown();
                        throw e;
                    }
                    return Map.<String, Object>of();
                });
            }
        };
        var config = LlmAgentSubnet.Config.builder(AGENT, "fake-model")
                .tools(Map.of(HANGING_TOOL, hanging))
                .dispatchExecutor(EXECUTOR)
                .build();
        var net = PetriNet.builder("agent-net")
                .compose(LlmAgentSubnet.DEF)
                .build()
                .bindActions(LlmAgentSubnet.actionBindings(llm, config));
        var adk = new InMemoryRunner(agent(net, Map.of()));
        var session = session(adk);

        var gone = turn(adk, session, "tool-1");
        assertThat(toolEntered.await(5, TimeUnit.SECONDS)).isTrue();
        gone.cancel();

        assertThat(replyOf(turn(adk, session, "fast-2"))).isEqualTo("reply-to:fast-2");
        assertThat(interrupted.await(5, TimeUnit.SECONDS)).isTrue();
        awaitOnlyThePermit(registry.find(SessionKey.from(session)).orElseThrow());
    }

    /**
     * A tool round with two calls on a dispatch pool of one thread: the first
     * blocks, the second waits for the thread. The turn is disposed. The
     * abort's error results stand for both calls, so the queued call must not
     * run at all: it used to run once the first was interrupted, its side
     * effect landing after its turn had ended.
     */
    @Test
    void an_aborted_round_s_queued_tool_never_runs() throws Exception {
        var llm = new HeldLlm();
        var toolEntered = new CountDownLatch(1);
        var counted = new java.util.concurrent.atomic.AtomicInteger();
        var hanging = new BaseTool(HANGING_TOOL, "never returns") {
            @Override
            public Single<Map<String, Object>> runAsync(Map<String, Object> args, ToolContext c) {
                return Single.fromCallable(() -> {
                    toolEntered.countDown();
                    new CountDownLatch(1).await();
                    return Map.<String, Object>of();
                });
            }
        };
        var counting = new BaseTool(COUNTED_TOOL, "counts its runs") {
            @Override
            public Single<Map<String, Object>> runAsync(Map<String, Object> args, ToolContext c) {
                return Single.fromCallable(() -> Map.<String, Object>of("runs", counted.incrementAndGet()));
            }
        };
        var pool = Executors.newSingleThreadExecutor();
        try {
            var config = LlmAgentSubnet.Config.builder(AGENT, "fake-model")
                    .tools(Map.of(HANGING_TOOL, hanging, COUNTED_TOOL, counting))
                    .dispatchExecutor(pool)
                    .build();
            var net = PetriNet.builder("agent-net")
                    .compose(LlmAgentSubnet.DEF)
                    .build()
                    .bindActions(LlmAgentSubnet.actionBindings(llm, config));
            var adk = new InMemoryRunner(agent(net, Map.of()));
            var session = session(adk);

            var gone = turn(adk, session, "tools-1");
            assertThat(toolEntered.await(5, TimeUnit.SECONDS)).isTrue();
            gone.cancel();

            assertThat(replyOf(turn(adk, session, "fast-2"))).isEqualTo("reply-to:fast-2");
            // The pool runs its tasks in order: once this one has run, the
            // queued call has had its turn.
            pool.submit(() -> { }).get(5, TimeUnit.SECONDS);
            assertThat(counted.get()).isEqualTo(0);
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * One bound net (one action-binding map) serves two sessions' runners.
     * Both have a model call in flight when one session's turn is disposed:
     * the abort cancels that session's call only, and the other session
     * still gets its own answer. Kept per binding map, the abort would also
     * cancel the other session's call, which would fail its turn.
     */
    @Test
    void an_abort_cancels_only_its_own_session_s_work_on_a_shared_binding() throws Exception {
        var llm = new HeldLlm();
        var adk = new InMemoryRunner(agent(llm));
        var one = adk.sessionService()
                .createSession(adk.appName(), "user-1", (Map<String, Object>) null, "session-1")
                .blockingGet();
        var other = adk.sessionService()
                .createSession(adk.appName(), "user-2", (Map<String, Object>) null, "session-2")
                .blockingGet();

        var held = turn(adk, other, "slow-other");
        assertThat(llm.slowEntered.await(5, TimeUnit.SECONDS)).isTrue();
        var gone = turn(adk, one, "hang-one");
        assertThat(llm.hangEntered.await(5, TimeUnit.SECONDS)).isTrue();
        gone.cancel();
        assertThat(replyOf(turn(adk, one, "fast-one"))).isEqualTo("reply-to:fast-one");

        llm.releaseSlow();
        assertThat(replyOf(held)).isEqualTo("reply-to:slow-other");
    }

    /**
     * A transition fails with no turn in flight. The failure still signals
     * the abort places (an aborted turn still unwinding would need them), but
     * nobody waits for them to be taken. The next turn waits before its input
     * goes in until the abort is taken, so a stale abort never meets the
     * input: on the stock agent, {@code WithdrawQueued} would take both and
     * the caller would never be answered. Here the abort is taken by a
     * transition delayed 300 ms, and the turn's input must be taken after it.
     */
    @Test
    void a_failure_between_turns_is_settled_before_the_next_input() throws Exception {
        var seen = new java.util.concurrent.ConcurrentHashMap<String, Long>();
        Place<Void> side = Place.of("side", Void.class);
        var net = PetriNet.builder("stale-abort")
                .place(AdkColours.USER_IN)
                .place(AdkColours.EVENT_OUT)
                .place(AdkColours.TURN_ABORT)
                .place(side)
                .transition(Transition.builder("Answer")
                        .inputs(Arc.In.one(AdkColours.USER_IN))
                        .outputs(Arc.Out.place(AdkColours.EVENT_OUT))
                        .action(ctx -> {
                            var said = ctx.input(AdkColours.USER_IN).text();
                            seen.put("input " + said, System.nanoTime());
                            ctx.output(AdkColours.EVENT_OUT, Event.builder().author(AGENT)
                                    .content(Content.builder().role("model")
                                            .parts(List.of(Part.fromText("reply-to:" + said))).build())
                                    .build());
                            return CompletableFuture.completedFuture(null);
                        })
                        .build())
                .transition(Transition.builder("TakeAbort")
                        .inputs(Arc.In.one(AdkColours.TURN_ABORT))
                        .timing(org.libpetri.core.Timing.delayed(java.time.Duration.ofMillis(300)))
                        .action(ctx -> {
                            ctx.input(AdkColours.TURN_ABORT);
                            seen.put("abort taken", System.nanoTime());
                            return CompletableFuture.completedFuture(null);
                        })
                        .build())
                .transition(Transition.builder("Side")
                        .inputs(Arc.In.one(side))
                        .action(ctx -> {
                            ctx.input(side);
                            throw new IllegalStateException("side work failed");
                        })
                        .build())
                .build();
        var adk = new InMemoryRunner(PetriAgent.builder(AGENT, registry, key -> PetriRunner.builder(net)
                        .environmentPlace(AdkColours.USER_IN)
                        .environmentPlace(side)
                        .orchestratorExecutor(EXECUTOR)
                        .start())
                .build());
        var session = session(adk);
        assertThat(replyOf(turn(adk, session, "first"))).isEqualTo("reply-to:first");
        var runner = registry.find(SessionKey.from(session)).orElseThrow();

        runner.signal(side).get(5, TimeUnit.SECONDS);   // fails with no turn in flight
        for (int i = 0; i < 200; i++) {
            if (!runner.snapshot().marking().getOrDefault(AdkColours.TURN_ABORT.name(), List.of())
                    .isEmpty()) break;
            Thread.sleep(5);
        }
        assertThat(replyOf(turn(adk, session, "second"))).isEqualTo("reply-to:second");
        // The abort was taken before the turn's input went in.
        assertThat(seen.keySet()).contains("abort taken");
        assertThat(seen.get("input second")).isAtLeast(seen.get("abort taken"));
    }

    /**
     * One action-binding map serves two instances of the agent in one net,
     * each with a model call in flight. Aborting instance {@code a} cancels
     * {@code a}'s call only: {@code b} still answers its own reply. Kept per
     * run alone, the abort also cancelled {@code b}'s call, whose turn then
     * failed.
     */
    @Test
    void an_abort_of_one_instance_cancels_only_its_own_work_on_a_shared_binding() throws Exception {
        var llm = new HeldLlm();
        var config = LlmAgentSubnet.Config.builder(AGENT, "fake-model")
                .dispatchExecutor(EXECUTOR)
                .build();
        var actions = LlmAgentSubnet.actionBindings(llm, config);
        var a = LlmAgentSubnet.DEF.instantiate("a").bindActions(actions);
        var b = LlmAgentSubnet.DEF.instantiate("b").bindActions(actions);
        Place<Content> userInB = Place.of("userInB", Content.class);
        var net = PetriNet.builder("two-of-one")
                .place(userInB)
                .compose(a, bind -> bind.bindPort("userIn", AdkColours.USER_IN)
                        .bindPort("eventOut", AdkColours.EVENT_OUT))
                .compose(b, bind -> bind.bindPort("userIn", userInB)
                        .bindPort("eventOut", AdkColours.EVENT_OUT))
                .build();
        try (var runner = PetriRunner.builder(net)
                .environmentPlace(AdkColours.USER_IN)
                .environmentPlace(userInB)
                .initialMarking(Map.of(
                        LlmAgentSubnet.turnPermitOf(a), List.of(Token.unit()),
                        LlmAgentSubnet.turnPermitOf(b), List.of(Token.unit())))
                .orchestratorExecutor(EXECUTOR)
                .start()) {
            var events = runner.adkEvents().test();
            var failures = runner.failures().test();
            runner.inject(AdkColours.USER_IN, said("hang-a")).get(5, TimeUnit.SECONDS);
            runner.inject(userInB, said("slow-b")).get(5, TimeUnit.SECONDS);
            assertThat(llm.hangEntered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(llm.slowEntered.await(5, TimeUnit.SECONDS)).isTrue();

            runner.signal(Place.of("a/" + AdkColours.TURN_ABORT.name(), Void.class))
                    .get(5, TimeUnit.SECONDS);
            awaitOnly(runner, Map.of("a/" + AdkColours.TURN_PERMIT.name(), 1), "b/");
            llm.releaseSlow();

            events.awaitCount(1);
            assertThat(events.values().stream().map(PetriAgentTurnsTest::textOf).toList())
                    .containsExactly("reply-to:slow-b");
            failures.assertNoValues();
        }
    }

    /**
     * The agent composed flat beside a side subnet, whose transition fails
     * while the agent's model call is in flight. That call ignores
     * cancellation (a model call bound without the stock agent's tracking)
     * and lands about 300 ms later. The net-wide {@code turnFailed} is the
     * agent's own port, so a failure of another part only aborts: the agent
     * waits for its call and drops it. Signalled {@code turnFailed} too, the
     * agent cleared the turn under the running call, and the call's late
     * answer answered the next turn, whose own call is slower.
     *
     * <p>Run flat ({@code compose(LlmAgentSubnet.DEF).compose(side)}) and
     * nested (the two composed into an {@code Assistant} subnet, composed
     * into the app), where the net records only the outer part for every
     * transition, so the side's failure looked like the agent's own.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void another_part_s_failure_does_not_clear_the_agent_s_turn_under_its_running_call(
            boolean nested) throws Exception {
        var called = new CountDownLatch(1);
        TransitionAction uncancellableCall = ctx -> {
            var request = ctx.input(LlmStepSubnet.Places.READY_TO_CALL);
            String said = request.contents().getLast().text();
            if (said.startsWith("late")) called.countDown();
            long delay = said.startsWith("late") ? 300 : 600;
            return CompletableFuture.runAsync(() -> {
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                ctx.output(LlmStepSubnet.Places.RAW_RESPONSE, LlmResponse.builder()
                        .content(Content.builder().role("model")
                                .parts(List.of(Part.fromText("reply-to:" + said))).build())
                        .build());
            }, EXECUTOR);
        };
        var side = SubnetDef.builder("Side")
                .place(SIDE_IN)
                .transition(Transition.builder("Side_Explode")
                        .inputs(Arc.In.one(SIDE_IN))
                        .build())
                .inputPort("sideIn", SIDE_IN)
                .build();
        var config = LlmAgentSubnet.Config.builder(AGENT, "fake-model")
                .dispatchExecutor(EXECUTOR)
                .build();
        var agentActions = new java.util.LinkedHashMap<>(LlmAgentSubnet.actionBindings(new HeldLlm(), config));
        agentActions.put(LlmStepSubnet.Transitions.LLM_CALL, uncancellableCall);
        TransitionAction explode = ctx -> {
            ctx.input(SIDE_IN);
            throw new IllegalStateException("side exploded");
        };
        var parts = PetriNet.builder("parts").compose(LlmAgentSubnet.DEF).compose(side).build();
        if (nested) {
            var ports = org.libpetri.core.Interface.builder();
            for (var port : LlmAgentSubnet.DEF.iface().ports()) ports.port(port);
            ports.inputPort("sideIn", SIDE_IN);
            var assistant = SubnetDef.fromNet(
                    PetriNet.builder("Assistant").compose(LlmAgentSubnet.DEF).compose(side).build(),
                    ports.build());
            parts = PetriNet.builder("App").compose(assistant).build();
        }
        var net = SubnetActions.bindComposed(parts, agentActions, Map.of("Side_Explode", explode));
        var agent = PetriAgent.builder(AGENT, registry, key -> PetriRunner.builder(net)
                        .environmentPlace(AdkColours.USER_IN)
                        .environmentPlace(SIDE_IN)
                        .orchestratorExecutor(EXECUTOR)
                        .start())
                .build();
        var adk = new InMemoryRunner(agent);
        var session = session(adk);

        var failing = turn(adk, session, "late-1");
        assertThat(called.await(5, TimeUnit.SECONDS)).isTrue();
        var runner = registry.find(SessionKey.from(session)).orElseThrow();
        runner.inject(SIDE_IN, "go").get(5, TimeUnit.SECONDS);
        assertThat(failing.await(5, TimeUnit.SECONDS)).isTrue();
        failing.assertError(Throwable.class);

        assertThat(replyOf(turn(adk, session, "later-2"))).isEqualTo("reply-to:later-2");
    }

    /**
     * A failure published as a turn starts ends that turn, and its abort may
     * be taken before the turn's input goes in: here the inject of the second
     * turn's input first fails a side transition, waits until the failure's
     * abort is gone, then injects. The turn still aborts its own input;
     * otherwise that input ran with nobody waiting for it and its answer
     * reached the next turn, and every later turn answered the one before.
     */
    @Test
    void a_failure_as_a_turn_starts_does_not_leave_its_input_running() throws Exception {
        Place<Void> poke = Place.of("poke", Void.class);
        var side = SubnetDef.builder("Poke")
                .place(poke)
                .transition(Transition.builder("Poke_Fail")
                        .inputs(Arc.In.one(poke))
                        .build())
                .inputPort("poke", poke)
                .build();
        var config = LlmAgentSubnet.Config.builder(AGENT, "fake-model")
                .dispatchExecutor(EXECUTOR)
                .build();
        TransitionAction pokeFail = ctx -> {
            ctx.input(poke);
            throw new IllegalStateException("a failure between turns");
        };
        var net = SubnetActions.bindComposed(
                PetriNet.builder("app").compose(LlmAgentSubnet.DEF).compose(side).build(),
                LlmAgentSubnet.actionBindings(new HeldLlm(), config), Map.of("Poke_Fail", pokeFail));
        PetriRunner.ExecutorFactory failingAsTurnTwoStarts = spec -> {
            var real = PetriRunner.ExecutorFactory.bitmap().build(spec);
            var pokeEnv = spec.envPlaces().stream()
                    .filter(env -> env.place().equals(poke))
                    .findFirst().orElseThrow();
            return (PetriNetExecutor) java.lang.reflect.Proxy.newProxyInstance(
                    PetriNetExecutor.class.getClassLoader(), new Class<?>[] {PetriNetExecutor.class},
                    (proxy, method, args) -> {
                        if (method.getName().equals("inject")
                                && args[0] instanceof EnvironmentPlace<?> env
                                && env.place().equals(AdkColours.USER_IN)
                                && args[1] instanceof Content said
                                && said.text().equals("q2")) {
                            @SuppressWarnings("unchecked")
                            var signal = (EnvironmentPlace<Void>) pokeEnv;
                            real.inject(signal, Token.unit());
                            Thread.sleep(200);
                        }
                        try {
                            return method.invoke(real, args);
                        } catch (java.lang.reflect.InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
        };
        var adk = new InMemoryRunner(PetriAgent.builder(AGENT, registry, key -> PetriRunner.builder(net)
                        .environmentPlace(AdkColours.USER_IN)
                        .environmentPlace(poke)
                        .executorFactory(failingAsTurnTwoStarts)
                        .orchestratorExecutor(EXECUTOR)
                        .start())
                .build());
        var session = session(adk);

        assertThat(replyOf(turn(adk, session, "q1"))).isEqualTo("reply-to:q1");
        var failing = turn(adk, session, "q2");
        assertThat(failing.await(5, TimeUnit.SECONDS)).isTrue();
        failing.assertError(Throwable.class);
        for (var q : List.of("q3", "q4", "q5")) {
            assertThat(replyOf(turn(adk, session, q))).isEqualTo("reply-to:" + q);
        }
    }

    /**
     * A net written to the plain turn contract: {@code Cancel} takes an abort
     * only while a turn is active, and nothing drops an abort that comes while
     * idle. A failure mid-turn aborts that turn once. Aborted again by the
     * failed turn itself, the second abort stayed on its place, and the next
     * turn was cancelled as soon as it started and never answered.
     */
    @Test
    void a_failed_turn_is_aborted_once() throws Exception {
        Place<Void> active = Place.of("active", Void.class);
        Place<String> work = Place.of("work", String.class);
        Place<String> done = Place.of("done", String.class);
        var net = PetriNet.builder("plain-turns")
                .transition(Transition.builder("Start")
                        .inputs(Arc.In.one(AdkColours.USER_IN), Arc.In.one(AdkColours.TURN_PERMIT))
                        .outputs(Arc.Out.and(active, work))
                        .action(ctx -> {
                            ctx.output(active, (Void) null);
                            ctx.output(work, ctx.input(AdkColours.USER_IN).text());
                            return CompletableFuture.completedFuture(null);
                        })
                        .build())
                .transition(Transition.builder("Work")
                        .inputs(Arc.In.one(work))
                        .outputs(Arc.Out.place(done))
                        .action(ctx -> CompletableFuture.runAsync(() -> {
                            String said = ctx.input(work);
                            if (said.equals("boom")) throw new IllegalStateException("work failed");
                            ctx.output(done, said);
                        }, EXECUTOR))
                        .build())
                .transition(Transition.builder("Answer")
                        .inputs(Arc.In.one(active), Arc.In.one(done))
                        .outputs(Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT))
                        .action(ctx -> {
                            ctx.input(active);
                            ctx.output(AdkColours.EVENT_OUT, Event.builder().author(AGENT)
                                    .content(Content.builder().role("model")
                                            .parts(List.of(Part.fromText("re:" + ctx.input(done))))
                                            .build())
                                    .build());
                            ctx.output(AdkColours.TURN_PERMIT, (Void) null);
                            return CompletableFuture.completedFuture(null);
                        })
                        .build())
                .transition(Transition.builder("Cancel")
                        .inputs(Arc.In.one(AdkColours.TURN_ABORT), Arc.In.one(active))
                        .outputs(Arc.Out.place(AdkColours.TURN_PERMIT))
                        .priority(30)
                        .action(ctx -> {
                            ctx.input(AdkColours.TURN_ABORT);
                            ctx.input(active);
                            ctx.output(AdkColours.TURN_PERMIT, (Void) null);
                            return CompletableFuture.completedFuture(null);
                        })
                        .build())
                .build();
        var adk = new InMemoryRunner(agent(net,
                Map.of(AdkColours.TURN_PERMIT, List.of(Token.unit()))));
        var session = session(adk);

        var failing = turn(adk, session, "boom");
        assertThat(failing.await(5, TimeUnit.SECONDS)).isTrue();
        failing.assertError(Throwable.class);
        var runner = registry.find(SessionKey.from(session)).orElseThrow();

        assertThat(replyOf(turn(adk, session, "hello"))).isEqualTo("re:hello");
        assertThat(runner.snapshot().marking().getOrDefault(AdkColours.TURN_ABORT.name(), List.of()))
                .isEmpty();
    }

    /**
     * A failure between turns whose delivery an earlier subscriber of the
     * runner's failures holds while the next turn starts. That turn
     * subscribed after the delivery began, so it never heard the failure, and
     * found no failure marked: its input went in, the failure's abort then
     * withdrew it, and the turn never answered. Here the subscriber holds the
     * delivery until the turn's input goes in (or a second has passed): the
     * turn waits for the failure to be handled, settles its signals, and
     * answers itself, and so does the turn after it.
     */
    @Test
    void a_failure_delivered_as_the_next_turn_starts_does_not_take_that_turn_s_input()
            throws Exception {
        var held = new CountDownLatch(1);
        var q2In = new CountDownLatch(1);
        var adk = new InMemoryRunner(pokeAgent(() -> {
            held.countDown();
            q2In.await(1, TimeUnit.SECONDS);
        }, q2In));
        var session = session(adk);
        assertThat(replyOf(turn(adk, session, "q1"))).isEqualTo("reply-to:q1");
        var runner = registry.find(SessionKey.from(session)).orElseThrow();

        runner.signal(POKE).get(5, TimeUnit.SECONDS);
        assertThat(held.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(replyOf(turn(adk, session, "q2"))).isEqualTo("reply-to:q2");
        assertThat(replyOf(turn(adk, session, "q3"))).isEqualTo("reply-to:q3");
    }

    /**
     * A failure between turns published while an earlier subscriber of the
     * runner's failures keeps the orchestrator busy, so it is handled only as
     * the next turn starts. It is settled before that turn's input goes in,
     * and the turn does not count it as its own: it answers itself, and so
     * does the turn after it.
     */
    @Test
    void a_failure_handled_late_before_a_turn_does_not_fail_that_turn() throws Exception {
        var held = new CountDownLatch(1);
        var adk = new InMemoryRunner(pokeAgent(() -> {
            held.countDown();
            Thread.sleep(300);
        }, new CountDownLatch(1)));
        var session = session(adk);
        assertThat(replyOf(turn(adk, session, "q1"))).isEqualTo("reply-to:q1");
        var runner = registry.find(SessionKey.from(session)).orElseThrow();

        runner.signal(POKE).get(5, TimeUnit.SECONDS);
        assertThat(held.await(5, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(50);   // the failure is published, not yet handled
        assertThat(replyOf(turn(adk, session, "q2"))).isEqualTo("reply-to:q2");
        assertThat(replyOf(turn(adk, session, "q3"))).isEqualTo("reply-to:q3");
    }

    /**
     * The agent composed flat with a part of its own that consumes the
     * net-wide {@code turnFailed} too, or with a transition of no subnet that
     * does: one place cannot route a failure to its owner, so the agent
     * refuses the net when it wires the session's runner, and closes it.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_net_where_two_parts_consume_turn_failed_is_refused(boolean partless) throws Exception {
        var config = LlmAgentSubnet.Config.builder(AGENT, "fake-model")
                .dispatchExecutor(EXECUTOR)
                .build();
        var handle = Transition.builder("Other_Handle")
                .inputs(Arc.In.one(AdkColours.TURN_FAILED))
                .build();
        var builder = PetriNet.builder("two-owners").compose(LlmAgentSubnet.DEF);
        if (partless) {
            builder.transition(handle);
        } else {
            builder.compose(SubnetDef.builder("Other")
                    .place(AdkColours.TURN_FAILED)
                    .transition(handle)
                    .inputPort("turnFailed", AdkColours.TURN_FAILED)
                    .build());
        }
        TransitionAction take = ctx -> {
            ctx.input(AdkColours.TURN_FAILED);
            return CompletableFuture.completedFuture(null);
        };
        var net = SubnetActions.bindComposed(builder.build(),
                LlmAgentSubnet.actionBindings(new HeldLlm(), config), Map.of("Other_Handle", take));
        var started = new java.util.ArrayList<PetriRunner>();
        var adk = new InMemoryRunner(PetriAgent.builder(AGENT, registry, key -> {
                    var runner = PetriRunner.builder(net)
                            .environmentPlace(AdkColours.USER_IN)
                            .orchestratorExecutor(EXECUTOR)
                            .start();
                    started.add(runner);
                    return runner;
                })
                .build());
        var session = session(adk);

        var error = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        try {
            adk.runAsync(session.userId(), session.id(), said("q1"), RunConfig.builder().build())
                    .timeout(5, TimeUnit.SECONDS)
                    .blockingSubscribe(e -> { }, error::set);
        } catch (RuntimeException e) {
            error.set(e);
        }
        Throwable refused = error.get();
        while (refused != null && !(refused instanceof IllegalArgumentException)) {
            refused = refused.getCause();
        }
        assertThat(refused).isNotNull();
        assertThat(refused).hasMessageThat()
                .contains(partless ? "[no subnet: Other_Handle]" : "[Other: Other_Handle]");
        assertThat(refused).hasMessageThat().contains("Instantiate those parts");
        assertThat(registry.find(SessionKey.from(session))).isEmpty();
        assertThat(started).hasSize(1);
        var closed = started.getFirst();
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, closed::snapshot);
    }

    // ======================== Fixtures ========================

    private static final Place<Void> POKE = Place.of("poke", Void.class);

    /** A latch-style step that may throw {@link InterruptedException}. */
    @FunctionalInterface
    private interface Hold {
        void run() throws InterruptedException;
    }

    /**
     * The agent composed flat with a {@code Poke} part whose transition fails.
     * Each runner's first subscriber of its failures runs {@code hold} on a
     * failure (on the orchestrator, before the agent's own handler), and
     * {@code q2In} counts down when the input "q2" goes in.
     */
    private PetriAgent pokeAgent(Hold hold, CountDownLatch q2In) {
        var side = SubnetDef.builder("Poke")
                .place(POKE)
                .transition(Transition.builder("Poke_Fail")
                        .inputs(Arc.In.one(POKE))
                        .build())
                .inputPort("poke", POKE)
                .build();
        var config = LlmAgentSubnet.Config.builder(AGENT, "fake-model")
                .dispatchExecutor(EXECUTOR)
                .build();
        TransitionAction pokeFail = ctx -> {
            ctx.input(POKE);
            throw new IllegalStateException("a failure between turns");
        };
        var net = SubnetActions.bindComposed(
                PetriNet.builder("app").compose(LlmAgentSubnet.DEF).compose(side).build(),
                LlmAgentSubnet.actionBindings(new HeldLlm(), config), Map.of("Poke_Fail", pokeFail));
        PetriRunner.ExecutorFactory seeingQ2 = spec -> {
            var real = PetriRunner.ExecutorFactory.bitmap().build(spec);
            return (PetriNetExecutor) java.lang.reflect.Proxy.newProxyInstance(
                    PetriNetExecutor.class.getClassLoader(), new Class<?>[] {PetriNetExecutor.class},
                    (proxy, method, args) -> {
                        try {
                            return method.invoke(real, args);
                        } catch (java.lang.reflect.InvocationTargetException e) {
                            throw e.getCause();
                        } finally {
                            if (method.getName().equals("inject")
                                    && args[1] instanceof Content said
                                    && "q2".equals(said.text())) {
                                q2In.countDown();
                            }
                        }
                    });
        };
        return PetriAgent.builder(AGENT, registry, key -> {
                    var runner = PetriRunner.builder(net)
                            .environmentPlace(AdkColours.USER_IN)
                            .environmentPlace(POKE)
                            .executorFactory(seeingQ2)
                            .orchestratorExecutor(EXECUTOR)
                            .start();
                    runner.failures().subscribe(failure -> {
                        try {
                            hold.run();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    });
                    return runner;
                })
                .build();
    }


    private static final String HANGING_TOOL = "hanging_tool";
    private static final String COUNTED_TOOL = "counted_tool";
    private static final Place<String> SIDE_IN = Place.of("sideIn", String.class);

    private static final Place<Content> NEVER = Place.of("never", Content.class);

    private static Instance<Void> instance(String prefix, BaseLlm llm) {
        var config = LlmAgentSubnet.Config.builder(AGENT, "fake-model")
                .dispatchExecutor(EXECUTOR)
                .build();
        return LlmAgentSubnet.DEF.instantiate(prefix)
                .bindActions(LlmAgentSubnet.actionBindings(llm, config));
    }

    private PetriAgent agent(PetriNet net, Map<Place<?>, List<Token<?>>> seed) {
        return PetriAgent.builder(AGENT, registry, key -> PetriRunner.builder(net)
                        .environmentPlace(AdkColours.USER_IN)
                        .initialMarking(seed)
                        .orchestratorExecutor(EXECUTOR)
                        .start())
                .build();
    }

    /**
     * The runner takes each {@code EVENT_OUT} token once its event is sent,
     * so a session's marking does not grow by one event per turn.
     */
    @Test
    void a_long_session_keeps_no_sent_events() throws Exception {
        var adk = new InMemoryRunner(agent(new HeldLlm()));
        var session = session(adk);
        for (int i = 0; i < 6; i++) {
            assertThat(replyOf(turn(adk, session, "fast-" + i))).isEqualTo("reply-to:fast-" + i);
        }

        var runner = registry.find(SessionKey.from(session)).orElseThrow();
        int kept = -1;
        for (int i = 0; i < 500 && kept != 0; i++) {
            if (i > 0) Thread.sleep(10);
            kept = runner.snapshot().marking()
                    .getOrDefault(AdkColours.EVENT_OUT.name(), List.of()).size();
        }
        assertThat(kept).isEqualTo(0);
    }

    /**
     * Answers {@code reply-to:<said>}; a {@code slow} message waits for
     * {@link #releaseSlow}, a {@code fail} message fails the call, a
     * {@code hang} message is never answered, a {@code tool} message calls
     * {@link #HANGING_TOOL}, and a {@code tools} message calls it and then
     * {@link #COUNTED_TOOL}.
     */
    private static final class HeldLlm extends BaseLlm {
        final CountDownLatch slowEntered = new CountDownLatch(1);
        final CountDownLatch hangEntered = new CountDownLatch(1);
        private final CompletableFuture<Boolean> slow = new CompletableFuture<>();

        HeldLlm() {
            super("held");
        }

        void releaseSlow() {
            slow.complete(true);
        }

        @Override
        public Flowable<LlmResponse> generateContent(LlmRequest request, boolean stream) {
            String said = request.contents().getLast().text();
            var reply = LlmResponse.builder()
                    .content(Content.builder().role("model")
                            .parts(List.of(Part.fromText("reply-to:" + said))).build())
                    .build();
            if (said.startsWith("fail")) {
                return Flowable.error(new IllegalStateException("model exploded"));
            }
            if (said.startsWith("hang")) {
                // A model call that never returns.
                return Flowable.<LlmResponse>never().doOnSubscribe(s -> hangEntered.countDown());
            }
            if (said.startsWith("tools")) {
                return Flowable.just(LlmResponse.builder()
                        .content(Content.builder().role("model").parts(List.of(
                                Part.builder().functionCall(FunctionCall.builder()
                                        .name(HANGING_TOOL).id("c1").build()).build(),
                                Part.builder().functionCall(FunctionCall.builder()
                                        .name(COUNTED_TOOL).id("c2").build()).build())).build())
                        .build());
            }
            if (said.startsWith("tool")) {
                return Flowable.just(LlmResponse.builder()
                        .content(Content.builder().role("model").parts(List.of(Part.builder()
                                .functionCall(FunctionCall.builder().name(HANGING_TOOL).id("c1").build())
                                .build())).build())
                        .build());
            }
            if (said.startsWith("q")) {
                // Answers a moment later, after the turn that asked is gone.
                return Flowable.just(reply).delay(100, TimeUnit.MILLISECONDS);
            }
            if (!said.startsWith("slow")) {
                return Flowable.just(reply);
            }
            slowEntered.countDown();
            return Single.fromCompletionStage(slow).map(released -> reply).toFlowable();
        }

        @Override
        public BaseLlmConnection connect(LlmRequest request) {
            throw new UnsupportedOperationException();
        }
    }

    private PetriAgent agent(BaseLlm llm) {
        var config = LlmAgentSubnet.Config.builder(AGENT, "fake-model")
                .dispatchExecutor(EXECUTOR)
                .build();
        var net = PetriNet.builder("agent-net")
                .compose(LlmAgentSubnet.DEF)
                .build()
                .bindActions(LlmAgentSubnet.actionBindings(llm, config));
        return PetriAgent.builder(AGENT, registry, key -> PetriRunner.builder(net)
                        .environmentPlace(AdkColours.USER_IN)
                        .orchestratorExecutor(EXECUTOR)
                        .start())
                .build();
    }

    /**
     * ADK 2.0's {@code Runner} applies the app's {@code FileUriPolicy} to the
     * caller's message before the agent runs, and {@code USER_IN} receives the
     * message it admitted. By default a file URI becomes a text placeholder and
     * the turn still runs; nothing in the net has to check it again.
     */
    @Test
    void user_in_receives_the_message_as_the_runners_file_uri_policy_admitted_it() throws Exception {
        var received = new CompletableFuture<Content>();
        var net = PetriNet.builder("file-uri")
                .place(AdkColours.USER_IN)
                .place(AdkColours.EVENT_OUT)
                .transition(Transition.builder("Answer")
                        .inputs(Arc.In.one(AdkColours.USER_IN))
                        .outputs(Arc.Out.place(AdkColours.EVENT_OUT))
                        .action(ctx -> {
                            received.complete(ctx.input(AdkColours.USER_IN));
                            ctx.output(AdkColours.EVENT_OUT, Event.builder().author(AGENT)
                                    .content(Content.builder().role("model")
                                            .parts(List.of(Part.fromText("seen"))).build())
                                    .build());
                            return CompletableFuture.completedFuture(null);
                        })
                        .build())
                .build();
        var adk = new InMemoryRunner(PetriAgent.builder(AGENT, registry, key -> PetriRunner.builder(net)
                        .environmentPlace(AdkColours.USER_IN)
                        .orchestratorExecutor(EXECUTOR)
                        .start())
                .build());
        var session = session(adk);
        var message = Content.builder().role("user").parts(List.of(Part.fromText("look"),
                Part.fromUri("gs://another-bucket/secret.png", "image/png"))).build();
        var turn = adk.runAsync(session.userId(), session.id(), message, RunConfig.builder().build()).test();

        assertThat(replyOf(turn)).isEqualTo("seen");
        List<Part> parts = received.get(5, TimeUnit.SECONDS).parts().orElseThrow();
        assertThat(parts).hasSize(2);
        assertThat(parts.get(0).text()).hasValue("look");
        assertThat(parts.get(1).fileData()).isEmpty();
        assertThat(parts.get(1).text()).isPresent();
    }

    /**
     * A policy that checks all content would be applied by ADK inside
     * {@code BaseLlmFlow}, which a net's model calls never pass through, so
     * PetriAgent refuses it instead of silently not applying it. No runner
     * is created.
     */
    @Test
    void a_file_uri_policy_that_checks_all_content_is_refused() throws Exception {
        var adk = com.google.adk.runner.Runner.builder()
                .agent(agent(new HeldLlm()))
                .appName("app")
                .sessionService(new com.google.adk.sessions.InMemorySessionService())
                .fileUriPolicy(com.google.adk.models.FileUriPolicy.builder().checkAllContent().build())
                .build();
        var session = adk.sessionService()
                .createSession("app", "user-1", (Map<String, Object>) null, "session-1").blockingGet();
        var turn = turn(adk, session, "hi");
        assertThat(turn.await(5, TimeUnit.SECONDS)).isTrue();
        turn.assertError(UnsupportedOperationException.class);
        assertThat(registry.find(SessionKey.from(session))).isEmpty();
    }

    private static Session session(InMemoryRunner adk) {
        return adk.sessionService()
                .createSession(adk.appName(), "user-1", (Map<String, Object>) null, "session-1")
                .blockingGet();
    }

    private static TestSubscriber<Event> turn(Runner adk, Session session, String said) {
        var message = Content.builder().role("user").parts(List.of(Part.fromText(said))).build();
        return adk.runAsync(session.userId(), session.id(), message, RunConfig.builder().build())
                .test();
    }

    private static String replyOf(TestSubscriber<Event> turn) throws InterruptedException {
        assertThat(turn.await(5, TimeUnit.SECONDS)).isTrue();
        turn.assertNoErrors();
        return turn.values().stream()
                .filter(e -> AGENT.equals(e.author()))
                .map(PetriAgentTurnsTest::textOf)
                .reduce((a, b) -> b)
                .orElseThrow();
    }

    private static String textOf(Event e) {
        return e.content().map(Content::text).orElse("");
    }

    /** Waits until the session's net, egress aside, holds its permit and nothing else. */
    private static void awaitOnlyThePermit(PetriRunner runner) throws InterruptedException {
        awaitOnly(runner, AdkColours.TURN_PERMIT.name());
    }

    /**
     * Waits until the places whose name does not start with {@code ignored}
     * (egress aside) hold {@code expected} and nothing else.
     */
    private static void awaitOnly(PetriRunner runner, Map<String, Integer> expected, String ignored)
            throws InterruptedException {
        Map<String, Integer> resting = Map.of();
        for (int i = 0; i < 500 && !resting.equals(expected); i++) {
            if (i > 0) Thread.sleep(10);
            var now = new java.util.TreeMap<String, Integer>();
            runner.snapshot().marking().forEach((place, tokens) -> {
                if (!tokens.isEmpty() && !place.equals(AdkColours.EVENT_OUT.name())
                        && !place.startsWith(ignored)) {
                    now.put(place, tokens.size());
                }
            });
            resting = now;
        }
        assertThat(resting).isEqualTo(expected);
    }

    private static Content said(String text) {
        return Content.builder().role("user").parts(List.of(Part.fromText(text))).build();
    }

    /** Waits until the session's net, egress aside, holds one token on {@code permit} and nothing else. */
    private static void awaitOnly(PetriRunner runner, String permit) throws InterruptedException {
        var expected = Map.of(permit, 1);
        Map<String, Integer> resting = Map.of();
        for (int i = 0; i < 500 && !resting.equals(expected); i++) {
            if (i > 0) Thread.sleep(10);
            var now = new java.util.TreeMap<String, Integer>();
            runner.snapshot().marking().forEach((place, tokens) -> {
                if (!tokens.isEmpty() && !place.equals(AdkColours.EVENT_OUT.name())) {
                    now.put(place, tokens.size());
                }
            });
            resting = now;
        }
        assertThat(resting).isEqualTo(expected);
    }
}
