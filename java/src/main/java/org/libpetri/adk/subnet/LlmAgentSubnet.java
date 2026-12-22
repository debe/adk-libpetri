package org.libpetri.adk.subnet;

import com.google.adk.events.Event;
import com.google.adk.models.BaseLlm;
import com.google.adk.tools.BaseTool;
import com.google.adk.tools.ToolContext;
import com.google.genai.types.Content;
import com.google.genai.types.FunctionCall;
import com.google.genai.types.Part;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;
import java.util.function.Function;
import org.libpetri.core.Arc;
import org.libpetri.core.Instance;
import org.libpetri.core.Interface;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.SubnetDef;
import org.libpetri.core.Transition;
import org.libpetri.core.TransitionAction;
import org.libpetri.adk.colours.AdkColours;

/**
 * Stock LLM-agent subnet — composes {@link LlmStepSubnet},
 * {@link RouterSubnet}'s route transition and {@link ToolDispatchSubnet} into
 * a complete LLM↔tool feedback loop with a structural reask budget, run one
 * turn at a time under a turn permit.
 *
 * <h2>Boundary (interface ports)</h2>
 * <ul>
 *   <li>{@code userIn}      — input,  {@link AdkColours#USER_IN}</li>
 *   <li>{@code turnAbort}   — input,  {@link AdkColours#TURN_ABORT}: abandon
 *       the turn in flight (signalled by {@code PetriAgent} when a turn's
 *       caller goes before its answer)</li>
 *   <li>{@code turnFailed}  (input)  {@link AdkColours#TURN_FAILED}: the turn
 *       in flight failed (signalled by {@code PetriAgent} on a transition
 *       failure)</li>
 *   <li>{@code eventOut}    — output, {@link AdkColours#EVENT_OUT}</li>
 *   <li>{@code transfer}    — output, {@link AdkColours#TRANSFER}
 *       (parent net demuxes via {@code Out.xor} over per-agent places)</li>
 * </ul>
 * <p>The net also holds {@link AdkColours#TURN_PERMIT}, which must carry one
 * token when the net starts. {@code PetriRunner} seeds it; a bare libpetri
 * executor needs it in its initial marking. {@code DEF.instantiate(prefix)}
 * renames it to {@code prefix/turnPermit}, which {@code PetriRunner} does not
 * seed: name it in {@code initialMarking} ({@link #turnPermitOf(Instance)}
 * finds it), or the start fails. Leave the instance's {@code turnAbort} and
 * {@code turnFailed} ports unbound: they become its own
 * {@code prefix/turnAbort} and {@code prefix/turnFailed}, which
 * {@code PetriRunner} declares and {@code PetriAgent} signals (see Abort and
 * Failure below).
 *
 * <h2>Topology</h2>
 * <pre>
 *   [USER_IN] + [TURN_PERMIT] --T_StartTurn--> Out.and([TURN_ACTIVE], [TURN_INPUT], [STEP_BUSY])
 *   [TURN_INPUT] --T_BuildPrompt--> Out.and([LLM_REQUEST], [REASK_BUDGET]*N, [CONVERSATION])
 *
 *   [LLM_REQUEST]  --LlmStepSubnet--> [LLM_RESPONSE]
 *   [LLM_RESPONSE] --Router_Route---> Out.xor([TOOL_CALLS], [HANDOFF], [ANSWER])
 *   [TOOL_CALLS]   --ToolDispatchSubnet--> [TOOL_RESULTS]
 *
 *   [TOOL_RESULTS] + [REASK_BUDGET] + [CONVERSATION]
 *                  --T_ReAsk (prio 10)--> Out.and([LLM_REQUEST], [CONVERSATION])
 *   [TOOL_RESULTS] + inhibitor(REASK_BUDGET)
 *                  --T_ReAskExhaustedFallback (prio -10)--> [ANSWER] (canned)
 *
 *   [ANSWER]  + [TURN_ACTIVE] + [CONVERSATION] + [STEP_BUSY], reset(REASK_BUDGET)
 *                  --T_EmitAnswer--> Out.and([EVENT_OUT], [TURN_PERMIT])
 *   [HANDOFF] + [TURN_ACTIVE] + [CONVERSATION] + [STEP_BUSY], reset(REASK_BUDGET)
 *                  --T_EmitTransfer--> Out.and([TRANSFER], [TURN_PERMIT])
 *
 *   [TURN_ABORT] + [USER_IN] + inhibitor(TURN_ACTIVE)
 *                                         --T_WithdrawQueued (prio 31)--> (nothing)
 *   (all prio 30)
 *   [TURN_ABORT] + [TURN_ACTIVE]          --T_AbortTurn--> [ABORTED]
 *   [q] + [STEP_BUSY], read(ABORTED)      --T_DropLate_&lt;q&gt;--> (nothing), per chain place q
 *   [ABORTED] + inhibitor(STEP_BUSY), reset(REASK_BUDGET, CONVERSATION)
 *                                         --T_ReleaseAborted--> [TURN_PERMIT]
 *   [TURN_ABORT] + read(ABORTED)          --T_DropAbortWhileAborting--> (nothing)
 *   [TURN_ABORT] + read(TURN_PERMIT)      --T_DropAbort--> (nothing)
 *   [TURN_FAILED] + [TURN_ACTIVE], reset(the turn's places) --T_FailTurn--> [TURN_PERMIT]
 *   [TURN_FAILED] + [ABORTED], reset(the turn's places)     --T_FailAborted--> [TURN_PERMIT]
 *   [TURN_FAILED] + read(TURN_PERMIT)     --T_DropFailed--> (nothing)
 *
 *   (streaming agent only)
 *   [CHUNK] + read(TURN_ACTIVE) --LlmStreamingStep_EmitChunk (prio 20)--> Out.xor([EVENT_OUT], [LLM_RESPONSE], [UNSENT_PARTIAL])
 *   [UNSENT_PARTIAL]         --LlmStreamingStep_DropUnsent (prio 20)--> (nothing)
 *   [CHUNK] + read(ABORTED)  --T_DropLateChunk (prio 30)--> Out.xor([LLM_RESPONSE], [LATE_PARTIAL])
 *   [LATE_PARTIAL]           --T_DropLatePartial (prio 30)--> (nothing)
 *   FailTurn and FailAborted also reset CHUNK and LATE_PARTIAL
 * </pre>
 *
 * <h2>One turn at a time</h2>
 * <p>{@code StartTurn} consumes the session's single {@link AdkColours#TURN_PERMIT}
 * and only a turn's end returns it, so a second {@code USER_IN} that arrives
 * while a turn is still in its tool loop waits on {@code USER_IN} until that
 * turn has ended. Turns used to be told apart by position alone: an
 * overlapping input reset the conversation and the budget of the turn still
 * in flight, which then answered with the newcomer's turns, or left both
 * conversations on the place. Every way a turn ends goes through one of
 * five transitions, and each returns the permit: {@code EmitAnswer} (the
 * router's answer, a model-error recovery, a {@code BeforeModel}
 * short-circuit, or the reask-exhausted fallback), {@code EmitTransfer},
 * {@code ReleaseAborted}, {@code FailTurn} and {@code FailAborted}. The
 * permit-moving transitions only move tokens, so none of them can fail and
 * lose it; {@code BuildPrompt}, which can, runs after {@code StartTurn} has
 * handed the turn its {@code TURN_ACTIVE} token.
 *
 * <h2>The step chain</h2>
 * <p>A turn's work is one token moving through its chain places
 * ({@code TURN_INPUT}, the step's places, the tool round's, {@code ANSWER}
 * or {@code HANDOFF}), or in flight in an action between them.
 * {@link Places#STEP_BUSY} marks that the chain owes a result:
 * {@code StartTurn} marks it with the permit, and the emit or a drop
 * consumes it with the chain's last token.
 *
 * <h2>Abort</h2>
 * <p>{@code AbortTurn} ends the turn for its caller at once, but keeps the
 * permit while the chain owes a result: an LLM call or a tool round in
 * flight lands later, and {@code DropLate_<q>} drops it where it lands
 * (above every step, the streaming step's chunk emission included; that
 * emission also reads {@code TURN_ACTIVE}, so a chunk queued in the very
 * firing pass the abort lands in is not emitted either). Only
 * then does {@code ReleaseAborted} hand the permit on and clear the
 * conversation and budget, so an aborted turn's late answer never reaches
 * the next turn, which the stock proofs check with aborts arriving at any
 * point. An abort that finds no turn in flight but an input queued is that
 * input's: {@code WithdrawQueued} takes both, so a turn aborted before it
 * started never starts, whether it waits behind an aborting turn or lands
 * in one pass with its abort while the permit is at rest (it ranks above
 * {@code DropAbort} and {@code StartTurn}). {@code DropAbort} drops an
 * abort that finds nothing queued and no turn in flight, and
 * {@code DropAbortWhileAborting} one that arrives while a turn is aborting
 * already with nothing queued.
 *
 * <p>With the stock action bindings ({@link #actionBindings}),
 * {@code AbortTurn} also cancels the work the turn waits on, so it lands at
 * once: a model call on the step's error branch, a tool round as one error
 * result per call (each running tool's thread interrupted), a stream as an
 * empty terminal chunk. A model call or tool that never returns no longer
 * holds the session; whatever it still returns is dropped.
 *
 * <h2>Failure</h2>
 * <p>A failed transition consumes its inputs and produces nothing
 * (EXEC-031), so the chain's token is gone and nothing will land.
 * {@code PetriAgent} signals {@link AdkColours#TURN_ABORT} and then
 * {@link AdkColours#TURN_FAILED} on every failure of the agent's own
 * transitions (an instance's own places, below): {@code AbortTurn} then
 * {@code FailAborted} (or, both landing in one pass, {@code FailTurn} and
 * {@code DropAbort}) clear the turn and return the permit at once, and
 * {@code DropFailed} drops the signal when the turn has ended already. An
 * abort alone would not do on this net: the aborted turn would wait for a
 * result that never lands.
 *
 * <p>{@code TURN_FAILED} asserts that the turn's work is gone, so it must
 * only reach an agent whose own transition failed. An instance composed
 * through {@code DEF.instantiate(prefix)} keeps its {@code turnFailed} port
 * unbound, so it is the instance's own {@code prefix/turnFailed}, and
 * {@code PetriAgent} signals it only for a failure of a transition named
 * {@code prefix/...}. Bound to the net-wide {@link AdkColours#TURN_FAILED},
 * a failure elsewhere would end its turn while its LLM call is still in
 * flight, and that call's late answer would reach the next turn.
 *
 * <p>Its {@code turnAbort} port stays unbound for the same reason the other
 * way round: {@code PetriAgent} signals every abort place, the net-wide one
 * and each instance's {@code prefix/turnAbort}, so each agent hears the abort
 * on its own place. Two agents bound to one shared {@code TURN_ABORT} would
 * race for it, and an idle one's {@code DropAbort} could take it ahead of the
 * busy one's {@code AbortTurn}, whose late answer would then reach the next
 * turn.
 *
 * <h2>Reask-budget invariant</h2>
 * <p>{@code BuildPrompt} seeds {@code N} unit tokens on {@link Places#REASK_BUDGET}
 * (the configured budget). Each LLM↔tool re-ask consumes one. When the place
 * is empty, the inhibitor-guarded fallback transition answers with the
 * configured {@code fallbackContent} — terminating the loop. Whichever
 * transition ends the turn resets the place, so no allowance outlives its
 * turn, and the permit keeps a second turn from seeding while one is
 * running. The decision lives in the marking and priority, never in
 * action-level branching.
 *
 * <h2>Composition pattern</h2>
 * <p>{@code SubnetDef.Builder} doesn't expose {@code .compose()}; the
 * body net is constructed via {@link PetriNet.Builder#compose} for the
 * step and dispatch subnets plus {@link PetriNet.Builder#transition} for
 * the router's transition (aimed at {@link Places#ANSWER} and {@link Places#HANDOFF})
 * and the agent's own transitions, then wrapped via
 * {@link SubnetDef#fromNet(PetriNet, Interface)}.
 *
 * <h2>This is a convenience template, not the framework</h2>
 * <p>{@code LlmAgentSubnet} is one possible LLM-agent shape — it
 * bundles the most common pattern (prompt-build + LLM call + router +
 * tool dispatch + reask-budget feedback loop) into a ready-to-use
 * {@link SubnetDef}. Users are free (and expected) to compose their own
 * subnets directly via {@link PetriNet.Builder#compose} +
 * {@link SubnetDef#fromNet(PetriNet, Interface)}, mixing the stock
 * building blocks with their own transitions to express any
 * agent topology they want — different callback shapes, custom tool
 * dependency graphs, parallel LLM branches, etc. The framework is the
 * composition primitives; the stock subnets are just examples that
 * happen to work for common cases.
 */
public final class LlmAgentSubnet {

    public static final String NAME = "LlmAgent";

    public static final class Transitions {
        public static final String START_TURN                = NAME + "_StartTurn";
        public static final String BUILD_PROMPT              = NAME + "_BuildPrompt";
        public static final String RE_ASK                    = NAME + "_ReAsk";
        public static final String RE_ASK_EXHAUSTED_FALLBACK = NAME + "_ReAskExhaustedFallback";
        public static final String EMIT_ANSWER               = NAME + "_EmitAnswer";
        public static final String EMIT_TRANSFER             = NAME + "_EmitTransfer";
        public static final String ABORT_TURN                = NAME + "_AbortTurn";
        public static final String RELEASE_ABORTED           = NAME + "_ReleaseAborted";
        public static final String DROP_ABORT                = NAME + "_DropAbort";
        public static final String DROP_ABORT_WHILE_ABORTING = NAME + "_DropAbortWhileAborting";
        /** An abort of an input still queued for the permit: both go. */
        public static final String WITHDRAW_QUEUED           = NAME + "_WithdrawQueued";
        public static final String FAIL_TURN                 = NAME + "_FailTurn";
        public static final String FAIL_ABORTED              = NAME + "_FailAborted";
        public static final String DROP_FAILED               = NAME + "_DropFailed";
        /** Streaming agent only: an aborted turn's late stream chunk. */
        public static final String DROP_LATE_CHUNK           = NAME + "_DropLateChunk";
        /** Streaming agent only: an aborted turn's late stream partial. */
        public static final String DROP_LATE_PARTIAL         = NAME + "_DropLatePartial";

        /** The transition that drops an aborted turn's late token on {@code place}. */
        public static String dropLate(Place<?> place) {
            return NAME + "_DropLate_" + place.name();
        }

        private Transitions() {}
    }

    /**
     * The subnet's own places, internal to the turn. Boundary places are on
     * {@link AdkColours}.
     */
    public static final class Places {
        /** Internal place — reask-budget counter (cardinality = remaining attempts). */
        public static final Place<Void> REASK_BUDGET = Place.of(NAME + "_reaskBudget", Void.class);

        /**
         * The turns of the current invocation, oldest first: the user turn, then
         * each model function-call turn followed by its function-response turn.
         * {@code BuildPrompt} seeds it; {@code ReAsk} consumes it and writes it
         * back extended, so every continuation request carries the whole exchange
         * rather than the tool responses alone. The transition that ends the turn
         * consumes it.
         *
         * <p>Scope is one invocation. History across invocations is the caller's
         * own typed place, read by their prompt-building transition.
         */
        public static final Place<Conversation> CONVERSATION =
                Place.of(NAME + "_conversation", Conversation.class);

        /**
         * Internal place — marked while a turn is in flight: {@code StartTurn}
         * trades the {@link AdkColours#TURN_PERMIT} for it, and the transition
         * that ends the turn trades it back.
         */
        public static final Place<Void> TURN_ACTIVE = Place.of(NAME + "_turnActive", Void.class);

        /**
         * Internal place: the turn's step chain owes a result, from
         * {@code StartTurn} to the emit, while its one token is on a chain
         * place or in flight (an LLM call, a tool batch).
         */
        public static final Place<Void> STEP_BUSY = Place.of(NAME + "_stepBusy", Void.class);

        /**
         * Internal place: an aborted turn whose step chain still owes a
         * result. Its late token is dropped where it lands, then
         * {@code ReleaseAborted} returns the permit.
         */
        public static final Place<Void> ABORTED = Place.of(NAME + "_aborted", Void.class);

        /**
         * Internal place of {@link StreamingLlmAgentSubnet} only: an aborted
         * turn's late stream partials, on their way to being dropped.
         */
        public static final Place<LlmStreamingStepSubnet.LlmResponseChunk> LATE_PARTIAL =
                Place.of(NAME + "_latePartial", LlmStreamingStepSubnet.LlmResponseChunk.class);

        /** Internal place — the admitted user input, waiting for {@code BuildPrompt}. */
        public static final Place<Content> TURN_INPUT = Place.of(NAME + "_turnInput", Content.class);

        /**
         * Internal place — the turn's final answer: the router's text answer or
         * the reask-exhausted fallback. {@code EmitAnswer} puts it on
         * {@link AdkColours#EVENT_OUT} and returns the permit.
         */
        public static final Place<Event> ANSWER = Place.of(NAME + "_answer", Event.class);

        /**
         * Internal place — the model's hand-off. {@code EmitTransfer} puts it on
         * {@link AdkColours#TRANSFER} and returns the permit.
         */
        public static final Place<AdkColours.TransferTarget> HANDOFF =
                Place.of(NAME + "_handoff", AdkColours.TransferTarget.class);

        private Places() {}
    }

    /** @deprecated Use {@link Places#REASK_BUDGET}, the same place. */
    @Deprecated
    public static final Place<Void> REASK_BUDGET = Places.REASK_BUDGET;

    /** @deprecated Use {@link Places#CONVERSATION}, the same place. */
    @Deprecated
    public static final Place<Conversation> CONVERSATION = Places.CONVERSATION;

    /** @deprecated Use {@link Places#TURN_ACTIVE}, the same place. */
    @Deprecated
    public static final Place<Void> TURN_ACTIVE = Places.TURN_ACTIVE;

    /** @deprecated Use {@link Places#TURN_INPUT}, the same place. */
    @Deprecated
    public static final Place<Content> TURN_INPUT = Places.TURN_INPUT;

    /** @deprecated Use {@link Places#ANSWER}, the same place. */
    @Deprecated
    public static final Place<Event> ANSWER = Places.ANSWER;

    /** @deprecated Use {@link Places#HANDOFF}, the same place. */
    @Deprecated
    public static final Place<AdkColours.TransferTarget> HANDOFF = Places.HANDOFF;

    /** Colour of {@link Places#CONVERSATION}: the invocation's turns, oldest first. */
    public record Conversation(List<Content> turns) {
        public Conversation {
            turns = List.copyOf(turns);
        }

        Conversation append(Content... more) {
            var next = new ArrayList<>(turns);
            next.addAll(List.of(more));
            return new Conversation(next);
        }
    }

    /**
     * Configuration for one LLM-agent instance — bound at action-binding time.
     *
     * <p>{@code dispatchExecutor} is required: it is the executor passed
     * through to {@link ToolDispatchSubnet#actionBindings} for running the
     * agent's {@link BaseTool}s concurrently. Callers own its lifecycle.
     *
     * <p>Construct it with {@link #builder}: that is the stable construction
     * path. The canonical constructor, and with it record patterns over this
     * type, may change in a minor release as components are added.
     */
    public record Config(
            String name,
            String model,
            Optional<String> systemInstruction,
            Map<String, BaseTool> tools,
            int reaskBudget,
            Content fallbackContent,
            Supplier<String> invocationIdSupplier,
            ExecutorService dispatchExecutor,
            LlmStepSubnet.Callbacks callbacks,
            Function<FunctionCall, ToolContext> toolContext) {

        public Config {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(model, "model");
            systemInstruction = systemInstruction == null ? Optional.empty() : systemInstruction;
            tools = tools == null ? Map.of() : Map.copyOf(tools);
            if (reaskBudget < 1) {
                throw new IllegalArgumentException(
                        "reaskBudget must be >= 1, got: " + reaskBudget);
            }
            Objects.requireNonNull(fallbackContent, "fallbackContent");
            Objects.requireNonNull(invocationIdSupplier, "invocationIdSupplier");
            Objects.requireNonNull(dispatchExecutor, "dispatchExecutor");
            callbacks = callbacks == null ? LlmStepSubnet.Callbacks.none() : callbacks;
            toolContext = toolContext == null ? call -> null : toolContext;
        }

        public static Builder builder(String name, String model) {
            return new Builder(name, model);
        }

        public static final class Builder {
            private final String name;
            private final String model;
            private String systemInstruction;
            private Map<String, BaseTool> tools = Map.of();
            private int reaskBudget = 3;
            private Content fallbackContent = Content.fromParts(Part.fromText(
                    "I couldn't complete all the requested steps. Please rephrase your question."));
            private Supplier<String> invocationIdSupplier = () -> UUID.randomUUID().toString();
            private ExecutorService dispatchExecutor;
            private LlmStepSubnet.Callbacks callbacks = LlmStepSubnet.Callbacks.none();
            private Function<FunctionCall, ToolContext> toolContext = call -> null;

            private Builder(String name, String model) {
                this.name = Objects.requireNonNull(name, "name");
                this.model = Objects.requireNonNull(model, "model");
            }

            /** Optional; {@code null} leaves the request without a system instruction. */
            public Builder systemInstruction(String text)          { this.systemInstruction = text; return this; }
            public Builder tools(Map<String, BaseTool> tools)      { this.tools = Objects.requireNonNull(tools, "tools"); return this; }
            public Builder reaskBudget(int n)                      { this.reaskBudget = n; return this; }
            public Builder fallbackContent(Content c)              { this.fallbackContent = Objects.requireNonNull(c, "fallbackContent"); return this; }
            public Builder invocationIdSupplier(Supplier<String> s){ this.invocationIdSupplier = Objects.requireNonNull(s, "invocationIdSupplier"); return this; }
            public Builder dispatchExecutor(ExecutorService e)     { this.dispatchExecutor = Objects.requireNonNull(e, "dispatchExecutor"); return this; }

            /**
             * Model-call callbacks, forwarded to the composed
             * {@link LlmStepSubnet}. Without this the composite could not reach
             * them at all, so an LLM error inside a composed agent was
             * unrecoverable even though the step subnet supports handling it.
             */
            public Builder callbacks(LlmStepSubnet.Callbacks c)    { this.callbacks = Objects.requireNonNull(c, "callbacks"); return this; }

            /**
             * Builds the {@link ToolContext} handed to one tool call, from the
             * call (see {@link ToolDispatchSubnet#actionBindings(Map, Function, ExecutorService)}).
             * Defaults to {@code call -> null}, for tools that need no state,
             * artifacts or auth.
             */
            public Builder toolContext(Function<FunctionCall, ToolContext> f) {
                this.toolContext = Objects.requireNonNull(f, "toolContext");
                return this;
            }

            /** {@link #toolContext} with one supplier for every call. */
            public Builder toolContextSupplier(Supplier<ToolContext> s) {
                Objects.requireNonNull(s, "toolContextSupplier");
                this.toolContext = call -> s.get();
                return this;
            }

            public Config build() {
                return new Config(name, model, Optional.ofNullable(systemInstruction),
                        tools, reaskBudget, fallbackContent, invocationIdSupplier,
                        dispatchExecutor, callbacks, toolContext);
            }
        }
    }

    /** Stateless subnet definition (composed body + N-port interface). */
    public static final SubnetDef<Void> DEF = buildComposedDef(NAME, LlmStepSubnet.DEF);

    /**
     * The turn permit of an agent composed through {@code DEF.instantiate(prefix)}
     * (or {@link StreamingLlmAgentSubnet#DEF}'s), as renamed in the instance:
     * the place to seed with one {@code Token.unit()} in the host runner's
     * {@code initialMarking}.
     *
     * @throws IllegalArgumentException if {@code instance} holds no turn permit
     */
    public static Place<Void> turnPermitOf(Instance<?> instance) {
        var name = instance.prefix() + "/" + AdkColours.TURN_PERMIT.name();
        for (var place : instance.renamedBody().places()) {
            if (place.name().equals(name) && place.tokenType() == Void.class) {
                @SuppressWarnings("unchecked")
                var permit = (Place<Void>) place;
                return permit;
            }
        }
        throw new IllegalArgumentException("instance '" + instance.prefix() + "' of subnet '"
                + instance.def().name() + "' has no turn permit; it is not an LLM agent");
    }

    static SubnetDef<Void> buildComposedDef(String netName, SubnetDef<Void> stepDef) {
        var body = PetriNet.builder(netName)
                .place(AdkColours.TURN_PERMIT)
                .place(Places.TURN_ACTIVE)
                .place(Places.STEP_BUSY)
                .place(Places.ABORTED)
                .place(Places.TURN_INPUT)
                .place(Places.REASK_BUDGET)
                .place(Places.CONVERSATION)
                .place(Places.ANSWER)
                .place(Places.HANDOFF)
                .transition(Transition.builder(Transitions.START_TURN)
                        .inputs(Arc.In.one(AdkColours.USER_IN), Arc.In.one(AdkColours.TURN_PERMIT))
                        .outputs(Arc.Out.and(Places.TURN_ACTIVE, Places.TURN_INPUT, Places.STEP_BUSY))
                        .build())
                .transition(Transition.builder(Transitions.BUILD_PROMPT)
                        .inputs(Arc.In.one(Places.TURN_INPUT))
                        .outputs(Arc.Out.and(AdkColours.LLM_REQUEST, Places.REASK_BUDGET,
                                Places.CONVERSATION))
                        .build())
                .transition(Transition.builder(Transitions.RE_ASK)
                        .inputs(Arc.In.one(AdkColours.TOOL_RESULTS), Arc.In.one(Places.REASK_BUDGET),
                                Arc.In.one(Places.CONVERSATION))
                        .outputs(Arc.Out.and(AdkColours.LLM_REQUEST, Places.CONVERSATION))
                        .priority(10)
                        .build())
                .transition(Transition.builder(Transitions.RE_ASK_EXHAUSTED_FALLBACK)
                        .inputs(Arc.In.one(AdkColours.TOOL_RESULTS))
                        .inhibitor(Places.REASK_BUDGET)
                        .outputs(Arc.Out.place(Places.ANSWER))
                        .priority(-10)
                        .build())
                .transition(RouterSubnet.routeTransition(Places.HANDOFF, Places.ANSWER))
                .transition(Transition.builder(Transitions.EMIT_ANSWER)
                        .inputs(Arc.In.one(Places.ANSWER), Arc.In.one(Places.TURN_ACTIVE),
                                Arc.In.one(Places.CONVERSATION), Arc.In.one(Places.STEP_BUSY))
                        .reset(Places.REASK_BUDGET)
                        .outputs(Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT))
                        .build())
                .transition(Transition.builder(Transitions.EMIT_TRANSFER)
                        .inputs(Arc.In.one(Places.HANDOFF), Arc.In.one(Places.TURN_ACTIVE),
                                Arc.In.one(Places.CONVERSATION), Arc.In.one(Places.STEP_BUSY))
                        .reset(Places.REASK_BUDGET)
                        .outputs(Arc.Out.and(AdkColours.TRANSFER, AdkColours.TURN_PERMIT))
                        .build())
                .transitions(turnEnds(stepDef).toArray(Transition[]::new))
                // An abort that finds nothing queued and no turn in flight.
                // Above StartTurn, so a stale abort never finds a turn that
                // started in its own pass; WithdrawQueued (31) outranks it, so
                // an input that lands in the same pass as its own abort is
                // withdrawn rather than run.
                .transition(Transition.builder(Transitions.DROP_ABORT)
                        .inputs(Arc.In.one(AdkColours.TURN_ABORT))
                        .read(AdkColours.TURN_PERMIT)
                        .priority(30)
                        .build())
                .compose(chunksOnlyWhileActive(stepDef))
                .compose(ToolDispatchSubnet.DEF)
                .build();
        var iface = Interface.builder()
                .inputPort("userIn", AdkColours.USER_IN)
                .inputPort("turnAbort", AdkColours.TURN_ABORT)
                .inputPort("turnFailed", AdkColours.TURN_FAILED)
                .outputPort("eventOut", AdkColours.EVENT_OUT)
                .outputPort("transfer", AdkColours.TRANSFER)
                .build();
        return SubnetDef.fromNet(body, iface);
    }

    /**
     * Where the turn's one step-chain token can rest: the turn input, the
     * step's places (its egress, the streaming step's chunk queue and its
     * unsent partials aside),
     * the router's outcomes and the tool round's.
     */
    static List<Place<?>> chainPlaces(SubnetDef<Void> stepDef) {
        var places = new LinkedHashSet<Place<?>>(List.of(
                Places.TURN_INPUT, AdkColours.LLM_REQUEST, AdkColours.LLM_RESPONSE,
                AdkColours.TOOL_CALLS, AdkColours.TOOL_RESULTS));
        for (var place : stepDef.body().places()) {
            if (!place.equals(AdkColours.EVENT_OUT)
                    && !place.equals(LlmStreamingStepSubnet.Places.CHUNK)
                    && !place.equals(LlmStreamingStepSubnet.Places.UNSENT_PARTIAL)) {
                places.add(place);
            }
        }
        places.add(Places.ANSWER);
        places.add(Places.HANDOFF);
        return List.copyOf(places);
    }

    /**
     * The streaming step with {@code EmitChunk} reading {@link Places#TURN_ACTIVE};
     * any other step unchanged.
     *
     * <p>libpetri fixes a firing pass's ready set when the pass starts: a chunk
     * queued in the pass an abort lands in would still be emitted after
     * {@code AbortTurn} (ranked higher) fired. A consumed read is seen within
     * the pass, so the read arc stops it, and {@code DropLateChunk} takes it in
     * the next pass. The standalone {@link LlmStreamingStepSubnet#DEF} is
     * unchanged.
     */
    private static SubnetDef<Void> chunksOnlyWhileActive(SubnetDef<Void> stepDef) {
        if (!streams(stepDef)) return stepDef;
        var body = PetriNet.builder(stepDef.body().name());
        stepDef.body().places().forEach(body::place);
        for (var t : stepDef.body().transitions()) {
            body.transition(t.name().equals(LlmStreamingStepSubnet.Transitions.EMIT_CHUNK)
                    ? withRead(t, Places.TURN_ACTIVE)
                    : t);
        }
        return SubnetDef.fromNet(body.build(), stepDef.iface());
    }

    /** {@code t} with one more read arc, on {@code place}. */
    private static Transition withRead(Transition t, Place<?> place) {
        var builder = Transition.builder(t.name())
                .inputs(t.inputSpecs().toArray(Arc.In[]::new))
                .outputs(t.outputSpec())
                .timing(t.timing())
                .priority(t.priority());
        t.inhibitors().forEach(builder::inhibitorArc);
        t.reads().forEach(builder::readArc);
        t.resets().forEach(builder::resetArc);
        if (t.matchSpec() != null) builder.match(t.matchSpec());
        if (t.action() != null) builder.action(t.action());
        return builder.readArc(new Arc.Read<>(place)).build();
    }

    private static boolean streams(SubnetDef<Void> stepDef) {
        return stepDef.body().places().contains(LlmStreamingStepSubnet.Places.CHUNK);
    }

    /**
     * How a turn ends other than by its answer: aborted, or failed.
     *
     * <p>An abort does not hand the permit back while the step chain owes a
     * result ({@link Places#STEP_BUSY}): the late token is dropped where it
     * lands, so it never reaches the next turn. A failure took the chain's
     * token with it, so it ends the turn at once. All of them rank above
     * every step of the turn, the streaming step's chunk emission (20)
     * included.
     */
    private static List<Transition> turnEnds(SubnetDef<Void> stepDef) {
        var chain = chainPlaces(stepDef);
        // What the chain's actions deposit beside its token: cleared once no
        // chain action can still be in flight, not when the abort lands.
        List<Place<?>> shell = List.of(Places.REASK_BUDGET, Places.CONVERSATION);
        var ends = new ArrayList<Transition>();
        ends.add(Transition.builder(Transitions.ABORT_TURN)
                .inputs(Arc.In.one(AdkColours.TURN_ABORT), Arc.In.one(Places.TURN_ACTIVE))
                .outputs(Arc.Out.place(Places.ABORTED))
                .priority(30)
                .build());
        var release = Transition.builder(Transitions.RELEASE_ABORTED)
                .inputs(Arc.In.one(Places.ABORTED))
                .inhibitor(Places.STEP_BUSY)
                .outputs(Arc.Out.place(AdkColours.TURN_PERMIT))
                .priority(30);
        ends.add(release.resets(shell.toArray(Place<?>[]::new)).build());
        for (var q : chain) {
            ends.add(Transition.builder(Transitions.dropLate(q))
                    .inputs(Arc.In.one(q), Arc.In.one(Places.STEP_BUSY))
                    .read(Places.ABORTED)
                    .priority(30)
                    .build());
        }
        // An abort of an input still waiting for the permit (behind an
        // aborting turn, or landing with it in one pass): the input is that
        // abort's turn, so both go and the turn never starts. It outranks
        // every other consumer of an abort; its inhibitor leaves the abort
        // of a turn in flight to AbortTurn.
        ends.add(Transition.builder(Transitions.WITHDRAW_QUEUED)
                .inputs(Arc.In.one(AdkColours.TURN_ABORT), Arc.In.one(AdkColours.USER_IN))
                .inhibitor(Places.TURN_ACTIVE)
                .priority(31)
                .build());
        ends.add(Transition.builder(Transitions.DROP_ABORT_WHILE_ABORTING)
                .inputs(Arc.In.one(AdkColours.TURN_ABORT))
                .read(Places.ABORTED)
                .priority(30)
                .build());
        // A failed turn's stream chunks still queued: they would stream into
        // the next turn.
        List<Place<?>> stream = streams(stepDef)
                ? List.of(LlmStreamingStepSubnet.Places.CHUNK, Places.LATE_PARTIAL)
                : List.of();
        ends.add(failTransition(Transitions.FAIL_TURN, Places.TURN_ACTIVE, shell, chain, stream));
        ends.add(failTransition(Transitions.FAIL_ABORTED, Places.ABORTED, shell, chain, stream));
        ends.add(Transition.builder(Transitions.DROP_FAILED)
                .inputs(Arc.In.one(AdkColours.TURN_FAILED))
                .read(AdkColours.TURN_PERMIT)
                .priority(30)
                .build());
        if (streams(stepDef)) {
            // A late stream's partials go; its merged response ends the chain.
            ends.add(Transition.builder(Transitions.DROP_LATE_CHUNK)
                    .inputs(Arc.In.one(LlmStreamingStepSubnet.Places.CHUNK))
                    .read(Places.ABORTED)
                    .outputs(Arc.Out.xor(AdkColours.LLM_RESPONSE, Places.LATE_PARTIAL))
                    .priority(30)
                    .build());
            ends.add(Transition.builder(Transitions.DROP_LATE_PARTIAL)
                    .inputs(Arc.In.one(Places.LATE_PARTIAL))
                    .priority(30)
                    .build());
        }
        return ends;
    }

    /** {@code FailTurn} / {@code FailAborted}: end the failed turn at once. */
    private static Transition failTransition(String name, Place<Void> ended, List<Place<?>> shell,
                                             List<Place<?>> chain, List<Place<?>> stream) {
        var builder = Transition.builder(name)
                .inputs(Arc.In.one(AdkColours.TURN_FAILED), Arc.In.one(ended))
                .outputs(Arc.Out.place(AdkColours.TURN_PERMIT))
                .priority(30);
        return builder.resets(shell.toArray(Place<?>[]::new))
                .resets(chain.toArray(Place<?>[]::new))
                .reset(Places.STEP_BUSY)
                .resets(stream.toArray(Place<?>[]::new))
                .build();
    }

    /**
     * Full binding map — merges the contributing subnets' action bindings
     * with the agent's own. The merged map is validated against
     * {@link #DEF} by {@link SubnetActions#bind}.
     *
     * <p>The returned actions share one record of the turn's work in flight:
     * {@code AbortTurn} cancels the model call or the tool round the aborted
     * turn is waiting on (see Abort above). The record is kept per run and
     * per agent instance (the transition-name prefix), so one map can serve
     * many sessions' runners and several instances of the agent in one net.
     */
    public static Map<String, TransitionAction> actionBindings(BaseLlm baseLlm, Config config) {
        Objects.requireNonNull(baseLlm, "baseLlm");
        Objects.requireNonNull(config, "config");

        var inflight = new InFlight();
        return SubnetActions.bind(DEF, SubnetActions.merge(
                LlmStepSubnet.actionBindings(baseLlm, config.callbacks(), inflight),
                ToolDispatchSubnet.actionBindings(
                        config.tools(), config.toolContext(), config.dispatchExecutor(), inflight),
                ownActions(config, LlmStepSubnet.DEF, inflight)));
    }

    /**
     * The agent's own transitions, router included, shared with
     * {@link StreamingLlmAgentSubnet}: {@code stepDef} is the step subnet the
     * agent was composed with, whose places get a {@code DropLate} each.
     * {@code inflight} is the step's and the dispatch's: {@code StartTurn}
     * resets it and {@code AbortTurn} cancels it.
     */
    static Map<String, TransitionAction> ownActions(Config config, SubnetDef<Void> stepDef,
                                                    InFlight inflight) {
        var actions = new LinkedHashMap<String, TransitionAction>();
        for (var q : chainPlaces(stepDef)) {
            actions.put(Transitions.dropLate(q), dropLateAction(q));
        }
        if (streams(stepDef)) {
            actions.put(Transitions.DROP_LATE_CHUNK, dropLateChunkAction());
            actions.put(Transitions.DROP_LATE_PARTIAL, consume(Places.LATE_PARTIAL));
        }
        actions.put(Transitions.START_TURN,                startTurnAction(inflight));
        actions.put(Transitions.BUILD_PROMPT,              buildPromptAction(config));
        actions.put(Transitions.RE_ASK,                    reAskAction(config));
        actions.put(Transitions.RE_ASK_EXHAUSTED_FALLBACK, reAskExhaustedFallbackAction(config));
        actions.put(RouterSubnet.Transitions.ROUTE,
                RouterSubnet.routeAction(routerConfig(config), Places.HANDOFF, Places.ANSWER));
        actions.put(Transitions.EMIT_ANSWER,               emitAction(Places.ANSWER, AdkColours.EVENT_OUT));
        actions.put(Transitions.EMIT_TRANSFER,             emitAction(Places.HANDOFF, AdkColours.TRANSFER));
        actions.put(Transitions.ABORT_TURN,                abortTurnAction(inflight));
        actions.put(Transitions.RELEASE_ABORTED,           releaseAbortedAction());
        // No turn in flight, or one aborting already: nothing to abort.
        actions.put(Transitions.DROP_ABORT,                consume(AdkColours.TURN_ABORT));
        actions.put(Transitions.DROP_ABORT_WHILE_ABORTING, consume(AdkColours.TURN_ABORT));
        actions.put(Transitions.WITHDRAW_QUEUED,           withdrawQueuedAction());
        actions.put(Transitions.FAIL_TURN,                 failAction(Places.TURN_ACTIVE));
        actions.put(Transitions.FAIL_ABORTED,              failAction(Places.ABORTED));
        // The failed turn has ended already.
        actions.put(Transitions.DROP_FAILED,               consume(AdkColours.TURN_FAILED));
        return actions;
    }

    static RouterSubnet.Config routerConfig(Config c) {
        return RouterSubnet.Config.builder(c.name())
                .invocationIdSupplier(c.invocationIdSupplier())
                .build();
    }

    // ======================== Agent-owned actions ========================

    // The permit-moving actions (StartTurn, the emits, ReleaseAborted, the
    // fails) only move tokens. A failure there would lose the permit with no turn left to
    // abort, so nothing that can throw belongs in them.

    static TransitionAction startTurnAction(InFlight inflight) {
        return ctx -> {
            inflight.reset(ctx);
            ctx.input(AdkColours.TURN_PERMIT);
            ctx.output(Places.TURN_INPUT, ctx.input(AdkColours.USER_IN));
            ctx.output(Places.TURN_ACTIVE, (Void) null);
            ctx.output(Places.STEP_BUSY, (Void) null);
            return CompletableFuture.completedFuture(null);
        };
    }

    static TransitionAction buildPromptAction(Config config) {
        return ctx -> {
            Content userContent = ctx.input(Places.TURN_INPUT);
            var request = LlmRequests.build(
                    config.model(),
                    config.systemInstruction(),
                    config.tools(),
                    List.of(userContent));
            ctx.output(AdkColours.LLM_REQUEST, request);
            ctx.output(Places.CONVERSATION, new Conversation(List.of(userContent)));

            // Seed N reask-budget unit tokens. The place is empty: the
            // transition that ended the previous turn reset it.
            for (int i = 0; i < config.reaskBudget(); i++) {
                ctx.output(Places.REASK_BUDGET, (Void) null);
            }
            return CompletableFuture.completedFuture(null);
        };
    }

    static TransitionAction reAskAction(Config config) {
        return ctx -> {
            // Consume the budget token (validated by transition input arc).
            ctx.input(Places.REASK_BUDGET);
            AdkColours.ToolResults results = ctx.input(AdkColours.TOOL_RESULTS);
            Conversation conversation = ctx.input(Places.CONVERSATION);

            // The continuation carries the whole invocation so far: the model's
            // function-call turn goes back verbatim (thought signatures included)
            // ahead of the responses, which Gemini pairs call-by-call. Function
            // responses travel in a "user"-role turn, as ADK's own flow sends them.
            var responseParts = new ArrayList<Part>();
            for (var fr : results.results()) {
                responseParts.add(Part.builder().functionResponse(fr).build());
            }
            Content responseTurn = Content.builder().role("user").parts(responseParts).build();
            Conversation next = conversation.append(results.modelTurn(), responseTurn);
            ctx.output(AdkColours.LLM_REQUEST, LlmRequests.build(
                    config.model(),
                    config.systemInstruction(),
                    config.tools(),
                    next.turns()));
            ctx.output(Places.CONVERSATION, next);
            return CompletableFuture.completedFuture(null);
        };
    }

    static TransitionAction reAskExhaustedFallbackAction(Config config) {
        return ctx -> {
            ctx.input(AdkColours.TOOL_RESULTS);  // drained — no further action
            Event event = Event.builder()
                    .invocationId(config.invocationIdSupplier().get())
                    .author(config.name())
                    .content(config.fallbackContent())
                    .build();
            ctx.output(Places.ANSWER, event);
            return CompletableFuture.completedFuture(null);
        };
    }

    /** {@code EmitAnswer} / {@code EmitTransfer}: forward the outcome, end the turn. */
    private static <T> TransitionAction emitAction(Place<T> outcome, Place<T> boundary) {
        return ctx -> {
            ctx.input(Places.TURN_ACTIVE);
            ctx.input(Places.CONVERSATION);
            ctx.input(Places.STEP_BUSY);
            ctx.output(boundary, ctx.input(outcome));
            ctx.output(AdkColours.TURN_PERMIT, (Void) null);
            return CompletableFuture.completedFuture(null);
        };
    }

    /**
     * {@code AbortTurn}: cancels the turn's work in flight, which then lands
     * where {@code DropLate} takes it.
     */
    private static TransitionAction abortTurnAction(InFlight inflight) {
        return ctx -> {
            ctx.input(AdkColours.TURN_ABORT);
            ctx.input(Places.TURN_ACTIVE);
            inflight.cancel(ctx);
            ctx.output(Places.ABORTED, (Void) null);
            return CompletableFuture.completedFuture(null);
        };
    }

    private static TransitionAction releaseAbortedAction() {
        return ctx -> {
            ctx.input(Places.ABORTED);
            ctx.output(AdkColours.TURN_PERMIT, (Void) null);
            return CompletableFuture.completedFuture(null);
        };
    }

    /** {@code FailTurn} / {@code FailAborted}: the resets clear the turn. */
    private static TransitionAction failAction(Place<Void> ended) {
        return ctx -> {
            ctx.input(AdkColours.TURN_FAILED);
            ctx.input(ended);
            ctx.output(AdkColours.TURN_PERMIT, (Void) null);
            return CompletableFuture.completedFuture(null);
        };
    }

    /** {@code WithdrawQueued}: the abort and the queued input it withdraws. */
    private static TransitionAction withdrawQueuedAction() {
        return ctx -> {
            ctx.input(AdkColours.TURN_ABORT);
            ctx.input(AdkColours.USER_IN);
            return CompletableFuture.completedFuture(null);
        };
    }

    /** {@code DropLate_<q>}: an aborted turn's late result; nobody waits for it. */
    private static TransitionAction dropLateAction(Place<?> place) {
        return ctx -> {
            ctx.input(place);
            ctx.input(Places.STEP_BUSY);
            return CompletableFuture.completedFuture(null);
        };
    }

    /**
     * {@code DropLateChunk}: a terminal chunk goes on to {@code LLM_RESPONSE},
     * where {@code DropLate_llmResponse} drops it with the chain's debt; a
     * partial goes to {@link Places#LATE_PARTIAL}.
     */
    private static TransitionAction dropLateChunkAction() {
        return ctx -> {
            var chunk = ctx.input(LlmStreamingStepSubnet.Places.CHUNK);
            if (chunk.terminal()) {
                ctx.output(AdkColours.LLM_RESPONSE, chunk.partial());
            } else {
                ctx.output(Places.LATE_PARTIAL, chunk);
            }
            return CompletableFuture.completedFuture(null);
        };
    }

    /** Takes one token of {@code place} and produces nothing. */
    private static TransitionAction consume(Place<?> place) {
        return ctx -> {
            ctx.input(place);
            return CompletableFuture.completedFuture(null);
        };
    }

    private LlmAgentSubnet() {}
}
