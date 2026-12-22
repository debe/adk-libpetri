package org.libpetri.adk.subnet;

import com.google.adk.agents.RunConfig;
import com.google.adk.models.BaseLlm;
import com.google.adk.tools.BaseTool;
import com.google.adk.tools.ToolContext;
import com.google.genai.types.Content;
import com.google.genai.types.FunctionCall;
import com.google.genai.types.Part;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Supplier;
import org.libpetri.adk.Experimental;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.runner.PetriRunner;
import org.libpetri.adk.runner.SessionKey;
import org.libpetri.core.PetriNet;
import org.libpetri.core.SubnetDef;
import org.libpetri.core.TransitionAction;
import org.libpetri.runtime.PetriNetExecutor;

/**
 * SSE counterpart of {@link LlmAgentSubnet}: the same stock LLM↔tool
 * feedback loop and turn permit, but composed with
 * {@link LlmStreamingStepSubnet} so LLM chunks can surface as partial ADK
 * {@link com.google.adk.events.Event}s. An aborted turn's stream may still be
 * running: its late chunks are dropped as they land ({@code DropLateChunk}),
 * and the permit is handed on once its terminal chunk has been dropped too
 * (see {@link LlmAgentSubnet}'s abort section).
 *
 * <p>Wire it through {@link #runnerFactory}, which hands {@code PetriAgent}
 * one runner per session, each with its own executor reference, actions bound
 * to that reference, and {@link LlmStreamingStepSubnet.Places#CHUNK} declared
 * as an environment place:
 *
 * <pre>{@code
 * var config = StreamingLlmAgentSubnet.Config.builder("agent", "gemini-2.5-flash")
 *     .dispatchExecutor(EXEC).build();
 * var agent = PetriAgent.builder("agent", SessionExecutorRegistry.strongOwned(),
 *         StreamingLlmAgentSubnet.runnerFactory(llm, config,
 *             (key, b) -> b.orchestratorExecutor(EXEC)))
 *     .build();
 * }</pre>
 *
 * <p>Binding by hand with {@link #actionBindings} is still possible, but the
 * executor reference must then be per session: a net bound once and shared by
 * several runners routes every session's chunks into whichever executor
 * started last.
 *
 * <p>Run this subnet under {@link RunConfig.StreamingMode#SSE}; normal mode keeps
 * the legacy one-event completion policy and will consume only the first egress
 * event for a turn.
 */
@Experimental
public final class StreamingLlmAgentSubnet {

    public static final String NAME = "StreamingLlmAgent";

    /**
     * Configuration for one streaming LLM-agent instance — bound at action-binding time.
     *
     * <p>{@code dispatchExecutor} is required: it is the executor passed
     * through to {@link ToolDispatchSubnet#actionBindings} for running the
     * agent's {@link BaseTool}s concurrently. Callers own its lifecycle.
     * {@code executorRef} is the handle {@link LlmStreamingStepSubnet} injects
     * chunks through. Leave it unset when using {@link #runnerFactory}, which
     * supplies a fresh one per session. {@link #actionBindings} requires it,
     * and it must then also be registered through
     * {@link PetriRunner.Builder#deferredExecutorRef(AtomicReference)}.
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
            AtomicReference<PetriNetExecutor> executorRef,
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

        /** This config bound to {@code ref}; how {@link #runnerFactory} gives each session its own. */
        public Config withExecutorRef(AtomicReference<PetriNetExecutor> ref) {
            return new Config(name, model, systemInstruction, tools, reaskBudget,
                    fallbackContent, invocationIdSupplier, dispatchExecutor,
                    Objects.requireNonNull(ref, "ref"), callbacks, toolContext);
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
            private AtomicReference<PetriNetExecutor> executorRef;

            private Builder(String name, String model) {
                this.name = name;
                this.model = model;
            }

            public Builder systemInstruction(String text)          { this.systemInstruction = text; return this; }
            public Builder tools(Map<String, BaseTool> tools)      { this.tools = tools; return this; }
            public Builder reaskBudget(int n)                      { this.reaskBudget = n; return this; }
            public Builder fallbackContent(Content c)              { this.fallbackContent = c; return this; }
            public Builder invocationIdSupplier(Supplier<String> s){ this.invocationIdSupplier = s; return this; }
            public Builder dispatchExecutor(ExecutorService e)     { this.dispatchExecutor = e; return this; }

            /** Model-call callbacks, forwarded to the composed {@link LlmStepSubnet}. */
            public Builder callbacks(LlmStepSubnet.Callbacks c)    { this.callbacks = c; return this; }

            /** Builds the {@link ToolContext} handed to one tool call; defaults to {@code call -> null}. */
            public Builder toolContext(Function<FunctionCall, ToolContext> f) { this.toolContext = f; return this; }

            /** {@link #toolContext} with one supplier for every call. */
            public Builder toolContextSupplier(Supplier<ToolContext> s) {
                this.toolContext = s == null ? null : call -> s.get();
                return this;
            }
            public Builder executorRef(AtomicReference<PetriNetExecutor> ref) { this.executorRef = ref; return this; }

            public Config build() {
                return new Config(name, model, Optional.ofNullable(systemInstruction),
                        tools, reaskBudget, fallbackContent, invocationIdSupplier,
                        dispatchExecutor, executorRef,
                        callbacks, toolContext);
            }
        }
    }

    public static final SubnetDef<Void> DEF = LlmAgentSubnet.buildComposedDef(NAME, LlmStreamingStepSubnet.DEF);

    /**
     * Full binding map — merges the contributing subnets' action bindings
     * with the agent's own. The merged map is validated against
     * {@link #DEF} by {@link SubnetActions#bind}.
     */
    public static Map<String, TransitionAction> actionBindings(BaseLlm baseLlm, Config config) {
        Objects.requireNonNull(baseLlm, "baseLlm");
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(config.executorRef(),
                "config.executorRef: set one per session, or use runnerFactory(...),"
                        + " which does");

        var agentConfig = agentConfig(config);
        // One record of the turn's work in flight, which AbortTurn cancels.
        var inflight = new InFlight();
        return SubnetActions.bind(DEF, SubnetActions.merge(
                LlmStreamingStepSubnet.actionBindings(baseLlm, streamingCfg(config), inflight),
                ToolDispatchSubnet.actionBindings(
                        config.tools(), config.toolContext(), config.dispatchExecutor(), inflight),
                LlmAgentSubnet.ownActions(agentConfig, LlmStreamingStepSubnet.DEF, inflight)));
    }

    /**
     * A {@code PetriAgent} runner factory for this subnet. Each call, one per
     * session, creates a fresh executor reference and binds the actions to
     * it, applies {@code customize} to a new builder for that session, then
     * declares {@link AdkColours#USER_IN} and
     * {@link LlmStreamingStepSubnet.Places#CHUNK} as environment places
     * ({@code PetriRunner} adds {@link AdkColours#TURN_ABORT} and
     * {@link AdkColours#TURN_FAILED} and seeds the
     * {@link AdkColours#TURN_PERMIT} itself), registers the reference via
     * {@link PetriRunner.Builder#deferredExecutorRef(AtomicReference)}, and
     * starts the runner.
     *
     * <p>{@code customize} must at least set
     * {@link PetriRunner.Builder#orchestratorExecutor}; it is also where an
     * event store, extra environment places or
     * {@link PetriRunner.Builder#resumeFrom resumeFrom(store, key)} go,
     * which is why it receives the session's key. It runs before the
     * factory's own settings, so it cannot displace them: the per-session
     * executor reference always wins, and declaring
     * {@code USER_IN} or {@code CHUNK} itself fails the start with
     * {@link IllegalStateException}. Any {@code executorRef} on
     * {@code config} is ignored, since sharing one across sessions is the bug
     * this factory exists to prevent.
     */
    public static Function<SessionKey, PetriRunner> runnerFactory(
            BaseLlm baseLlm, Config config, BiConsumer<SessionKey, PetriRunner.Builder> customize) {
        Objects.requireNonNull(baseLlm, "baseLlm");
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(customize, "customize");
        var net = PetriNet.builder(NAME + "-" + config.name()).compose(DEF).build();
        return key -> {
            var ref = new AtomicReference<PetriNetExecutor>();
            var builder = PetriRunner.builder(SubnetActions.bindComposed(
                    net, actionBindings(baseLlm, config.withExecutorRef(ref))));
            customize.accept(key, builder);
            return builder
                    .environmentPlace(AdkColours.USER_IN)
                    .environmentPlace(LlmStreamingStepSubnet.Places.CHUNK)
                    .deferredExecutorRef(ref)
                    .start();
        };
    }

    private static LlmStreamingStepSubnet.Config streamingCfg(Config config) {
        return LlmStreamingStepSubnet.Config.builder(config.name())
                .invocationIdSupplier(config.invocationIdSupplier())
                .executorRef(config.executorRef())
                .build();
    }

    private static LlmAgentSubnet.Config agentConfig(Config config) {
        return LlmAgentSubnet.Config.builder(config.name(), config.model())
                .systemInstruction(config.systemInstruction().orElse(null))
                .tools(config.tools())
                .reaskBudget(config.reaskBudget())
                .fallbackContent(config.fallbackContent())
                .invocationIdSupplier(config.invocationIdSupplier())
                .dispatchExecutor(config.dispatchExecutor())
                .callbacks(config.callbacks())
                .toolContext(config.toolContext())
                .build();
    }

    private StreamingLlmAgentSubnet() {}
}
