package org.libpetri.adk.colours;

import com.google.adk.events.Event;
import com.google.adk.models.LlmRequest;
import com.google.adk.models.LlmResponse;
import com.google.genai.types.Content;
import com.google.genai.types.FunctionCall;
import com.google.genai.types.FunctionResponse;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.libpetri.core.Place;

/**
 * Standard typed boundary places (colours) for adk-libpetri.
 *
 * <p>Every stock subnet declares interface ports using these colours, and
 * {@link org.libpetri.core.PetriNet.Builder#compose} auto-binds them by
 * (name, tokenType) structural equality. Users compose by re-using the
 * same constants; the wiring is type-checked at net-build time.
 *
 * <p>Place identity is the (name, tokenType) record pair — two places
 * referenced from different subnets fuse iff both fields match exactly.
 *
 * <p>The wrapper records ({@link ToolCalls}, {@link ToolResults},
 * {@link LegacySessionWrite}, {@link TransferTarget}) exist because Petri
 * places are typed by a raw {@link Class}, which cannot capture
 * parameterized generics like {@code List<FunctionCall>} directly. A
 * typed wrapper gives the colour an unambiguous identity that survives
 * the {@code Class<T>} type check.
 *
 * <h2>What this catalog deliberately does NOT contain</h2>
 * <p>There is no general-purpose "state" colour. The marking IS the
 * state. In-net state-sharing patterns (per-session conversation
 * history, current product focus, feature flags) belong in
 * <i>user-declared typed Places</i> read via {@link org.libpetri.core.Arc.Read}
 * arcs — the standard in-net conversation-place pattern.
 * A single {@code Map<String, Object>}
 * "state bag" place would destroy the colour discipline: no
 * compose-time type matching, no per-domain typed access, no diagram-
 * as-domain-process. The only thing close to that shape in this
 * catalog is {@link LegacySessionWrite}, and it is named loudly
 * because it exists for exactly one purpose: write-only export to
 * ADK's {@code Session.state} legacy API. There is deliberately no
 * general-purpose "raw payload" colour here. A feature this catalog
 * does not model yet belongs on a place <i>you</i> declare, typed to
 * that feature, so two unrelated escape hatches cannot collide on one
 * shared place; see {@code RawProviderPassthroughDemoTest}.
 */
public final class AdkColours {

    /** User message inbound. Inject via {@code executor.inject(USER_IN, Token.of(content))}. */
    public static final Place<Content> USER_IN =
            Place.of("userIn", Content.class);

    /** Agent event outbound. Observe via EventStore decorator or env-place subscription. */
    public static final Place<Event> EVENT_OUT =
            Place.of("eventOut", Event.class);

    /** Prepared LLM request. Output of PromptBuilderSubnet, input of LlmStepSubnet. */
    public static final Place<LlmRequest> LLM_REQUEST =
            Place.of("llmRequest", LlmRequest.class);

    /** LLM response. Output of LlmStepSubnet, input of RouterSubnet. */
    public static final Place<LlmResponse> LLM_RESPONSE =
            Place.of("llmResponse", LlmResponse.class);

    /** Tool calls the LLM requested. Output of RouterSubnet, input of ToolDispatchSubnet. */
    public static final Place<ToolCalls> TOOL_CALLS =
            Place.of("toolCalls", ToolCalls.class);

    /** Tool results to feed back to the LLM. */
    public static final Place<ToolResults> TOOL_RESULTS =
            Place.of("toolResults", ToolResults.class);

    /**
     * Write-only envelope for ADK {@code Session.state} mutations — drained by
     * the single {@code PersistStateSubnet} transition.
     *
     * <p><b>Not the in-net state primitive.</b> See {@link LegacySessionWrite}
     * for the full rationale.
     */
    public static final Place<LegacySessionWrite> LEGACY_SESSION_WRITE =
            Place.of("legacySessionWrite", LegacySessionWrite.class);

    /** Agent-transfer target name. Routed via Out.xor over per-target places at compose time. */
    public static final Place<TransferTarget> TRANSFER =
            Place.of("transfer", TransferTarget.class);

    /**
     * Termination signal. Inhibitor source for every "advancing" transition.
     * Being a {@code Place<Void>}, it is injected with the unit-token path
     * {@link org.libpetri.adk.runner.PetriRunner#signal(Place)}, not the
     * value overload (which rejects {@code null}).
     */
    public static final Place<Void> END_INVOCATION =
            Place.of("endInvocation", Void.class);

    /**
     * The permit a net that runs one turn at a time holds while it is idle.
     * A turn takes it to start and every way the turn can end gives it back,
     * so a second {@link #USER_IN} waits on this place, structurally, until
     * the turn before it has ended. {@code LlmAgentSubnet} and
     * {@code StreamingLlmAgentSubnet} use it.
     *
     * <p>No net can mint its own first permit and still prove that only one
     * turn runs (see ADR 0005), so it is seeded: {@code PetriRunner} puts one
     * token here when it starts a net that has this place, unless the run is
     * a restore or the caller's initial marking already names the place. A
     * net run on a bare libpetri executor must seed it itself, and so must a
     * caller that composes an agent through {@code DEF.instantiate(prefix)}:
     * the instance's permit is the prefixed {@code prefix/turnPermit}, which
     * {@code PetriRunner} refuses to start without.
     */
    public static final Place<Void> TURN_PERMIT =
            Place.of("turnPermit", Void.class);

    /**
     * Abandon the turn in flight: its caller is gone (the invocation's
     * {@code Flowable} was disposed: a client gone, a timeout) and nobody
     * waits for its answer.
     *
     * <p>Work of the turn may still be running, so a net must not hand the
     * next turn anything that work deposits later (the stock
     * {@code LlmAgentSubnet} drops it). {@code PetriAgent} signals this place
     * when a turn it injected ends unanswered, and {@code PetriRunner}
     * declares it on its own for a net that has the place. On a net without
     * {@link #TURN_FAILED} it also stands in for a failure: a transition that
     * fails consumes its input tokens and produces nothing (libpetri
     * EXEC-031), so a failure in the middle of a turn would otherwise keep
     * that turn's permit forever and every later {@link #USER_IN} would queue
     * behind it. {@code PetriAgent} signals it on every failure, ahead of
     * {@link #TURN_FAILED}.
     *
     * <p>An agent composed through {@code DEF.instantiate(prefix)} leaves its
     * {@code turnAbort} port unbound and hears the abort on its own
     * {@code prefix/turnAbort}, which {@code PetriRunner} declares and
     * {@code PetriAgent} signals along with this one: two agents on one
     * shared place would race for each abort.
     */
    public static final Place<Void> TURN_ABORT =
            Place.of("turnAbort", Void.class);

    /**
     * The turn in flight failed: a transition of it threw, and its tokens are
     * gone.
     *
     * <p>Unlike {@link #TURN_ABORT} nothing of the turn is still running, so a
     * net that tracks its in-flight work (the stock {@code LlmAgentSubnet})
     * can end the turn at once. {@code PetriAgent} signals it on every
     * transition failure of a runner it created, when the runner declares it,
     * right after {@code TURN_ABORT}; {@code PetriRunner} declares it on its
     * own for a net that has the place.
     *
     * <p>It asserts that the turn's work is gone, so it must only reach an
     * agent whose own transition failed. An agent composed through
     * {@code DEF.instantiate(prefix)} leaves its {@code turnFailed} port
     * unbound: {@code PetriRunner} declares the instance's own
     * {@code prefix/turnFailed}, and {@code PetriAgent} signals a failure on
     * the failure place with the longest prefix of the failed transition's
     * name, so an instance hears only its own failures and this net-wide
     * place the rest. Bound to this one, a failure elsewhere would end the
     * instance's turn while its LLM call is still in flight. The abort the
     * same failure signals ends that turn safely.
     */
    public static final Place<Void> TURN_FAILED =
            Place.of("turnFailed", Void.class);

    private AdkColours() {
        // colour catalog — no instances
    }

    /**
     * Wrapper colour for {@code List<FunctionCall>} — see class-level note.
     *
     * <p>{@code modelTurn} is the model {@link Content} the calls came from,
     * verbatim. A re-ask must send it back in front of the function responses:
     * Gemini pairs each {@code functionResponse} with the preceding
     * {@code functionCall} turn, and Gemini 3 additionally requires the turn's
     * {@code thoughtSignature} parts, which a turn rebuilt from the calls alone
     * would lose. Nullable: {@code null} when the producer did not have it;
     * consumers then synthesize a model turn from {@code calls}.
     *
     * <p>{@code calls} is required and copied, so a token's batch cannot change
     * after it is produced.
     */
    public record ToolCalls(List<FunctionCall> calls, Content modelTurn) {
        public ToolCalls {
            calls = List.copyOf(Objects.requireNonNull(calls, "calls"));
        }

        /** A batch whose producer does not have the model turn; dispatch rebuilds one. */
        public ToolCalls(List<FunctionCall> calls) {
            this(calls, null);
        }
    }

    /**
     * Wrapper colour for {@code List<FunctionResponse>} — see class-level note.
     *
     * <p>{@code modelTurn} is the model turn whose calls these results answer:
     * {@link ToolCalls#modelTurn()} carried across tool dispatch, or the turn
     * dispatch rebuilt from the calls. It is required. The re-ask sends it back
     * in front of the responses, and a results token has no calls left to
     * rebuild it from, so a re-ask without it sends responses Gemini cannot
     * pair with a call and rejects.
     *
     * <p>{@code results} is copied, so a token's results cannot change after
     * it is produced.
     */
    public record ToolResults(List<FunctionResponse> results, Content modelTurn) {
        public ToolResults {
            results = List.copyOf(Objects.requireNonNull(results, "results"));
            Objects.requireNonNull(modelTurn, "modelTurn");
        }
    }

    /**
     * Envelope colour for a write-only export to ADK's legacy
     * {@code Session.state} API. The wrapped {@code Map<String, Object>}
     * matches what ADK's {@code Session.state} expects — the bag shape
     * exists at this boundary because that's the shape of the external
     * system, not because the kitchen-sink pattern is endorsed for
     * in-net use.
     *
     * <p><b>Do not use this as the general in-net state primitive.</b>
     * If a subnet needs shared in-net state (conversation history,
     * per-session context, feature flags), declare a <i>typed Place</i>
     * per domain concept and Read it from transitions that need
     * access — the standard in-net conversation-place pattern.
     * Funnelling arbitrary state through {@link LegacySessionWrite} would
     * destroy the colour discipline.
     *
     * <p>Tokens on the {@link AdkColours#LEGACY_SESSION_WRITE} place are
     * consumed exclusively by {@code PersistStateSubnet}, which calls
     * {@code BaseSessionService.appendEvent} — a one-way bridge to the
     * external legacy store for downstream consumers that haven't
     * migrated away from {@code Session.state}.
     *
     * <p>{@code delta} is required and copied into an unmodifiable map that
     * keeps its insertion order. Values may be {@code null} (a delta can
     * carry one, as {@code Session.state} does), which is why the copy is not
     * {@link Map#copyOf}.
     */
    public record LegacySessionWrite(Map<String, Object> delta) {
        public LegacySessionWrite {
            delta = Collections.unmodifiableMap(
                    new LinkedHashMap<>(Objects.requireNonNull(delta, "delta")));
        }
    }

    /** Wrapper colour for an agent-transfer target. {@code agentName} is required. */
    public record TransferTarget(String agentName) {
        public TransferTarget {
            Objects.requireNonNull(agentName, "agentName");
        }
    }

}
