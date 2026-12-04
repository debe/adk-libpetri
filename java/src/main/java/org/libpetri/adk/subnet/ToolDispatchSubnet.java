package org.libpetri.adk.subnet;

import com.google.adk.tools.BaseTool;
import com.google.adk.tools.ToolContext;
import com.google.genai.types.Content;
import com.google.genai.types.FunctionCall;
import com.google.genai.types.FunctionResponse;
import com.google.genai.types.Part;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;
import org.libpetri.core.Arc;
import org.libpetri.core.SubnetDef;
import org.libpetri.core.Transition;
import org.libpetri.core.TransitionAction;
import org.libpetri.adk.colours.AdkColours;

/**
 * Stock subnet for the <b>trivial</b> tool-dispatch case: a single
 * {@code Dispatch} transition consumes a {@code TOOL_CALLS} token,
 * fans the contained {@link FunctionCall}s out to their matching
 * {@link BaseTool}s concurrently via the action executor (virtual
 * threads by default), AND-joins the results, and produces one
 * {@code TOOL_RESULTS} token.
 *
 * <p>Use this when each {@link BaseTool} is independent — no
 * inter-tool dependencies, no rate-limit pools, no mutex, no
 * time-window restrictions, no per-tool callbacks. Anything richer
 * belongs to the {@code ToolSubnet} / {@code ResourcePool} primitives
 * (not yet implemented) where each tool becomes its own subnet
 * with typed interface ports and shared-resource arcs.
 *
 * <p>Topology:
 * <pre>
 *   [TOOL_CALLS] --T_Dispatch--> [TOOL_RESULTS]
 * </pre>
 *
 * <p>Per-call failures (tool threw, tool name not found) are
 * <i>not</i> a transition failure — the dispatcher catches them and
 * encodes them in the corresponding {@link FunctionResponse}'s
 * {@code response} map under the keys {@code error} (the throwable
 * message or "unknown tool") and {@code exceptionType} (the
 * throwable's class name, or {@code "java.lang.IllegalArgumentException"}
 * for unknown-tool). This matches ADK's {@code Functions.java} pattern
 * for tool errors — the LLM sees the failure as a normal response part
 * and decides how to recover.
 *
 * <p>A batch with no calls is a transition failure: there is nothing to
 * answer, and the model turn a re-ask would send back would have no parts.
 *
 * <p>Bind via
 * {@code SubnetActions.bindComposed(petriNet, ToolDispatchSubnet.actionBindings(toolsByName, contextSupplier, dispatchExecutor), ...)},
 * which also checks the bindings cover every transition of the host net.
 */
public final class ToolDispatchSubnet {

    public static final String NAME = "ToolDispatch";

    public static final class Transitions {
        public static final String DISPATCH = NAME + "_Dispatch";
        private Transitions() {}
    }

    public static final SubnetDef<Void> DEF = SubnetDef.builder(NAME)
            .place(AdkColours.TOOL_CALLS)
            .place(AdkColours.TOOL_RESULTS)
            .transition(Transition.builder(Transitions.DISPATCH)
                    .inputs(Arc.In.one(AdkColours.TOOL_CALLS))
                    .outputs(Arc.Out.place(AdkColours.TOOL_RESULTS))
                    .build())
            .inputPort("toolCalls",   AdkColours.TOOL_CALLS)
            .outputPort("toolResults", AdkColours.TOOL_RESULTS)
            .build();

    /**
     * Full binding map for this subnet.
     *
     * @param toolsByName       lookup keyed by {@link BaseTool#name()}. Must
     *                          be non-null; an empty map is legal (every call
     *                          routes to an unknown-tool error response).
     * @param contextFor        builds the {@link ToolContext} passed to the
     *                          {@link BaseTool#runAsync} of one call, from that
     *                          call. Called once per call within a dispatch
     *                          fire, before the call's task starts, so give
     *                          each call a context of its own: for example
     *                          {@code ToolContext.builder(ic).functionCallId(call.id().orElse(null)).build()},
     *                          which ADK's confirmation and auth requests need.
     *                          May return {@code null} if the tools don't
     *                          consult the context.
     * @param dispatchExecutor  executor used to run individual tool
     *                          invocations concurrently. Each call gets its
     *                          own task; the action's returned future
     *                          completes when all tasks finish. A
     *                          virtual-thread-per-task executor is a typical
     *                          choice so tools doing blocking I/O don't pin
     *                          any platform thread.
     */
    public static Map<String, TransitionAction> actionBindings(
            Map<String, BaseTool> toolsByName,
            Function<FunctionCall, ToolContext> contextFor,
            ExecutorService dispatchExecutor) {
        return actionBindings(toolsByName, contextFor, dispatchExecutor, null);
    }

    /**
     * {@link #actionBindings(Map, Function, ExecutorService)} for a stock
     * agent: with {@code inflight}, an abort of the turn cancels the tool
     * round (each running tool's thread is interrupted), which then lands as
     * one error result per call.
     */
    static Map<String, TransitionAction> actionBindings(
            Map<String, BaseTool> toolsByName,
            Function<FunctionCall, ToolContext> contextFor,
            ExecutorService dispatchExecutor,
            InFlight inflight) {
        Objects.requireNonNull(toolsByName, "toolsByName");
        Objects.requireNonNull(contextFor, "contextFor");
        Objects.requireNonNull(dispatchExecutor, "dispatchExecutor");
        var session = new LinkedHashMap<String, TransitionAction>();
        session.put(Transitions.DISPATCH,
                dispatchAction(toolsByName, contextFor, dispatchExecutor, inflight));
        return SubnetActions.bind(DEF, session);
    }

    /**
     * {@link #actionBindings(Map, Function, ExecutorService)} with one context
     * supplier for every call, which cannot tell the calls apart.
     */
    public static Map<String, TransitionAction> actionBindings(
            Map<String, BaseTool> toolsByName,
            Supplier<ToolContext> contextSupplier,
            ExecutorService dispatchExecutor) {
        Objects.requireNonNull(contextSupplier, "contextSupplier");
        return actionBindings(toolsByName, call -> contextSupplier.get(), dispatchExecutor);
    }

    private static TransitionAction dispatchAction(
            Map<String, BaseTool> tools,
            Function<FunctionCall, ToolContext> contextFor,
            ExecutorService dispatchExecutor,
            InFlight inflight) {
        return ctx -> {
            var batch = ctx.input(AdkColours.TOOL_CALLS);
            var calls = batch.calls();

            // A batch with no calls has nothing to answer, and no model turn
            // worth sending: rebuilt from no calls it has zero parts, which
            // Gemini rejects. Fail the firing before writing anything; the
            // turn's abort path (AdkColours.TURN_ABORT) recovers the session.
            if (calls.isEmpty()) {
                return CompletableFuture.failedFuture(new IllegalArgumentException(
                        "ToolDispatch_Dispatch got a tool-call batch with no calls"));
            }
            Content modelTurn = batch.modelTurn() != null
                    ? batch.modelTurn()
                    : modelTurnOf(calls);

            var contexts = new ArrayList<ToolContext>(calls.size());
            for (var call : calls) contexts.add(contextFor.apply(call));

            // Exactly one of the round's results and the abort's lands.
            CompletableFuture<Void> done = new CompletableFuture<>();
            var landed = new AtomicBoolean();
            var workers = new ArrayList<ToolWorker>(calls.size());
            Runnable abort = () -> {
                if (!landed.compareAndSet(false, true)) return;
                var aborted = new ArrayList<FunctionResponse>(calls.size());
                for (var call : calls) {
                    aborted.add(errorResponse(call, InFlight.ABORTED, InFlight.ABORTED_TYPE));
                }
                ctx.output(AdkColours.TOOL_RESULTS, new AdkColours.ToolResults(aborted, modelTurn));
                done.complete(null);
                synchronized (workers) {
                    workers.forEach(ToolWorker::cancel);
                }
            };
            Runnable untrack = inflight == null ? () -> { } : inflight.track(ctx, abort);
            if (untrack == null) {
                abort.run();
                return done;
            }
            done.whenComplete((v, e) -> untrack.run());

            // Each call runs as its own task on the dispatch executor so
            // libpetri's single action thread doesn't serialize them. With
            // the default virtual-thread-per-task executor, blocking tools
            // don't pin platform threads.
            List<CompletableFuture<FunctionResponse>> futures = new ArrayList<>(calls.size());
            synchronized (workers) {
                for (int i = 0; i < calls.size(); i++) {
                    var call = calls.get(i);
                    var toolCtx = contexts.get(i);
                    var worker = new ToolWorker();
                    workers.add(worker);
                    futures.add(CompletableFuture.supplyAsync(
                            () -> worker.run(call, () -> dispatchOneSync(tools, call, toolCtx)),
                            dispatchExecutor));
                }
                // Aborted while the round was starting: stop what started.
                if (landed.get()) workers.forEach(ToolWorker::cancel);
            }

            CompletableFuture
                    .allOf(futures.toArray(new CompletableFuture<?>[0]))
                    .whenComplete((v, error) -> {
                        if (!landed.compareAndSet(false, true)) return;
                        if (error != null) {
                            done.completeExceptionally(error);
                            return;
                        }
                        List<FunctionResponse> responses = new ArrayList<>(futures.size());
                        for (var f : futures) responses.add(f.join());
                        ctx.output(AdkColours.TOOL_RESULTS,
                                new AdkColours.ToolResults(responses, modelTurn));
                        done.complete(null);
                    });
            return done;
        };
    }

    /**
     * One call's task, so an abort can interrupt the thread running it. A
     * call the abort reaches before it starts never runs: its turn has ended,
     * and the abort's error result stands for it. The interrupt is cleared
     * before the thread goes back to its executor.
     */
    private static final class ToolWorker {
        private Thread thread;
        private boolean cancelled;

        FunctionResponse run(FunctionCall call, Supplier<FunctionResponse> body) {
            synchronized (this) {
                if (cancelled) {
                    return errorResponse(call, InFlight.ABORTED, InFlight.ABORTED_TYPE);
                }
                thread = Thread.currentThread();
            }
            try {
                return body.get();
            } finally {
                synchronized (this) {
                    thread = null;
                    if (cancelled) Thread.interrupted();
                }
            }
        }

        synchronized void cancel() {
            cancelled = true;
            if (thread != null) thread.interrupt();
        }
    }

    /**
     * Fallback model turn for a {@link AdkColours.ToolCalls} whose producer did
     * not carry the original. It pairs the responses with their calls, but any
     * {@code thoughtSignature} the model attached is gone. Only called with at
     * least one call, so the turn always has a part.
     */
    private static Content modelTurnOf(List<FunctionCall> calls) {
        var parts = new ArrayList<Part>(calls.size());
        for (var call : calls) parts.add(Part.builder().functionCall(call).build());
        return Content.builder().role("model").parts(parts).build();
    }

    /**
     * Runs one call synchronously on the dispatch task's thread (a virtual
     * thread by default). Errors become structured error responses; the
     * transition never fails for a per-call failure.
     */
    private static FunctionResponse dispatchOneSync(
            Map<String, BaseTool> tools, FunctionCall call, ToolContext toolContext) {
        var name = call.name().orElse("");
        var args = call.args().orElse(Map.of());
        var tool = tools.get(name);
        if (tool == null) {
            return errorResponse(call,
                    "unknown tool: '" + name + "'",
                    IllegalArgumentException.class.getName());
        }
        try {
            // blockingGet on a virtual thread is cheap and lets us treat
            // RxJava Single as a normal value-returning call here.
            var result = tool.runAsync(args, toolContext).blockingGet();
            return successResponse(call, result);
        } catch (Exception err) {
            // Exception, not Throwable. A per-call failure becoming a structured
            // error response is the point; an Error is not a per-call failure.
            // Catching it would tell the model its weather tool had a problem
            // while the JVM is going down, and would swallow the one class of
            // failure that must reach the orchestrator. libpetri rethrows Error
            // for the same reason.
            return errorResponse(call, err.getMessage(), err.getClass().getName());
        }
    }

    private static FunctionResponse successResponse(FunctionCall call, Map<String, Object> result) {
        var builder = FunctionResponse.builder()
                .name(call.name().orElse(""))
                .response(result);
        call.id().ifPresent(builder::id);
        return builder.build();
    }

    private static FunctionResponse errorResponse(FunctionCall call, String message, String exceptionType) {
        var payload = new LinkedHashMap<String, Object>();
        payload.put("error", message == null ? "" : message);
        payload.put("exceptionType", exceptionType);
        var builder = FunctionResponse.builder()
                .name(call.name().orElse(""))
                .response(payload);
        call.id().ifPresent(builder::id);
        return builder.build();
    }

    private ToolDispatchSubnet() {}
}
