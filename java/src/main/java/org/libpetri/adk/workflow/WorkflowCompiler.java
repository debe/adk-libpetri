package org.libpetri.adk.workflow;

import com.google.adk.events.Event;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.NodeConfig;
import com.google.adk.workflow.NodeRunner;
import com.google.adk.workflow.RunNodeConfig;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import io.reactivex.rxjava3.core.Maybe;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nullable;
import org.libpetri.adk.Experimental;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.subnet.SubnetActions;
import org.libpetri.core.Arc;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Transition;
import org.libpetri.core.TransitionAction;

/**
 * Compiles an ADK Java 2.0 {@link Workflow} into a net whose transitions run
 * each node through ADK's own node runner ({@link com.google.adk.agents.Context#runNode}), as the
 * Python port's {@code compile_workflow} does (ADR 0014).
 *
 * <p>This first slice compiles a <b>linear</b> graph only: START has one
 * successor, and every node is a {@link FunctionNode} with at most one
 * predecessor and one successor. Everything else is refused with a
 * {@link WorkflowTranslationException} that names each construct, never
 * approximated. Places and transitions carry the Python compiler's names:
 *
 * <pre>
 *   userIn + turnPermit --Wf_Start--> wf/turnActive + wf/N1/trigger
 *   wf/N/trigger + wf/N/idle --Wf_N_Run--> xor(idle + next trigger | idle | idle + wf/failed)
 *   wf/turnActive + wf/NK/terminalOutput --Wf_EndTurnOutput_NK (-100)--> eventOut + turnPermit
 *   wf/turnActive --Wf_EndTurnEmpty (-100)--> eventOut + turnPermit
 *   wf/turnActive + wf/failed --Wf_EndTurnFailed (-90)--> eventOut + turnPermit
 * </pre>
 *
 * The last node runs with {@code useAsOutput}, so its output becomes the
 * workflow node's own, on the node's own event, as in a native run.
 */
@Experimental
public final class WorkflowCompiler {

    /**
     * The turn's node input: the user's message for a root workflow, or a
     * parent's node input, which may be null (wrapped, since a place holds no null).
     */
    public static final Place<WfToken> INPUT = Place.of(AdkColours.USER_IN.name(), WfToken.class);
    public static final Place<Void> TURN_ACTIVE = Place.of("wf/turnActive", Void.class);
    public static final Place<WorkflowFailure> FAILED = Place.of("wf/failed", WorkflowFailure.class);
    /**
     * Read by every turn end. Nothing in a linear net takes it yet; it is kept
     * so the ends keep Python's arcs when bookkeeping transitions arrive.
     */
    public static final Place<Void> QUIET = Place.of("wf/quiet", Void.class);

    /** A node run's input. */
    public record WfToken(@Nullable Object input) {}

    /** A terminal node's output. */
    public record NodeOutput(String node, @Nullable Object output) {}

    /** A node run that failed, and why; the error is rethrown as the turn's. */
    public record WorkflowFailure(String node, Throwable error) {}

    /** A node that asked for input; a compiled workflow cannot wait yet. */
    public static final class NotInterruptibleException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        NotInterruptibleException(String node) {
            super("Node '" + node + "' asked for input, which a compiled workflow does not "
                    + "support yet: run it as a native Workflow.");
        }
    }

    public static Place<Void> idle(String node) {
        return Place.of("wf/" + node + "/idle", Void.class);
    }

    public static Place<WfToken> trigger(String node) {
        return Place.of("wf/" + node + "/trigger", WfToken.class);
    }

    public static Place<NodeOutput> terminal(String node) {
        return Place.of("wf/" + node + "/terminalOutput", NodeOutput.class);
    }

    public static String runTransition(String node) {
        return "Wf_" + node + "_Run";
    }

    public static final String START = "Wf_Start";
    public static final String END_EMPTY = "Wf_EndTurnEmpty";
    public static final String END_FAILED = "Wf_EndTurnFailed";

    public static String endOutput(String node) {
        return "Wf_EndTurnOutput_" + node;
    }

    private WorkflowCompiler() {}

    /**
     * Compiles {@code workflow}.
     *
     * @throws WorkflowTranslationException listing every construct this slice
     *                                      does not compile
     */
    public static CompiledWorkflow compile(Workflow workflow) {
        List<Node> chain = chain(workflow);
        return new CompiledWorkflow(workflow, chain, structure(workflow.name(), chain));
    }

    // -- refusals -------------------------------------------------------------

    private static List<Node> chain(Workflow workflow) {
        var problems = new ArrayList<WorkflowTranslationException.Problem>();
        refuseWorkflowOptions(workflow, problems);
        Map<Node, List<Node>> next = successors(workflow, problems);
        List<Node> startEdges = next.getOrDefault(Start.INSTANCE, List.of());
        List<Node> chain = List.of();
        if (startEdges.isEmpty()) {
            problems.add(problem("empty", workflow.name(), "no edge leaves START"));
        } else {
            chain = walk(startEdges.get(0), next, problems);
        }
        if (!problems.isEmpty()) {
            throw new WorkflowTranslationException(workflow.name(), problems);
        }
        return chain;
    }

    /** Each node's successors; refuses routes, fan-out, fan-in and joins. */
    private static Map<Node, List<Node>> successors(Workflow workflow,
                                                    List<WorkflowTranslationException.Problem> problems) {
        var next = new LinkedHashMap<Node, List<Node>>();
        var preds = new LinkedHashMap<Node, Integer>();
        for (Edge edge : workflow.edges()) {
            if (!edge.isUnconditional()) {
                problems.add(problem("route", edge.from().name(),
                        "edge " + edge.from().name() + " -> " + edge.to().name() + " is routed"));
            }
            next.computeIfAbsent(edge.from(), k -> new ArrayList<>()).add(edge.to());
            preds.merge(edge.to(), 1, Integer::sum);
        }
        next.forEach((from, tos) -> {
            if (tos.size() > 1) {
                problems.add(problem("fan-out", from.name(), from.name() + " has " + tos.size() + " successors"));
            }
        });
        preds.forEach((node, count) -> {
            if (node.requiresAllPredecessors()) {
                problems.add(problem("join", node.name(), node.name() + " joins its predecessors"));
            } else if (count > 1) {
                problems.add(problem("fan-in", node.name(), node.name() + " has " + count + " predecessors"));
            }
        });
        return next;
    }

    /** The nodes from {@code first} on, each checked; refuses a cycle. */
    private static List<Node> walk(Node first, Map<Node, List<Node>> next,
                                   List<WorkflowTranslationException.Problem> problems) {
        var chain = new ArrayList<Node>();
        Set<Node> seen = new HashSet<>();
        Node node = first;
        while (node != null) {
            if (!seen.add(node)) {
                problems.add(problem("cycle", node.name(), "the graph returns to " + node.name()));
                break;
            }
            chain.add(node);
            refuseNode(node, problems);
            var tos = next.getOrDefault(node, List.of());
            node = tos.isEmpty() ? null : tos.get(0);
        }
        return List.copyOf(chain);
    }

    private static void refuseWorkflowOptions(Workflow wf, List<WorkflowTranslationException.Problem> out) {
        String n = wf.name();
        if (wf.maxConcurrency().isPresent()) {
            out.add(problem("maxConcurrency", n, "maxConcurrency is set"));
        }
        refuseConfig(wf.config(), n, out);
        if (wf.outputSchema().isPresent()) {
            out.add(problem("outputSchema", n, "the workflow has an output schema"));
        }
        if (!wf.rerunOnResume()) {
            out.add(problem("rerunOnResume", n, "the workflow does not rerun on resume"));
        }
        if (wf.waitForOutput()) {
            out.add(problem("waitForOutput", n, "the workflow waits for output"));
        }
    }

    private static void refuseNode(Node node, List<WorkflowTranslationException.Problem> out) {
        String n = node.name();
        if (node.requiresAllPredecessors()) {
            return; // reported as a join
        }
        if (!(node instanceof FunctionNode<?, ?>)) {
            out.add(problem("node type", n, n + " is a " + node.getClass().getSimpleName()
                    + ", not a FunctionNode"));
            return;
        }
        refuseConfig(node.config(), n, out);
        if (node.rerunOnResume()) {
            out.add(problem("rerunOnResume", n, n + " reruns on resume (a confirmation)"));
        }
        if (node.waitForOutput()) {
            out.add(problem("waitForOutput", n, n + " waits for output"));
        }
    }

    private static void refuseConfig(NodeConfig config, String n,
                                     List<WorkflowTranslationException.Problem> out) {
        if (config.retryConfig().isPresent()) {
            out.add(problem("retry", n, n + " has a retry policy"));
        }
        if (config.timeout().isPresent()) {
            out.add(problem("timeout", n, n + " has a timeout"));
        }
    }

    private static WorkflowTranslationException.Problem problem(String construct, String node,
                                                                String detail) {
        return new WorkflowTranslationException.Problem(construct, node, detail);
    }

    // -- structure ------------------------------------------------------------

    private static PetriNet structure(String name, List<Node> chain) {
        var names = chain.stream().map(Node::name).toList();
        String first = names.get(0);
        String last = names.get(names.size() - 1);
        Place<?>[] idles = names.stream().map(WorkflowCompiler::idle).toArray(Place<?>[]::new);
        Place<?>[] triggers = names.stream().map(WorkflowCompiler::trigger).toArray(Place<?>[]::new);
        Place<?>[] endReads = concat(new Place<?>[] {QUIET}, idles);

        var net = PetriNet.builder("Workflow_" + name);
        net.transition(Transition.builder(START)
                .inputs(Arc.In.one(INPUT), Arc.In.one(AdkColours.TURN_PERMIT))
                .outputs(Arc.Out.and(TURN_ACTIVE, trigger(first)))
                .reads(idles)
                .inhibitors(concat(triggers, new Place<?>[] {terminal(last), FAILED}))
                .build());
        for (int i = 0; i < names.size(); i++) {
            String n = names.get(i);
            boolean isLast = i == names.size() - 1;
            Place<?> onward = isLast ? terminal(n) : trigger(names.get(i + 1));
            var run = Transition.builder(runTransition(n))
                    .inputs(Arc.In.one(trigger(n)), Arc.In.one(idle(n)))
                    .outputs(Arc.Out.xor(
                            Arc.Out.and(idle(n), onward),
                            Arc.Out.and(idle(n)),
                            Arc.Out.and(idle(n), FAILED)))
                    .inhibitor(FAILED);
            if (isLast) {
                // A terminal run replaces the node's earlier output.
                run.reset(terminal(n));
            }
            net.transition(run.build());
        }
        net.transition(Transition.builder(endOutput(last))
                .inputs(Arc.In.one(TURN_ACTIVE), Arc.In.one(terminal(last)))
                .outputs(Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT))
                .reads(endReads)
                .inhibitors(concat(triggers, new Place<?>[] {FAILED}))
                .priority(-100)
                .build());
        net.transition(Transition.builder(END_EMPTY)
                .inputs(Arc.In.one(TURN_ACTIVE))
                .outputs(Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT))
                .reads(endReads)
                .inhibitors(concat(triggers, new Place<?>[] {terminal(last), FAILED}))
                .priority(-100)
                .build());
        net.transition(Transition.builder(END_FAILED)
                .inputs(Arc.In.one(TURN_ACTIVE), Arc.In.atLeast(1, FAILED))
                .outputs(Arc.Out.and(AdkColours.EVENT_OUT, AdkColours.TURN_PERMIT))
                .reads(endReads)
                .resets(concat(triggers, new Place<?>[] {terminal(last)}))
                .priority(-90)
                .build());
        return net.build();
    }

    private static Place<?>[] concat(Place<?>[] a, Place<?>[] b) {
        var out = new Place<?>[a.length + b.length];
        System.arraycopy(a, 0, out, 0, a.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }

    // -- actions --------------------------------------------------------------

    /** The run net: {@code compiled}'s structure with each transition's action bound to {@code scope}. */
    static PetriNet bind(CompiledWorkflow compiled, TurnScope scope) {
        var actions = new LinkedHashMap<String, TransitionAction>();
        List<Node> chain = compiled.chain();
        String first = chain.get(0).name();
        actions.put(START, ctx -> {
            ctx.output(TURN_ACTIVE, (Void) null);
            ctx.output(trigger(first), ctx.input(INPUT));
            return CompletableFuture.completedFuture(null);
        });
        for (int i = 0; i < chain.size(); i++) {
            Node node = chain.get(i);
            boolean isLast = i == chain.size() - 1;
            String nextName = isLast ? null : chain.get(i + 1).name();
            actions.put(runTransition(node.name()), run(node, isLast, nextName, scope));
        }
        String workflow = compiled.workflow().name();
        String last = chain.get(chain.size() - 1).name();
        actions.put(endOutput(last), end(workflow));
        actions.put(END_EMPTY, end(workflow));
        actions.put(END_FAILED, ctx -> {
            // The first failure is the turn's, as ADK's scheduler stops at it.
            List<WorkflowFailure> failures = ctx.inputs(FAILED);
            scope.fail(failures.get(0).error());
            return end(workflow).execute(ctx);
        });
        return SubnetActions.bindComposed(compiled.structure(), actions);
    }

    private static TransitionAction end(String workflow) {
        return ctx -> {
            ctx.output(AdkColours.EVENT_OUT, Event.builder()
                    .id(UUID.randomUUID().toString())
                    .invocationId("")
                    .author(workflow)
                    .build());
            ctx.output(AdkColours.TURN_PERMIT, (Void) null);
            return CompletableFuture.completedFuture(null);
        };
    }

    /**
     * Runs {@code node} as a child of the turn's workflow node. The action
     * never blocks: it subscribes to ADK's {@code Maybe} and completes when it
     * settles, writing its outputs first.
     */
    private static TransitionAction run(Node node, boolean isLast, @Nullable String next,
                                        TurnScope scope) {
        String name = node.name();
        RunNodeConfig config = RunNodeConfig.builder().useAsOutput(isLast).build();
        return ctx -> {
            WfToken token = ctx.input(trigger(name));
            var done = new CompletableFuture<Void>();
            Maybe<Object> child;
            try {
                child = scope.context().runNode(node, token.input(), config);
            } catch (RuntimeException refused) {
                // ADK reports its own refusals as Maybe errors; what throws here
                // is a scope with no turn open or a null check. It fails the
                // node like any error: the idle token goes back, and no action
                // of this net throws.
                ctx.output(idle(name), (Void) null);
                ctx.output(FAILED, new WorkflowFailure(name, failure(name, refused)));
                return CompletableFuture.completedFuture(null);
            }
            child.subscribe(
                    output -> {
                        ctx.output(idle(name), (Void) null);
                        if (isLast) {
                            ctx.output(terminal(name), new NodeOutput(name, output));
                        } else {
                            ctx.output(trigger(next), new WfToken(output));
                        }
                        done.complete(null);
                    },
                    error -> {
                        ctx.output(idle(name), (Void) null);
                        if (!(error instanceof CancellationException)) {
                            ctx.output(FAILED, new WorkflowFailure(name, failure(name, error)));
                        }
                        done.complete(null);
                    },
                    () -> {
                        // No output: the next node still runs, with no input, as in
                        // ADK's scheduler; a terminal node leaves the turn empty.
                        ctx.output(idle(name), (Void) null);
                        if (!isLast) {
                            ctx.output(trigger(next), new WfToken(null));
                        }
                        done.complete(null);
                    });
            return done;
        };
    }

    private static Throwable failure(String node, Throwable error) {
        // A child's failure (DynamicNodeFailedException) is rethrown as is, so
        // ADK takes it as this node's own and records no second error event.
        return NodeRunner.isWaitSignal(error) ? new NotInterruptibleException(node) : error;
    }
}
