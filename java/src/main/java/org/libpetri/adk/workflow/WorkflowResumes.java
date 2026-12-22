package org.libpetri.adk.workflow;

import static org.libpetri.adk.colours.AdkColours.EVENT_OUT;
import static org.libpetri.adk.colours.AdkColours.TURN_ABORT;
import static org.libpetri.adk.colours.AdkColours.TURN_PERMIT;
import static org.libpetri.adk.workflow.WorkflowCompiler.FAILED;
import static org.libpetri.adk.workflow.WorkflowCompiler.QUIET;
import static org.libpetri.adk.workflow.WorkflowCompiler.TURN_ACTIVE;
import static org.libpetri.adk.workflow.WorkflowCompiler.flow;
import static org.libpetri.adk.workflow.WorkflowCompiler.trigger;

import com.google.adk.agents.Context;
import com.google.adk.agents.InvocationContext;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.NodeExecutionState;
import com.google.adk.workflow.Route;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.libpetri.adk.workflow.WorkflowCompiler.Graph;
import org.libpetri.adk.workflow.WorkflowCompiler.WfToken;
import org.libpetri.core.Arc;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Transition;
import org.libpetri.core.TransitionAction;
import org.libpetri.core.TransitionContext;

/** The one in-memory continuation of a compiled workflow in a session. */
final class WorkflowResumes {
    static final Place<Origin> INPUT = Place.of("wf/resumeIn", Origin.class);
    static final Place<Batch> SCAN = Place.of("wf/resumeScan", Batch.class);
    static final Place<Suspended> PARKED = Place.of("wf/parked", Suspended.class);
    static final Place<Origin> FINISHED = Place.of("wf/finished", Origin.class);
    static final Place<Unclaimed> UNCLAIMED = Place.of("wf/resumeUnclaimed", Unclaimed.class);

    static final String RESUME = "Wf_Resume";
    static final String RESUME_FINISHED = "Wf_ResumeFinished";
    static final String RESUME_EMPTY = "Wf_ResumeEmpty";
    static final String RESUME_READY = "Wf_ResumeReady";
    static final String END_UNCLAIMED = "Wf_EndTurnUnclaimed";
    static final String ABORT_SCAN = "Wf_AbortResume";
    static final String ABORT_UNCLAIMED = "Wf_AbortUnclaimed";
    static final String DISCARD = "Wf_DiscardWaiting";

    private WorkflowResumes() {}

    /** In one session the invocation and this workflow's node path identify its continuation. */
    record Origin(String invocation, String path) {
        static Origin of(Context context) {
            return new Origin(context.invocationId(), context.requireNodeState().nodePath());
        }
    }

    /** ADK's validated response data, keyed by child run, not the caller's flattened resumeInputs. */
    record Batch(Map<String, ?> children) {
        @Nullable Object child(String node, Wait wait) {
            return children.get(node + "@" + wait.runId());
        }
    }

    /** ADK's path numbering and latest join values, with no live ADK contexts or subscriptions. */
    record Suspended(Origin origin, Map<String, Integer> runCounts, Map<String, Object> outputs) {}

    record Unclaimed(@Nullable RuntimeException error) {}

    /** A run that asked: what it asked, where it ran, and the trigger a rerun starts from again. */
    record Wait(WfToken trigger, Set<String> ids, String runId, @Nullable String branch) {
        Wait(WfToken trigger, ChildRuns.Result result) {
            this(trigger, result.interrupts(), result.runId(), result.branch());
        }

        @Nullable Object answer(Map<String, Object> answers) {
            if (ids.size() == 1) return answers.get(ids.iterator().next());
            // ADK uses response order for a group and preserves answered nulls.
            var group = new LinkedHashMap<String, Object>();
            answers.forEach((id, value) -> {
                if (ids.contains(id)) group.put(id, value);
            });
            return Collections.unmodifiableMap(group);
        }
    }

    static Place<Wait> parking(String node) { return Place.of("wf/" + node + "/parking", Wait.class); }
    static Place<Wait> parked(String node) { return Place.of("wf/" + node + "/parked", Wait.class); }
    static Place<ChildRuns.Result> ready(String node) { return Place.of("wf/" + node + "/resume", ChildRuns.Result.class); }
    /** {@link #ready}'s place for a node that reruns on resume: the parked run itself, not its answer. */
    static Place<Wait> rerun(String node) { return Place.of("wf/" + node + "/resume", Wait.class); }
    static Place<WfToken> deferred(String node) { return Place.of("wf/" + node + "/deferred", WfToken.class); }

    private static String park(String node) { return "Wf_Park_" + node; }
    private static String match(String node) { return "Wf_Match_" + node; }
    private static String defer(String node) { return "Wf_Defer_" + node; }
    private static String restore(String node) { return "Wf_Restore_" + node; }
    private static String deliver(String node) { return "Wf_" + node + "_Resume"; }
    static String resumeRun(String node) { return "Wf_" + node + "_ResumeRun"; }
    private static String endWaiting(String node) { return "Wf_EndTurnWaiting_" + node; }

    private static List<Node> nodes(Graph graph) {
        return graph.order().stream().filter(graph::canPark).toList();
    }

    /** Where a match sends {@code node} once it may go on. */
    static Place<?> ready(Node node, Graph graph) {
        return graph.reruns(node) ? rerun(node.name()) : ready(node.name());
    }

    static void addWork(Graph graph, List<Place<?>> work) {
        for (Node node : nodes(graph)) {
            work.add(parking(node.name()));
            work.add(ready(node, graph));
        }
    }

    static void addWaiting(Graph graph, List<Place<?>> pending) {
        for (Node node : nodes(graph)) {
            pending.add(parked(node.name()));
            if (graph.repeats().contains(node)) pending.add(deferred(node.name()));
        }
    }

    /** Places other than the continuation itself that must not drain at a waiting end. */
    static Set<String> retained(Graph graph) {
        if (!graph.canPark()) return Set.of();
        var retained = new ArrayList<Place<?>>();
        addWaiting(graph, retained);
        graph.order().stream().filter(Node::requiresAllPredecessors).forEach(join -> {
            retained.add(WorkflowCompiler.missing(join.name()));
            graph.predecessors(join).forEach(pred -> retained.add(WorkflowCompiler.from(join.name(), pred.name())));
        });
        graph.terminals().forEach(node -> retained.add(WorkflowCompiler.terminal(node.name())));
        return retained.stream().map(Place::name).collect(Collectors.toUnmodifiableSet());
    }

    static void structure(PetriNet.Builder net, Graph graph, Place<?>[] done, Place<?>[] work) {
        admission(net);
        var ready = Transition.builder(RESUME_READY).inputs(Arc.In.one(SCAN))
                .read(QUIET).inhibitor(TURN_ABORT).outputs(Arc.Out.and(TURN_ACTIVE));
        for (Node node : nodes(graph)) {
            String n = node.name();
            ready.inhibitor(parked(n));
            if (graph.repeats().contains(node)) {
                ready.inhibitor(deferred(n));
                queues(net, n);
            }
            net.transition(live(park(n), parking(n)).outputs(Arc.Out.and(parked(n), QUIET)).build());
            net.transition(scanning(match(n), parked(n)).outputs(Arc.Out.xor(
                    Arc.Out.and(parking(n), QUIET), Arc.Out.and(ready(node, graph), QUIET))).build());
            if (!graph.reruns(node)) net.transition(live(deliver(n), ready(n)).outputs(answerOut(node, graph)).build());
            net.transition(Transition.builder(endWaiting(n)).inputs(Arc.In.one(TURN_ACTIVE))
                    .reads(done).read(parked(n)).inhibitors(work).inhibitors(FAILED, TURN_ABORT)
                    .outputs(Arc.Out.and(EVENT_OUT, TURN_PERMIT, PARKED)).priority(-100).build());
        }
        net.transition(ready.build());
    }

    /** Valid resumes scan exactly once before any node fires; rejected ones run no graph work. */
    private static void admission(PetriNet.Builder net) {
        var input = Arc.In.one(INPUT);
        var permit = Arc.In.one(TURN_PERMIT);
        net.transition(Transition.builder(RESUME).inputs(input, permit, Arc.In.one(PARKED))
                .outputs(Arc.Out.xor(Arc.Out.and(SCAN), Arc.Out.and(PARKED, UNCLAIMED))).build());
        net.transition(Transition.builder(RESUME_FINISHED).inputs(input, permit).read(FINISHED)
                .outputs(Arc.Out.and(UNCLAIMED)).build());
        net.transition(Transition.builder(RESUME_EMPTY).inputs(input, permit).inhibitors(PARKED, FINISHED)
                .outputs(Arc.Out.and(UNCLAIMED)).build());
        net.transition(Transition.builder(END_UNCLAIMED).inputs(Arc.In.one(UNCLAIMED)).inhibitor(TURN_ABORT)
                .outputs(Arc.Out.and(EVENT_OUT, TURN_PERMIT)).build());
        net.transition(abort(ABORT_SCAN, SCAN).read(QUIET).build());
        net.transition(abort(ABORT_UNCLAIMED, UNCLAIMED).build());
        net.transition(Transition.builder(DISCARD).inputs(Arc.In.one(PARKED)).read(WorkflowCompiler.INPUT).build());
    }

    private static Transition.Builder abort(String name, Place<?> phase) {
        return Transition.builder(name).inputs(Arc.In.one(phase), Arc.In.one(TURN_ABORT))
                .outputs(Arc.Out.and(TURN_PERMIT)).priority(30);
    }

    private static Transition.Builder live(String name, Place<?> data) {
        return Transition.builder(name).inputs(Arc.In.one(data), Arc.In.one(QUIET)).read(TURN_ACTIVE)
                .inhibitors(FAILED, TURN_ABORT);
    }

    private static Transition.Builder scanning(String name, Place<?> data) {
        return Transition.builder(name).inputs(Arc.In.one(data), Arc.In.one(QUIET)).read(SCAN).inhibitor(TURN_ABORT);
    }

    /** A parked node's queued triggers keep FIFO order; restore them before reopening graph dispatch. */
    private static void queues(PetriNet.Builder net, String node) {
        net.transition(live(defer(node), trigger(node)).read(parked(node))
                .outputs(Arc.Out.and(deferred(node), QUIET)).build());
        net.transition(scanning(restore(node), deferred(node)).outputs(Arc.Out.and(trigger(node), QUIET)).build());
    }

    private static Arc.Out answerOut(Node node, Graph graph) {
        if (graph.terminals().contains(node)) {
            return Arc.Out.xor(Arc.Out.and(QUIET), Arc.Out.and(QUIET, WorkflowCompiler.outputPlace(node, graph)));
        }
        Arc.Out[] outcomes = WorkflowCompiler.resumeDestinations(node, graph).stream().map(dest -> {
            var places = new LinkedHashSet<>(dest);
            places.add(QUIET);
            return Arc.Out.and(places.toArray(Place<?>[]::new));
        }).toArray(Arc.Out[]::new);
        return outcomes.length == 1 ? outcomes[0] : Arc.Out.xor(outcomes);
    }

    static TurnModel.Resume roles(Graph graph, Set<String> work, Set<String> ends, Set<String> others) {
        if (!graph.canPark()) return null;
        var waiting = new LinkedHashSet<String>();
        var scan = new LinkedHashSet<>(Set.of(RESUME_READY));
        for (Node node : nodes(graph)) {
            String n = node.name();
            waiting.add(endWaiting(n));
            work.add(park(n));
            if (!graph.reruns(node)) work.add(deliver(n));
            scan.add(match(n));
            if (graph.repeats().contains(node)) {
                work.add(defer(n));
                scan.add(restore(n));
            }
        }
        ends.addAll(waiting);
        ends.add(END_UNCLAIMED);
        others.addAll(List.of(RESUME, RESUME_FINISHED, RESUME_EMPTY, ABORT_SCAN, ABORT_UNCLAIMED, DISCARD));
        others.addAll(scan);
        var suspended = new LinkedHashSet<>(retained(graph));
        suspended.add(PARKED.name());
        return new TurnModel.Resume(waiting, scan, suspended);
    }

    /** The action outcomes required by the workflow graph, regardless of the run net's arcs. */
    static void transfers(Graph graph, Map<String, TurnModel.Flow> flows) {
        if (!graph.canPark()) return;
        String q = QUIET.name();
        String permit = TURN_PERMIT.name();
        String abort = TURN_ABORT.name();
        String input = INPUT.name();
        String waiting = PARKED.name();
        String unclaimed = UNCLAIMED.name();
        String scan = SCAN.name();
        String active = TURN_ACTIVE.name();
        flows.put(RESUME, new TurnModel.Flow(Set.of(input, permit, waiting), Set.of(Set.of(scan), Set.of(waiting, unclaimed))));
        flows.put(RESUME_FINISHED, flow(Set.of(input, permit), unclaimed));
        flows.put(RESUME_EMPTY, flow(Set.of(input, permit), unclaimed));
        flows.put(RESUME_READY, flow(Set.of(scan), active));
        flows.put(ABORT_SCAN, flow(Set.of(scan, abort), permit));
        flows.put(ABORT_UNCLAIMED, flow(Set.of(unclaimed, abort), permit));
        flows.put(END_UNCLAIMED, flow(Set.of(unclaimed), EVENT_OUT.name(), permit));
        flows.put(DISCARD, flow(Set.of(waiting)));
        for (Node node : nodes(graph)) {
            String n = node.name();
            if (!graph.reruns(node)) {
                flows.put(deliver(n), new TurnModel.Flow(Set.of(ready(n).name(), q), answerTransfers(graph, node)));
            }
            flows.put(endWaiting(n), flow(Set.of(active), EVENT_OUT.name(), permit, waiting));
            flows.put(park(n), flow(Set.of(parking(n).name(), q), parked(n).name(), q));
            flows.put(match(n), new TurnModel.Flow(Set.of(parked(n).name(), q),
                    Set.of(Set.of(parking(n).name(), q), Set.of(ready(n).name(), q))));
            if (graph.repeats().contains(node)) {
                flows.put(defer(n), flow(Set.of(trigger(n).name(), q), deferred(n).name(), q));
                flows.put(restore(n), flow(Set.of(deferred(n).name(), q), trigger(n).name(), q));
            }
        }
    }

    private static Set<Set<String>> answerTransfers(Graph graph, Node node) {
        if (graph.terminals().contains(node)) {
            return Set.of(Set.of(QUIET.name()), Set.of(QUIET.name(), WorkflowCompiler.outputPlace(node, graph).name()));
        }
        return WorkflowCompiler.resumeDestinations(node, graph).stream().map(dest -> {
            var names = dest.stream().map(Place::name).collect(Collectors.toSet());
            names.add(QUIET.name());
            return names;
        }).collect(Collectors.toSet());
    }

    static void actions(Graph graph, TurnScope scope, TransitionAction end, Map<String, TransitionAction> actions) {
        if (!graph.canPark()) return;
        admissions(scope, end, actions);
        for (Node node : nodes(graph)) {
            String n = node.name();
            actions.put(park(n), move(parking(n), parked(n)));
            actions.put(match(n), ctx -> match(scope, n, graph.reruns(node), ctx));
            if (!graph.reruns(node)) {
                actions.put(deliver(n), ctx -> {
                    WorkflowCompiler.sendOn(ctx, node, graph, List.of(QUIET), scope.runs(), ctx.input(ready(n)));
                    return CompletableFuture.completedFuture(null);
                });
            }
            if (graph.repeats().contains(node)) {
                actions.put(defer(n), move(trigger(n), deferred(n)));
                actions.put(restore(n), move(deferred(n), trigger(n)));
            }
            actions.put(endWaiting(n), ctx -> {
                var turn = scope.context();
                ctx.output(PARKED, new Suspended(Origin.of(turn), Map.copyOf(counts(turn)), scope.runs().savedOutputs()));
                return end.execute(ctx);
            });
        }
    }

    private static void admissions(TurnScope scope, TransitionAction end, Map<String, TransitionAction> actions) {
        actions.put(RESUME, ctx -> accept(scope, ctx));
        actions.put(RESUME_FINISHED, ctx -> {
            Origin request = ctx.input(INPUT);
            return emit(ctx, UNCLAIMED, new Unclaimed(ctx.read(FINISHED).equals(request) ? null : missing(request)));
        });
        actions.put(RESUME_EMPTY, ctx -> emit(ctx, UNCLAIMED, new Unclaimed(missing(ctx.input(INPUT)))));
        actions.put(RESUME_READY, ctx -> emit(ctx, TURN_ACTIVE, null));
        actions.put(END_UNCLAIMED, ctx -> {
            var error = ctx.input(UNCLAIMED).error();
            if (error != null) scope.fail(error);
            return end.execute(ctx);
        });
        actions.put(ABORT_SCAN, ctx -> emit(ctx, TURN_PERMIT, null));
        actions.put(ABORT_UNCLAIMED, ctx -> emit(ctx, TURN_PERMIT, null));
        actions.put(DISCARD, ctx -> CompletableFuture.completedFuture(null));
    }

    private static CompletableFuture<Void> accept(TurnScope scope, TransitionContext ctx) {
        Origin request = ctx.input(INPUT);
        Suspended parked = ctx.input(PARKED);
        if (!parked.origin().equals(request)) return reject(ctx, parked, missing(request));
        Context turn = scope.context();
        Batch batch;
        try {
            batch = recovered(turn);
        } catch (IllegalArgumentException invalid) {
            // ADK rejected a child's response. Haven't touched the continuation or the run's state.
            return reject(ctx, parked, invalid);
        }
        counts(turn).putAll(parked.runCounts());
        scope.runs().restoreOutputs(parked.outputs());
        return emit(ctx, SCAN, batch);
    }

    private static CompletableFuture<Void> reject(TransitionContext ctx, Suspended parked, RuntimeException error) {
        ctx.output(PARKED, parked);
        return emit(ctx, UNCLAIMED, new Unclaimed(error));
    }

    private static UnsupportedOperationException missing(Origin origin) {
        return new UnsupportedOperationException("No continuation for invocation " + origin.invocation()
                + " at " + origin.path() + " on this session's net");
    }

    /**
     * Decides whether a parked run goes on in this turn. As ADK does, a node
     * that reruns on resume runs again once any of its answers is recorded,
     * in this turn or an earlier one ({@code ResumeScan.intercept}, which
     * may still replay a route recorded before the question); any
     * other node waits for its whole group.
     */
    private static CompletableFuture<Void> match(TurnScope scope, String node, boolean reruns,
                                                 TransitionContext ctx) {
        Wait wait = ctx.input(parked(node));
        var child = ctx.read(SCAN).child(node, wait);
        var answers = child == null ? Map.<String, Object>of() : answers(child);
        if (reruns && !answers.isEmpty()) {
            ctx.output(rerun(node), wait);
        } else if (!reruns && answers.keySet().containsAll(wait.ids())) {
            var routes = routes(child);
            // ADK replays a recorded selection before using a non-rerunning node's answers as output.
            var result = new ChildRuns.Result(routes.isPresent() ? null : wait.answer(answers),
                    wait.runId(), wait.branch(), routes, false);
            ctx.output(ready(node), result);
        } else {
            addInterrupts(scope.context(), wait.ids().stream().filter(id -> !answers.containsKey(id)).toList());
            ctx.output(parking(node), wait);
        }
        return emit(ctx, QUIET, null);
    }

    private static <T> TransitionAction move(Place<T> from, Place<T> to) {
        return ctx -> {
            ctx.output(to, ctx.input(from));
            return emit(ctx, QUIET, null);
        };
    }

    private static <T> CompletableFuture<Void> emit(TransitionContext ctx, Place<T> place, @Nullable T value) {
        ctx.output(place, value);
        return CompletableFuture.completedFuture(null);
    }

    /** ADK 2.0 has no public seam for rebinding its run-ID allocator or marking unclaimed waits. */
    private record Seams(MethodHandle counts, MethodHandle addInterrupts, MethodHandle recovered,
                         MethodHandle answers, MethodHandle routes, @Nullable String missing) {
        static final Seams INSTANCE = resolve();

        private static Seams resolve() {
            var r = new AdkMembers();
            try {
                Class<?> child = r.type("ResumeScan.RecoveredNode", "com.google.adk.workflow.ResumeScan$RecoveredNode");
                return new Seams(
                        r.getter("NodeExecutionState.childRunCounts", NodeExecutionState.class, "childRunCounts", ConcurrentMap.class),
                        r.handle("NodeExecutionState.addInterruptIds(Collection)", NodeExecutionState.class,
                                "addInterruptIds", void.class, Collection.class),
                        r.handle("NodeExecutionState.recoveredChildren(InvocationContext)", NodeExecutionState.class,
                                "recoveredChildren", ImmutableMap.class, InvocationContext.class),
                        r.getter("ResumeScan.RecoveredNode.resolvedResponses", child, "resolvedResponses", Map.class),
                        r.getter("ResumeScan.RecoveredNode.route", child, "route", ImmutableList.class), null);
            } catch (ReflectiveOperationException | RuntimeException e) {
                return new Seams(null, null, null, null, null, r.at());
            }
        }
    }

    static void check() {
        if (Seams.INSTANCE.missing() != null) throw AdkMembers.unreachable(Seams.INSTANCE.missing());
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Integer> counts(Context context) {
        try {
            return (Map<String, Integer>) Seams.INSTANCE.counts().invoke(context.requireNodeState());
        } catch (Throwable e) {
            throw AdkMembers.rethrown(e);
        }
    }

    @SuppressWarnings("unchecked")
    private static Batch recovered(Context context) {
        try {
            return new Batch((Map<String, ?>) Seams.INSTANCE.recovered().invoke(
                    context.requireNodeState(), context.invocationContext()));
        } catch (Throwable e) {
            throw AdkMembers.rethrown(e);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> answers(Object child) {
        try {
            return (Map<String, Object>) Seams.INSTANCE.answers().invoke(child);
        } catch (Throwable e) {
            throw AdkMembers.rethrown(e);
        }
    }

    @SuppressWarnings("unchecked")
    private static Optional<ImmutableList<Route>> routes(Object child) {
        try {
            return Optional.ofNullable((ImmutableList<Route>) Seams.INSTANCE.routes().invoke(child));
        } catch (Throwable e) {
            throw AdkMembers.rethrown(e);
        }
    }

    private static void addInterrupts(Context context, Collection<String> ids) {
        try {
            Seams.INSTANCE.addInterrupts().invoke(context.requireNodeState(), ids);
        } catch (Throwable e) {
            throw AdkMembers.rethrown(e);
        }
    }
}
