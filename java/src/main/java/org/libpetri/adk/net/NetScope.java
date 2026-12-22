package org.libpetri.adk.net;

import com.google.adk.agents.Context;
import com.google.adk.events.Event;
import com.google.adk.workflow.NodeRunner;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nullable;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.net.Blueprint.Kind;
import org.libpetri.adk.net.Blueprint.Plan;
import org.libpetri.core.Place;
import org.libpetri.core.TransitionAction;
import org.libpetri.core.TransitionContext;

/**
 * One session's link between its net and the turn in flight: the context its
 * nodes run on, which transition answered, and the first node failure. The
 * turn gate admits one turn at a time, and a turn lasts until its last run
 * has ended, so every field belongs to that turn.
 */
final class NetScope {

    private final Blueprint blueprint;
    private final Map<String, String> answeredBy = new ConcurrentHashMap<>();
    private volatile @Nullable Context context;
    private volatile @Nullable Throwable failure;
    private volatile @Nullable Throwable asked;

    NetScope(Blueprint blueprint) {
        this.blueprint = blueprint;
    }

    void open(Context turn) {
        close();
        context = turn;
    }

    void close() {
        context = null;
        failure = null;
        asked = null;
        answeredBy.clear();
    }

    /**
     * The error for a node that asked for the user's input, if one did. ADK
     * has marked the net's own node as waiting by then, answered or not, so
     * the turn must fail: a workflow around it would wait without end.
     */
    @Nullable Throwable asked() {
        return asked;
    }

    /** The error of the node whose failure failed its transition, if one did. */
    @Nullable Throwable failure() {
        return failure;
    }

    /** The transition that put {@code answer} on {@code eventOut}. */
    @Nullable String answeredBy(Event answer) {
        return answeredBy.get(answer.id());
    }

    /** Every transition's action, by name. */
    Map<String, TransitionAction> actions() {
        var actions = new LinkedHashMap<String, TransitionAction>();
        blueprint.plans().forEach((name, plan) -> actions.put(name, plan.kind() == Kind.NODE
                ? ctx -> run(name, plan, ctx)
                : ctx -> {
                    mark(name, plan, ctx, take(plan, ctx), plan.kind() == Kind.EMIT);
                    return CompletableFuture.completedFuture(null);
                }));
        return actions;
    }

    /** The coloured values taken and read: none, one, or several by place name. */
    private static @Nullable Object take(Plan plan, TransitionContext ctx) {
        var values = new LinkedHashMap<String, Object>();
        for (Place<?> place : plan.takes()) {
            Object value = ctx.input(place);
            if (place.tokenType() != Void.class) values.put(place.name(), value);
        }
        for (Place<?> place : plan.reads()) values.put(place.name(), ctx.read(place));
        return values.size() > 1 ? values : values.values().stream().findFirst().orElse(null);
    }

    private CompletionStage<Void> run(String transition, Plan plan, TransitionContext ctx) {
        var done = new CompletableFuture<Void>();
        Context turn = turn();
        var node = plan.node();
        turn.runNode(node, take(plan, ctx)).subscribe(
                output -> finish(done, () -> mark(transition, plan, ctx, output, false)),
                error -> {
                    if (NodeRunner.isWaitSignal(error)) {
                        var waits = new IllegalStateException("node '" + node.name()
                                + "' asked for input, but a net's node cannot wait for the user", error);
                        asked = waits;
                        fail(done, waits);
                    } else {
                        fail(done, error);
                    }
                },
                () -> finish(done, () -> mark(transition, plan, ctx, null, false)));
        return done;
    }

    private void finish(CompletableFuture<Void> done, Runnable marks) {
        try {
            marks.run();
            done.complete(null);
        } catch (Throwable e) {  // an Error too, or the run would never end
            fail(done, e);
        }
    }

    private void fail(CompletableFuture<Void> done, Throwable error) {
        synchronized (this) {
            if (failure == null) failure = error;
        }
        done.completeExceptionally(error);
    }

    /** Marks every output place: a unit place with a token, a coloured one with {@code value} as its type. */
    private void mark(String transition, Plan plan, TransitionContext ctx, @Nullable Object value, boolean emit) {
        record Mark(Place<?> place, @Nullable Object token) {}
        List<Mark> marks = new ArrayList<>();
        for (Place<?> place : plan.marks()) {
            marks.add(new Mark(place, place.tokenType() == Void.class ? null
                    : token(transition, plan, place, value, emit)));
        }
        // Only now, so a value one place refuses leaves none on another.
        for (Mark mark : marks) {
            if (mark.place().equals(AdkColours.EVENT_OUT)) answeredBy.put(((Event) mark.token()).id(), transition);
            put(ctx, mark.place(), mark.token());
        }
    }

    private Object token(String transition, Plan plan, Place<?> place, @Nullable Object value, boolean emit) {
        if (value == null) {
            throw new IllegalStateException("node '" + plan.node().name() + "' of " + transition
                    + " gave no output for place '" + place.name() + "' (" + place.tokenType().getSimpleName() + ")");
        }
        if (emit || place.tokenType() == Event.class) {
            return Values.event(value, blueprint.name(), turnTime());
        }
        if (plan.kind() != Kind.NODE) return value;
        try {
            return Values.as(place.tokenType(), value);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("node '" + plan.node().name() + "' of " + transition
                    + " gave no " + place.tokenType().getSimpleName() + " for place '" + place.name() + "': "
                    + e.getMessage(), e);
        }
    }

    private long turnTime() {
        Context turn = context;
        return turn == null ? System.currentTimeMillis() : turn.invocationContext().now().toEpochMilli();
    }

    private Context turn() {
        Context turn = context;
        if (turn == null) throw new IllegalStateException("no turn is open");
        return turn;
    }

    @SuppressWarnings("unchecked")  // token() made it the place's type
    private static <T> void put(TransitionContext ctx, Place<T> place, @Nullable Object token) {
        ctx.output(place, (T) token);
    }
}
