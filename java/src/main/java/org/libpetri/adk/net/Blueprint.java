package org.libpetri.adk.net;

import com.google.adk.workflow.FunctionNode;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;

/**
 * A parsed blueprint file.
 *
 * @param structure the net, without actions
 * @param plans     what each transition does, by name
 */
record Blueprint(String name, String description, PetriNet structure, Map<String, Plan> plans, List<Claim> claims) {

    enum Kind {
        /** Put the one coloured value taken on every coloured output place. */
        MOVE,
        /** As {@link #MOVE}, with the value made an {@code Event} first. */
        EMIT,
        /** Run the node on the values taken and read, and put its output on every coloured output place. */
        NODE
    }

    /**
     * What a transition's action does; unit output places are always marked.
     *
     * @param reads the coloured places it reads, part of a node's input
     */
    record Plan(Kind kind, List<Place<?>> takes, List<Place<?>> reads, List<Place<?>> marks,
                @Nullable FunctionNode<?, ?> node) {}

    /** Arrivals of each environment place, at least {@code min} and at most {@code max}. */
    record Arrivals(int min, int max) {}

    /**
     * How a claim is checked; null where the file says nothing. With neither
     * {@code userIn} seeded nor an environment, the inputs come turn by turn
     * ({@link TurnOrder}).
     */
    record Options(@Nullable Map<Place<?>, Integer> initialMarking, @Nullable Map<Place<?>, Arrivals> environment,
                   @Nullable List<Place<?>> sinks, @Nullable Map<Place<?>, List<Place<?>>> sinksWhen,
                   @Nullable Boolean atomicFiring, @Nullable Boolean atomicNodes) {

        /** These options, falling back to {@code base} key by key. */
        Options over(Options base) {
            return new Options(or(initialMarking, base.initialMarking), or(environment, base.environment),
                    or(sinks, base.sinks), or(sinksWhen, base.sinksWhen), or(atomicFiring, base.atomicFiring),
                    or(atomicNodes, base.atomicNodes));
        }

        private static <T> @Nullable T or(@Nullable T mine, @Nullable T theirs) {
            return mine != null ? mine : theirs;
        }
    }

    /** One claim, with the options it is checked under. */
    sealed interface Claim {
        String label();

        Options options();

        record DeadlockFree(String label, Options options) implements Claim {}

        record PlaceBound(String label, Options options, Place<?> place, int bound) implements Claim {}
    }
}
