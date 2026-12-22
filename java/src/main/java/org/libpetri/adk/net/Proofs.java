package org.libpetri.adk.net;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.net.Blueprint.Arrivals;
import org.libpetri.adk.net.Blueprint.Claim;
import org.libpetri.adk.net.Blueprint.Kind;
import org.libpetri.adk.net.Blueprint.Options;
import org.libpetri.analysis.EnvironmentAnalysisMode;
import org.libpetri.core.EnvironmentPlace;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Transition;
import org.libpetri.core.TransitionAction;
import org.libpetri.smt.SmtProperty;
import org.libpetri.smt.SmtVerifier;

/**
 * {@code prove:}: each claim is one libpetri {@code verify()} call on the net's
 * structure. Where a claim does not say how its input comes, the inputs come
 * turn by turn: two turns for {@code deadlock_free}, the first for a bound, as
 * in Python.
 */
final class Proofs {

    /** Verification runs no action, but libpetri refuses a transition with outputs and none bound. */
    private static final TransitionAction NONE =
            ctx -> CompletableFuture.failedFuture(new AssertionError("verification runs no action"));

    private Proofs() {}

    /** The claims of {@code blueprint}, checked on {@code net}: its own structure, or a test's change of it. */
    static List<NetProof> verify(Blueprint blueprint, PetriNet net) {
        return blueprint.claims().stream().map(claim -> verify(blueprint, net, claim)).toList();
    }

    private static NetProof verify(Blueprint blueprint, PetriNet net, Claim claim) {
        Options options = claim.options();
        boolean deadlock = claim instanceof Claim.DeadlockFree;
        var marking = new LinkedHashMap<Place<?>, Integer>();
        if (options.initialMarking() != null) marking.putAll(options.initialMarking());
        int turns = marking.containsKey(AdkColours.USER_IN) || options.environment() != null ? 0 : deadlock ? 2 : 1;
        // Where a turn leaves its token, unless the file says otherwise.
        List<Place<?>> sinks = options.sinks() != null ? options.sinks() : List.of(AdkColours.EVENT_OUT);
        var sinksWhen = new LinkedHashMap<Place<?>, List<Place<?>>>();
        if (options.sinksWhen() != null) sinksWhen.putAll(options.sinksWhen());
        PetriNet checked = net;
        if (turns > 0) marking.put(AdkColours.USER_IN, 1);
        if (turns > 1) {
            var order = TurnOrder.of(net, blueprint.plans().entrySet().stream()
                    .filter(plan -> plan.getValue().kind() == Kind.NODE).map(Map.Entry::getKey).collect(Collectors.toSet()));
            checked = order.net();
            marking.put(order.remaining(), turns - 1);
            order.quiet().forEach(place -> marking.put(place, 1));
            marking.put(order.waiting(), 1);
            // turn:remaining and turn:waiting are no sinks: a turn is missing its input or its answer.
            sinks = Stream.concat(sinks.stream().map(order::atRest), order.quiet().stream()).toList();
            var atRest = new LinkedHashMap<Place<?>, List<Place<?>>>();
            sinksWhen.forEach((when, then) ->
                    atRest.put(order.atRest(when), then.stream().<Place<?>>map(order::atRest).toList()));
            sinksWhen = atRest;
        }
        var verifier = SmtVerifier.forNet(checked.bindActions(checked.transitions().stream()
                .collect(Collectors.toMap(Transition::name, t -> NONE))));
        verifier.initialMarking(b -> marking.forEach(b::tokens));
        if (options.environment() != null) {
            // Only userIn takes arrivals, so there is one mode.
            options.environment().forEach((place, n) -> verifier
                    .environmentPlaces(EnvironmentPlace.of(place))
                    .environmentMode(EnvironmentAnalysisMode.arrivals(n.min(), n.max())));
        }
        if (options.atomicFiring() != null) verifier.assumeAtomicFiring(options.atomicFiring());
        verifier.property(switch (claim) {
            case Claim.PlaceBound(var label, var o, var place, int bound) -> SmtProperty.placeBound(place, bound);
            case Claim.DeadlockFree d -> SmtProperty.deadlockFree();
        });
        if (deadlock) {
            verifier.sinkPlaces(sinks.toArray(Place<?>[]::new));
            sinksWhen.forEach((when, then) -> verifier.sinkPlacesWhen(when, then.toArray(Place<?>[]::new)));
        }
        return new NetProof(claim.label(), scope(options, turns), verifier.verify());
    }

    private static String scope(Options options, int turns) {
        var parts = new ArrayList<String>();
        if (turns == 1) parts.add("the first turn only");
        if (turns > 1) parts.add("the first " + turns + " turns, each input after the previous answer");
        if (options.initialMarking() != null) {
            options.initialMarking().forEach((place, n) -> parts.add(place.name() + " seeded with " + n));
        }
        if (options.environment() != null) {
            options.environment().forEach((place, n) -> parts.add(place.name() + ": " + arrivals(n)));
        }
        if (Boolean.TRUE.equals(options.atomicFiring())) parts.add("every firing read as one step");
        return String.join("; ", parts);
    }

    private static String arrivals(Arrivals n) {
        return n.min() == n.max() ? "exactly " + n.max() + " arrivals" : n.min() + " to " + n.max() + " arrivals";
    }
}
