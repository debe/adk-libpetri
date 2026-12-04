package org.libpetri.adk.runner;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Transition;

/**
 * The places {@link PetriAgent} signals to end a turn, found by name.
 *
 * <p>An abort place is {@link AdkColours#TURN_ABORT} or an instance's own
 * {@code prefix/turnAbort} (an instantiated {@code LlmAgentSubnet} whose
 * {@code turnAbort} port is left unbound): each part of a net that runs turns
 * hears the abort on its own place. One place shared by two agents would go
 * to whichever takes it first, and an idle agent's {@code DropAbort} would
 * keep it from the busy one.
 *
 * <p>A failure place is {@link AdkColours#TURN_FAILED} or an instance's
 * {@code prefix/turnFailed}. It reports the failures of the transitions whose
 * names start with its prefix ({@code ""} for the net-wide place), and a
 * failure goes to the place with the longest such prefix, so an instance
 * hears only its own.
 *
 * <p>{@code PetriRunner} declares every one of them as an environment place,
 * so only {@code Place<Void>} places count.
 */
final class TurnEnds {

    private TurnEnds() {}

    /** {@code turnAbort}, or an instance's {@code prefix/turnAbort}. */
    static boolean isAbortPlace(Place<?> place) {
        var name = AdkColours.TURN_ABORT.name();
        return isSignal(place) && (place.name().equals(name) || place.name().endsWith("/" + name));
    }

    /**
     * The transition-name prefix a failure place reports for: {@code ""} for
     * {@code turnFailed}, {@code "prefix/"} for an instance's
     * {@code prefix/turnFailed}; empty for any other place.
     */
    static Optional<String> failureScope(Place<?> place) {
        var name = AdkColours.TURN_FAILED.name();
        if (!isSignal(place)) return Optional.empty();
        if (place.name().equals(name)) return Optional.of("");
        if (place.name().endsWith("/" + name)) {
            return Optional.of(place.name().substring(0, place.name().length() - name.length()));
        }
        return Optional.empty();
    }

    /** An abort place or a failure place. */
    static boolean isTurnEnd(Place<?> place) {
        return isAbortPlace(place) || failureScope(place).isPresent();
    }

    /** The abort places {@code runner} declares, in the net's order. */
    static List<Place<Void>> abortPlaces(PetriRunner runner) {
        var aborts = new ArrayList<Place<Void>>();
        for (var place : runner.net().places()) {
            if (isAbortPlace(place) && runner.declaresEnvironmentPlace(place)) aborts.add(signal(place));
        }
        return aborts;
    }

    /** The abort and failure places {@code runner} declares, in the net's order. */
    static List<Place<Void>> turnEndPlaces(PetriRunner runner) {
        var ends = new ArrayList<Place<Void>>();
        for (var place : runner.net().places()) {
            if (isTurnEnd(place) && runner.declaresEnvironmentPlace(place)) ends.add(signal(place));
        }
        return ends;
    }

    /** The failure places {@code runner} declares, in the net's order. */
    static List<Place<Void>> failurePlaces(PetriRunner runner) {
        var failures = new ArrayList<Place<Void>>();
        for (var place : runner.net().places()) {
            if (failureScope(place).isPresent() && runner.declaresEnvironmentPlace(place)) {
                failures.add(signal(place));
            }
        }
        return failures;
    }

    /**
     * The place of {@code failurePlaces} that reports {@code transition}'s
     * failure: of those whose prefix starts its name, the longest.
     */
    static Optional<Place<Void>> failurePlaceFor(List<Place<Void>> failurePlaces, String transition) {
        return failurePlaces.stream()
                .filter(p -> transition.startsWith(failureScope(p).orElseThrow()))
                .max(Comparator.comparingInt(p -> failureScope(p).orElseThrow().length()));
    }

    /**
     * The transitions whose failure the net-wide {@link AdkColours#TURN_FAILED}
     * reports: those of the composed part ({@link #parts}) that consumes it.
     * Empty when transitions of no subnet consume it, or none does: the net
     * handles its failures itself, and every failure goes to the place.
     *
     * <p>Composed beside other subnets ({@code compose(LlmAgentSubnet.DEF)}
     * flat, or both inside a subnet of their own) the net-wide place is the
     * agent's own port. It asserts that the turn's work is gone, so it
     * reports only a failure of the part that consumes it; another part's
     * failure only aborts, and the agent waits for its own work (which the
     * abort cancels) instead of being cleared under a call whose late answer
     * would reach the next turn.
     *
     * @throws IllegalArgumentException if the consumers fall into more than
     *         one part (transitions of no subnet count as one more): one place
     *         cannot route a failure to its owner, and one part could take
     *         another's {@code turnFailed} and end its turn under work still
     *         running
     */
    static Optional<Set<String>> failureOwners(PetriNet net) {
        var consumers = new ArrayList<String>();
        var partless = new TreeSet<String>();
        for (var t : net.transitions()) {
            boolean consumes = t.inputSpecs().stream()
                    .anyMatch(in -> in.place().name().equals(AdkColours.TURN_FAILED.name()));
            if (!consumes) continue;
            if (net.subnetOf(t.name()).isEmpty()) {
                partless.add(t.name());
            } else {
                consumers.add(t.name());
            }
        }
        var parts = parts(net);
        var groups = new TreeMap<String, TreeSet<String>>();
        for (var consumer : consumers) {
            groups.computeIfAbsent(parts.get(consumer), k -> new TreeSet<>()).add(consumer);
        }
        if (groups.size() + (partless.isEmpty() ? 0 : 1) > 1) {
            var named = new ArrayList<String>();
            for (var group : groups.values()) {
                named.add("[" + net.subnetOf(group.first()).orElseThrow() + ": "
                        + String.join(", ", group) + "]");
            }
            if (!partless.isEmpty()) named.add("[no subnet: " + String.join(", ", partless) + "]");
            throw new IllegalArgumentException("Net '" + net.name() + "': transitions of "
                    + named.size() + " parts consume the net-wide '"
                    + AdkColours.TURN_FAILED.name() + "': " + String.join(", ", named)
                    + ". One place cannot route a failure to the part it belongs to, so one part"
                    + " could take another's and end its turn under work still running."
                    + " Instantiate those parts (compose an instance, so each hears its own"
                    + " prefix/" + AdkColours.TURN_FAILED.name() + "), or consume '"
                    + AdkColours.TURN_FAILED.name() + "' in one part only.");
        }
        if (groups.isEmpty()) return Optional.empty();
        var owning = groups.firstKey();
        var owned = new HashSet<String>();
        parts.forEach((transition, part) -> {
            if (part.equals(owning)) owned.add(transition);
        });
        return Optional.of(Set.copyOf(owned));
    }

    /**
     * Whether {@code failed}, the failure place {@link #failurePlaceFor}
     * chose for {@code transition}, reports it: an instance's own place
     * always does; the net-wide one only for a transition of {@code owners}
     * ({@link #failureOwners}).
     */
    static boolean reports(Place<Void> failed, String transition, Optional<Set<String>> owners) {
        if (!failed.name().equals(AdkColours.TURN_FAILED.name()) || owners.isEmpty()) return true;
        return owners.get().contains(transition);
    }

    /**
     * The innermost composed part of each transition of {@code net}, as one
     * of its transition names. libpetri records only the outermost subnet a
     * node was composed from ({@link PetriNet#subnetOf}): the agent and a
     * subnet composed beside it inside an {@code Assistant} subnet are both
     * {@code Assistant}'s. Within one subnet, the parts are the transitions
     * linked through the places they share by any arc, leaving out the turn's
     * boundary ({@link AdkColours#USER_IN}, {@link AdkColours#EVENT_OUT} and
     * the turn-end places), which parts meet on without being one: a stock
     * agent's transitions all share its turn places, and a part beside it
     * meets it at most on a port. A part that shares one of the agent's own
     * places counts as the agent's.
     */
    static Map<String, String> parts(PetriNet net) {
        var parent = new HashMap<String, String>();
        for (var t : net.transitions()) parent.put(t.name(), t.name());
        record Shared(String place, Optional<String> subnet) {}
        var byPlace = new HashMap<Shared, String>();
        for (var t : net.transitions()) {
            var subnet = net.subnetOf(t.name());
            for (var place : touched(t)) {
                if (isBoundary(place)) continue;
                var first = byPlace.putIfAbsent(new Shared(place.name(), subnet), t.name());
                if (first != null) parent.put(root(parent, first), root(parent, t.name()));
            }
        }
        var parts = new HashMap<String, String>();
        for (var name : parent.keySet()) parts.put(name, root(parent, name));
        return parts;
    }

    private static String root(Map<String, String> parent, String name) {
        while (!parent.get(name).equals(name)) {
            parent.put(name, parent.get(parent.get(name)));
            name = parent.get(name);
        }
        return name;
    }

    private static Set<Place<?>> touched(Transition t) {
        var places = new HashSet<Place<?>>();
        places.addAll(t.inputPlaces());
        places.addAll(t.outputPlaces());
        places.addAll(t.readPlaces());
        for (var arc : t.inhibitors()) places.add(arc.place());
        for (var arc : t.resets()) places.add(arc.place());
        return places;
    }

    private static boolean isBoundary(Place<?> place) {
        return place.name().equals(AdkColours.USER_IN.name())
                || place.name().equals(AdkColours.EVENT_OUT.name())
                || isTurnEnd(place);
    }

    private static boolean isSignal(Place<?> place) {
        return place.tokenType() == Void.class;
    }

    @SuppressWarnings("unchecked")
    private static Place<Void> signal(Place<?> place) {
        return (Place<Void>) place;   // isSignal checked the token type
    }
}
