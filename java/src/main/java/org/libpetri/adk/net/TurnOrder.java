package org.libpetri.adk.net;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.core.Arc;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Transition;

/**
 * A blueprint's net with a client that sends its next input only after the
 * turn's answer, as a session does: the net a claim over several turns is
 * proved on. The Java counterpart of Python's {@code turn_spec}.
 *
 * <p>{@code turn:next} moves the answer from {@code eventOut} to
 * {@code turn:answered} and puts the next input on {@code userIn}, as often as
 * {@code turn:remaining} has tokens. It waits until no node run is in flight,
 * since a turn lasts that long. To see the runs, each node transition {@code T}
 * is split: {@code T} takes its inputs and marks {@code inflight:T:run};
 * {@code complete:T:run} puts its output down. The names have the shape of
 * libpetri's own completion step (VER-004), so the verifier does not split them
 * again. {@code T} itself it does split, so {@code T} holds its own
 * {@code turn:quiet:T} token meanwhile, which {@code turn:next} reads.
 *
 * <p>{@code turn:next} does not wait for a transition that runs no node, so
 * the model may start a turn while such a one is still enabled, which the
 * runtime does not. A claim proven here holds at run time; a violation may be
 * one no run has.
 *
 * @param net       the net to verify
 * @param remaining holds the inputs still to send
 * @param rest      where the model's own tokens are at rest once the last turn has its answer
 * @param quiet     the places that start with a token
 */
record TurnOrder(PetriNet net, Place<Void> remaining, List<Place<?>> rest, List<Place<?>> quiet) {

    static final String NEXT = "turn:next";

    static TurnOrder of(PetriNet net, Set<String> nodes) {
        Set<String> used = Stream.concat(net.places().stream().map(Place::name),
                net.transitions().stream().map(Transition::name)).collect(Collectors.toSet());
        Place<Void> remaining = unit(used, "turn:remaining");
        Place<?> answered = Place.of(unused(used, "turn:answered"), AdkColours.EVENT_OUT.tokenType());
        var running = new ArrayList<Place<?>>();
        var quiets = new ArrayList<Place<?>>();
        var ordered = PetriNet.builder(net.name());
        for (Transition t : net.transitions()) {
            if (!nodes.contains(t.name())) {
                ordered.transition(t);
                continue;
            }
            Place<Void> run = unit(used, "inflight:" + t.name() + ":run");
            Place<Void> quiet = unit(used, "turn:quiet:" + t.name());
            running.add(run);
            quiets.add(quiet);
            ordered.transition(Transition.builder(t.name())
                    .inputs(Stream.concat(t.inputSpecs().stream(), Stream.of(Arc.In.one(quiet))).toArray(Arc.In[]::new))
                    .outputs(Arc.Out.and(run, quiet))
                    .reads(t.reads().stream().map(Arc.Read::place).toArray(Place<?>[]::new))
                    .inhibitors(t.inhibitors().stream().map(Arc.Inhibitor::place).toArray(Place<?>[]::new))
                    .resets(t.resets().stream().map(Arc.Reset::place).toArray(Place<?>[]::new))
                    .priority(t.priority())
                    .build());
            var complete = Transition.builder(unused(used, "complete:" + t.name() + ":run")).inputs(Arc.In.one(run));
            if (t.outputSpec() != null) complete.outputs(t.outputSpec());
            ordered.transition(complete.build());
        }
        ordered.transition(Transition.builder(unused(used, NEXT))
                .inputs(Arc.In.one(remaining), Arc.In.one(AdkColours.EVENT_OUT))
                .outputs(Arc.Out.and(AdkColours.USER_IN, answered))
                .reads(quiets.toArray(Place<?>[]::new))
                .inhibitors(running.toArray(Place<?>[]::new))
                .build());
        return new TurnOrder(ordered.build(), remaining,
                Stream.<Place<?>>concat(Stream.of(answered), quiets.stream()).toList(), List.copyOf(quiets));
    }

    private static Place<Void> unit(Set<String> used, String name) {
        return Place.of(unused(used, name), Void.class);
    }

    private static String unused(Set<String> used, String name) {
        if (!used.add(name)) {
            throw new BlueprintException("prove", "the turn-by-turn model would add '" + name
                    + "', which the net already has", "rename it in the blueprint");
        }
        return name;
    }
}
