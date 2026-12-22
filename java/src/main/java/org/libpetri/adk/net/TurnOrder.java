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
 * <p>A turn starts with {@code turn:waiting}. {@code turn:answer} takes one
 * token off {@code eventOut} for it and marks {@code turn:answered};
 * {@code turn:drop:answer} takes any other the turn puts there, which the
 * runtime does not send. A turn without an answer of its own keeps
 * {@code turn:waiting}, so no other turn's answer can stand in for it. No
 * transition of a blueprint may test {@code eventOut}, so taking its tokens
 * changes nothing the net does.
 *
 * <p>{@code turn:next} takes {@code turn:answered} and puts the next input on
 * {@code userIn}, as often as {@code turn:remaining} has tokens. It waits until no node run is in flight,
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
 * @param waiting   holds a token while a turn has no answer: starts with one, never at rest
 * @param answered  holds the last turn's answer at rest, where the net itself has {@code eventOut}
 * @param quiet     start with a token each, and are at rest with it
 */
record TurnOrder(PetriNet net, Place<Void> remaining, Place<Void> waiting, Place<Void> answered,
        List<Place<?>> quiet) {

    static final String NEXT = "turn:next";

    /** {@code place} as the model has it at rest: an answer is on {@link #answered}. */
    Place<?> atRest(Place<?> place) {
        return place.equals(AdkColours.EVENT_OUT) ? answered : place;
    }

    static TurnOrder of(PetriNet net, Set<String> nodes) {
        Set<String> used = Stream.concat(net.places().stream().map(Place::name),
                net.transitions().stream().map(Transition::name)).collect(Collectors.toSet());
        Place<Void> remaining = unit(used, "turn:remaining");
        Place<Void> waiting = unit(used, "turn:waiting");
        Place<Void> answered = unit(used, "turn:answered");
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
        ordered.transition(Transition.builder(unused(used, "turn:answer"))
                .inputs(Arc.In.one(waiting), Arc.In.one(AdkColours.EVENT_OUT))
                .outputs(Arc.Out.place(answered))
                .build());
        ordered.transition(Transition.builder(unused(used, "turn:drop:answer"))
                .inputs(Arc.In.one(AdkColours.EVENT_OUT))
                .reads(answered)
                .build());
        ordered.transition(Transition.builder(unused(used, NEXT))
                .inputs(Arc.In.one(remaining), Arc.In.one(answered))
                .outputs(Arc.Out.and(AdkColours.USER_IN, waiting))
                .reads(quiets.toArray(Place<?>[]::new))
                .inhibitors(running.toArray(Place<?>[]::new))
                .build());
        return new TurnOrder(ordered.build(), remaining, waiting, answered, List.copyOf(quiets));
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
