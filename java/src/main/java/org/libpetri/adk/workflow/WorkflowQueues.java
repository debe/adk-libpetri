package org.libpetri.adk.workflow;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.libpetri.analysis.InFlight;
import org.libpetri.core.Arc;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Timing;
import org.libpetri.core.Transition;

/**
 * Proof-only support abstraction for queues fed by an unbudgeted cycle.
 * For example, a route can enqueue a terminal and loop again, without the
 * terminal ever running. No finite exploration of the lengths will close.
 *
 * <p>Map a positive queue length to one and zero to zero. No test on such
 * a queue distinguishes positive lengths. A deposit leaves one, a drain
 * leaves zero, and a single dequeue can leave either. This simulates each
 * concrete step and preserves enabledness in both directions, hence also
 * quiescence. It can add traces, never remove one. In particular this is
 * not a bound on loop iterations. Split actions <em>before</em> projecting:
 * the residual is decided at consumption, the deposit at completion.
 */
final class WorkflowQueues {
    private WorkflowQueues() {}

    /** A closed independent-arrival net. The turn model already has its own split. */
    static PetriNet bounds(PetriNet closed, Set<String> environment, Set<String> queues) {
        PetriNet split = switch (InFlight.split(closed, Set.of(), environment)) {
            case InFlight.Outcome.Atomic _ -> closed;
            case InFlight.Outcome.Split s -> s.net();
            case InFlight.Outcome.Refused r -> throw new IllegalStateException(r.reason());
        };
        return project(split, queues);
    }

    static PetriNet project(PetriNet split, Set<String> queues) {
        if (queues.isEmpty() && split.transitions().stream().allMatch(t -> t.timing() instanceof Timing.Immediate)) {
            return split;
        }
        var b = PetriNet.builder(split.name());
        split.places().forEach(b::place);
        for (var t : split.transitions()) {
            var taken = dequeued(t, queues);
            if (taken.isEmpty() && t.outputPlaces().stream().noneMatch(p -> queues.contains(p.name()))) {
                // A retry delay is a lower bound. Erasing it is the same
                // untimed claim that SMT checks, now enumerable as well.
                b.transition(t.timing() instanceof Timing.Immediate ? t
                        : copy(t, t.name(), t.outputSpec(), Set.of()));
            } else {
                project(b, t, queues, taken);
            }
        }
        return b.build();
    }

    private static Set<Place<?>> dequeued(Transition t, Set<String> queues) {
        var taken = new LinkedHashSet<Place<?>>();
        for (var input : t.inputSpecs()) {
            if (!queues.contains(input.place().name())) {
                continue;
            }
            if (input instanceof Arc.In.One) {
                taken.add(input.place());
            } else if (!(input instanceof Arc.In.AtLeast a && a.minimum() == 1)) {
                throw new IllegalStateException("a queue is counted: " + input);
            }
        }
        return taken;
    }

    private static void project(PetriNet.Builder b, Transition t, Set<String> queues, Set<Place<?>> taken) {
        var outcomes = t.outputSpec() == null ? List.of(Set.<Place<?>>of()) : t.outputSpec().enumerateBranches();
        int index = 0;
        for (var outcome : outcomes) {
            var reset = new LinkedHashSet<Place<?>>();
            outcome.stream().filter(p -> queues.contains(p.name()) && !taken.contains(p)).forEach(reset::add);
            var choices = new ArrayList<Set<Place<?>>>();
            choices.add(outcome);
            for (var p : taken) {
                if (outcome.contains(p)) {
                    continue;
                }
                int size = choices.size();
                for (int i = 0; i < size; i++) {
                    var more = new LinkedHashSet<>(choices.get(i));
                    more.add(p);
                    choices.add(more);
                }
            }
            for (var branch : choices) {
                var out = branch.isEmpty() ? null : Arc.Out.and(branch.stream()
                        .sorted(java.util.Comparator.comparing(Place::name)).toArray(Place<?>[]::new));
                b.transition(copy(t, "queue:" + index + ":" + t.name(), out, reset));
                index++;
            }
        }
    }

    private static Transition copy(Transition t, String name, Arc.Out output, Set<Place<?>> reset) {
        var b = Transition.builder(name).action(t.action());
        if (!t.inputSpecs().isEmpty()) {
            b.inputs(t.inputSpecs().toArray(Arc.In[]::new));
        }
        if (output != null) {
            b.outputs(output);
        }
        t.inhibitors().forEach(b::inhibitorArc);
        t.reads().forEach(b::readArc);
        t.resets().forEach(b::resetArc);
        reset.forEach(b::reset);
        return b.build();
    }
}
