package org.libpetri.adk.net;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.core.Arc;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Transition;

/** What the race's fixture ({@code spec/fixtures/blueprints}) does not show of the turn-by-turn net. */
class TurnOrderTest {

    private static final Place<Void> READ = Place.of("read", Void.class);
    private static final Place<Void> HELD = Place.of("held", Void.class);
    private static final Place<Void> WIPED = Place.of("wiped", Void.class);

    private static PetriNet net(Place<?>... more) {
        var net = PetriNet.builder("n").transition(Transition.builder("Node")
                .inputs(Arc.In.one(AdkColours.USER_IN)).reads(READ).inhibitors(HELD).resets(WIPED)
                .outputs(Arc.Out.place(AdkColours.EVENT_OUT)).priority(3).build());
        for (Place<?> place : more) net.place(place);
        return net.build();
    }

    @Test
    void a_split_node_transition_keeps_every_arc_at_its_start() {
        var start = TurnOrder.of(net(), Set.of("Node")).net().transitions().stream()
                .filter(t -> t.name().equals("Node")).findFirst().orElseThrow();
        assertThat(start.reads().stream().map(Arc.Read::place).toList()).isEqualTo(List.of(READ));
        assertThat(start.inhibitors().stream().map(Arc.Inhibitor::place).toList()).isEqualTo(List.of(HELD));
        assertThat(start.resets().stream().map(Arc.Reset::place).toList()).isEqualTo(List.of(WIPED));
        assertThat(start.priority()).isEqualTo(3);
        assertThat(start.outputPlaces().stream().map(Place::name).toList())
                .containsExactly("inflight:Node:run", "turn:quiet:Node");
    }

    @Test
    void a_name_the_net_already_has_is_refused() {
        var refused = assertThrows(BlueprintException.class,
                () -> TurnOrder.of(net(Place.of("turn:answered", Void.class)), Set.of("Node")));
        assertThat(refused).hasMessageThat().contains("would add 'turn:answered'");
    }
}
