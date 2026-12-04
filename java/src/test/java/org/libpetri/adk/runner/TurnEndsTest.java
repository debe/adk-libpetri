package org.libpetri.adk.runner;

import static com.google.common.truth.Truth.assertThat;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.subnet.LlmAgentSubnet;
import org.libpetri.adk.subnet.StreamingLlmAgentSubnet;
import org.libpetri.core.Arc;
import org.libpetri.core.Interface;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.SubnetDef;
import org.libpetri.core.Transition;

/** The turn-end places {@code PetriAgent} signals, found by name. */
class TurnEndsTest {

    private static Place<Void> signal(String name) {
        return Place.of(name, Void.class);
    }

    @Test
    void abort_places_are_the_net_wide_one_and_each_instance_s_own() {
        assertThat(TurnEnds.isAbortPlace(AdkColours.TURN_ABORT)).isTrue();
        assertThat(TurnEnds.isAbortPlace(signal("billing/turnAbort"))).isTrue();
        assertThat(TurnEnds.isAbortPlace(signal("outer/inner/turnAbort"))).isTrue();
        assertThat(TurnEnds.isAbortPlace(signal("billingturnAbort"))).isFalse();
        assertThat(TurnEnds.isAbortPlace(Place.of("billing/turnAbort", String.class))).isFalse();
    }

    @Test
    void a_failure_goes_to_the_failure_place_with_the_longest_prefix_of_its_transition() {
        assertThat(TurnEnds.failureScope(AdkColours.TURN_FAILED)).isEqualTo(Optional.of(""));
        assertThat(TurnEnds.failureScope(signal("billing/turnFailed"))).isEqualTo(Optional.of("billing/"));
        assertThat(TurnEnds.failureScope(signal("turnAbort"))).isEqualTo(Optional.empty());

        var places = List.of(AdkColours.TURN_FAILED, signal("a/turnFailed"), signal("a/b/turnFailed"));
        assertThat(TurnEnds.failurePlaceFor(places, "a/b/LlmStep_OnModelError"))
                .isEqualTo(Optional.of(signal("a/b/turnFailed")));
        assertThat(TurnEnds.failurePlaceFor(places, "a/LlmAgent_BuildPrompt"))
                .isEqualTo(Optional.of(signal("a/turnFailed")));
        assertThat(TurnEnds.failurePlaceFor(places, "Host_Route"))
                .isEqualTo(Optional.of(AdkColours.TURN_FAILED));
        assertThat(TurnEnds.failurePlaceFor(List.of(signal("a/turnFailed")), "Host_Route"))
                .isEqualTo(Optional.empty());
    }

    /**
     * Every transition of a stock agent is one part, so a failure of any of
     * them (its model call, a tool round, its turn shell) is the agent's own,
     * and the net-wide {@code turnFailed} reports it.
     */
    @Test
    void a_stock_agent_is_one_part() {
        for (var def : List.of(LlmAgentSubnet.DEF, StreamingLlmAgentSubnet.DEF)) {
            var net = PetriNet.builder("app").compose(def).build();
            assertThat(new HashSet<>(TurnEnds.parts(net).values())).hasSize(1);
            assertThat(TurnEnds.failureOwners(net).orElseThrow())
                    .containsExactlyElementsIn(TurnEnds.parts(net).keySet());
        }
    }

    /**
     * A part composed beside the agent is not the agent's, whether the two
     * are composed flat or inside a subnet of their own (where libpetri
     * records the outer subnet for both).
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_part_beside_the_agent_is_not_the_agent_s(boolean nested) {
        Place<String> sideIn = Place.of("sideIn", String.class);
        var side = SubnetDef.builder("Side")
                .place(sideIn)
                .transition(Transition.builder("Side_Explode")
                        .inputs(Arc.In.one(sideIn))
                        .outputs(Arc.Out.place(AdkColours.USER_IN))
                        .build())
                .inputPort("sideIn", sideIn)
                .outputPort("userIn", AdkColours.USER_IN)
                .build();
        var net = PetriNet.builder("app").compose(LlmAgentSubnet.DEF).compose(side).build();
        if (nested) {
            var ports = Interface.builder();
            for (var port : LlmAgentSubnet.DEF.iface().ports()) ports.port(port);
            ports.inputPort("sideIn", sideIn);
            net = PetriNet.builder("app").compose(SubnetDef.fromNet(net, ports.build())).build();
        }
        var owners = TurnEnds.failureOwners(net);
        assertThat(owners.orElseThrow()).doesNotContain("Side_Explode");
        assertThat(owners.orElseThrow()).contains("LlmStep_LlmCall");
        assertThat(TurnEnds.reports(AdkColours.TURN_FAILED, "Side_Explode", owners)).isFalse();
        assertThat(TurnEnds.reports(AdkColours.TURN_FAILED, "LlmStep_LlmCall", owners)).isTrue();
    }

    /** Two parts consuming the net-wide {@code turnFailed} are refused, naming both. */
    @Test
    void two_parts_consuming_turn_failed_are_refused() {
        var other = SubnetDef.builder("Other")
                .place(AdkColours.TURN_FAILED)
                .transition(Transition.builder("Other_Handle")
                        .inputs(Arc.In.one(AdkColours.TURN_FAILED))
                        .build())
                .inputPort("turnFailed", AdkColours.TURN_FAILED)
                .build();
        var net = PetriNet.builder("app").compose(LlmAgentSubnet.DEF).compose(other).build();
        var refused = org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class, () -> TurnEnds.failureOwners(net));
        assertThat(refused).hasMessageThat().contains("[Other: Other_Handle]");
        assertThat(refused).hasMessageThat().contains("[LlmAgent: ");
    }
}
