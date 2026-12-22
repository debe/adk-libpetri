package org.libpetri.adk.net;

import java.util.Set;
import org.libpetri.core.PetriNet;

/** The turn-by-turn net claims over several turns are proved on, for the fixture both ports check. */
public final class TurnOrders {

    private TurnOrders() {}

    public static PetriNet of(PetriNet net, Set<String> nodeTransitions) {
        return TurnOrder.of(net, nodeTransitions).net();
    }
}
