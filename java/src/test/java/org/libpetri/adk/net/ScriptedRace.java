package org.libpetri.adk.net;

import org.libpetri.adk.net.race.Race;

/** The race's branches, each scripted by the test that runs it. */
public final class ScriptedRace {

    static volatile Branch fast;
    static volatile Branch medium;
    static volatile Branch slow;

    private ScriptedRace() {}

    interface Branch {
        Race.BranchResult run() throws Exception;
    }

    public static Race.BranchResult fast() throws Exception {
        return fast.run();
    }

    public static Race.BranchResult medium() throws Exception {
        return medium.run();
    }

    public static Race.BranchResult slow() throws Exception {
        return slow.run();
    }
}
