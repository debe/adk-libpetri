package org.libpetri.adk.net.race;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** Pattern A's three branches: stand-ins for a fast, a medium and a slow model call. */
public final class Race {

    /** Branch names in completion order; a test clears it before its turn. */
    public static final List<String> FINISHED = new CopyOnWriteArrayList<>();

    private Race() {}

    public record BranchResult(String branchId, String text) {}

    // Wide gaps: "fast wins" must hold on a loaded CI runner.
    public static BranchResult fast() throws InterruptedException {
        return branch("fast", 20);
    }

    public static BranchResult medium() throws InterruptedException {
        return branch("medium", 400);
    }

    public static BranchResult slow() throws InterruptedException {
        return branch("slow", 800);
    }

    private static BranchResult branch(String name, long delay) throws InterruptedException {
        Thread.sleep(delay);
        FINISHED.add(name);
        return new BranchResult(name, "answer from " + name);
    }
}
