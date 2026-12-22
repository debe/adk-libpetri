package org.libpetri.adk.net;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.adk.apps.App;
import com.google.adk.events.Event;
import com.google.adk.runner.Runner;
import com.google.adk.sessions.InMemorySessionService;
import com.google.adk.sessions.Session;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIf;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.net.Blueprint.Arrivals;
import org.libpetri.adk.net.Blueprint.Claim;
import org.libpetri.adk.net.Blueprint.Options;
import org.libpetri.adk.net.race.Race;
import org.libpetri.adk.runner.PetriRunner;
import org.libpetri.adk.runner.SessionKey;
import org.libpetri.core.Arc;
import org.libpetri.core.Place;
import org.libpetri.core.Transition;
import org.libpetri.smt.SmtVerifier;

/** The race blueprint, {@code net/race/root_agent.yaml}: loaded, run under a stock {@code Runner} and proved. */
@Timeout(60)
class PetriNetRaceTest {

    private final InMemorySessionService sessions = new InMemorySessionService();
    private ExecutorService orchestrator;
    private PetriNet net;
    private Session session;

    @BeforeEach
    void start() {
        orchestrator = Executors.newVirtualThreadPerTaskExecutor();
        session = sessions.createSession("race", "u").blockingGet();
    }

    @AfterEach
    void stop() {
        if (net != null) net.close();
        orchestrator.shutdownNow();
    }

    static boolean z3Available() {
        return SmtVerifier.z3Available();
    }

    private static PetriNet.Builder race() {
        return PetriNet.builder(Race.class, "root_agent.yaml");
    }

    private void load() {
        net = race().orchestratorExecutor(orchestrator).build();
    }

    private void loadScripted() throws Exception {
        String text;
        try (var in = Race.class.getResourceAsStream("root_agent.yaml")) {
            text = new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        }
        for (String branch : List.of("fast", "medium", "slow")) {
            text = text.replace(".Race." + branch, "org.libpetri.adk.net.ScriptedRace." + branch);
        }
        net = PetriNet.builder(text, "scripted", new CodeRefs(Race.class.getPackageName(), getClass().getClassLoader()))
                .orchestratorExecutor(orchestrator).build();
    }

    private io.reactivex.rxjava3.core.Flowable<Event> turn() {
        var runner = Runner.builder().app(App.builder().name("race").rootNode(net).build())
                .sessionService(sessions).build();
        return runner.runAsync("u", session.id(),
                Content.builder().role("user").parts(Part.fromText("which branch wins?")).build());
    }

    private PetriRunner runner() {
        return net.runner(SessionKey.from(session)).orElseThrow();
    }

    private static List<Event> answers(List<Event> events) {
        return events.stream().filter(e -> e.nodeInfo().map(n -> n.path().contains("Race_Commit")).orElse(false)).toList();
    }

    @Test
    void the_fastest_branch_answers_and_the_losers_drain_inside_the_turn() {
        load();
        Race.FINISHED.clear();
        var events = turn().toList().blockingGet();

        var answers = answers(events);
        assertThat(answers).hasSize(1);
        assertThat(answers.getFirst().nodeInfo().orElseThrow().path()).isEqualTo("race_agent@1/Race_CommitA@1");
        assertThat(answers.getFirst().content().orElseThrow().text()).isEqualTo("answer from fast");
        assertThat(answers.getFirst().output().orElseThrow())
                .isEqualTo(Map.of("branchId", "fast", "text", "answer from fast"));
        // The answer leaves before the losers are done, and the turn lasts until they are.
        assertThat(events.indexOf(answers.getFirst())).isLessThan(events.size() - 1);
        assertThat(Race.FINISHED).containsExactly("fast", "medium", "slow").inOrder();
        var marking = runner().snapshot().marking();
        assertThat(marking.get("raceWon")).hasSize(1);
        assertThat(marking.get("raceDiscarded")).hasSize(2);
        assertThat(marking.getOrDefault("racePermit", List.of())).isEmpty();
    }

    @Test
    void a_second_turn_races_again_on_the_same_net() {
        load();
        assertThat(answers(turn().toList().blockingGet())).hasSize(1);
        var first = runner();
        assertThat(answers(turn().toList().blockingGet())).hasSize(1);
        assertThat(runner()).isSameInstanceAs(first);
        assertThat(runner().snapshot().marking().get("raceDiscarded")).hasSize(2);
    }

    @Test
    void a_branch_that_fails_before_the_answer_fails_the_turn_with_its_error() throws Exception {
        loadScripted();
        var never = new CountDownLatch(1);
        ScriptedRace.fast = () -> {
            throw new IllegalArgumentException("no model");
        };
        ScriptedRace.medium = ScriptedRace.slow = () -> {
            never.await();
            return null;
        };
        var failed = assertThrows(Exception.class, () -> turn().toList().blockingGet());
        assertThat(causes(failed)).contains("no model");

        answerAtOnce();
        assertThat(answers(turn().toList().blockingGet())).hasSize(1);
    }

    @Test
    void a_loser_that_fails_after_the_answer_does_not_fail_the_turn() throws Exception {
        loadScripted();
        var answered = new CountDownLatch(1);
        ScriptedRace.fast = () -> new Race.BranchResult("fast", "answer from fast");
        ScriptedRace.medium = () -> {
            answered.await();
            throw new IllegalArgumentException("too late");
        };
        var drained = new CountDownLatch(1);
        ScriptedRace.slow = () -> {
            answered.await();
            Thread.sleep(300);
            drained.countDown();
            return new Race.BranchResult("slow", "answer from slow");
        };
        var events = turn().doOnNext(e -> {
            if (!answers(List.of(e)).isEmpty()) answered.countDown();
        }).toList().blockingGet();
        assertThat(answers(events)).hasSize(1);
        assertWithMessage("the other loser ran to its end inside the turn").that(drained.getCount()).isEqualTo(0);

        answerAtOnce();
        assertThat(answers(turn().toList().blockingGet())).hasSize(1);
    }

    @Test
    void a_disposed_turn_cancels_its_runs_and_the_next_turn_starts_on_a_new_net() throws Exception {
        loadScripted();
        var started = new CountDownLatch(3);
        var cancelled = new CountDownLatch(3);
        ScriptedRace.fast = ScriptedRace.medium = ScriptedRace.slow = () -> {
            started.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                cancelled.countDown();
                throw e;
            }
            return null;
        };
        var turn = turn().subscribe();
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
        var first = runner();
        turn.dispose();
        assertThat(cancelled.await(10, TimeUnit.SECONDS)).isTrue();

        answerAtOnce();
        assertThat(answers(turn().toList().blockingGet())).hasSize(1);
        assertThat(runner()).isNotSameInstanceAs(first);
    }

    @Test
    void a_node_without_an_output_fails_naming_the_place() throws Exception {
        loadScripted();
        answerAtOnce();
        ScriptedRace.fast = ScriptedRace.medium = ScriptedRace.slow = () -> null;
        var failed = assertThrows(Exception.class, () -> turn().toList().blockingGet());
        assertThat(causes(failed)).contains("gave no output for place");
    }

    private static void answerAtOnce() {
        ScriptedRace.fast = ScriptedRace.medium = ScriptedRace.slow =
                () -> new Race.BranchResult("b", "an answer");
    }

    private static String causes(Throwable error) {
        var all = new StringBuilder();
        for (Throwable e = error; e != null; e = e.getCause()) all.append(e).append('\n');
        return all.toString();
    }

    // ---- proofs

    @Test
    @EnabledIf("z3Available")
    void every_claim_is_proven() {
        load();
        var proofs = net.verify();
        assertThat(proofs.stream().map(NetProof::label).toList()).containsExactly(
                "one commit per turn: place_bound(RACE_WON, 1)",
                "one egress event per turn: place_bound(EVENT_OUT, 1)",
                "deadlock_free",
                "the next turn answers too: deadlock_free",
                "permit never stacks: place_bound(RACE_PERMIT, 1)").inOrder();
        for (var proof : proofs) {
            assertWithMessage(proof.label() + "\n" + proof.result().report()).that(proof.proven()).isTrue();
        }
        assertThat(proofs.getFirst().scope()).isEqualTo("userIn seeded with 1");
        assertThat(proofs.getLast().scope())
                .isEqualTo("userIn: exactly 2 arrivals; every firing read as one step");
    }

    /**
     * No arc of the net is without a claim: with any one of them gone, or any
     * transition, a verdict changes. The file's claims cover most; the rest are the
     * {@link #probes}. Priorities have none: a commit takes the permit a
     * discard waits to be gone, so the two are never enabled together.
     */
    @Test
    @EnabledIf("z3Available")
    void every_arc_changes_a_verdict_when_it_is_removed() {
        load();
        var file = net.blueprint();
        var probed = new Blueprint(file.name(), file.description(), file.structure(), file.plans(),
                Stream.concat(file.claims().stream(), probes().stream()).toList());
        var whole = verdicts(probed, net.net());
        assertThat(whole.values()).doesNotContain("unknown");
        var unnoticed = new ArrayList<String>();
        for (Transition t : net.net().transitions()) {
            changes(t).forEach((what, changed) -> {
                var mutant = org.libpetri.core.PetriNet.builder("mutant");
                net.net().transitions().stream().filter(o -> o != t).forEach(mutant::transition);
                if (changed != null) mutant.transition(changed);
                var verdicts = verdicts(probed, mutant.build());
                assertWithMessage(t.name() + " without " + what).that(verdicts.values()).doesNotContain("unknown");
                if (verdicts.equals(whole)) unnoticed.add(t.name() + " without " + what);
            });
        }
        assertThat(unnoticed).isEmpty();
    }

    /** What the race is for, beyond the claims in its file. */
    private List<Claim> probes() {
        var twice = new Options(Map.of(), Map.of(AdkColours.USER_IN, new Arrivals(2, 2)), null, null, true, true);
        var probes = new ArrayList<Claim>();
        probes.add(new Claim.PlaceBound("a turn starts with nothing discarded", twice, place("raceDiscarded"), 2));
        for (String branch : List.of("A", "B", "C")) {
            var trigger = place("trigger" + branch);
            var done = place("branch" + branch + "Done");
            probes.add(new Claim.PlaceBound(branch + " starts once a turn", twice, trigger, 1));
            probes.add(new Claim.PlaceBound(branch + "'s result is this turn's", twice, done, 1));
            probes.add(new Claim.PlaceBound(branch + " never runs (violated)", from(AdkColours.USER_IN), done, 0));
            probes.add(new Claim.PlaceBound(branch + " does not start once the race is won",
                    from(place("raceWon"), trigger), done, 0));
            probes.add(new Claim.PlaceBound(branch + " is not discarded while the race is open",
                    from(place("racePermit"), done), place("raceDiscarded"), 0));
            probes.add(new Claim.PlaceBound(branch + " never wins (violated)",
                    from(place("racePermit"), done), place("raceWon"), 0));
            var kept = from(place("raceWon"), done);
            probes.add(new Claim.DeadlockFree("a losing " + branch + " is kept as discarded",
                    new Options(kept.initialMarking(), Map.of(), List.of(place("raceDiscarded")),
                            Map.of(place("raceDiscarded"), List.of(place("raceWon"))), null, null)));
        }
        return probes;
    }

    /** One token on each of {@code places}, and nothing from outside. */
    private static Options from(Place<?>... places) {
        return new Options(Stream.of(places).collect(Collectors.toMap(p -> p, p -> 1)), Map.of(), null, null, null, null);
    }

    private Place<?> place(String name) {
        return net.net().places().stream().filter(p -> p.name().equals(name)).findFirst().orElseThrow();
    }

    private static Map<String, String> verdicts(Blueprint blueprint, org.libpetri.core.PetriNet net) {
        return Proofs.verify(blueprint, net).stream().collect(Collectors.toMap(NetProof::label,
                p -> p.proven() ? "proven" : p.violated() ? "violated" : "unknown"));
    }

    /** {@code t} with each one of its arcs removed, by name; null for {@code t} itself removed. */
    private static Map<String, Transition> changes(Transition t) {
        var changes = new LinkedHashMap<String, Transition>();
        changes.put("itself", null);
        for (Place<?> p : t.inputSpecs().size() < 2 ? List.<Place<?>>of() : t.inputSpecs().stream().map(Arc.In::place).toList()) {
            changes.put("input " + p.name(), without(t, "in", p));
        }
        for (Arc.Read a : t.reads()) changes.put("read " + a.place().name(), without(t, "read", a.place()));
        for (Arc.Inhibitor a : t.inhibitors()) changes.put("inhibitor " + a.place().name(), without(t, "inhibit", a.place()));
        for (Arc.Reset a : t.resets()) changes.put("reset " + a.place().name(), without(t, "reset", a.place()));
        for (Place<?> p : t.outputPlaces()) changes.put("output " + p.name(), without(t, "out", p));
        return changes;
    }

    private static Transition without(Transition t, String kind, Place<?> gone) {
        java.util.function.BiFunction<String, Stream<? extends Place<?>>, Place<?>[]> keep = (k, places) ->
                places.filter(p -> !(k.equals(kind) && p.equals(gone))).toArray(Place<?>[]::new);
        var changed = Transition.builder(t.name())
                .inputs(Stream.of(keep.apply("in", t.inputSpecs().stream().map(Arc.In::place)))
                        .map(Arc.In::one).toArray(Arc.In[]::new))
                .reads(keep.apply("read", t.reads().stream().map(Arc.Read::place)))
                .inhibitors(keep.apply("inhibit", t.inhibitors().stream().map(Arc.Inhibitor::place)))
                .resets(keep.apply("reset", t.resets().stream().map(Arc.Reset::place)))
                .priority(t.priority());
        // Every output here is a place or an and of places.
        Place<?>[] out = keep.apply("out", t.outputPlaces().stream());
        if (out.length == 1) changed.outputs(Arc.Out.place(out[0]));
        if (out.length > 1) changed.outputs(Arc.Out.and(out));
        return changed.build();
    }
}
