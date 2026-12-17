package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.core.Arc;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Transition;
import org.libpetri.smt.SmtVerificationResult;
import org.libpetri.smt.SmtVerifier;

/**
 * The turn model ({@link TurnModel}) of each probe shape
 * ({@link WorkflowTopologyProbeTest#shapes()}): forgetting epochs, the
 * client and the monitors, it is the run net arc for arc; its text is the
 * golden {@code spec/fixtures/turn-models/<shape>.txt}, which the Python
 * port derives again from the run net written there
 * ({@link #fixtureTexts()}, which {@code SpecFixturesTest} writes and
 * golden-checks with the stock subnets' fixtures); its claims are Proven
 * through the public {@link PetriWorkflow#verify(int)}, and Violated on a
 * net that lacks a mechanism, through the package-private entry.
 */
public class TurnModelTest {

    static boolean z3Available() {
        return SmtVerifier.z3Available();
    }

    private static final int K = 2;

    static Stream<Arguments> shapes() {
        return WorkflowTopologyProbeTest.shapes().entrySet().stream()
                .map(e -> Arguments.of(e.getKey(), e.getValue()));
    }

    /** A shape's run net, roles, marking and sinks. */
    private record Run(PetriNet net, TurnModel.Roles roles, Map<String, Integer> marking, List<String> sinks) {}

    private static Run run(CompiledWorkflow compiled) {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            PetriWorkflow node = PetriWorkflow.builder(compiled).orchestratorExecutor(executor).build();
            var marking = new LinkedHashMap<String, Integer>();
            compiled.initialMarking().forEach((p, tokens) -> marking.put(p.name(), tokens.size()));
            return new Run(node.net(false), node.turnRoles(), marking,
                    compiled.sinks().stream().map(Place::name).toList());
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("shapes")
    void each_copy_transition_is_its_run_transition_in_one_epoch(String shape, Supplier<CompiledWorkflow> make) {
        Run r = run(make.get());
        for (var client : TurnModel.Client.values()) {
            var m = TurnModel.of(r.net(), r.roles(), r.marking(), r.sinks(), K, client, true);
            assertWithMessage("%s, %s client", shape, client).that(projectionErrors(r.net(), r.roles(), m)).isEmpty();
        }
    }

    /**
     * The text of {@code spec/fixtures/turn-models/<shape>.txt} for each
     * probe shape: its run net, then the watched, free and bound models.
     */
    public static Map<String, String> fixtureTexts() {
        var texts = new LinkedHashMap<String, String>();
        WorkflowTopologyProbeTest.shapes().forEach((shape, make) -> {
            Run r = run(make.get());
            var text = new StringBuilder("# The turn models of the probe shape '" + shape
                    + "' (Java writes them: SpecFixturesTest, -Dspec.fixtures.write=true).\n");
            text.append(runText(r));
            for (var model : List.of("watched", "free", "bound")) {
                var m = TurnModel.of(r.net(), r.roles(), r.marking(), r.sinks(), K,
                        model.equals("bound") ? TurnModel.Client.BOUND : TurnModel.Client.FREE,
                        model.equals("watched"));
                text.append("model ").append(model).append(" k=").append(K).append('\n').append(modelText(m));
            }
            texts.put(shape, text.toString());
        });
        return texts;
    }

    /** Every turn claim, Proven through the public entry, on the shape that needs each mechanism most. */
    @Test
    @EnabledIf("z3Available")
    void every_turn_claim_is_proven_through_the_public_verify() {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var node = PetriWorkflow.builder(WorkflowTopologyProbeTest.shapes().get("joinRetried").get())
                    .orchestratorExecutor(executor).build();
            Map<String, SmtVerificationResult> results = node.verify(K);
            var claims = new ArrayList<>(TurnModel.claims().keySet());
            claims.addAll(List.of("deadlock free, aborted only for a cancelled run", "recovers from an abort",
                    "one end or abort per input"));
            assertThat(results.keySet()).containsAtLeastElementsIn(claims);
            claims.forEach(c -> assertWithMessage(c).that(results.get(c).isProven()).isTrue());
        }
    }

    /**
     * Each claim Violated through the package-private entry on a net that
     * lacks one mechanism: the claim each mechanism is there for.
     */
    @Test
    @EnabledIf("z3Available")
    void each_turn_claim_is_violated_by_a_net_that_lacks_its_mechanism() {
        var cases = new LinkedHashMap<String, String[]>();
        // claim -> {shape, transition, arc kind, place}
        cases.put("a turn starts with nothing of an earlier one",
                new String[] {"retried", WorkflowCompiler.START, "inhibitor", "wf/a/trigger"});
        cases.put("no firing takes tokens of two turns",
                new String[] {"joinRetried", WorkflowCompiler.START, "inhibitor", "wf/j/from/s"});
        cases.put("an abort ends only its own turn",
                new String[] {"retried", "Wf_EndTurnOutput_a", "inhibitor", AdkColours.TURN_ABORT.name()});
        cases.put("nothing of a running turn is dropped",
                new String[] {"retried", "Wf_a_HandBack_Aborted", "read", AdkColours.TURN_PERMIT.name()});
        cases.put("no work once the turn failed, was aborted or ended",
                new String[] {"retried", "Wf_a_Run", "read", WorkflowCompiler.TURN_ACTIVE.name()});
        cases.put("a turn ends once its work is done, by the end its outputs call for",
                new String[] {"joinRetried", "Wf_EndTurnEmpty", "read", "wf/j/missing"});
        cases.put("work waits for its prerequisites and a budget fails only when spent",
                new String[] {"loop", "Wf_Edge_b_a_Exhausted", "inhibitor", "wf/budget/b->a"});
        cases.put("the run respects its permit, output and budget bounds",
                new String[] {"retried", "Wf_a_Run", "input", "wf/a/idle"});
        cases.put("each firing consumes its prerequisites and delivers its complete outcome",
                new String[] {"retried", "Wf_EndTurnOutput_a", "input", "wf/a/terminalOutput"});
        cases.put("deadlock free, aborted only for a cancelled run",
                new String[] {"retried", "Wf_a_HandBack_Aborted", "transition", ""});
        cases.put("recovers from an abort",
                new String[] {"retried", WorkflowCompiler.ABORT_TURN, "transition", ""});
        cases.put("one end or abort per input",
                new String[] {"retried", WorkflowCompiler.ABORT_TURN, "transition", ""});
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            cases.forEach((claim, c) -> {
                var node = PetriWorkflow.builder(WorkflowTopologyProbeTest.shapes().get(c[0]).get())
                        .orchestratorExecutor(executor).build();
                PetriNet run = node.net(false);
                PetriNet mutant = c[2].equals("transition")
                        ? WorkflowTopologyProbeTest.replaced(run, c[1], t -> null)
                        : WorkflowTopologyProbeTest.replaced(run, c[1], t -> WorkflowTopologyProbeTest.without(t,
                                a -> !(a instanceof Arc arc && arc.place().name().equals(c[3])
                                        && kind(arc).equals(c[2]))));
                assertWithMessage("%s: the mutant differs from the run net", claim).that(mutant.transitions())
                        .isNotEqualTo(run.transitions());
                var results = node.turnClaims(mutant, K);
                assertWithMessage("%s without %s %s %s: %s", c[1], c[2], c[3], claim, results.get(claim))
                        .that(results.get(claim).isViolated()).isTrue();
            });
        }
    }

    private static String kind(Arc arc) {
        return switch (arc) {
            case Arc.Read<?> r -> "read";
            case Arc.Inhibitor<?> i -> "inhibitor";
            case Arc.Reset<?> r -> "reset";
            default -> "input";
        };
    }

    @Test
    @EnabledIf("z3Available")
    void both_configured_credits_can_be_spent_before_exhaustion() {
        Run r = run(WorkflowTopologyProbeTest.shapes().get("loop").get());
        var m = TurnModel.of(r.net(), r.roles(), r.marking(), r.sinks(), K, TurnModel.Client.FREE, false);
        var spent = Place.of("wf/spent/b->a", Object.class);
        var check = SmtVerifier.forNet(m.net()).assumeAtomicFiring(true)
                .initialMarking(b -> m.marking().forEach((p, n) -> b.tokens(Place.of(p, Object.class), n)));
        assertThat(check.property(org.libpetri.smt.SmtProperty.placeBound(spent, 1)).verify().isViolated()).isTrue();
        assertThat(check.property(org.libpetri.smt.SmtProperty.placeBound(spent, 2)).verify().isProven()).isTrue();
    }

    @Test
    @EnabledIf("z3Available")
    void an_unbounded_fork_can_leave_more_work_after_a_dequeue() {
        var compiled = WorkflowTopologyProbeTest.shapes().get("unboundedFork").get();
        var r = run(compiled);
        var model = TurnModel.of(r.net(), r.roles(), r.marking(), r.sinks(), K, TurnModel.Client.FREE, false);
        var projected = WorkflowQueues.project(model.net(), model.queues());
        var queued = Place.of("wf/t/trigger@0", Object.class);
        assertThat(projected.transitions().stream().filter(t -> t.inputPlaces().contains(queued)
                        && t.name().endsWith(":Wf_t_Run@0"))
                .map(t -> t.outputPlaces().contains(queued)).toList()).containsExactly(true, false);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var claims = PetriWorkflow.builder(compiled).orchestratorExecutor(executor).build().verify(K);
            assertThat(WorkflowTopologyProbeTest.outcome(claims)).isEqualTo("all proven");
        }
    }

    // -- projection ------------------------------------------------------------

    /**
     * Forgetting epochs, the client and the monitors, each copy transition
     * is its run transition, arc for arc: its inputs, reads and outputs of
     * its own epoch, each inhibitor and reset on both epochs; and each run
     * transition has one copy per epoch.
     */
    static List<String> projectionErrors(PetriNet run, TurnModel.Roles roles, TurnModel.Model m) {
        var errors = new ArrayList<String>();
        var byName = new LinkedHashMap<String, Transition>();
        run.transitions().forEach(t -> byName.put(t.name(), t));
        var covered = new LinkedHashMap<String, Set<Integer>>();
        for (Transition t : m.copy().transitions()) {
            TurnModel.Origin o = m.origins().get(t.name());
            if (o == null) {
                continue;  // the client
            }
            Transition r = byName.get(o.transition());
            covered.computeIfAbsent(r.name(), x -> new LinkedHashSet<>()).add(o.epoch());
            String own = "@" + o.epoch();
            UnaryOperator<String> scoped = p -> roles.spanning().contains(p) ? p : p + own;
            compare(errors, t.name() + " inputs", t.inputSpecs().stream().map(TurnModelTest::in).toList(),
                    r.inputSpecs().stream().map(a -> in(a) + (roles.spanning().contains(a.place().name()) ? "" : own)).toList());
            compare(errors, t.name() + " reads", t.reads().stream().map(a -> a.place().name()).toList(),
                    r.reads().stream().map(a -> scoped.apply(a.place().name())).toList());
            compare(errors, t.name() + " inhibitors", t.inhibitors().stream().map(a -> a.place().name()).toList(),
                    r.inhibitors().stream().flatMap(a -> both(roles, a.place().name())).toList());
            compare(errors, t.name() + " resets", t.resets().stream().map(a -> a.place().name()).toList(),
                    r.resets().stream().flatMap(a -> both(roles, a.place().name())).toList());
            String expected = r.outputSpec() == null ? "-" : out(r.outputSpec(), scoped);
            if (roles.ends().contains(r.name()) || r.name().equals(roles.abortTurn())) {
                String marker = roles.ends().contains(r.name()) ? "c/ended" + own : TurnModel.ACCOUNT;
                expected = "and(" + marker + "," + expected + ")";
            }
            compare(errors, t.name() + " outputs",
                    List.of(t.outputSpec() == null ? "-" : out(t.outputSpec(), UnaryOperator.identity())), List.of(expected));
        }
        byName.keySet().stream().filter(n -> !Set.of(0, 1).equals(covered.get(n)))
                .forEach(n -> errors.add("not one copy per epoch of " + n));
        return errors;
    }

    private static void compare(List<String> errors, String what, List<String> copy, List<String> run) {
        if (!copy.equals(run)) {
            errors.add(what + " " + copy + " vs " + run);
        }
    }

    private static Stream<String> both(TurnModel.Roles roles, String place) {
        return roles.spanning().contains(place) ? Stream.of(place) : Stream.of(place + "@0", place + "@1");
    }

    // -- text ------------------------------------------------------------------

    /** An output spec as text: a one-child {@code and} or {@code xor} as its child. */
    private static String out(Arc.Out o, UnaryOperator<String> scope) {
        return switch (o) {
            case Arc.Out.Place p -> scope.apply(p.place().name());
            case Arc.Out.And a -> a.children().size() == 1 ? out(a.children().getFirst(), scope)
                    : "and(" + String.join(",", a.children().stream().map(k -> out(k, scope)).toList()) + ")";
            case Arc.Out.Xor x -> x.children().size() == 1 ? out(x.children().getFirst(), scope)
                    : "xor(" + String.join(",", x.children().stream().map(k -> out(k, scope)).toList()) + ")";
            case Arc.Out.Timeout t -> "timeout(" + t.after().toMillis() + "," + out(t.child(), scope) + ")";
            case Arc.Out.ForwardInput f -> "forward(" + scope.apply(f.from().name()) + "," + scope.apply(f.to().name()) + ")";
        };
    }

    private static String in(Arc.In in) {
        return switch (in) {
            case Arc.In.One o -> "one 1 " + in.place().name();
            case Arc.In.Exactly x -> "exactly " + x.count() + " " + in.place().name();
            case Arc.In.All a -> "all 1 " + in.place().name();
            case Arc.In.AtLeast a -> "at_least " + a.minimum() + " " + in.place().name();
        };
    }

    /** {@code t}'s arcs as lines, in arc order or sorted. */
    private static List<String> arcs(Transition t, boolean sorted) {
        var lines = new ArrayList<String>();
        t.inputSpecs().forEach(i -> lines.add("in " + in(i)));
        t.reads().forEach(r -> lines.add("read " + r.place().name()));
        t.inhibitors().forEach(i -> lines.add("inhibitor " + i.place().name()));
        t.resets().forEach(r -> lines.add("reset " + r.place().name()));
        if (sorted) {
            lines.sort(null);
        }
        if (t.outputSpec() != null) {
            lines.add("out " + out(t.outputSpec(), UnaryOperator.identity()));
        }
        return lines;
    }

    private static String names(Set<String> places) {
        return places.isEmpty() ? "-" : String.join(",", places.stream().sorted().toList());
    }

    private static String runText(Run r) {
        var sb = new StringBuilder("run ").append(r.net().name()).append('\n');
        r.net().places().stream().map(Place::name).sorted().forEach(p -> sb.append("place ").append(p).append('\n'));
        for (Transition t : r.net().transitions()) {
            sb.append("transition ").append(t.name()).append('\n');
            sb.append("  priority ").append(t.priority()).append('\n');
            arcs(t, false).forEach(l -> sb.append("  ").append(l).append('\n'));
        }
        sb.append("roles\n");
        new java.util.TreeSet<>(r.roles().work()).forEach(n -> sb.append("  work ").append(n).append('\n'));
        new java.util.TreeSet<>(r.roles().ends()).forEach(n -> sb.append("  end ").append(n).append('\n'));
        new java.util.TreeSet<>(r.roles().exits()).forEach(n -> sb.append("  exit ").append(n).append('\n'));
        new java.util.TreeSet<>(r.roles().spanning()).forEach(n -> sb.append("  spanning ").append(n).append('\n'));
        new java.util.TreeSet<>(r.roles().outputs()).forEach(n -> sb.append("  output ").append(n).append('\n'));
        new TreeMap<>(r.roles().joins()).forEach((t, ps) -> ps.forEach(p ->
                sb.append("  join ").append(t).append(' ').append(p).append('\n')));
        new TreeMap<>(r.roles().exhaustion()).forEach((t, p) ->
                sb.append("  exhaustion ").append(t).append(' ').append(p).append('\n'));
        new TreeMap<>(r.roles().refunds()).forEach((t, p) ->
                sb.append("  refund ").append(t).append(' ').append(p).append('\n'));
        new java.util.TreeSet<>(r.roles().queues()).forEach(p -> sb.append("  queue ").append(p).append('\n'));
        r.roles().dispatch().forEach(p -> sb.append("  dispatch ").append(p).append('\n'));
        new TreeMap<>(r.roles().flows()).forEach((t, flow) -> {
            sb.append("  flow ").append(t).append(' ').append(names(flow.takes()));
            flow.outcomes().stream().map(TurnModelTest::names).sorted().forEach(s -> sb.append(' ').append(s));
            sb.append('\n');
        });
        sb.append("  start ").append(r.roles().start()).append('\n');
        sb.append("  abort ").append(r.roles().abortTurn()).append('\n');
        new TreeMap<>(r.marking()).forEach((p, n) -> sb.append("marking ").append(p).append(' ').append(n).append('\n'));
        r.sinks().forEach(p -> sb.append("sink ").append(p).append('\n'));
        return sb.toString();
    }

    private static String modelText(TurnModel.Model m) {
        var sb = new StringBuilder();
        new TreeMap<>(m.marking()).forEach((p, n) -> sb.append("  marking ").append(p).append(' ').append(n).append('\n'));
        new java.util.TreeSet<>(m.sinks()).forEach(p -> sb.append("  sink ").append(p).append('\n'));
        PetriNet checked = WorkflowQueues.project(m.net(), m.queues());
        checked.places().stream().map(Place::name).sorted().forEach(p -> sb.append("  place ").append(p).append('\n'));
        checked.transitions().stream().sorted(java.util.Comparator.comparing(Transition::name)).forEach(t -> {
            sb.append("  transition ").append(t.name()).append('\n');
            arcs(t, true).forEach(l -> sb.append("    ").append(l).append('\n'));
        });
        return sb.toString();
    }
}
