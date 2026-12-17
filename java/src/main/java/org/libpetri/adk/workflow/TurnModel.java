package org.libpetri.adk.workflow;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.analysis.InFlight;
import org.libpetri.core.Arc;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Transition;
import org.libpetri.core.TransitionAction;
import org.libpetri.smt.SmtProperty;
import org.libpetri.smt.SmtVerificationResult;
import org.libpetri.smt.SmtVerifier;
import org.libpetri.smt.StateSpaceCache;

/**
 * The turn model of a compiled workflow's run net, the net its turn claims
 * are proved on (ADR 0014, the Python port's {@code turn_model}).
 *
 * <p>A run net marks no turn: a token of an aborted turn and one of the turn
 * after it look the same. The turn model tells them apart. It copies every
 * turn-scoped place once per epoch ({@code p@0}, {@code p@1}) and keeps the
 * places that span turns ({@link Roles#spanning}) single; it copies every
 * transition once per epoch, each copy taking, reading and putting down
 * only tokens of its own epoch, while an inhibitor or reset on a
 * turn-scoped place tests both epochs. Two epochs are enough: a turn can
 * leave tokens only to the one after it, which a third input would find
 * gone.
 *
 * <p>A client sends the inputs, as {@code NetNodeBase} does: an input of
 * epoch {@code e} only once the turn before it has answered or its abort
 * was taken, and an abort only after its own input. With
 * {@link Client#FREE} it may abort any turn it sent; with
 * {@link Client#BOUND} only one with a cancelled run and no failure, which
 * is the only way a run of the run net ends cancelled without an abort or
 * a failure the verifier cannot otherwise rule out. The copy is untimed and
 * priority-free, which is what the verifier reads of the run net anyway
 * (VER-004, {@code PrioritySemantics.NONE}); libpetri's in-flight split
 * ({@link InFlight#split}) then splits every firing another transition
 * tests, so a firing in flight is a state of its own.
 *
 * <p>Watched, the model adds monitors: transitions that mark an
 * {@code obs/*} place when the run net does something a turn must not, so
 * each claim is that its place stays empty. Every monitor is inhibited by
 * every {@code obs/*} place. A count test may consume tokens, but no
 * later observation can use that marking. The liveness models have no
 * monitors. A monitor whose arcs contradict each other is left out.
 */
final class TurnModel {

    /** Who sends the aborts: any turn, or only one with a cancelled run. */
    enum Client { FREE, BOUND }

    /**
     * The run net's transitions and places by what they are to a turn:
     * {@code work} does the turn's work, {@code ends} end it, {@code exits}
     * give back or drop what a turn left, {@code spanning} places span turns.
     * {@code outputs} are the places a turn's outputs wait on for its end.
     * {@code start} and {@code abortTurn} are the transitions that start a
     * turn and end one on an abort.
     */
    record Roles(Set<String> work, Set<String> ends, Set<String> exits, Set<String> spanning,
                 Set<String> outputs, String start, String abortTurn,
                 Map<String, List<String>> joins, Map<String, String> exhaustion, Map<String, String> refunds,
                 Map<String, Flow> flows, Set<String> queues, List<String> dispatch) {
        Roles {
            work = Set.copyOf(work);
            ends = Set.copyOf(ends);
            exits = Set.copyOf(exits);
            spanning = Set.copyOf(spanning);
            outputs = Set.copyOf(outputs);
            joins = Map.copyOf(joins);
            exhaustion = Map.copyOf(exhaustion);
            refunds = Map.copyOf(refunds);
            flows = Map.copyOf(flows);
            queues = Set.copyOf(queues);
            dispatch = List.copyOf(dispatch);
        }
    }

    /**
     * The graph's contract for one activation. An action can choose any
     * advertised outcome, so the relation must hold in both directions:
     * even deleting a whole XOR leg (fewer behaviours) can break it. The
     * graph supplies the obligations; the run net supplies the actual
     * consumption and the sets it can deliver (IO-015/016).
     */
    record Flow(Set<String> takes, Set<Set<String>> outcomes) {
        boolean accepts(Transition t) {
            var inputs = t.inputSpecs().stream().map(i -> switch (i) {
                case Arc.In.One one -> one.place().name();
                case Arc.In.AtLeast a when a.minimum() == 1 -> "*" + a.place().name();
                default -> throw new IllegalStateException("unmodelled workflow input: " + i);
            }).collect(Collectors.toSet());
            if (!takes.equals(inputs)) {
                return false;
            }
            if (t.outputSpec() == null) {
                return outcomes.equals(Set.of(Set.of()));
            }
            var branches = t.outputSpec().enumerateBranches();
            return outcomes.size() == branches.size() && branches.stream().allMatch(branch ->
                    outcomes.contains(branch.stream().map(Place::name).collect(Collectors.toSet())));
        }
    }

    /** A copy transition's origin: the run transition and its epoch. */
    record Origin(String transition, int epoch) {}

    /**
     * A turn model: the net the verifier runs, its initial marking and sink
     * places by name, the copy before the in-flight split, and each copy
     * transition's origin.
     */
    record Model(PetriNet net, Map<String, Integer> marking, List<String> sinks, PetriNet copy,
                 Map<String, Origin> origins, Set<String> faults, Set<String> queues) {}

    static final String ACCOUNT = "acct/aborted";
    private static final String FLOW = "obs/flow";
    private static final String STALE = "obs/stale";
    private static final String WRONG_ABORT = "obs/wrongAbort";
    private static final String BUSY = "obs/busy";
    private static final String EARLY = "obs/early";
    private static final String UNREADY = "obs/unready";
    private static final Map<String, String> CLAIMS = java.util.Collections.unmodifiableMap(defineClaims());
    static final List<String> OBSERVED = List.copyOf(CLAIMS.values());
    private static final List<String> CLIENT_SINKS = List.of("c/left", "c/ready@0", "c/ready@1", "c/ended@0",
            "c/ended@1", "c/aborted@0", "c/aborted@1");
    private static final TransitionAction NOOP = ctx -> CompletableFuture.completedFuture(null);
    private static final String INPUT = WorkflowCompiler.INPUT.name();
    private static final String ABORT = AdkColours.TURN_ABORT.name();
    private static final String ACTIVE = WorkflowCompiler.TURN_ACTIVE.name();
    private static final String FAILED = WorkflowCompiler.FAILED.name();

    private TurnModel() {}

    /**
     * The claims of the turn model of {@code run}, by name: each
     * {@code obs/*} place unreachable on the watched model, deadlock
     * freedom with {@link Client#BOUND}, and with {@link Client#FREE} that
     * the net recovers from any abort and that each of the {@code k} inputs
     * contributes one end marker or turn-ending abort to the total at
     * quiescence. With {@code untilBroken},
     * stop at the first non-proof (the topology probe's mutants).
     */
    static Map<String, SmtVerificationResult> verify(PetriNet run, Roles roles, Map<String, Integer> marking,
                                                     List<String> sinks, int k, int classLimit, boolean untilBroken) {
        var results = new LinkedHashMap<String, SmtVerificationResult>();
        // All questions on one model share one exact graph (VER-017). No
        // model or cache outlives this verification or crosses a mutation.
        var model = of(run, roles, marking, sinks, k, Client.FREE, true);
        var watched = verifier(model, classLimit);
        for (var claim : claims().entrySet()) {
            var check = FLOW.equals(claim.getValue()) && !model.faults().isEmpty()
                    ? verifier(beforeFault(model), classLimit) : watched;
            var result = check.property(SmtProperty.placeBound(place(claim.getValue()), 0)).verify();
            results.put(claim.getKey(), result);
            if (untilBroken && !result.isProven()) {
                return results;
            }
        }
        var bound = verifier(of(run, roles, marking, sinks, k, Client.BOUND, false), classLimit);
        var strict = bound.property(SmtProperty.deadlockFree()).verify();
        results.put("deadlock free, aborted only for a cancelled run", strict);
        if (untilBroken && !strict.isProven()) {
            return results;
        }
        var free = verifier(of(run, roles, marking, sinks, k, Client.FREE, false), classLimit);
        var recovery = free.property(SmtProperty.deadlockFree()).verify();
        results.put("recovers from an abort", recovery);
        if (!untilBroken || recovery.isProven()) {
            results.put("one end or abort per input", free.property(SmtProperty.quiescentCount(
                    List.of(place(AdkColours.EVENT_OUT.name()), place(ACCOUNT)), k, OptionalInt.of(k))).verify());
        }
        return results;
    }

    /** The claim each {@code obs/*} place stands for, by name. */
    static Map<String, String> claims() {
        return CLAIMS;
    }

    private static Map<String, String> defineClaims() {
        var claims = new LinkedHashMap<String, String>();
        claims.put("each firing consumes its prerequisites and delivers its complete outcome", FLOW);
        claims.put("a turn starts with nothing of an earlier one", STALE);
        claims.put("no firing takes tokens of two turns", "obs/mixed");
        claims.put("an abort ends only its own turn", WRONG_ABORT);
        claims.put("nothing of a running turn is dropped", "obs/lost");
        claims.put("no work once the turn failed, was aborted or ended", BUSY);
        claims.put("a turn ends once its work is done, by the end its outputs call for", EARLY);
        claims.put("work waits for its prerequisites and a budget fails only when spent", UNREADY);
        claims.put("the run respects its permit, output and budget bounds", "obs/bounds");
        return claims;
    }

    /**
     * To reach a first bad transfer it suffices to reach its enabling
     * marking without taking any bad transfer. Its monitor still fires
     * there. This avoids exploring unbounded consequences of a missing
     * debit. Only the transfer claim uses this prefix.
     */
    private static Model beforeFault(Model m) {
        var b = PetriNet.builder(m.net().name());
        m.net().places().forEach(b::place);
        for (var t : m.net().transitions()) {
            // A different observation disables the transfer monitor forever.
            // No prefix reaching it needs any of those transitions.
            if (t.name().startsWith("Mon_") && !t.name().startsWith("Mon_flow_")) {
                continue;
            }
            var origin = m.origins().get(t.name());
            if (origin == null || !m.faults().contains(origin.transition())) {
                b.transition(t);
            }
        }
        return new Model(b.build(), m.marking(), m.sinks(), m.copy(), m.origins(), m.faults(), m.queues());
    }

    private static SmtVerifier verifier(Model m, int classLimit) {
        Place<?>[] sinks = m.sinks().stream().map(TurnModel::place).toArray(Place<?>[]::new);
        return SmtVerifier.forNet(WorkflowQueues.project(m.net(), m.queues()))
                .initialMarking(b -> m.marking().forEach((p, n) -> b.tokens(place(p), n)))
                .sinkPlaces(sinks)
                .assumeAtomicFiring(true)
                // Enumerate once instead of trying a separate linear SMT
                // query before each lookup. A truncation still falls back to SMT.
                .linearBound(false)
                .stateSpaceCache(new StateSpaceCache())
                .enumerationMaxClasses(classLimit);
    }

    /** The turn model of {@code run}, whose initial marking and sinks are {@code marking} and {@code sinks}. */
    static Model of(PetriNet run, Roles roles, Map<String, Integer> marking, List<String> sinks, int k,
                    Client client, boolean watched) {
        var c = new Copy(roles);
        for (Place<?> p : run.places()) {
            c.both(p.name());
        }
        for (Transition t : run.transitions()) {
            for (int e = 0; e < 2; e++) {
                var extra = new ArrayList<String>();
                if (t.name().equals(roles.abortTurn())) {
                    extra.add(ACCOUNT);
                }
                if (roles.ends().contains(t.name())) {
                    extra.add("c/ended@" + e);
                }
                Transition copy = epochCopy(c, t, e, extra);
                c.transitions.add(copy);
                c.origins.put(copy.name(), new Origin(t.name(), e));
            }
        }
        client(c, run, client);
        c.place(ACCOUNT);
        OBSERVED.forEach(c::place);
        PetriNet copy = c.net(run.name() + "-turns", c.transitions);
        var flying = new ArrayList<String>();
        PetriNet split = switch (InFlight.split(copy, Set.of(), c.client)) {
            case InFlight.Outcome.Atomic _ -> copy;
            case InFlight.Outcome.Split s -> {
                flying.addAll(s.split());
                yield s.net();
            }
            case InFlight.Outcome.Refused r -> throw new IllegalStateException(r.reason());
        };
        split.places().forEach(p -> c.places.putIfAbsent(p.name(), p));
        var all = new ArrayList<>(split.transitions());
        if (watched) {
            all.addAll(monitors(c, run, flying));
            bounds(c, marking, all);
        }
        var initial = new LinkedHashMap<String, Integer>(marking);
        initial.put(AdkColours.TURN_PERMIT.name(), 1);
        initial.put("c/left", k);
        initial.put("c/ready@0", 1);
        var allSinks = new ArrayList<String>(sinks);
        allSinks.addAll(CLIENT_SINKS);
        allSinks.add(ACCOUNT);
        allSinks.addAll(OBSERVED);
        var queues = new LinkedHashSet<String>();
        for (String q : roles.queues()) {
            c.both(q).forEach(p -> queues.add(p.name()));
        }
        return new Model(c.net(run.name() + "-turns", all), initial, List.copyOf(allSinks), copy,
                Map.copyOf(c.origins), Set.copyOf(c.faults), queues);
    }

    /** The places and transitions of a copy as it is built. */
    private static final class Copy {
        final Roles roles;
        final Map<String, Place<?>> places = new LinkedHashMap<>();
        final List<Transition> transitions = new ArrayList<>();
        final Map<String, Origin> origins = new LinkedHashMap<>();
        final Set<String> client = new LinkedHashSet<>();
        final Set<String> faults = new LinkedHashSet<>();

        Copy(Roles roles) {
            this.roles = roles;
        }

        Place<?> place(String name) {
            return places.computeIfAbsent(name, TurnModel::place);
        }

        boolean spanning(String name) {
            return roles.spanning().contains(name);
        }

        /** {@code name}'s place in epoch {@code e}, or its one place if it spans turns. */
        Place<?> at(String name, int e) {
            return spanning(name) ? place(name) : place(name + "@" + e);
        }

        /** Every place of {@code name}: one if it spans turns, else one per epoch. */
        List<Place<?>> both(String name) {
            return spanning(name) ? List.of(place(name)) : List.of(at(name, 0), at(name, 1));
        }

        PetriNet net(String name, List<Transition> ts) {
            var b = PetriNet.builder(name);
            places.values().forEach(b::place);
            ts.forEach(b::transition);
            return b.build();
        }
    }

    private static Place<?> place(String name) {
        // The verifier identifies places by name; every copy place has one type.
        return Place.of(name, Object.class);
    }

    /** The turn-scoped places of {@code t}'s inputs and reads, in arc order: its epoch's. */
    private static List<String> tagged(Copy c, Transition t) {
        var tagged = new ArrayList<String>();
        t.inputSpecs().forEach(in -> addTagged(c, tagged, in.place().name()));
        t.reads().forEach(r -> addTagged(c, tagged, r.place().name()));
        // Deleting the last scoped input leaves an untagged firing. Both
        // copies then see the same prerequisites; the flow monitor can
        // still witness its first activation.
        return tagged;
    }

    private static void addTagged(Copy c, List<String> tagged, String place) {
        if (!c.spanning(place) && !tagged.contains(place)) {
            tagged.add(place);
        }
    }

    /** {@code t} in epoch {@code e}, untimed and priority-free, putting a token on each of {@code extra} too. */
    private static Transition epochCopy(Copy c, Transition t, int e, List<String> extra) {
        var b = Transition.builder(t.name() + "@" + e).action(NOOP);
        var ins = t.inputSpecs().stream().map(in -> in(c, in, e)).toArray(Arc.In[]::new);
        if (ins.length > 0) {
            b.inputs(ins);
        }
        t.reads().forEach(r -> b.read(c.at(r.place().name(), e)));
        t.inhibitors().forEach(i -> c.both(i.place().name()).forEach(b::inhibitor));
        t.resets().forEach(r -> c.both(r.place().name()).forEach(b::reset));
        Arc.Out out = t.outputSpec() == null ? null : out(c, t.outputSpec(), e);
        if (!extra.isEmpty()) {
            var kids = new ArrayList<Arc.Out>();
            extra.forEach(o -> kids.add(Arc.Out.place(c.place(o))));
            if (out != null) {
                kids.add(out);
            }
            out = new Arc.Out.And(kids);
        }
        if (out != null) {
            b.outputs(out);
        }
        return b.build();
    }

    private static Arc.Out out(Copy c, Arc.Out o, int e) {
        return switch (o) {
            case Arc.Out.Place p -> Arc.Out.place(c.at(p.place().name(), e));
            case Arc.Out.And a -> new Arc.Out.And(a.children().stream().map(k -> out(c, k, e)).toList());
            case Arc.Out.Xor x -> new Arc.Out.Xor(x.children().stream().map(k -> out(c, k, e)).toList());
            case Arc.Out.Timeout t -> new Arc.Out.Timeout(t.after(), out(c, t.child(), e));
            case Arc.Out.ForwardInput f -> new Arc.Out.ForwardInput(c.at(f.from().name(), e),
                    c.at(f.to().name(), e));
        };
    }

    private static Arc.In in(Copy c, Arc.In in, int e) {
        Place<?> p = c.at(in.place().name(), e);
        return switch (in) {
            case Arc.In.One _ -> Arc.In.one(p);
            case Arc.In.Exactly x -> Arc.In.exactly(x.count(), p);
            case Arc.In.All _ -> Arc.In.all(p);
            case Arc.In.AtLeast a -> Arc.In.atLeast(a.minimum(), p);
        };
    }

    /**
     * The client of epochs 0 and 1: {@code C_In@e} sends the input of
     * epoch {@code e} once it is ready, {@code C_Abort@e} (or
     * {@code C_AbortOnCancel@e-<place>}) its abort, {@code C_Answered@e}
     * moves on once the turn has answered, {@code C_Taken@e} once its abort
     * was taken.
     */
    private static void client(Copy c, PetriNet run, Client mode) {
        for (int e = 0; e < 2; e++) {
            int f = 1 - e;
            var sent = c.place("c/sent@" + e);
            Arc.Out aborts = Arc.Out.and(c.place(ABORT + "@" + e), c.place("c/aborted@" + e),
                    c.place("c/waiting@" + e));
            client(c, Transition.builder("C_In@" + e)
                    .inputs(Arc.In.one(c.place("c/left")), Arc.In.one(c.place("c/ready@" + e)))
                    .reset(c.place("c/aborted@" + e)).reset(c.place("c/ended@" + e))
                    .outputs(Arc.Out.and(c.place(INPUT + "@" + e), sent)));
            if (mode == Client.FREE) {
                client(c, Transition.builder("C_Abort@" + e)
                        .inputs(Arc.In.one(sent))
                        .outputs(aborts));
            } else {
                for (Place<?> p : run.places()) {
                    if (p.name().endsWith("/cancelled")) {
                        client(c, Transition.builder("C_AbortOnCancel@" + e + "-" + p.name())
                                .inputs(Arc.In.one(sent))
                                .read(c.place(p.name() + "@" + e))
                                .inhibitor(c.place(FAILED + "@" + e))
                                .outputs(aborts));
                    }
                }
            }
            client(c, Transition.builder("C_Answered@" + e)
                    .inputs(Arc.In.one(sent), Arc.In.one(c.place("c/ended@" + e)))
                    .outputs(Arc.Out.and(c.place("c/ready@" + f))));
            client(c, Transition.builder("C_Taken@" + e)
                    .inputs(Arc.In.one(c.place("c/waiting@" + e)))
                    .inhibitor(c.place(ABORT + "@0")).inhibitor(c.place(ABORT + "@1"))
                    .outputs(Arc.Out.and(c.place("c/ready@" + f))));
        }
    }

    private static void client(Copy c, Transition.Builder b) {
        Transition t = b.action(NOOP).build();
        c.transitions.add(t);
        c.client.add(t.name());
    }

    /** A violation before any monitor has fired is a violation of the run itself. */
    private static Transition observation(Copy c, String name, String obs, Arc.In... inputs) {
        var b = Transition.builder(name).action(NOOP).inputs(inputs);
        OBSERVED.forEach(p -> b.inhibitor(c.place(p)));
        return b.outputs(Arc.Out.and(c.place(obs))).build();
    }

    private static void bounds(Copy c, Map<String, Integer> marking, List<Transition> all) {
        var limits = new LinkedHashMap<>(marking);
        limits.put(AdkColours.TURN_PERMIT.name(), 1);
        c.roles.refunds().values().forEach(p -> limits.put(p, marking.get(p.replace("wf/spent/", "wf/budget/"))));
        for (int e = 0; e < 2; e++) {
            limits.put(ACTIVE + "@" + e, 1);
            for (String p : c.roles.outputs()) {
                limits.put(p + "@" + e, 1);
            }
            for (var join : c.roles.joins().values()) {
                for (String p : join) {
                    limits.put(p + "@" + e, 1);
                }
            }
        }
        limits.forEach((p, k) -> all.add(observation(c, "Mon_bound_" + p, "obs/bounds",
                Arc.In.exactly(k + 1, c.place(p)))));
    }

    /**
     * A first mixed firing needs two of its sources marked in different
     * epochs. Watch that stronger condition directly: no enumeration of
     * 2^arity assignments, or overflow at a wide join. A drain can mix
     * epochs even on a single source.
     */
    private static void mixed(Copy c, Transition t, List<String> tagged, List<Transition> monitors) {
        String obs = tagged.contains(ABORT) ? WRONG_ABORT : "obs/mixed";
        for (String a : tagged) {
            for (String b : tagged) {
                if (a.equals(b) && t.inputSpecs().stream().noneMatch(i ->
                        i.place().name().equals(a) && !(i instanceof Arc.In.One))) {
                    continue;
                }
                monitors.add(observation(c, "Mon_mixed_" + t.name() + "@" + a + "@" + b, obs,
                        Arc.In.one(c.at(a, 0)), Arc.In.one(c.at(b, 1))));
            }
        }
    }

    private static void prerequisites(Copy c, Transition t, int e, List<Transition> monitors) {
        String at = t.name() + "@" + e;
        // A new permit cannot go to a successor while the preceding batch
        // is still being delivered. A retry already holds its permit.
        if (!c.roles.dispatch().isEmpty() && c.roles.flows().get(t.name()).takes().contains(
                WorkflowCompiler.CONCURRENCY.name())) {
            monitors.add(monitor(c, "Mon_dispatch_" + at, t, e,
                    List.of(new Arc.Inhibitor<>(c.place(WorkflowCompiler.QUIET.name()))), UNREADY));
            for (String p : c.roles.dispatch()) {
                monitors.add(monitor(c, "Mon_dispatch_" + at + "_" + p, t, e,
                        List.of(read(c, c.at(p, e).name())), UNREADY));
            }
        }
        for (String p : c.roles.joins().getOrDefault(t.name(), List.of())) {
            monitors.add(monitor(c, "Mon_join_" + at + "_" + p, t, e,
                    List.of(new Arc.Inhibitor<>(c.at(p, e))), UNREADY));
        }
        if (t.name().equals(c.roles.start())) {
            for (String spent : c.roles.refunds().values()) {
                monitors.add(monitor(c, "Mon_credit_" + at + "_" + spent, t, e, List.of(read(c, spent)), UNREADY));
            }
        }
        if (c.roles.refunds().containsKey(t.name())) {
            monitors.add(monitor(c, "Mon_refund_" + at, t, e,
                    List.of(new Arc.Inhibitor<>(c.at(INPUT, 0)), new Arc.Inhibitor<>(c.at(INPUT, 1))), UNREADY));
        }
        String budget = c.roles.exhaustion().get(t.name());
        if (budget != null) {
            monitors.add(monitor(c, "Mon_exhausted_" + at, t, e, List.of(read(c, budget)), UNREADY));
        }
    }

    /** The monitors of {@code run}'s copy; {@code flying} names the split transitions. */
    private static List<Transition> monitors(Copy c, PetriNet run, List<String> flying) {
        Roles roles = c.roles;
        // What the start resets it clears itself.
        Set<String> started = run.transitions().stream().filter(t -> t.name().equals(roles.start()))
                .flatMap(t -> t.resets().stream()).map(r -> r.place().name()).collect(Collectors.toSet());
        List<String> turnScoped = run.places().stream().map(Place::name)
                .filter(p -> !c.spanning(p) && !p.equals(INPUT) && !p.equals(ABORT) && !started.contains(p))
                .toList();
        var monitors = new ArrayList<Transition>();
        for (Transition t : run.transitions()) {
            String n = t.name();
            mixed(c, t, tagged(c, t), monitors);
            boolean incomplete = !roles.flows().get(n).accepts(t);
            for (int e = 0; e < 2; e++) {
                String at = n + "@" + e;
                if (incomplete) {
                    c.faults.add(n);
                    monitors.add(monitor(c, "Mon_flow_" + at, t, e, List.of(), FLOW));
                }
                prerequisites(c, t, e, monitors);
                activity(c, t, e, monitors);
                if (roles.ends().contains(n)) {
                    monitors.add(monitor(c, "Mon_afterAbort_" + at, t, e, List.of(read(c, "c/aborted@" + e)),
                            WRONG_ABORT));
                    early(c, run, t, e, flying, monitors);
                }
                if (n.equals(roles.start())) {
                    stale(c, t, e, turnScoped, flying, monitors);
                }
            }
        }
        return monitors.stream().filter(m -> m != null).toList();
    }

    private static void activity(Copy c, Transition t, int e, List<Transition> monitors) {
        String at = t.name() + "@" + e;
        if (c.roles.exits().contains(t.name()) && t.reads().stream().noneMatch(r -> r.place().name().equals(FAILED))) {
            // An exit that is no failure's cleanup fires while its turn is live.
            monitors.add(monitor(c, "Mon_lost_" + at, t, e, List.of(read(c, ACTIVE + "@" + e)), "obs/lost"));
        }
        if (!c.roles.work().contains(t.name())) {
            return;
        }
        monitors.add(monitor(c, "Mon_failing_" + at, t, e, List.of(read(c, FAILED + "@" + e)), BUSY));
        for (int x = 0; x < 2; x++) {
            monitors.add(monitor(c, "Mon_aborting" + x + "_" + at, t, e, List.of(read(c, ABORT + "@" + x)), BUSY));
        }
        monitors.add(monitor(c, "Mon_outside_" + at, t, e,
                List.of(new Arc.Inhibitor<>(c.place(ACTIVE + "@" + e))), BUSY));
    }

    /** A fresh start may not inherit a token or an unfinished firing. */
    private static void stale(Copy c, Transition t, int e, List<String> turnScoped, List<String> flying,
                              List<Transition> monitors) {
        String prefix = "Mon_stale_" + t.name() + "@" + e + "_";
        for (String p : turnScoped) {
            for (int x = 0; x < 2; x++) {
                monitors.add(monitor(c, prefix + p + "@" + x, t, e, List.of(read(c, p + "@" + x)), STALE));
            }
        }
        for (String fly : flying) {
            monitors.add(monitor(c, prefix + fly, t, e, List.of(read(c, InFlight.inFlightPlace(fly))), STALE));
        }
    }

    /** The monitors of end {@code t} in epoch {@code e} firing while work of its turn is enabled or in flight. */
    private static void early(Copy c, PetriNet run, Transition t, int e,
                              List<String> flying, List<Transition> monitors) {
        String at = t.name() + "@" + e;
        for (Transition w : run.transitions()) {
            if (!c.roles.work().contains(w.name())) {
                continue;
            }
            var also = new ArrayList<Arc>();
            w.inputSpecs().forEach(in -> also.add(in instanceof Arc.In.Exactly x && x.count() > 1
                    ? Arc.In.exactly(x.count(), c.at(in.place().name(), e)) : read(c, c.at(in.place().name(), e).name())));
            w.reads().forEach(r -> also.add(read(c, c.at(r.place().name(), e).name())));
            w.inhibitors().forEach(i -> c.both(i.place().name()).forEach(q -> also.add(new Arc.Inhibitor<>(q))));
            monitors.add(monitor(c, "Mon_early_" + at + "_" + w.name(), t, e, also, EARLY));
        }
        wrongEnd(c, t, e, monitors);
        for (String fly : flying) {
            String origin = fly.substring(0, fly.lastIndexOf('@'));
            if (c.roles.work().contains(origin) && fly.endsWith("@" + e)) {
                monitors.add(monitor(c, "Mon_earlyFly_" + at + "_" + fly, t, e,
                        List.of(read(c, InFlight.inFlightPlace(fly))), EARLY));
            }
        }
    }

    /** The failed end after failure, otherwise one that takes all the outputs. */
    private static void wrongEnd(Copy c, Transition t, int e, List<Transition> monitors) {
        var takes = t.inputSpecs().stream().map(in -> in.place().name()).collect(Collectors.toSet());
        if (takes.contains(FAILED)) {
            return;
        }
        String prefix = "Mon_wrongEnd_" + t.name() + "@" + e + "_";
        for (String output : c.roles.outputs()) {
            if (!takes.contains(output)) {
                monitors.add(monitor(c, prefix + output, t, e, List.of(read(c, output + "@" + e)), EARLY));
            }
        }
        monitors.add(monitor(c, prefix + FAILED, t, e, List.of(read(c, FAILED + "@" + e)), EARLY));
    }

    private static Arc.Read<?> read(Copy c, String place) {
        return new Arc.Read<>(c.place(place));
    }

    /**
     * A monitor that marks {@code obs} when {@code t} is enabled in epoch
     * {@code e} and {@code extra} holds; null when its arcs contradict each
     * other. It tests what
     * {@code t} needs by reads, a count of more than one by taking it (the
     * monitor ends the watch), and is inhibited by every {@code obs/*}.
     */
    private static Transition monitor(Copy c, String name, Transition t, int e, List<Arc> extra,
                                      String obs) {
        var present = new LinkedHashSet<String>();
        var counted = new LinkedHashMap<String, Integer>();
        var absent = new LinkedHashSet<String>(OBSERVED);
        for (Arc.In in : t.inputSpecs()) {
            String p = c.at(in.place().name(), e).name();
            switch (in) {
                case Arc.In.Exactly x when x.count() > 1 -> counted.merge(p, x.count(), Math::max);
                case Arc.In.AtLeast a when a.minimum() > 1 -> counted.merge(p, a.minimum(), Math::max);
                default -> present.add(p);
            }
        }
        t.reads().forEach(r -> present.add(c.at(r.place().name(), e).name()));
        t.inhibitors().forEach(i -> c.both(i.place().name()).forEach(p -> absent.add(p.name())));
        for (Arc a : extra) {
            switch (a) {
                case Arc.Read<?> r -> present.add(r.place().name());
                case Arc.In.Exactly x -> counted.merge(x.place().name(), x.count(), Math::max);
                default -> absent.add(a.place().name());
            }
        }
        present.removeAll(counted.keySet());
        if (present.stream().anyMatch(absent::contains) || counted.keySet().stream().anyMatch(absent::contains)) {
            return null;
        }
        var b = Transition.builder(name).action(NOOP);
        if (!counted.isEmpty()) {
            b.inputs(counted.entrySet().stream().map(x -> (Arc.In) Arc.In.exactly(x.getValue(), c.place(x.getKey())))
                    .toArray(Arc.In[]::new));
        }
        present.forEach(p -> b.read(c.place(p)));
        absent.forEach(p -> b.inhibitor(c.place(p)));
        return b.outputs(Arc.Out.and(c.place(obs))).build();
    }
}
