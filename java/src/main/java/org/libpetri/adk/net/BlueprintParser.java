package org.libpetri.adk.net;

import com.google.adk.events.Event;
import com.google.adk.workflow.FunctionNode;
import com.google.genai.types.Content;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.net.Blueprint.Arrivals;
import org.libpetri.adk.net.Blueprint.Claim;
import org.libpetri.adk.net.Blueprint.Kind;
import org.libpetri.adk.net.Blueprint.Options;
import org.libpetri.adk.net.Blueprint.Plan;
import org.libpetri.core.Arc;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Transition;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

/**
 * Reads a blueprint file (ADR 0008's format). A key of the format that Java
 * does not read yet is an error that names it, as is a key of no format.
 */
final class BlueprintParser {

    private static final String AGENT_CLASS = "org.libpetri.adk.net.PetriNet";

    /** The keys of one mapping: those read here, and those only the Python port reads so far. */
    private record Keys(String what, List<String> read, List<String> later) {}

    private static final Keys TOP = new Keys("a blueprint",
            List.of("agent_class", "blueprint_version", "name", "description", "nodes", "places", "transitions", "prove"),
            List.of("env", "ports", "subnets", "turn", "rerun_on_resume", "wait_for_output", "retry_config", "timeout",
                    "input_schema", "output_schema", "state_schema"));
    private static final Keys PLACE = new Keys("a place", List.of("type"), List.of("seed"));
    private static final Keys TRANSITION = new Keys("a transition",
            List.of("in", "out", "read", "inhibit", "reset", "priority", "node", "action"),
            List.of("timing", "match", "relay", "mint"));
    private static final Keys INPUT = new Keys("an input arc", List.of("place"), List.of("count", "at_least", "all"));
    private static final Keys OUTPUT = new Keys("an output", List.of("and"), List.of("xor", "timeout", "child"));
    private static final Keys PROVE = new Keys("prove", List.of("options", "claims"), List.of("on_load"));
    private static final Keys CLAIM = new Keys("a claim",
            List.of("deadlock_free", "place_bound", "label", "options"),
            List.of("unreachable", "mutual_exclusion", "joined_or_dead_lettered", "quiescent_count",
                    "terminates_at_sink", "name_aligned", "quiescent_name_aligned", "contract"));
    private static final Keys BOUND = new Keys("place_bound", List.of("place", "bound"), List.of());
    private static final Keys OPTIONS = new Keys("proof options",
            List.of("initial_marking", "environment", "sinks", "sinks_when", "assume_atomic_firing", "assume_atomic_nodes"),
            List.of("budget_places", "nu_max_classes", "enumeration_max_classes"));
    private static final Keys MODE = new Keys("an environment mode", List.of("arrivals"), List.of("bounded"));

    /** Places a file may use undeclared, with their types. */
    private static final Map<String, Place<?>> CATALOG = Map.of(
            AdkColours.USER_IN.name(), AdkColours.USER_IN, AdkColours.EVENT_OUT.name(), AdkColours.EVENT_OUT);
    private static final Set<String> CATALOG_LATER = Set.of("turnPermit", "turnAbort", "llmRequest", "llmResponse",
            "toolCalls", "toolResults", "transfer", "legacySessionWrite", "endInvocation", "turnFailed");

    private static final Map<String, Class<?>> TYPES = Map.of("Void", Void.class, "str", String.class,
            "object", Object.class, "Any", Object.class, "Content", Content.class, "Event", Event.class);
    private static final Set<String> TYPES_LATER = Set.of("int", "float", "bool", "dict", "list", "LlmRequest",
            "LlmResponse", "ToolCalls", "ToolResults", "TransferTarget", "NodeError");

    private final CodeRefs refs;
    private final Map<String, Place<?>> places = new LinkedHashMap<>();
    private final Map<String, FunctionNode<?, ?>> nodes = new LinkedHashMap<>();
    private final Map<String, Plan> plans = new LinkedHashMap<>();

    private BlueprintParser(CodeRefs refs) {
        this.refs = refs;
    }

    /** Parses {@code text}; {@code source} names it in errors. */
    static Blueprint parse(String text, String source, CodeRefs refs) {
        try {
            return new BlueprintParser(refs).blueprint(yaml(text));
        } catch (BlueprintException e) {
            throw e.in(source);
        }
    }

    /**
     * The one document in {@code text}, read as PyYAML's safe loader reads
     * it. Not with Jackson: its YAML mapper reads an alias as the name of its
     * anchor and skips whatever follows the first document.
     */
    private static @Nullable Object yaml(String text) {
        var options = new LoaderOptions();
        options.setAllowDuplicateKeys(false);
        try {
            return new Yaml(new SafeConstructor(options)).load(text);
        } catch (RuntimeException | StackOverflowError e) {
            // Its constructor also throws NumberFormatException, ClassCastException and others on odd scalars and tags.
            throw new BlueprintException("", "not valid YAML or JSON: " + e, null).causedBy(e);
        }
    }

    private Blueprint blueprint(@Nullable Object file) {
        checkKeys("", file, new ArrayList<>());
        Map<String, Object> top = mapping("", file, TOP);
        if (!AGENT_CLASS.equals(top.get("agent_class"))) {
            throw new BlueprintException("agent_class", "this loader builds " + AGENT_CLASS + ", got '"
                    + top.get("agent_class") + "'", "write agent_class: " + AGENT_CLASS);
        }
        if (!Integer.valueOf(1).equals(top.getOrDefault("blueprint_version", 1))) {
            throw new BlueprintException("blueprint_version", "unsupported version " + top.get("blueprint_version"),
                    "this release reads version 1");
        }
        String name = text("name", top.get("name"));
        if (!name.matches("[A-Za-z_][A-Za-z0-9_]*")) {
            throw new BlueprintException("name", "'" + name + "' is not an identifier", null);
        }
        nodes(top.get("nodes"));
        named("places", top.get("places")).forEach(this::declare);
        var net = PetriNet.builder(name);
        var transitions = named("transitions", top.get("transitions"));
        if (transitions.isEmpty()) {
            throw new BlueprintException("transitions", "a net needs at least one transition", null);
        }
        transitions.forEach((t, body) -> net.transition(transition("transitions." + t, t, body)));
        if (plans.values().stream().noneMatch(p -> p.takes().contains(AdkColours.USER_IN))) {
            throw new BlueprintException("transitions",
                    "no transition consumes userIn, so the net would never take a turn's input", null);
        }
        if (plans.values().stream().noneMatch(p -> p.marks().contains(AdkColours.EVENT_OUT))) {
            throw new BlueprintException("transitions",
                    "no transition puts an answer on eventOut, so no turn would have one", null);
        }
        places.values().forEach(net::place);
        return new Blueprint(name, freeText("description", top.get("description"), ""), net.build(), Map.copyOf(plans), claims(top.get("prove")));
    }

    // ---- nodes and places

    private void nodes(@Nullable Object raw) {
        List<Object> entries = list("nodes", raw);
        for (int i = 0; i < entries.size(); i++) {
            String at = "nodes[" + i + "]";
            if (!(entries.get(i) instanceof List<?> entry)) {
                throw new BlueprintException(at, "an entry is a list of node refs", "write - [" + entries.get(i) + "]");
            }
            for (int j = 0; j < entry.size(); j++) {
                String path = entry.size() == 1 ? at : at + "[" + j + "]";
                if (!(entry.get(j) instanceof Map) && !(entry.get(j) instanceof String)) {
                    throw new BlueprintException(path, "expected a node ref, got " + entry.get(j), null);
                }
                if (!(entry.get(j) instanceof String ref)) {
                    throw new BlueprintException(path, "inline nodes are not supported in Java yet",
                            "name a function node: .Class.member");
                }
                if (ref.endsWith(".yaml") || ref.endsWith(".yml")) {
                    throw new BlueprintException(path, "nodes from a YAML file are not supported in Java yet",
                            "name a function node: .Class.member");
                }
                FunctionNode<?, ?> node = refs.node(path, ref);
                var prior = nodes.putIfAbsent(node.name(), node);
                if (prior != null && prior != node) {
                    throw new BlueprintException(path, "two nodes are named '" + node.name() + "'", null);
                }
            }
        }
    }

    private void declare(String name, @Nullable Object raw) {
        String path = "places." + name;
        Map<String, Object> body = raw == null ? Map.of() : mapping(path, raw, PLACE);
        Class<?> type = body.get("type") != null ? type(path + ".type", text(path + ".type", body.get("type"))) : Void.class;
        refuseLater(path, name);
        Place<?> catalog = CATALOG.get(name);
        if (catalog != null && catalog.tokenType() != type) {
            throw new BlueprintException(path + ".type", "another type for " + name + " is not supported in Java yet",
                    "leave the declaration out: " + name + " takes " + catalog.tokenType().getSimpleName());
        }
        places.put(name, Place.of(name, type));
    }

    private Class<?> type(String path, String ref) {
        Class<?> known = TYPES.get(ref);
        if (known != null) return known;
        if (TYPES_LATER.contains(ref)) {
            throw new BlueprintException(path, "type '" + ref + "' is not supported in Java yet", null);
        }
        if (!ref.contains(".")) {
            throw new BlueprintException(path, "unknown type '" + ref + "'", closest(ref, TYPES.keySet())
                    .orElse("use one of " + TYPES.keySet().stream().sorted().toList() + " or a class: .Class"));
        }
        return refs.type(path, ref);
    }

    private Place<?> place(String path, @Nullable Object raw) {
        String name = text(path, raw);
        Place<?> known = places.get(name);
        if (known != null) return known;
        refuseLater(path, name);
        Place<?> catalog = CATALOG.get(name);
        if (catalog == null) {
            throw new BlueprintException(path, "unknown place '" + name + "'",
                    closest(name, Stream.concat(places.keySet().stream(), CATALOG.keySet().stream()).toList())
                            .orElse("declare it under places:"));
        }
        places.put(name, catalog);
        return catalog;
    }

    private static void refuseLater(String path, String name) {
        if (CATALOG_LATER.contains(name)) {
            throw new BlueprintException(path, "the place " + name + " is not supported in Java yet", null);
        }
    }

    // ---- transitions

    private Transition transition(String path, String name, @Nullable Object raw) {
        Map<String, Object> body = mapping(path, raw, TRANSITION);
        List<Place<?>> takes = inputs(path + ".in", body.get("in"));
        List<Place<?>> marks = new ArrayList<>();
        Arc.Out out = body.get("out") == null ? null : output(path + ".out", body.get("out"), marks);
        List<Place<?>> reads = places(path + ".read", body.get("read"));
        List<Place<?>> inhibitors = places(path + ".inhibit", body.get("inhibit"));
        List<Place<?>> resets = places(path + ".reset", body.get("reset"));
        refuseEventOut(path + ".in", takes);
        refuseEventOut(path + ".read", reads);
        refuseEventOut(path + ".inhibit", inhibitors);
        plans.put(name, plan(path, body, takes, reads, marks));
        var transition = Transition.builder(name)
                .inputs(takes.stream().map(Arc.In::one).toArray(Arc.In[]::new))
                .reads(reads.toArray(Place<?>[]::new))
                .inhibitors(inhibitors.toArray(Place<?>[]::new))
                .resets(resets.toArray(Place<?>[]::new))
                .priority(body.containsKey("priority") ? integer(path + ".priority", body.get("priority"), Integer.MIN_VALUE) : 0);
        if (out != null) transition.outputs(out);
        try {
            return transition.build();
        } catch (IllegalArgumentException | IllegalStateException e) {
            throw new BlueprintException(path, e.getMessage(), null).causedBy(e);
        }
    }

    private List<Place<?>> inputs(String path, @Nullable Object raw) {
        List<Object> inputs = raw instanceof String || raw instanceof Map ? List.of(raw) : list(path, raw);
        List<Place<?>> takes = new ArrayList<>();
        for (int i = 0; i < inputs.size(); i++) {
            String at = path + "[" + i + "]";
            Object input = inputs.get(i);
            takes.add(input instanceof Map ? place(at + ".place", mapping(at, input, INPUT).get("place")) : place(at, input));
        }
        if (takes.isEmpty()) {
            throw new BlueprintException(path,
                    "a transition with no input arc is always enabled and fires without end", "give it an input place");
        }
        return takes;
    }

    private static void refuseEventOut(String path, List<Place<?>> arcs) {
        if (arcs.contains(AdkColours.EVENT_OUT)) {
            throw new BlueprintException(path,
                    "eventOut is the turn's answer: no transition may consume, read or inhibit it",
                    "mark a place of your own beside it, {and: [eventOut, answered]}, and test that");
        }
    }

    private Arc.Out output(String path, Object raw, List<Place<?>> marks) {
        if (raw instanceof String) {
            Place<?> place = place(path, raw);
            marks.add(place);
            return Arc.Out.place(place);
        }
        if (raw instanceof List<?> several) {
            throw new BlueprintException(path, "an output is a place or {and: [...]}, got a list",
                    "write {and: " + several + "}");
        }
        List<Object> all = list(path + ".and", mapping(path, raw, OUTPUT).get("and"));
        if (all.isEmpty()) {
            throw new BlueprintException(path + ".and", "an and needs at least one output", null);
        }
        var children = new Arc.Out[all.size()];
        for (int i = 0; i < children.length; i++) {
            children[i] = output(path + ".and[" + i + "]", all.get(i), marks);
        }
        return Arc.Out.and(children);
    }

    private Plan plan(String path, Map<String, Object> body, List<Place<?>> takes, List<Place<?>> reads,
                      List<Place<?>> marks) {
        if (body.containsKey("node")) {
            if (body.containsKey("action")) {
                throw new BlueprintException(path, "a transition has at most one action: node or action",
                        "drop action:");
            }
            String name = text(path + ".node", body.get("node"));
            FunctionNode<?, ?> node = nodes.get(name);
            if (node == null) {
                throw new BlueprintException(path + ".node", "unknown node '" + name + "'",
                        closest(name, nodes.keySet()).orElse("list it under nodes:"));
            }
            return new Plan(Kind.NODE, List.copyOf(takes), coloured(reads), List.copyOf(marks), node);
        }
        Kind kind = switch (String.valueOf(body.getOrDefault("action", "move"))) {
            case "move" -> Kind.MOVE;
            case "emit" -> Kind.EMIT;
            default -> throw new BlueprintException(path + ".action", "unknown action '" + body.get("action") + "'",
                    "use emit or move");
        };
        List<Place<?>> from = coloured(takes);
        List<Place<?>> to = coloured(marks);
        if ((kind == Kind.EMIT || !to.isEmpty()) && from.size() != 1) {
            throw new BlueprintException(path + ".in", kind.name().toLowerCase(java.util.Locale.ROOT)
                    + " forwards one coloured token, but this transition consumes "
                    + (from.isEmpty() ? "none" : from.stream().map(Place::name).toList()),
                    "consume exactly one coloured place, or run a node");
        }
        for (Place<?> place : to) {
            Class<?> puts = kind == Kind.EMIT ? Event.class : from.getFirst().tokenType();
            if (!place.tokenType().isAssignableFrom(puts)) {
                throw new BlueprintException(path + ".out", "place '" + place.name() + "' takes "
                        + place.tokenType().getSimpleName() + ", but it would get " + puts.getSimpleName(),
                        "give the places one type, or run a node to convert");
            }
        }
        return new Plan(kind, List.copyOf(takes), List.of(), List.copyOf(marks), null);
    }

    static List<Place<?>> coloured(List<Place<?>> places) {
        return places.stream().<Place<?>>filter(p -> p.tokenType() != Void.class).toList();
    }

    // ---- claims

    private List<Claim> claims(@Nullable Object raw) {
        if (raw == null) return List.of();
        Map<String, Object> prove = mapping("prove", raw, PROVE);
        Options shared = options("prove.options", prove.get("options"));
        List<Object> entries = list("prove.claims", prove.get("claims"));
        var claims = new ArrayList<Claim>();
        for (int i = 0; i < entries.size(); i++) {
            claims.add(claim("prove.claims[" + i + "]", entries.get(i), shared));
        }
        return List.copyOf(claims);
    }

    private Claim claim(String path, Object raw, Options shared) {
        if (raw instanceof String kind && !kind.equals("deadlock_free")) {
            if (CLAIM.later().contains(kind)) {
                throw new BlueprintException(path, "'" + kind + "' is not supported in Java yet", null);
            }
            throw new BlueprintException(path, "unknown claim '" + kind + "'",
                    closest(kind, List.of("deadlock_free")).orElse("write deadlock_free, or {place_bound: {place: p, bound: n}}"));
        }
        Map<String, Object> body = "deadlock_free".equals(raw)
                ? new LinkedHashMap<>(Map.of("deadlock_free", true)) : mapping(path, raw, CLAIM);
        Options options = options(path + ".options", body.get("options")).over(shared);
        check(path, options, body.containsKey("deadlock_free"));
        String written = freeText(path + ".label", body.get("label"), "");
        String label = written.isEmpty() ? null : written;
        boolean deadlock = body.containsKey("deadlock_free");
        if (deadlock == body.containsKey("place_bound")) {
            throw new BlueprintException(path, "a claim names exactly one of deadlock_free and place_bound", null);
        }
        if (deadlock) {
            Object takes = body.get("deadlock_free");
            if (takes != null && !Boolean.TRUE.equals(takes) && !Map.of().equals(takes)) {
                throw new BlueprintException(path + ".deadlock_free", "deadlock_free takes no arguments", null);
            }
            return new Claim.DeadlockFree(label != null ? label : "deadlock_free", options);
        }
        String at = path + ".place_bound";
        Map<String, Object> bound = mapping(at, body.get("place_bound"), BOUND);
        if (!bound.containsKey("place") || !bound.containsKey("bound")) {
            throw new BlueprintException(at, "a bound needs a place and a number", "write {place: p, bound: n}");
        }
        Place<?> place = used(at + ".place", bound.get("place"));
        int n = integer(at + ".bound", bound.get("bound"), 0);
        return new Claim.PlaceBound(label != null ? label : "place_bound(" + place.name() + ", " + n + ")", options, place, n);
    }

    /** What the options would leave out of the run a claim is about, which would make it hold of nothing. */
    private void check(String path, Options options, boolean deadlock) {
        if (deadlock && options.environment() == null && options.initialMarking() != null
                && !options.initialMarking().containsKey(AdkColours.USER_IN)
                && options.initialMarking().getOrDefault(AdkColours.EVENT_OUT, 0) > 0) {
            throw new BlueprintException(path, "initial_marking puts an answer on eventOut: deadlock_free would "
                    + "take it for the first turn's", "leave eventOut out, and let the net answer");
        }
        Integer seeded = options.initialMarking() == null ? null : options.initialMarking().get(AdkColours.USER_IN);
        if (seeded != null && seeded == 0) {
            throw new BlueprintException(path, "initial_marking gives userIn 0 tokens, so the net would do nothing "
                    + "and every claim would hold", "seed userIn with at least 1, or leave it out");
        }
        if (seeded == null && options.environment() != null && !options.environment().containsKey(AdkColours.USER_IN)) {
            throw new BlueprintException(path, "environment leaves out userIn, so no input would come and every "
                    + "claim would hold", "list userIn");
        }
        boolean runsNodes = plans.values().stream().anyMatch(p -> p.kind() == Kind.NODE);
        if (Boolean.TRUE.equals(options.atomicFiring()) && !Boolean.TRUE.equals(options.atomicNodes()) && runsNodes) {
            throw new BlueprintException(path, "assume_atomic_firing reads a node's run as one step, but other "
                    + "transitions fire during it: a bound proven so need not hold at run time",
                    "drop it; or, if only move and emit transitions need it, add assume_atomic_nodes: true to say so");
        }
    }

    private Options options(String path, @Nullable Object raw) {
        if (raw == null) return new Options(null, null, null, null, null, null);
        Map<String, Object> body = mapping(path, raw, OPTIONS);
        Map<Place<?>, Integer> marking = null;
        if (body.containsKey("initial_marking")) {
            String at = path + ".initial_marking";
            marking = byPlace(at, body.get("initial_marking"), (p, n) -> integer(p, n, 0));
        }
        Map<Place<?>, Arrivals> environment = null;
        if (body.containsKey("environment")) {
            environment = byPlace(path + ".environment", body.get("environment"), this::arrivals);
            environment.keySet().stream().filter(p -> !p.equals(AdkColours.USER_IN)).findFirst().ifPresent(p -> {
                throw new BlueprintException(path + ".environment." + p.name(),
                        "only userIn takes tokens from outside in Java so far", null);
            });
        }
        List<Place<?>> sinks = body.containsKey("sinks") ? usedAll(path + ".sinks", body.get("sinks")) : null;
        Map<Place<?>, List<Place<?>>> when = body.containsKey("sinks_when")
                ? byPlace(path + ".sinks_when", body.get("sinks_when"), this::usedAll) : null;
        return new Options(marking, environment, sinks, when, flag(path, body, "assume_atomic_firing"),
                flag(path, body, "assume_atomic_nodes"));
    }

    private Arrivals arrivals(String path, @Nullable Object raw) {
        if ("always".equals(raw)) {
            throw new BlueprintException(path, "'always' is not supported in Java yet", "write {arrivals: k}");
        }
        Object n = mapping(path, raw, MODE).get("arrivals");
        String at = path + ".arrivals";
        if (!(n instanceof List<?> range)) return new Arrivals(0, integer(at, n, 1));
        if (range.size() != 2) throw new BlueprintException(at, "write arrivals: [min, max]", null);
        int min = integer(at + "[0]", range.get(0), 0);
        return new Arrivals(min, integer(at + "[1]", range.get(1), Math.max(min, 1)));
    }

    /** A place of the net a claim names; unlike an arc, a claim adds none. */
    private Place<?> used(String path, @Nullable Object raw) {
        String name = text(path, raw);
        Place<?> known = places.get(name);
        if (known == null) {
            throw new BlueprintException(path, "unknown place '" + name + "'", closest(name, places.keySet()).orElse(null));
        }
        return known;
    }

    private List<Place<?>> usedAll(String path, @Nullable Object raw) {
        return each(path, raw, this::used);
    }

    private interface Reader<T> {
        T read(String path, @Nullable Object raw);
    }

    private <T> Map<Place<?>, T> byPlace(String path, @Nullable Object raw, Reader<T> value) {
        var read = new LinkedHashMap<Place<?>, T>();
        named(path, raw).forEach((name, body) -> {
            String at = path + "." + name;
            read.put(used(at, name), value.read(at, body));
        });
        return read;
    }

    // ---- values

    private List<Place<?>> places(String path, @Nullable Object raw) {
        return each(path, raw, this::place);
    }

    /** One place name or a list of them. */
    private static List<Place<?>> each(String path, @Nullable Object raw, Reader<Place<?>> place) {
        if (raw instanceof String) return List.of(place.read(path, raw));
        List<Object> names = list(path, raw);
        var places = new ArrayList<Place<?>>();
        for (int i = 0; i < names.size(); i++) places.add(place.read(path + "[" + i + "]", names.get(i)));
        return places;
    }

    /** Text for people, which may be empty; {@code fallback} if there is none. */
    private static @Nullable String freeText(String path, @Nullable Object raw, @Nullable String fallback) {
        if (raw == null) return fallback;
        if (raw instanceof String s) return s;
        throw new BlueprintException(path, "expected text, got " + raw, null);
    }

    private static String text(String path, @Nullable Object raw) {
        if (raw instanceof String s && !s.isEmpty()) return s;
        throw new BlueprintException(path, "expected a name or text, got " + raw, null);
    }

    private static int integer(String path, @Nullable Object raw, int minimum) {
        if (raw instanceof Integer n && n >= minimum) return n;
        throw new BlueprintException(path, "expected a whole number"
                + (minimum == Integer.MIN_VALUE ? "" : " of at least " + minimum) + ", got " + raw, null);
    }

    private static @Nullable Boolean flag(String path, Map<String, Object> body, String key) {
        Object raw = body.get(key);
        if (!body.containsKey(key)) return null;
        if (raw instanceof Boolean b) return b;
        throw new BlueprintException(path + "." + key, "expected true or false, got " + raw, null);
    }

    @SuppressWarnings("unchecked")
    private static List<Object> list(String path, @Nullable Object raw) {
        if (raw == null) return List.of();
        if (raw instanceof List<?> list) return (List<Object>) list;
        throw new BlueprintException(path, "expected a list, got " + raw, null);
    }

    /** A mapping whose keys are names the file chooses. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> named(String path, @Nullable Object raw) {
        if (raw == null) return Map.of();
        if (!(raw instanceof Map<?, ?> map)) {
            throw new BlueprintException(path, "expected a mapping, got " + raw, null);
        }
        for (String name : ((Map<String, Object>) map).keySet()) {
            if (name.isEmpty() || name.contains("/")) {
                throw new BlueprintException(path + "." + name, "a name is not empty and has no '/'", null);
            }
        }
        return (Map<String, Object>) map;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> mapping(String path, @Nullable Object raw, Keys keys) {
        if (!(raw instanceof Map<?, ?> map)) {
            throw new BlueprintException(path, keys.what() + " is a mapping, got " + raw, null);
        }
        for (Object k : map.keySet()) {
            String key = (String) k;
            String at = path.isEmpty() ? key : path + "." + key;
            boolean code = keys == TOP && key.endsWith("_code") && known(keys, key.substring(0, key.length() - 5));  // ADK's <field>_code form
            if (code || keys.later().contains(key)) {
                throw new BlueprintException(at, "'" + key + "' is not supported in Java yet", null);
            }
            if (!keys.read().contains(key)) {
                throw new BlueprintException(at, "unknown key '" + key + "'",
                        closest(key, Stream.concat(keys.read().stream(), keys.later().stream()).toList())
                                .orElse("the keys are " + keys.read()));
            }
        }
        return (Map<String, Object>) map;
    }

    private static boolean known(Keys keys, String key) {
        return keys.read().contains(key) || keys.later().contains(key);
    }

    /**
     * Refuses, at any depth, a key that is not text, a key {@code args}
     * (ADK's web UI refuses a file with one) and an alias inside its own anchor.
     */
    private static void checkKeys(String path, @Nullable Object raw, List<Object> inside) {
        if (!(raw instanceof Map) && !(raw instanceof List)) return;
        if (inside.stream().anyMatch(outer -> outer == raw)) {
            throw new BlueprintException(path, "an alias inside its own anchor", null);
        }
        inside.add(raw);
        if (raw instanceof Map<?, ?> map) {
            map.forEach((key, child) -> {
                if (!(key instanceof String)) {
                    // Not printed if it is a collection: that may contain itself.
                    boolean scalar = !(key instanceof Map) && !(key instanceof Collection);
                    throw new BlueprintException(path, "the key " + (scalar ? key : "in brackets") + " is not text", "quote it");
                }
                String at = path.isEmpty() ? (String) key : path + "." + key;
                if ("args".equals(key)) {
                    throw new BlueprintException(at, "ADK's web UI refuses any key named 'args'", "rename it");
                }
                checkKeys(at, child, inside);
            });
        } else {
            List<?> list = (List<?>) raw;
            for (int i = 0; i < list.size(); i++) checkKeys(path + "[" + i + "]", list.get(i), inside);
        }
        inside.removeLast();
    }

    /** "did you mean" the choice at most two edits from {@code word}, if there is one. */
    private static Optional<String> closest(String word, Collection<String> choices) {
        return choices.stream().filter(c -> edits(word, c) <= Math.min(2, word.length() / 2))
                .min(java.util.Comparator.comparingInt((String c) -> edits(word, c)).thenComparing(c -> c))
                .map(c -> "did you mean '" + c + "'?");
    }

    private static int edits(String a, String b) {
        int[] row = new int[b.length() + 1];
        for (int j = 0; j < row.length; j++) row[j] = j;
        for (int i = 1; i <= a.length(); i++) {
            int diagonal = row[0];
            row[0] = i;
            for (int j = 1; j < row.length; j++) {
                int above = row[j];
                row[j] = Math.min(Math.min(above, row[j - 1]) + 1, diagonal + (a.charAt(i - 1) == b.charAt(j - 1) ? 0 : 1));
                diagonal = above;
            }
        }
        return row[b.length()];
    }
}
