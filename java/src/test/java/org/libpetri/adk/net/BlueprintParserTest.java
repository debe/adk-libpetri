package org.libpetri.adk.net;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.adk.agents.Context;
import com.google.adk.utils.ComponentRegistry;
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.JoinNode;
import com.google.genai.types.Content;
import io.reactivex.rxjava3.core.Single;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.libpetri.adk.net.Blueprint.Kind;

/** What a blueprint file may say, and the error, at its key path, for what it may not. */
public class BlueprintParserTest {

    /** Code the files below name. */
    public static final class Code {
        public static final FunctionNode<String, String> HELD =
                FunctionNodes.of("held", String.class, String.class, (ctx, in) -> in);
        public static final JoinNode JOIN = JoinNode.builder().name("join").build();
        public static final String TEXT = "text";

        public record Draft(String text) {}

        public static Draft draft(Content in) {
            return new Draft(in.text());
        }

        public static Draft both(Context ctx, Content in) {
            return new Draft(ctx.invocationId());
        }

        public static void quiet() {}

        public static String twice(String a) {
            return a;
        }

        public static String twice(Integer a) {
            return "" + a;
        }

        public static String wide(String a, String b) {
            return a + b;
        }

        public static Single<String> later() {
            return Single.just("late");
        }

        static String hidden() {
            return "";
        }
    }

    static final class Hidden {
        public static String make() {
            return "";
        }

        public record Draft(String text) {}
    }

    private static final String NODES = "nodes: [[.BlueprintParserTest.Code.draft]]\n";
    private static final String PLACES = "places: {drafted: {type: .BlueprintParserTest.Code.Draft}, seen: {}}\n";
    private static final String TRANSITIONS = """
            transitions:
              Draft: {in: [userIn], out: {and: [drafted, seen]}, node: draft}
              Send: {in: [drafted, seen], out: eventOut, action: emit}
            """;
    private static final String PROVE = "prove: {options: {initial_marking: {userIn: 1}}, claims: [deadlock_free]}\n";

    private static Blueprint parse(String body) {
        return parseFile("agent_class: org.libpetri.adk.net.PetriNet\nname: answer\n" + body);
    }

    private static Blueprint parseFile(String text) {
        return BlueprintParser.parse(text, "test.yaml",
                new CodeRefs("org.libpetri.adk.net", BlueprintParserTest.class.getClassLoader()));
    }

    private static BlueprintException refused(String body) {
        return assertThrows(BlueprintException.class, () -> parse(body));
    }

    @Test
    void a_file_gives_its_net_its_plans_and_its_claims() {
        var blueprint = parse(NODES + PLACES + TRANSITIONS + PROVE);
        assertThat(blueprint.name()).isEqualTo("answer");
        assertThat(blueprint.structure().places().stream().map(p -> p.name()).toList())
                .containsExactly("userIn", "eventOut", "drafted", "seen");
        assertThat(blueprint.plans().get("Draft").kind()).isEqualTo(Kind.NODE);
        assertThat(blueprint.plans().get("Draft").node().name()).isEqualTo("draft");
        assertThat(blueprint.plans().get("Send").kind()).isEqualTo(Kind.EMIT);
        assertThat(blueprint.claims().getFirst().label()).isEqualTo("deadlock_free");
    }

    @Test
    void every_arc_and_the_priority_reach_the_net_and_the_plan() {
        var blueprint = parse(NODES + """
                description: what it does
                places: {a: {type: Content}, b: {type: str}, c: {type: }, d: {}, spare: {}, drafted: {type: .BlueprintParserTest.Code.Draft}}
                transitions:
                  T: {in: [a], read: [b, c], inhibit: [d], reset: [drafted], out: drafted, priority: 7, node: draft}
                  Echo: {in: [userIn], out: eventOut, action: emit}
                prove:
                  options: {initial_marking: {userIn: 1}, assume_atomic_firing: true, assume_atomic_nodes: true, sinks_when: {c: [d]}}
                  claims: [{deadlock_free: {}, label: ""}]
                """);
        var t = blueprint.structure().transitions().stream().filter(x -> x.name().equals("T")).findFirst().orElseThrow();
        assertThat(t.inputSpecs().stream().map(a -> a.place().name()).toList()).containsExactly("a");
        assertThat(t.reads().stream().map(a -> a.place().name()).toList()).containsExactly("b", "c");
        assertThat(t.inhibitors().stream().map(a -> a.place().name()).toList()).containsExactly("d");
        assertThat(t.resets().stream().map(a -> a.place().name()).toList()).containsExactly("drafted");
        assertThat(t.outputPlaces().stream().map(p -> p.name()).toList()).containsExactly("drafted");
        assertThat(t.priority()).isEqualTo(7);
        assertThat(blueprint.plans().get("T").reads().stream().map(p -> p.name()).toList()).containsExactly("b");
        assertThat(blueprint.structure().places().stream().map(p -> p.name()).toList()).contains("spare");
        assertThat(blueprint.description()).isEqualTo("what it does");
        var claim = blueprint.claims().getFirst();
        assertThat(claim.label()).isEqualTo("deadlock_free");
        assertThat(claim.options().sinksWhen()).hasSize(1);
    }

    /** As PyYAML reads them; Jackson's YAML mapper would read {@code *held} as the text "held". */
    @Test
    void aliases_and_merge_keys_mean_what_they_stand_for() {
        var blueprint = parse("""
                places: {a: {}, b: {}, held: {}}
                transitions:
                  One: &one {in: [userIn], inhibit: &held [a, b], out: eventOut, action: emit}
                  Two: {in: [userIn], inhibit: *held, out: eventOut, action: emit}
                  Three: {<<: *one, priority: 3}
                """);
        for (var t : blueprint.structure().transitions()) {
            assertThat(t.inhibitors().stream().map(a -> a.place().name()).toList()).containsExactly("a", "b");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"---\ntransitions: {}\n", "...\n---\nmore: 1\n", "} left: [\n", "x: !foo eventOut\n",
            "places: {~: {}}\n", "places: {5: {}}\n", "places: &p {a: *p}\n",
            "description: ._\n", "description: !!binary '@@@'\n", "places: !!map x\n", "places: &a {? [*a] : {}}\n",
            "prove: {claims: [{args: 1}]}\n", "foo_code: x\n"})
    void what_is_not_one_plain_document_is_refused(String more) {
        refused(echo("") + more);
    }

    @Test
    void what_libpetri_will_not_build_is_refused_at_its_transition() {
        assertThat(refused("places: {a: {}}\n" + echo("  T: {in: [a, a]}\n")).path()).isEqualTo("transitions.T");
    }

    @Test
    void an_args_key_in_a_list_is_named_by_its_path() {
        assertRefused(refused(echo("") + "prove: {claims: [{args: 1}]}\n"), "prove.claims[0].args", "named 'args'");
    }

    @Test
    void an_empty_name_and_an_array_type_are_refused() {
        assertRefused(refused("places: {'': {}}\n" + echo("")), "places.", "is not empty");
        assertRefused(refused("places: {a: {type: '[Ljava.lang.String;'}}\n" + echo("")), "places.a.type",
                "cannot be a place's type");
    }

    @Test
    void a_name_that_is_no_identifier_is_refused() {
        var refused = assertThrows(BlueprintException.class, () -> parseFile(
                "agent_class: org.libpetri.adk.net.PetriNet\nname: my-net\n" + echo("")));
        assertRefused(refused, "name", "is not an identifier");
    }

    @Test
    void a_node_may_come_from_adks_component_registry() {
        ComponentRegistry.getInstance().register("blueprint_parser_test_node", Code.HELD);
        assertThat(parse("nodes: [[blueprint_parser_test_node]]\n" + echo("")).structure().transitions()).hasSize(1);
        assertRefused(refused("nodes: [[blueprint_parser_test_node], [.BlueprintParserTest.Code.HELD]]\nbad: 1\n" + echo("")),
                "bad", "unknown key");
        assertThat(parse("nodes: [[blueprint_parser_test_node], [.BlueprintParserTest.Code.HELD]]\n" + echo(""))
                .structure().transitions()).hasSize(1);
    }

    @Test
    void json_is_read_as_yaml_is() {
        var blueprint = parseFile("""
                {"agent_class": "org.libpetri.adk.net.PetriNet", "name": "answer",
                 "transitions": {"Echo": {"in": ["userIn"], "out": "eventOut", "action": "emit"}}}""");
        assertThat(blueprint.plans()).containsKey("Echo");
    }

    @Test
    void an_undeclared_type_makes_a_unit_place() {
        var seen = parse(NODES + "places:\n  drafted: {type: .BlueprintParserTest.Code.Draft}\n  seen:\n" + TRANSITIONS).structure().places().stream()
                .filter(p -> p.name().equals("seen")).findFirst().orElseThrow();
        assertThat(seen.tokenType()).isEqualTo(Void.class);
    }

    /** Every key of the format (ADR 0008) this port does not read is refused by name, never ignored. */
    @ParameterizedTest
    @ValueSource(strings = {"env", "ports", "subnets", "turn", "rerun_on_resume", "wait_for_output", "retry_config",
            "timeout", "input_schema", "output_schema", "state_schema", "name_code", "places_code"})
    void a_top_level_key_java_does_not_read_yet_is_refused(String key) {
        var refused = refused(NODES + PLACES + TRANSITIONS + key + ": {}\n");
        assertThat(refused.path()).isEqualTo(key);
        assertThat(refused).hasMessageThat().contains("test.yaml: " + key + ": '" + key + "' is not supported in Java yet");
    }

    @ParameterizedTest
    @ValueSource(strings = {"turnPermit", "turnAbort", "llmRequest", "llmResponse", "toolCalls", "toolResults",
            "transfer", "legacySessionWrite", "endInvocation", "turnFailed"})
    void a_place_with_a_meaning_java_does_not_give_it_yet_is_refused(String place) {
        assertRefused(refused("places: {" + place + ": {}}\n" + echo("")), "places." + place, "not supported in Java yet");
        assertRefused(refused(echo("  T: {in: [" + place + "]}\n")), "transitions.T.in[0]", "not supported in Java yet");
    }

    @ParameterizedTest
    @ValueSource(strings = {"int", "float", "bool", "dict", "list", "LlmRequest", "LlmResponse", "ToolCalls",
            "ToolResults", "TransferTarget", "NodeError"})
    void a_type_java_does_not_read_yet_is_refused(String type) {
        assertRefused(refused("places: {seen: {type: " + type + "}}\n" + echo("")), "places.seen.type",
                "type '" + type + "' is not supported in Java yet");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "seen: {seed: 1}                       | places.seen.seed          | not supported in Java yet",
            "seen: {type: Contnt}                  | places.seen.type          | did you mean 'Content'?",
            "seen: {type: .Nowhere}                | places.seen.type          | no class 'org.libpetri.adk.net.Nowhere'",
            "seen: {type: .BlueprintParserTest.Hidden.Draft} | places.seen.type | not public",
            "seen: {type: java.util.List}          | places.seen.type          | cannot be a place's type",
            "seen: {typ: str}                      | places.seen.typ           | did you mean 'type'?",
            "turnAbort: {}                         | places.turnAbort          | not supported in Java yet",
            "userIn: {type: str}                   | places.userIn.type        | another type for userIn",
            "eventOut: {type: str}                 | places.eventOut.type      | another type for eventOut",
            "a/b: {}                               | places.a/b                | no '/'",
            "args: {}                              | places.args               | refuses any key named 'args'"})
    void a_place_it_cannot_make_is_refused(String place, String path, String message) {
        assertRefused(refused("places: {" + place + "}\n" + echo("")), path, message);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "timing: {delayed: 5}                | transitions.T.timing   | not supported in Java yet",
            "match: {a: self}                    | transitions.T.match    | not supported in Java yet",
            "relay: {a: self}                    | transitions.T.relay    | not supported in Java yet",
            "mint: [a]                           | transitions.T.mint     | not supported in Java yet",
            "in: [{place: a, count: 2}]          | transitions.T.in[0].count    | not supported in Java yet",
            "in: [{place: a, at_least: 2}]       | transitions.T.in[0].at_least | not supported in Java yet",
            "in: [{place: a, all: true}]         | transitions.T.in[0].all      | not supported in Java yet",
            "in: [a], out: {xor: [a, b]}         | transitions.T.out.xor        | not supported in Java yet",
            "in: [a], out: {timeout: 5, child: a} | transitions.T.out.timeout   | not supported in Java yet",
            "in: [a], out: {child: a}            | transitions.T.out.child      | not supported in Java yet",
            "in: [a], out: [a, b]                | transitions.T.out      | write {and: [a, b]}",
            "in: [a], out: {and: []}             | transitions.T.out.and  | at least one output",
            "out: a                              | transitions.T.in       | fires without end",
            "in: [other]                         | transitions.T.in[0]    | declare it under places:",
            "in: [usrIn]                         | transitions.T.in[0]    | did you mean 'userIn'?",
            "in: [turnPermit]                    | transitions.T.in[0]    | not supported in Java yet",
            "in: [eventOut]                      | transitions.T.in       | no transition may consume",
            "in: [a], read: [eventOut]           | transitions.T.read     | no transition may consume",
            "in: [a], inhibit: eventOut          | transitions.T.inhibit  | no transition may consume",
            "in: [a], node: nobody               | transitions.T.node     | unknown node 'nobody'",
            "in: [a], node: draft, action: emit  | transitions.T          | at most one action",
            "in: [a], action: fold               | transitions.T.action   | use emit or move",
            "in: [a], out: s, action: emit       | transitions.T.in       | consumes none",
            "in: [a], out: s                     | transitions.T.in       | consumes none",
            "in: [s, u], out: s                  | transitions.T.in       | consumes [s, u]",
            "in: [s], out: d                     | transitions.T.out      | takes Draft, but it would get String",
            "in: [s], out: s, action: emit       | transitions.T.out      | takes String, but it would get Event",
            "in: [a], priority: high             | transitions.T.priority | expected a whole number",
            "in: [a], out: {xo: [a, b]}          | transitions.T.out.xo  | did you mean 'xor'?",
            "in: [a], timng: {delayed: 5}        | transitions.T.timng    | did you mean 'timing'?",
            "in: [eventOut], inhibit: [eventOut] | transitions.T.in       | no transition may consume",
            "in: [a], prio: 1                    | transitions.T.prio     | the keys are",
            "in: [a], read: 5                    | transitions.T.read     | expected a list"})
    void a_transition_it_cannot_make_is_refused(String body, String path, String message) {
        String places = "places: {a: {}, b: {}, s: {type: str}, u: {type: str}, "
                + "d: {type: .BlueprintParserTest.Code.Draft}}\n";
        assertRefused(refused(NODES + places + echo("  T: {" + body + "}\n")), path, message);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "[.BlueprintParserTest.Code.nothing]  | nodes[0]    | has no public static 'nothing'",
            "[.BlueprintParserTest.Code.hidden]   | nodes[0]    | has no public static 'hidden'",
            "[.BlueprintParserTest.Code.twice]    | nodes[0]    | more than one public static 'twice'",
            "[.BlueprintParserTest.Code.wide]     | nodes[0]    | takes more than one input",
            "[.BlueprintParserTest.Code.later]    | nodes[0]    | returns before its work is done",
            "[.BlueprintParserTest.Code.TEXT]     | nodes[0]    | is a java.lang.String",
            "[.BlueprintParserTest.Code.JOIN]     | nodes[0]    | only function nodes",
            "[.Nowhere.draft]                     | nodes[0]    | names no node",
            "[.refs.Refs.inherited]               | nodes[0]    | NotPublic is not public",
            "[.refs.Refs.instance]                | nodes[0]    | has no public static 'instance'",
            "[.refs.Refs.instanceField]           | nodes[0]    | has no public static 'instanceField'",
            "[.refs.Refs.supplies]                | nodes[0]    | cannot make a node of '.refs.Refs.supplies'",
            "[.refs.Refs.Broken.NODE]             | nodes[0]    | cannot make a node of '.refs.Refs.Broken.NODE'",
            "[.BlueprintParserTest.Hidden.Draft]  | nodes[0]    | has no public static 'Draft'",
            "[.BlueprintParserTest.Hidden.make]   | nodes[0]    | Hidden is not public",
            "[null]                               | nodes[0]    | expected a node ref",
            "[nowhere]                            | nodes[0]    | names no node",
            "[child.yaml]                         | nodes[0]    | YAML file are not supported in Java yet",
            "[{agent_class: LlmAgent}]            | nodes[0]    | inline nodes are not supported in Java yet",
            ".BlueprintParserTest.Code.draft      | nodes[0]    | write - [.BlueprintParserTest.Code.draft]",
            "[.BlueprintParserTest.Code.draft, .BlueprintParserTest.Code.draft] | nodes[0][1] | two nodes are named 'draft'"})
    void a_node_it_cannot_run_is_refused(String entry, String path, String message) {
        assertRefused(refused("nodes:\n  - " + entry + "\n" + echo("")), path, message);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "on_load: true                                | prove.on_load                | not supported in Java yet",
            "claims: [{unreachable: [seen]}]              | prove.claims[0].unreachable  | not supported in Java yet",
            "claims: [{mutual_exclusion: [seen]}]         | prove.claims[0].mutual_exclusion | not supported in Java yet",
            "claims: [{joined_or_dead_lettered: seen}]    | prove.claims[0].joined_or_dead_lettered | not supported in Java yet",
            "claims: [{quiescent_count: {}}]              | prove.claims[0].quiescent_count | not supported in Java yet",
            "claims: [{terminates_at_sink: [seen]}]       | prove.claims[0].terminates_at_sink | not supported in Java yet",
            "claims: [{name_aligned: [seen]}]             | prove.claims[0].name_aligned | not supported in Java yet",
            "claims: [{quiescent_name_aligned: [seen]}]   | prove.claims[0].quiescent_name_aligned | not supported in Java yet",
            "claims: [{contract: {}}]                     | prove.claims[0].contract     | not supported in Java yet",
            "claims: [deadlock_fre]                       | prove.claims[0]              | did you mean 'deadlock_free'?",
            "claims: [terminates_at_sink]                 | prove.claims[0]              | not supported in Java yet",
            "claims: [{deadlock_free: false}]             | prove.claims[0].deadlock_free | takes no arguments",
            "claims: [{deadlock_free: {}, place_bound: {place: seen, bound: 1}}] | prove.claims[0] | names exactly one",
            "claims: [{deadlock_free: {}, options: {sinks: [turnPermit]}}] | prove.claims[0].options.sinks[0] | unknown place",
            "claims: [{deadlock_free: {}, options: {assume_atomic_firing: 1}}] | prove.claims[0].options.assume_atomic_firing | true or false",
            "options: {environment: {userIn: {arrivals: [1]}}} | prove.options.environment.userIn.arrivals | write arrivals: [min, max]",
            "options: {environment: {userIn: {arrivals: [1, 2, 3]}}} | prove.options.environment.userIn.arrivals | write arrivals: [min, max]",
            "options: {environment: {userIn: {arrivals: [0, 0]}}} | prove.options.environment.userIn.arrivals[1] | of at least 1",
            "claims: [{label: x}]                         | prove.claims[0]              | names exactly one",
            "claims: [{place_bound: {place: seen}}]       | prove.claims[0].place_bound  | write {place: p, bound: n}",
            "claims: [{place_bound: {place: sen, bound: 1}}] | prove.claims[0].place_bound.place | did you mean 'seen'?",
            "claims: [{place_bound: {place: seen, bound: -1}}] | prove.claims[0].place_bound.bound | of at least 0",
            "options: {budget_places: [seen]}             | prove.options.budget_places  | not supported in Java yet",
            "options: {nu_max_classes: 1}                 | prove.options.nu_max_classes | not supported in Java yet",
            "options: {enumeration_max_classes: 1}        | prove.options.enumeration_max_classes | not supported in Java yet",
            "options: {environment: {userIn: always}}     | prove.options.environment.userIn | not supported in Java yet",
            "options: {environment: {userIn: {bounded: 1}}} | prove.options.environment.userIn.bounded | not supported in Java yet",
            "options: {environment: {userIn: {arrivals: 0}}} | prove.options.environment.userIn.arrivals | of at least 1",
            "options: {environment: {userIn: {arrivals: [2, 1]}}} | prove.options.environment.userIn.arrivals[1] | of at least 2",
            "options: {environment: {seen: {arrivals: 1}}} | prove.options.environment.seen | only userIn"})
    void a_claim_it_cannot_check_is_refused(String prove, String path, String message) {
        String options = prove.contains("options") ? "" : "options: {initial_marking: {userIn: 1}}, ";
        assertRefused(refused(NODES + PLACES + TRANSITIONS + "prove: {" + options + prove + "}\n"), path, message);
    }

    /** A claim about a net nothing enters holds of nothing, so it is refused rather than proven. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "{initial_marking: {eventOut: 1}} | puts an answer on eventOut",
            "{initial_marking: {userIn: 0}}   | every claim would hold",
            "{environment: {}}                | every claim would hold",
            "{initial_marking: {userIn: 1}, assume_atomic_firing: true} | add assume_atomic_nodes: true"})
    void a_claim_that_would_hold_of_nothing_is_refused(String options, String message) {
        assertRefused(refused(NODES + PLACES + TRANSITIONS + "prove: {options: " + options + ", claims: [deadlock_free]}\n"),
                "prove.claims[0]", message);
    }

    @Test
    void a_claims_own_options_replace_the_shared_ones_key_by_key() {
        var claim = parse(NODES + PLACES + TRANSITIONS + """
                prove:
                  options: {initial_marking: {userIn: 1}, sinks: [eventOut]}
                  claims:
                    - deadlock_free:
                      options: {initial_marking: {}, environment: {userIn: {arrivals: 3}}}
                """).claims().getFirst();
        assertThat(claim.options().initialMarking()).isEmpty();
        assertThat(claim.options().sinks()).hasSize(1);
        assertThat(claim.options().environment().values()).containsExactly(new Blueprint.Arrivals(0, 3));
    }

    @Test
    void a_net_no_input_enters_or_no_answer_leaves_is_refused() {
        assertThat(refused("places: {a: {}}\ntransitions: {T: {in: [a]}}\n")).hasMessageThat().contains("consumes userIn");
        assertThat(refused("transitions: {T: {in: [userIn]}}\n")).hasMessageThat().contains("no turn would have one");
        assertThat(refused("transitions: {}\n")).hasMessageThat().contains("at least one transition");
    }

    @Test
    void a_file_that_is_no_java_blueprint_is_refused() {
        assertThat(assertThrows(BlueprintException.class, () -> parseFile("agent_class: adk_libpetri.net.PetriNet\n")))
                .hasMessageThat().contains("write agent_class: org.libpetri.adk.net.PetriNet");
        assertThat(assertThrows(BlueprintException.class, () -> parseFile("a: [")))
                .hasMessageThat().contains("not valid YAML or JSON");
        assertThat(assertThrows(BlueprintException.class, () -> parseFile("[]"))).hasMessageThat().contains("is a mapping");
        assertThat(assertThrows(BlueprintException.class, () -> parse("blueprint_version: 2\n")).path())
                .isEqualTo("blueprint_version");
        assertThat(refused("name: other\n" + echo(""))).hasMessageThat().contains("duplicate key");
    }

    @Test
    void a_method_becomes_a_node_of_its_name_and_a_field_keeps_its_own() {
        var refs = new CodeRefs("org.libpetri.adk.net", getClass().getClassLoader());
        for (var node : Map.of("both", "both", "quiet", "quiet", "HELD", "held").entrySet()) {
            assertThat(refs.node("nodes[0]", ".BlueprintParserTest.Code." + node.getKey()).name()).isEqualTo(node.getValue());
        }
        assertThat(refs.node("nodes[0]", "org.libpetri.adk.net.BlueprintParserTest.Code.draft").name()).isEqualTo("draft");
    }

    @Test
    void a_file_outside_the_classpath_needs_full_names(@TempDir Path dir) throws Exception {
        String head = "agent_class: org.libpetri.adk.net.PetriNet\nname: answer\n";
        Path file = dir.resolve("net.yaml");
        Files.writeString(file, head + NODES + PLACES + TRANSITIONS);
        var refused = assertThrows(BlueprintException.class, () -> PetriNet.builder(file));
        assertThat(refused).hasMessageThat().contains("not on the classpath. Fix: write the full name");
        Files.writeString(file, head + (NODES + PLACES + TRANSITIONS).replace(".BlueprintParserTest",
                "org.libpetri.adk.net.BlueprintParserTest"));
        try (var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor();
             var net = PetriNet.builder(file).orchestratorExecutor(executor).build()) {
            assertThat(net.net().transitions()).hasSize(2);
        }
        assertThrows(BlueprintException.class, () -> PetriNet.builder(dir.resolve("missing.yaml")));
        for (String name : List.of("missing.yaml", "../net.yaml", "/net.yaml")) {
            assertThrows(BlueprintException.class, () -> PetriNet.builder(getClass(), name));
        }
    }

    private static String echo(String more) {
        return "transitions:\n  Echo: {in: [userIn], out: eventOut, action: emit}\n" + more;
    }

    private static void assertRefused(BlueprintException refused, String path, String message) {
        assertThat(refused.path()).isEqualTo(path);
        assertThat(refused).hasMessageThat().contains(message);
        assertThat(refused).hasMessageThat().startsWith("test.yaml: " + path + ": ");
    }
}
