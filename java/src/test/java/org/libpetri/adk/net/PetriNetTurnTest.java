package org.libpetri.adk.net;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.adk.apps.App;
import com.google.adk.events.Event;
import com.google.adk.runner.Runner;
import com.google.adk.sessions.InMemorySessionService;
import com.google.adk.sessions.Session;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import io.reactivex.rxjava3.core.Flowable;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIf;
import org.libpetri.adk.runner.SessionKey;
import org.libpetri.smt.SmtVerifier;

/** When a blueprint's turn ends, and how: on small nets, each written for one case. */
@Timeout(60)
public class PetriNetTurnTest {

    /** The nodes of the nets below. */
    public static final class Code {
        static final AtomicInteger tails = new AtomicInteger();
        static volatile CountDownLatch held = new CountDownLatch(0);

        public record Note(String text) {}

        public static void tail() throws InterruptedException {
            held.await();
            Thread.sleep(20);
            tails.incrementAndGet();
        }

        public static void fails() throws InterruptedException {
            held.await();
            throw new IllegalArgumentException("tail failed");
        }

        public static Object asks() throws InterruptedException {
            Thread.sleep(50);
            return FunctionNodes.requestInput("q", "sure?");
        }

        /** Recurses until the stack ends: an error RxJava takes as fatal. */
        public static int overflows() {
            return 1 + overflows();
        }

        public static String unlinked() {
            throw new NoClassDefFoundError("gone");
        }

        public static Map<String, Object> wrong() {
            return Map.of("txt", "misspelled");
        }
    }

    private final InMemorySessionService sessions = new InMemorySessionService();
    private ExecutorService orchestrator;
    private Session session;
    private PetriNet net;

    @BeforeEach
    void start() {
        orchestrator = Executors.newVirtualThreadPerTaskExecutor();
        session = sessions.createSession("app", "u").blockingGet();
        Code.tails.set(0);
        Code.held = new CountDownLatch(0);
    }

    @AfterEach
    void stop() {
        Code.held.countDown();
        net.close();
        orchestrator.shutdownNow();
    }

    static boolean z3Available() {
        return SmtVerifier.z3Available();
    }

    private PetriNet load(String body) {
        String nodes = "[tail, fails, asks, wrong, overflows, unlinked]".replaceAll("(\\w+)", "[.PetriNetTurnTest.Code.$1]");
        return net = PetriNet.builder("agent_class: org.libpetri.adk.net.PetriNet\nname: small\nnodes: " + nodes + "\n" + body,
                        "small.yaml", new CodeRefs("org.libpetri.adk.net", getClass().getClassLoader()))
                .orchestratorExecutor(orchestrator).build();
    }

    private Flowable<Event> turn(Node root) {
        return Runner.builder().app(App.builder().name("app").rootNode(root).build()).sessionService(sessions).build()
                .runAsync("u", session.id(), Content.builder().role("user").parts(Part.fromText("hi")).build());
    }

    private static Workflow flow(Node first, Node second) {
        return Workflow.builder().name("flow").edges(new Edge(Start.INSTANCE, first), new Edge(first, second)).build();
    }

    private static List<String> texts(List<Event> events) {
        return events.stream().flatMap(e -> e.content().map(Content::text).stream()).toList();
    }

    private static String causes(Throwable error) {
        var all = new StringBuilder();
        for (Throwable e = error; e != null; e = e.getCause()) all.append(e).append('\n');
        return all.toString();
    }

    @Test
    void the_turn_lasts_through_a_chain_of_runs_after_the_answer() {
        load("""
                places: {t1: {}, t2: {}, t3: {}, end: {}}
                transitions:
                  Answer: {in: [userIn], out: {and: [eventOut, t1]}, action: emit}
                  Tail1: {in: [t1], out: t2, node: tail}
                  Tail2: {in: [t2], out: t3, node: tail}
                  Tail3: {in: [t3], out: end, node: tail}
                """);
        for (int i = 1; i <= 20; i++) {
            assertThat(texts(turn(net).toList().blockingGet())).contains("hi");
            assertThat(Code.tails.get()).isEqualTo(3 * i);
        }
    }

    @Test
    void a_token_nothing_may_take_does_not_hold_the_turn() {
        load("""
                places: {stop: {}, inhibited: {}, unread: {}, never: {}}
                transitions:
                  Answer: {in: [userIn], out: {and: [eventOut, stop, inhibited, unread]}, action: emit}
                  Inhibited: {in: [inhibited], inhibit: [stop]}
                  Unread: {in: [unread], read: [never]}
                """);
        assertThat(texts(turn(net).toList().blockingGet())).containsExactly("hi");
    }

    @Test
    void closing_the_session_during_the_tail_lets_it_finish_inside_the_turn() throws Exception {
        load("""
                places: {t: {}, end: {}}
                transitions:
                  Answer: {in: [userIn], out: {and: [eventOut, t]}, action: emit}
                  Tail: {in: [t], out: end, node: tail}
                """);
        Code.held = new CountDownLatch(1);
        var answered = new CountDownLatch(1);
        var turn = turn(net).doOnNext(e -> {
            if (texts(List.of(e)).contains("hi")) answered.countDown();
        }).test();
        assertThat(answered.await(10, TimeUnit.SECONDS)).isTrue();
        var closing = Thread.ofVirtual().start(() -> net.close(SessionKey.from(session)));
        Thread.sleep(100);
        turn.assertNotComplete();
        Code.held.countDown();
        turn.awaitDone(10, TimeUnit.SECONDS).assertComplete().assertNoErrors();
        assertThat(Code.tails.get()).isEqualTo(1);
        closing.join();
    }

    @Test
    void a_net_at_rest_without_an_answer_fails_the_turn_and_the_next_one_runs() {
        // Answers every second turn: the first puts nothing on eventOut.
        load("""
                places: {later: {type: Content}, seen: {}, dropped: {}}
                transitions:
                  First: {in: [userIn], inhibit: [seen], out: {and: [later, seen]}}
                  Second: {in: [userIn], read: [seen], out: eventOut, action: emit}
                """);
        for (int i = 0; i < 2; i++) {
            var failed = assertThrows(Exception.class, () -> turn(net).toList().blockingGet());
            assertThat(causes(failed)).contains("net 'small' came to rest without an answer");
        }
    }

    @Test
    @EnabledIf("z3Available")
    void a_net_that_may_rest_without_an_answer_is_not_proven_with_eventOut_as_its_only_sink() {
        load("""
                places: {done: {}, go: {type: Content}}
                transitions:
                  Go: {in: [userIn], out: go}
                  Send: {in: [go], out: eventOut, action: emit}
                  Drop: {in: [go], reset: [done]}
                prove: {claims: [deadlock_free, {deadlock_free: {}, label: one, options: {initial_marking: {userIn: 1}}}]}
                """);
        var turns = net.verify().getFirst();
        assertThat(turns.scope()).isEqualTo("the first 2 turns, each input after the previous answer");
        assertThat(turns.violated()).isTrue();
    }

    @Test
    @EnabledIf("z3Available")
    void an_answer_of_the_first_turn_does_not_excuse_a_second_without_one() {
        load("""
                places: {seen: {}}
                transitions:
                  First: {in: [userIn], inhibit: [seen], out: {and: [eventOut, seen]}, action: emit}
                  Second: {in: [userIn, seen]}
                prove:
                  options: {sinks: [eventOut], sinks_when: {eventOut: [seen]}}
                  claims: [deadlock_free]
                """);
        assertThat(net.verify().getFirst().violated()).isTrue();
        assertThat(texts(turn(net).toList().blockingGet())).contains("hi");
        assertThrows(Exception.class, () -> turn(net).toList().blockingGet());
    }

    @Test
    @EnabledIf("z3Available")
    void a_second_answer_of_the_first_turn_does_not_excuse_a_second_turn_without_one() {
        String twice = """
                places: {seen: {}, a: {type: Content}, b: {type: Content}}
                transitions:
                  First: {in: [userIn], inhibit: [seen], out: {and: [a, b, seen]}}
                  A: {in: [a], out: eventOut, action: emit}
                  B: {in: [b], out: eventOut, action: emit}
                  Second: {in: [userIn, seen], out: SECOND}
                prove:
                  options: {sinks: [eventOut], sinks_when: {eventOut: [seen]}}
                  claims: [deadlock_free]
                """;
        load(twice.replace("SECOND", "seen"));
        assertThat(net.verify().getFirst().violated()).isTrue();
        assertThat(texts(turn(net).toList().blockingGet())).contains("hi");
        assertThrows(Exception.class, () -> turn(net).toList().blockingGet());
        // The first turn's second answer is dropped, as at run time, and strands nothing.
        load(twice.replace("SECOND", "{and: [seen, a]}"));
        assertThat(net.verify().getFirst().proven()).isTrue();
    }

    @Test
    void a_node_that_asks_for_input_after_the_answer_fails_the_turn_instead_of_stalling_the_workflow() {
        load("""
                places: {t: {}, end: {}}
                transitions:
                  Answer: {in: [userIn], out: {and: [eventOut, t]}, action: emit}
                  Ask: {in: [t], out: end, node: asks}
                """);
        var after = FunctionNodes.of("after", Object.class, String.class, (ctx, in) -> "after");
        var failed = assertThrows(Exception.class,
                () -> turn(flow(net, after)).toList().blockingGet());
        assertThat(causes(failed)).contains("node 'asks' asked for input");
    }

    @Test
    void an_input_the_net_cannot_take_fails_the_turn_and_keeps_the_net() {
        load("transitions: {Echo: {in: [userIn], out: eventOut, action: emit}}\n");
        turn(net).blockingSubscribe();
        var before = net.runner(SessionKey.from(session)).orElseThrow();
        for (Object bad : List.of(42, Map.of("txt", "misspelled"))) {
            var gives = FunctionNodes.of("gives", Object.class, Object.class, (ctx, in) -> bad);
            var failed = assertThrows(Exception.class,
                    () -> turn(flow(gives, net)).toList().blockingGet());
            assertThat(causes(failed)).contains("net 'small' takes text or a Content");
        }
        assertThat(net.runner(SessionKey.from(session)).orElseThrow()).isSameInstanceAs(before);
        assertThat(texts(turn(net).toList().blockingGet())).contains("hi");
    }

    @Test
    void a_node_output_with_a_field_its_place_does_not_have_fails_naming_it() {
        load("""
                places: {note: {type: .PetriNetTurnTest.Code.Note}}
                transitions:
                  Make: {in: [userIn], out: note, node: wrong}
                  Send: {in: [note], out: eventOut, action: emit}
                """);
        var failed = assertThrows(Exception.class, () -> turn(net).toList().blockingGet());
        assertThat(causes(failed)).contains("gave no Note for place 'note': a Note has no field [txt]");
    }

    @Test
    void a_fatal_error_in_a_node_fails_the_turn_instead_of_hanging_it() {
        for (String node : List.of("overflows", "unlinked")) {
            if (net != null) net.close();
            load("""
                    places: {t: {type: object}}
                    transitions:
                      Run: {in: [userIn], out: t, node: %s}
                      Send: {in: [t], out: eventOut, action: emit}
                    """.formatted(node));
            var failed = assertThrows(Exception.class,
                    () -> turn(net).timeout(20, TimeUnit.SECONDS).toList().blockingGet());
            assertThat(causes(failed)).contains(node.equals("overflows") ? "StackOverflowError" : "NoClassDefFoundError: gone");
        }
    }

    @Test
    void the_answer_is_the_nets_output() {
        load("transitions: {Echo: {in: [userIn], out: eventOut, action: emit}}\n");
        var after = FunctionNodes.of("after", Content.class, String.class, (ctx, in) -> "after " + in.text());
        var events = turn(flow(net, after)).toList().blockingGet();
        assertThat(events.getLast().output().orElseThrow()).isEqualTo("after hi");
    }

    @Test
    void a_failure_after_the_answer_is_not_the_next_turns() {
        load("""
                places: {t: {}, end: {}}
                transitions:
                  Answer: {in: [userIn], out: {and: [eventOut, t]}, action: emit}
                  Fail: {in: [t], out: end, node: fails}
                """);
        for (int i = 0; i < 5; i++) assertThat(texts(turn(net).toList().blockingGet())).contains("hi");
    }
}
