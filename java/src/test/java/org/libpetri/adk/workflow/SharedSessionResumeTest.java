package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;

import com.google.adk.agents.RunConfig;
import com.google.adk.apps.App;
import com.google.adk.events.Event;
import com.google.adk.runner.Runner;
import com.google.adk.sessions.BaseSessionService;
import com.google.adk.sessions.GetSessionConfig;
import com.google.adk.sessions.InMemorySessionService;
import com.google.adk.sessions.ListEventsResponse;
import com.google.adk.sessions.ListSessionsResponse;
import com.google.adk.sessions.Session;
import com.google.adk.workflow.Edge;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.Start;
import com.google.adk.workflow.Workflow;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Maybe;
import io.reactivex.rxjava3.core.Notification;
import io.reactivex.rxjava3.core.Single;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * The resume refusal over a session service that hands back one shared
 * {@code Session} object per session (ADR 0014 decision 2): the refusal's
 * verdict is kept per invocation, so a refused resume does not refuse the
 * fresh turns that follow on the same object.
 */
class SharedSessionResumeTest {

    @RegisterExtension
    final NetHealth health = new NetHealth();

    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    @AfterEach
    void shutdown() {
        executor.shutdownNow();
    }

    /** Caches one {@code Session} object per id, as some stores do. */
    private static final class SharedSessions implements BaseSessionService {
        private final InMemorySessionService inner = new InMemorySessionService();
        private final Map<String, Session> cache = new ConcurrentHashMap<>();

        @Override
        public Single<Session> createSession(String app, String user,
                                             @Nullable ConcurrentMap<String, Object> state, @Nullable String id) {
            return inner.createSession(app, user, state, id);
        }

        @Override
        public Maybe<Session> getSession(String app, String user, String id, Optional<GetSessionConfig> config) {
            Session hit = cache.get(id);
            return hit != null ? Maybe.just(hit) : inner.getSession(app, user, id, config).doOnSuccess(s -> cache.put(id, s));
        }

        @Override
        public Single<ListSessionsResponse> listSessions(String app, String user) {
            return inner.listSessions(app, user);
        }

        @Override
        public Completable deleteSession(String app, String user, String id) {
            return inner.deleteSession(app, user, id);
        }

        @Override
        public Single<ListEventsResponse> listEvents(String app, String user, String id) {
            return inner.listEvents(app, user, id);
        }

        @Override
        public Single<Event> appendEvent(Session session, Event event) {
            return inner.appendEvent(session, event);
        }
    }

    private static Content user(String text) {
        return Content.builder().role("user").parts(List.of(Part.fromText(text))).build();
    }

    /** START -> greet -> shout, where shout fails on its first run. */
    private static Workflow workflow(AtomicInteger shouts) {
        var greet = FunctionNodes.of("greet", Content.class, String.class, (ctx, in) -> "hello " + in.text());
        var shout = FunctionNodes.of("shout", String.class, String.class, (ctx, in) -> {
            if (shouts.getAndIncrement() == 0) {
                throw new IllegalArgumentException("shout failed");
            }
            return in.toUpperCase(Locale.ROOT);
        });
        return Workflow.builder().name("wf").edges(new Edge(Start.INSTANCE, greet), new Edge(greet, shout)).build();
    }

    private static List<Notification<Event>> call(io.reactivex.rxjava3.core.Flowable<Event> events) {
        return events.materialize().toList().timeout(10, TimeUnit.SECONDS).blockingGet();
    }

    @Test
    void a_refused_resume_does_not_refuse_the_next_fresh_turns() {
        var sessions = new SharedSessions();
        var shouts = new AtomicInteger();
        sessions.createSession("app", "u", (ConcurrentMap<String, Object>) null, "s").blockingGet();
        // A failed turn, then a restart: a new node instance, the same cached object.
        try (var before = PetriWorkflow.builder(workflow(shouts)).orchestratorExecutor(executor).executorFactory(health.factory()).build()) {
            var r1 = Runner.builder().app(App.builder().name("app").rootNode(before).build())
                    .sessionService(sessions).build();
            var failed = call(r1.runAsync("u", "s", user("ada"), RunConfig.builder().build()));
            assertThat(failed.stream().anyMatch(Notification::isOnError)).isTrue();
            String invocation = failed.stream().filter(Notification::isOnNext)
                    .map(n -> n.getValue().invocationId()).findFirst().orElseThrow();
            try (var after = PetriWorkflow.builder(workflow(shouts)).orchestratorExecutor(executor).executorFactory(health.factory()).build()) {
                var r2 = Runner.builder().app(App.builder().name("app").rootNode(after).build())
                        .sessionService(sessions).build();
                var resumed = call(r2.runAsync("u", "s", invocation, null, RunConfig.builder().build(), null));
                assertThat(resumed.stream().filter(Notification::isOnError).map(Notification::getError).findFirst()
                        .orElseThrow()).isInstanceOf(UnsupportedOperationException.class);
                for (String turn : List.of("bob", "cy")) {
                    var fresh = call(r2.runAsync("u", "s", user(turn), RunConfig.builder().build()));
                    assertThat(fresh.stream().filter(Notification::isOnError).toList()).isEmpty();
                    assertThat(fresh.stream().filter(Notification::isOnNext)
                            .map(n -> n.getValue().output().orElse(null)).toList()).contains("HELLO " + turn.toUpperCase(Locale.ROOT));
                }
            }
        }
    }
}
