package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertWithMessage;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.libpetri.adk.runner.PetriRunner;
import org.libpetri.event.EventStore;
import org.libpetri.event.NetEvent;

/**
 * Fails a test whose compiled nets had a transition failure. Every workflow
 * parity and clock test registers it and builds its {@code PetriWorkflow}s
 * with {@link #factory}.
 *
 * <p>A runner's {@code failures()} stream carries two events, a
 * {@code TransitionFailed} and a {@code TransitionTimedOut}
 * ({@code EventStoreToFlowableBridge}), and on either one {@code NetNodeBase}
 * discards the session's runner, so the next turn runs on a fresh net. A
 * fresh net answers like a healthy one, so a test that checks only answers
 * and markings passes over a broken one. This extension records those two
 * events from the event store the stream reads, and fails the test, after
 * its {@code @AfterEach} has closed the nets, if it recorded any: with none,
 * every session kept its runner. No workflow test provokes a failure on
 * purpose; one that does needs its own assertion, not this extension.
 */
final class NetHealth implements AfterEachCallback {

    private final List<String> failures = new CopyOnWriteArrayList<>();
    private volatile Consumer<String> completed = name -> { };

    /** {@link #factory()}, passing each completed transition's name to {@code completed}. */
    PetriRunner.ExecutorFactory recording(Consumer<String> completed) {
        this.completed = completed;
        return factory();
    }

    /** The default executor factory, with every net it builds watched. */
    PetriRunner.ExecutorFactory factory() {
        return factory(PetriRunner.ExecutorFactory.bitmap());
    }

    /** {@code delegate}, with every net it builds watched. */
    PetriRunner.ExecutorFactory factory(PetriRunner.ExecutorFactory delegate) {
        return spec -> delegate.build(new PetriRunner.ExecutorSpec(spec.net(), spec.initialMarking(),
                spec.restore(), spec.envPlaces(), watched(spec.eventStore()),
                spec.orchestratorExecutor(), spec.contextProvider(), spec.executionScope(),
                spec.environment(), spec.deadlineTolerance()));
    }

    @Override
    public void afterEach(ExtensionContext context) {
        assertWithMessage("transition failures (each discards the session's runner)")
                .that(failures).isEmpty();
    }

    private EventStore watched(EventStore delegate) {
        return new EventStore() {
            @Override
            public void append(NetEvent event) {
                switch (event) {
                    case NetEvent.TransitionFailed f ->
                            failures.add(f.transitionName() + ": " + f.exceptionType() + ": " + f.errorMessage());
                    case NetEvent.TransitionTimedOut t ->
                            failures.add(t.transitionName() + ": exceeded its deadline of " + t.deadline());
                    case NetEvent.TransitionCompleted c -> completed.accept(c.transitionName());
                    default -> { }
                }
                delegate.append(event);
            }

            @Override
            public List<NetEvent> events() {
                return delegate.events();
            }

            @Override
            public boolean isEnabled() {
                return delegate.isEnabled();
            }
        };
    }
}
