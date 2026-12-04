package org.libpetri.adk.runner;

import static com.google.common.truth.Truth.assertThat;

import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.plugins.RxJavaPlugins;
import io.reactivex.rxjava3.subscribers.TestSubscriber;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class TurnGateTest {

    @AfterEach
    void resetPlugins() {
        RxJavaPlugins.reset();
    }

    /**
     * A turn that throws instead of returning its {@code Flowable} (for
     * example a span store that is missing) never gets a {@code Flowable} to
     * end, and its error runs no {@code doOnCancel}: the gate releases it
     * itself, or every later turn on the session would wait forever.
     */
    @Test
    void a_turn_that_throws_releases_the_next_turn() {
        var gate = new TurnGate();

        TestSubscriber<String> first = gate.<String>admit(release -> {
            throw new IllegalStateException("no span store");
        }).test();
        first.assertError(IllegalStateException.class);

        TestSubscriber<String> second = gate.admit(release -> Flowable.just("second")
                .doFinally(release::run)).test();
        second.assertValues("second").assertComplete();
    }

    /** A turn disposed while it still waits never runs, and the turn after it is admitted. */
    @Test
    void a_turn_disposed_while_queued_never_runs_and_releases() {
        var gate = new TurnGate();
        var firstRelease = new AtomicReference<Runnable>();
        gate.<String>admit(release -> {
            firstRelease.set(release);
            return Flowable.never();
        }).test();

        var secondRan = new AtomicBoolean();
        TestSubscriber<String> second = gate.admit(release -> {
            secondRan.set(true);
            return Flowable.<String>never();
        }).test();
        TestSubscriber<String> third = gate.admit(release -> Flowable.just("third")).test();

        second.cancel();
        third.assertNoValues();
        firstRelease.get().run();

        assertThat(secondRan.get()).isFalse();
        third.assertValues("third").assertComplete();
    }

    /**
     * The dispose lands in the window between the turn ahead releasing and
     * the queued turn's admission: after the turn ahead has ended, before the
     * queued turn's body is subscribed. Either the dispose keeps the turn from
     * running and releases it, or the turn runs and the dispose leaves the
     * release to it; never both. A dispose that read "not admitted yet" there
     * released the next turn while this one went on to run anyway, so two
     * turns listened on the session at once.
     *
     * <p>The window is hit deterministically: a subscribe hook disposes the
     * queued turn just as its body is about to be subscribed.
     */
    @Test
    void a_dispose_racing_the_admission_never_runs_the_turn_and_releases_it() {
        var gate = new TurnGate();
        var firstRelease = new AtomicReference<Runnable>();
        gate.<String>admit(release -> {
            firstRelease.set(release);
            return Flowable.never();
        }).test();

        var secondRan = new AtomicBoolean();
        TestSubscriber<String> second = gate.admit(release -> {
            secondRan.set(true);
            // Holds the session until it is released, which this turn never is.
            return Flowable.<String>never();
        }).test();
        TestSubscriber<String> third = gate.admit(release -> Flowable.just("third")).test();

        var armed = new AtomicBoolean(true);
        RxJavaPlugins.setOnFlowableSubscribe((flowable, subscriber) -> {
            // The admission subscribes the queued turn's deferred body.
            if (flowable.getClass().getSimpleName().equals("FlowableDefer")
                    && armed.compareAndSet(true, false)) {
                second.cancel();
            }
            return subscriber;
        });
        firstRelease.get().run();
        RxJavaPlugins.reset();

        assertThat(armed.get()).isFalse();
        // The dispose came first: the turn never runs, and the next is admitted.
        assertThat(secondRan.get()).isFalse();
        third.assertValues("third").assertComplete();
    }

    /**
     * Thousands of turns queue behind a held one and are all disposed while
     * they wait. Releasing the held turn skips them in a loop and admits the
     * next live turn. Each disposed entry used to hand its place on by
     * subscribing to the one before it, so the release unwound as one nested
     * call per entry, overflowed the stack, and the gate never admitted again.
     */
    @Test
    void a_long_run_of_turns_disposed_while_queued_releases_without_recursion() {
        var gate = new TurnGate();
        var firstRelease = new AtomicReference<Runnable>();
        gate.<String>admit(release -> {
            firstRelease.set(release);
            return Flowable.never();
        }).test();

        var queued = new java.util.ArrayList<TestSubscriber<String>>();
        for (int i = 0; i < 20_000; i++) {
            queued.add(gate.admit(release -> Flowable.<String>never()).test());
        }
        queued.forEach(TestSubscriber::cancel);
        TestSubscriber<String> live = gate.admit(release -> Flowable.just("live")).test();

        firstRelease.get().run();

        live.assertValues("live").assertComplete();
    }
}
