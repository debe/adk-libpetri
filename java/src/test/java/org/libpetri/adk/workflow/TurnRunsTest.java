package org.libpetri.adk.workflow;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.Mockito.mock;

import com.google.adk.agents.Context;
import io.reactivex.rxjava3.disposables.Disposable;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * The turn-scoped bookkeeping behind "the first failure cancels the runs in
 * flight": each mechanism alone, without a net or ADK, so each test fails
 * when its one mechanism is reverted.
 */
class TurnRunsTest {

    private static final Runnable NONE = () -> { };

    @Test
    void a_failure_cancels_the_runs_in_flight_and_lets_no_other_start() {
        var runs = new TurnRuns();
        var given = new AtomicInteger();
        var a = runs.run(given::incrementAndGet);
        var b = runs.run(given::incrementAndGet);
        Disposable bChild = Disposable.empty();
        assertThat(a.start(Disposable::empty)).isTrue();
        assertThat(b.start(() -> bChild)).isTrue();

        var outputs = new AtomicInteger();
        a.fail(outputs::incrementAndGet);
        assertThat(outputs.get()).isEqualTo(1);
        assertThat(b.done().isDone()).isTrue();
        assertThat(bChild.isDisposed()).isTrue();
        // The failed run's outputs hand its node back; the cancelled one goes
        // to the net's hand-back place, once.
        assertThat(given.get()).isEqualTo(1);

        var late = runs.run(NONE);
        var subscribed = new AtomicInteger();
        assertThat(late.start(() -> {
            subscribed.incrementAndGet();
            return Disposable.empty();
        })).isFalse();
        assertThat(subscribed.get()).isEqualTo(0);
    }

    /**
     * A retried failure holds the run: it writes the retry token, is not
     * cancelled and fails nothing, so a sibling goes on running.
     */
    @Test
    void a_held_run_hands_nothing_back_and_fails_no_sibling() {
        var runs = new TurnRuns();
        var given = new AtomicInteger();
        var a = runs.run(given::incrementAndGet);
        var b = runs.run(given::incrementAndGet);
        Disposable bChild = Disposable.empty();
        a.start(Disposable::empty);
        b.start(() -> bChild);
        var outputs = new AtomicInteger();
        assertThat(a.hold(outputs::incrementAndGet)).isTrue();
        assertThat(outputs.get()).isEqualTo(1);
        assertThat(a.done().isDone()).isTrue();
        assertThat(given.get()).isEqualTo(0);
        assertThat(b.done().isDone()).isFalse();
        assertThat(bChild.isDisposed()).isFalse();
        assertThat(runs.run(NONE).start(Disposable::empty)).isTrue();
        // Held, the run has ended: a late end or failure does nothing.
        assertThat(a.end(outputs::incrementAndGet)).isFalse();
        a.fail(outputs::incrementAndGet);
        assertThat(outputs.get()).isEqualTo(1);
        assertThat(b.done().isDone()).isFalse();
    }

    /**
     * A retry decision that throws (an ADK member that moved) fails the
     * turn with that throw: the run ends, hands its idle token back and
     * cancels its siblings, where the throw would otherwise reach only
     * RxJava's error handler and leave the turn open for good
     * ({@link WorkflowCompiler#settle}, the run's error consumer).
     */
    @Test
    void a_retry_decision_that_throws_fails_the_turn() {
        var runs = new TurnRuns();
        var given = new AtomicInteger();
        var a = runs.run(given::incrementAndGet);
        var b = runs.run(given::incrementAndGet);
        Disposable bChild = Disposable.empty();
        a.start(Disposable::empty);
        b.start(() -> bChild);
        var moved = new ClassCastException("shouldRetry returns int");
        var failures = new java.util.ArrayList<WorkflowCompiler.WorkflowFailure>();
        var retried = new AtomicInteger();
        WorkflowCompiler.settle(a, "a", new IllegalStateException("a fails"), () -> {
            throw moved;
        }, retried::incrementAndGet, failures::add);
        assertThat(a.done().isDone()).isTrue();
        assertThat(failures).containsExactly(new WorkflowCompiler.WorkflowFailure("a", moved));
        assertThat(retried.get()).isEqualTo(0);
        assertThat(bChild.isDisposed()).isTrue();
        assertThat(given.get()).isEqualTo(1);  // b's cancel; a's failure outputs hand a back
    }

    /**
     * A hold and a cancel race on the one end: whichever comes first decides.
     * A cancelled run's retry is not held, and it goes to the hand-back
     * place once; a held run is not cancelled.
     */
    @Test
    void a_hold_and_a_cancel_are_decided_by_the_one_end() {
        var runs = new TurnRuns();
        var given = new AtomicInteger();
        var held = runs.run(given::incrementAndGet);
        held.start(Disposable::empty);
        var retries = new AtomicInteger();
        assertThat(held.hold(retries::incrementAndGet)).isTrue();
        runs.failTurn();
        assertThat(given.get()).isEqualTo(0);
        assertThat(retries.get()).isEqualTo(1);

        var later = new TurnRuns();
        var cancelled = later.run(given::incrementAndGet);
        cancelled.start(Disposable::empty);
        later.failTurn();
        assertThat(given.get()).isEqualTo(1);
        assertThat(cancelled.hold(retries::incrementAndGet)).isFalse();
        assertThat(retries.get()).isEqualTo(1);
        assertThat(given.get()).isEqualTo(1);
    }

    /** A cancelled run's error that comes late writes nothing and cancels nothing more. */
    @Test
    void a_late_error_of_a_cancelled_run_is_ignored() {
        var runs = new TurnRuns();
        var a = runs.run(NONE);
        var b = runs.run(NONE);
        a.start(Disposable::empty);
        b.start(Disposable::empty);
        a.fail(NONE);
        var lateOutputs = new AtomicInteger();
        b.fail(lateOutputs::incrementAndGet);
        assertThat(b.end(lateOutputs::incrementAndGet)).isFalse();
        assertThat(lateOutputs.get()).isEqualTo(0);
    }

    /**
     * A callback of an ended turn reaches only that turn. Each turn gets its
     * own {@link TurnRuns}, so a late failure neither refuses the next turn's
     * runs nor cancels them.
     */
    @Test
    void a_late_failure_of_an_ended_turn_does_not_reach_the_next() {
        var scope = new TurnScope();
        scope.open(mock(Context.class));
        var old = scope.runs();
        var stale = old.run(NONE);
        stale.start(Disposable::empty);
        scope.end();

        scope.open(mock(Context.class));
        var next = scope.runs().run(NONE);
        Disposable nextChild = Disposable.empty();
        assertThat(next.start(() -> nextChild)).isTrue();
        stale.fail(NONE);  // the old turn's late failure
        assertThat(next.done().isDone()).isFalse();
        assertThat(nextChild.isDisposed()).isFalse();
        assertThat(scope.runs().run(NONE).start(Disposable::empty)).isTrue();
    }

    /**
     * An ended turn lets its runs, and the outputs they recorded, go before
     * the next turn opens: the session's net holds nothing of it between turns.
     */
    @Test
    void an_ended_turn_lets_its_outputs_go() {
        var scope = new TurnScope();
        scope.open(mock(Context.class));
        var ended = scope.runs();
        ended.recordOutput("a", "a1");
        scope.end();
        assertThat(scope.runs()).isNotSameInstanceAs(ended);
        assertThat(scope.runs().latestOutput("a")).isNull();
    }

    /** A cancel that lands while a run subscribes ends it, and the started child is disposed. */
    @Test
    void a_cancel_while_a_run_subscribes_disposes_the_child() {
        var runs = new TurnRuns();
        var failer = runs.run(NONE);
        failer.start(Disposable::empty);
        var run = runs.run(NONE);
        Disposable child = Disposable.empty();
        assertThat(run.start(() -> {
            failer.fail(NONE);  // a sibling fails mid-subscribe
            return child;
        })).isTrue();
        assertThat(run.done().isDone()).isTrue();
        assertThat(child.isDisposed()).isTrue();
    }

    /** A child that settles while it starts, on the starting thread, ends the run once. */
    @Test
    void a_child_that_settles_as_it_starts_ends_the_run() {
        var runs = new TurnRuns();
        var cancelled = new AtomicInteger();
        var outputs = new AtomicInteger();
        var run = runs.run(cancelled::incrementAndGet);
        Disposable child = Disposable.empty();
        assertThat(run.start(() -> {
            run.end(outputs::incrementAndGet);
            return child;
        })).isTrue();
        assertThat(run.done().isDone()).isTrue();
        assertThat(cancelled.get()).isEqualTo(0);
        assertThat(outputs.get()).isEqualTo(1);
        assertThat(child.isDisposed()).isTrue();
    }

    /** A child that fails as it starts, on the starting thread, cancels a sibling started earlier. */
    @Test
    void a_child_that_fails_as_it_starts_cancels_its_siblings() {
        var runs = new TurnRuns();
        var sibling = runs.run(NONE);
        Disposable siblingChild = Disposable.empty();
        sibling.start(() -> siblingChild);
        var run = runs.run(NONE);
        run.start(() -> {
            run.fail(NONE);
            return Disposable.empty();
        });
        assertThat(sibling.done().isDone()).isTrue();
        assertThat(siblingChild.isDisposed()).isTrue();
    }
}
