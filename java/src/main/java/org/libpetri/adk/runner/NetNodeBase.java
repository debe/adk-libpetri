package org.libpetri.adk.runner;

import com.google.adk.agents.Context;
import com.google.adk.events.Event;
import com.google.adk.sessions.Session;
import com.google.adk.workflow.BaseNode;
import com.google.adk.workflow.NodeConfig;
import com.google.genai.types.Schema;
import com.google.common.collect.MapMaker;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.core.Single;
import io.reactivex.rxjava3.disposables.CompositeDisposable;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.WeakHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.function.Predicate;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.annotation.Nullable;
import org.libpetri.adk.Experimental;
import org.libpetri.core.Place;

/**
 * A libpetri net that runs as an ADK 2 workflow node: one long-lived net per
 * session, one turn per request to run or resume (ADR 0014). The Java counterpart of the
 * Python port's {@code NetNodeBase}.
 *
 * <p>A node, not a {@code BaseAgent}: ADK runs a {@code BaseAgent} root that is
 * not an {@code LlmAgent} on its legacy path, with no node {@link Context}, and
 * only a node context can run child nodes ({@link Context#runNode}).
 *
 * <p>Each session gets its own {@link PetriRunner} from {@link #newRunner}, kept
 * in this node's own {@link SessionExecutorRegistry#strongOwned() strong-owned}
 * registry until {@link #close(SessionKey)} or {@link #close()}: call one from a
 * session-end hook, as with {@link PetriAgent}. A turn:
 * <ol>
 *   <li>waits for the session's earlier turns (the runner's turn gate);</li>
 *   <li>sets this node as the author of the events its children send and
 *       hands the turn's {@link Context} to the session's scope
 *       ({@link #bind});</li>
 *   <li>listens on the net's egress, then hands the node input, which may be
 *       null, to {@link #inject}, or a supported resume to {@link #injectResume};</li>
 *   <li>ends on the net's end marker, the first {@link Event} on
 *       {@code EVENT_OUT}: it completes, or fails with {@link #outcome}'s
 *       error. An input the runner no longer accepts (a session-end hook
 *       closed the session) fails the turn.</li>
 * </ol>
 *
 * <p>A transition that fails discards the session's runner, whose marking can
 * no longer be trusted, whenever it fails: during a turn or after its end
 * marker. An indeterminate injection or abort acknowledgement also discards
 * the runner rather than rebinding its scope. The turn open when a failure
 * comes fails with it, once the session's
 * slot is free; the runner's shutdown goes on in the background, and
 * {@link #close()} waits for it. A turn that opens after the failure runs
 * on the session's next runner, behind any turn that reached that runner
 * first, unless a session-end hook was closing the session: then it fails
 * as on a closed session.
 *
 * <p>The node's {@code Flowable} emits nothing. ADK records the events its
 * children sent and any output given to the node's context, either by its
 * net at completion or by a child run with {@code useAsOutput}.
 *
 * <p>A turn's end is observed on the orchestrator thread, inside the firing
 * that emitted the marker, so its completion is handed on to the
 * invocation's scheduler before ADK's own completion work runs, and the
 * session's next turn is admitted on a thread of its own. A turn disposed
 * before its end (a client gone, a timeout) signals each abort place the
 * runner declares that the net takes ({@code AdkColours.TURN_ABORT}), and
 * admits the next turn once the turn has settled and the net has taken
 * every signal. Unlike a custom {@link PetriAgent}, a node cannot time
 * out that wait and rebind the scope: an abort in the marking
 * outranks anything the old turn can still emit, and an end marker that
 * comes after the dispose does not admit the next turn early. Taking the
 * signal alone settles the turn only on a net that guarantees no marker
 * can follow it ({@link #abortEndsTurn()}). Otherwise the gate waits for
 * the marker or for the runner to stop, including when a close's drain
 * refused the abort. The next turn never takes the old one's marker, and the old one's
 * {@link #outcome} is read once.
 *
 * <p>{@link #close(SessionKey)} and {@link #close()} wait until the net is
 * quiescent: a turn still live is served to its end. A disposed turn
 * leaves only what its abort leaves in the net: a compiled workflow's
 * accepted abort cancels runs in flight and drops pending retries. Close
 * still drains the cleanup, but does not wait out the cancelled backoff.
 *
 * <p>Apps with ADK resumability enabled are refused. On other apps, the
 * adapter refuses turns with resume inputs or resumes by invocation id of
 * an invocation that already ran this node, unless the subclass opts in
 * via {@link #acceptsResume()}. An opt-in subclass receives the request
 * through {@link #injectResume} and owns admission to any live
 * continuation; the adapter does not rebuild the marking from ADK events.
 *
 * <p>To distinguish a by-id resume from an enclosing retry or a reused run
 * id within one {@code Runner} call, the adapter looks for the node path
 * or its descendants in events of the same invocation. It caches the
 * classification for the call's {@code Session} object, invocation and
 * node path. This needs a session service that returns a new object per
 * fetch, as {@code InMemorySessionService} does; a shared object can make
 * a later by-id resume look like an in-call rerun.
 *
 * @param <S> the per-session state a subclass binds to each turn
 */
@Experimental
public abstract class NetNodeBase<S> extends BaseNode implements AutoCloseable {

    private final SessionExecutorRegistry registry = SessionExecutorRegistry.strongOwned();

    /**
     * Each runner's scope and failure watch; identity keys, dropped with the
     * runner (a watch holds no reference to its runner).
     */
    private final Map<PetriRunner, Watch<S>> watches = Collections.synchronizedMap(new WeakHashMap<>());

    /**
     * Each session's latest watch: its runner's, or a discarded runner's
     * until the rerun's runner replaces it. A session-end hook marks it
     * closed, in constant time.
     */
    private final Map<SessionKey, Watch<S>> latest = new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * Held while a session-end hook marks the session's watch closed, and
     * while a rerun checks that mark and gets its runner, so a rerun either
     * sees the close or installs a runner the close then ends.
     */
    private final Object closing = new Object();

    /**
     * Whether a turn at a node path is a resume by invocation id, decided on
     * the first entry at that path in that invocation. A {@code Runner}
     * fetches the session once per call, so a later entry at the path with
     * the same session object gets the first entry's classification. Weak
     * identity keys do not keep the session object alive after the call.
     */
    private final ConcurrentMap<Session, ConcurrentMap<String, Boolean>> resumes =
            new MapMaker().weakKeys().makeMap();

    /**
     * A turn in flight.
     *
     * @param ended     its end
     * @param answer    completed by the end marker with {@link #answer}'s stage
     * @param listening what listens for its end
     */
    private record Turn(CompletableFuture<Void> ended, CompletableFuture<CompletableFuture<?>> answer,
                        CompositeDisposable listening) {
        Turn() {
            this(new CompletableFuture<>(), new CompletableFuture<>(), new CompositeDisposable());
        }
    }

    /**
     * A runner's scope, the turn it is serving, and its discard once a
     * transition failed on it. A failure may come at any time, during a turn
     * or after its end marker, so it is watched for the runner's whole life,
     * not per turn: whichever turn is open when it comes fails with it, and a
     * turn admitted after it waits for the discard.
     */
    private static final class Watch<S> {
        final S scope;
        private final Object lock = new Object();
        private @Nullable Turn current;                           // under lock
        private @Nullable CompletableFuture<Boolean> discarded;  // under lock; once set, kept
        private boolean closed;                                   // under lock: a session-end hook ran

        Watch(S scope) {
            this.scope = scope;
        }

        void markClosed() {
            synchronized (lock) {
                closed = true;
            }
        }

        boolean isClosed() {
            synchronized (lock) {
                return closed;
            }
        }

        boolean isDiscarding() {
            synchronized (lock) {
                return discarded != null;
            }
        }

        /** Opens {@code turn}, or returns the runner's discard if a failure came first. */
        @Nullable CompletableFuture<Boolean> enter(Turn turn) {
            synchronized (lock) {
                if (discarded == null) current = turn;
                return discarded;
            }
        }

        void leave(Turn turn) {
            synchronized (lock) {
                if (current == turn) current = null;
            }
        }

        /** Records the runner's discard; false if a failure came before (one discard per runner). */
        boolean discarding(CompletableFuture<Boolean> discard) {
            synchronized (lock) {
                if (discarded != null) return false;
                discarded = discard;
                return true;
            }
        }

        /** The open turn; once discarding, no turn opens, so it can only clear. */
        @Nullable Turn openTurn() {
            synchronized (lock) {
                return current;
            }
        }
    }

    /** Admits the next turn on a thread of its own. */
    private static final Executor OFF_ORCHESTRATOR =
            task -> Thread.ofVirtual().name("petri-turn-release").start(task);

    /**
     * Creates the node. It reruns on resume, which {@link Context#runNode}
     * requires of every caller, and does not wait for an output.
     */
    protected NetNodeBase(String name, String description, NodeConfig config,
                          @Nullable Schema inputSchema, @Nullable Schema stateSchema) {
        super(name, description, /* rerunOnResume= */ true, /* waitForOutput= */ false,
                config, inputSchema, /* outputSchema= */ null, stateSchema);
    }

    /** The scope a new session's runner is bound to. */
    protected abstract S newScope();

    /**
     * Starts the session's runner, its actions bound to {@code scope}. Its
     * failures are watched from when this returns, so the net must not fire
     * before its first input: a failure before that reaches nobody, and the
     * runner would serve on a marking that can no longer be trusted.
     */
    protected abstract PetriRunner newRunner(SessionKey key, S scope);

    /**
     * Puts the turn's node input on the net, as a token of the subclass's
     * choosing: a node input may be null (a predecessor with no output, or
     * {@code Context.runNode(node)}), and a place never holds null.
     *
     * @return the runner's {@code inject} future: {@code false} when the
     *         runner no longer accepts input
     */
    protected abstract CompletableFuture<Boolean> inject(PetriRunner runner, Context context,
                                                         @Nullable Object nodeInput);

    /** Whether this node handles same-invocation resume requests on its net. */
    protected boolean acceptsResume() {
        return false;
    }

    /** Sends a resume through the net's environment, while holding the same gate as a fresh input. */
    protected CompletableFuture<Boolean> injectResume(PetriRunner runner, Context context) {
        throw new UnsupportedOperationException("this node does not accept resume requests");
    }

    /**
     * Whether taking an accepted abort ends the turn without an end marker.
     * The default waits for the marker: consuming a signal may just start
     * cleanup. Override only if the net cannot emit a later marker for this turn.
     */
    protected boolean abortEndsTurn() {
        return false;
    }

    /** Hands the turn's context to the session's scope, before the input goes in. */
    protected abstract void bind(S scope, Context context);

    /**
     * The turn's error, read once the net has ended the turn, or empty if it
     * succeeded. Clears it for the next turn, and lets go of the turn's
     * context. Called once per turn, on every path, before the next turn of
     * the session is admitted.
     */
    protected abstract Optional<Throwable> outcome(S scope);

    /**
     * Hands on the turn's answer once the net has marked the turn's end with
     * {@code marker}. The turn lasts until the returned stage completes and
     * fails if it fails. Called on the orchestrator thread, which it must not
     * block. By default there is nothing to hand on: the marker only ends the turn.
     */
    protected CompletionStage<?> answer(S scope, Context context, Event marker) {
        return CompletableFuture.completedFuture(null);
    }

    /**
     * Whether the net is at rest: nothing in flight and nothing enabled. A
     * node that gives this test has turns that last until it holds, so work
     * that outlives the answer still runs in the turn's invocation. A net at
     * rest without an answer fails the turn. A transition that fails after the
     * answer discards the runner but does not fail the turn. The test runs off
     * the orchestrator thread, over and over while the turn is open, and must
     * hold for a runner that has stopped.
     *
     * <p>By default there is none: the end marker is the turn's last work and
     * ends it on the thread that brought it.
     */
    protected Optional<Predicate<PetriRunner>> atRest() {
        return Optional.empty();
    }

    /** The error a turn fails with when a transition failed with {@code failure}. */
    protected Throwable failure(S scope, Throwable failure) {
        return failure;
    }

    /** The key of a session's runner in this node's registry. */
    public final SessionKey sessionKey(Context context) {
        return SessionKey.from(context.invocationContext().session());
    }

    /** Ends a session's net. */
    public final boolean close(SessionKey key) {
        synchronized (closing) {
            Watch<S> watch = latest.remove(key);
            if (watch != null) watch.markClosed();
        }
        return registry.close(key);
    }

    /** Ends every session's net. */
    @Override
    public final void close() {
        synchronized (closing) {
            latest.values().forEach(Watch::markClosed);
            latest.clear();
        }
        registry.closeAll();
    }

    /** The session's runner, if it has one (for tests and tools). */
    public final Optional<PetriRunner> runner(SessionKey key) {
        return registry.find(key);
    }

    /**
     * Whether this turn resumes an invocation that already ran the node:
     * decided on the call's first entry at the node's path, and the same for
     * every later entry there in the call. Keyed by invocation too: with a
     * session service that hands back one shared object, a refused resume
     * does not refuse the next invocation's turns.
     */
    private boolean resumes(Context context) {
        return resumes.computeIfAbsent(context.invocationContext().session(), session -> new ConcurrentHashMap<>())
                .computeIfAbsent(context.invocationId() + '\n' + context.requireNodeState().nodePath(),
                        key -> rerunsItsInvocation(context));
    }

    /**
     * Whether ADK runs this node again in an invocation it already ran in, as
     * a resume by invocation id does: the session holds events of this run's
     * path from the same invocation. One pass over the session's events, as
     * ADK's {@code ResumeScan.scan} makes for the turn's first child run.
     * This only classifies the request. The subclass's net owns admission
     * to any live continuation; the adapter never reconstructs the marking.
     */
    private static boolean rerunsItsInvocation(Context context) {
        String path = context.requireNodeState().nodePath();
        String invocation = context.invocationId();
        return context.invocationContext().session().immutableEvents().stream()
                .filter(e -> invocation.equals(e.invocationId()))
                .flatMap(e -> e.nodeInfo().stream())
                .map(info -> info.path())
                .anyMatch(p -> p.equals(path) || p.startsWith(path + "/"));
    }

    @Override
    public final Flowable<?> runNode(Context context, @Nullable Object nodeInput) {
        return run(context, nodeInput, null);
    }

    /**
     * A turn: on the session's runner, or, as a rerun after {@code failed}'s
     * runner was discarded, on its next one unless a session-end hook ended
     * the session meanwhile.
     */
    private Flowable<Object> run(Context context, @Nullable Object nodeInput, @Nullable Watch<S> failed) {
        return Flowable.defer(() -> {
            boolean hasAnswers = !context.resumeInputs().isEmpty();
            if (context.invocationContext().isResumable() || (hasAnswers && !acceptsResume())) {
                return Flowable.error(new UnsupportedOperationException(
                        "Node '" + name() + "' runs a net, which cannot run in an app with a "
                                + "ResumabilityConfig, and cannot be resumed unless it accepts resume requests."));
            }
            boolean resume = hasAnswers || resumes(context);
            if (resume && !acceptsResume()) {
                return Flowable.error(new UnsupportedOperationException(
                        "Node '" + name() + "' runs a net, which does not take part in ADK's "
                                + "resume protocol yet: invocation " + context.invocationId()
                                + " already ran it, and a resume by invocation id is refused."));
            }
            SessionKey key = sessionKey(context);
            PetriRunner runner;
            if (failed == null) {
                runner = runnerFor(key);
            } else {
                synchronized (closing) {
                    if (failed.isClosed()) return Flowable.error(closed());
                    runner = runnerFor(key);
                }
            }
            Watch<S> watch = Objects.requireNonNull(watches.get(runner), "runner without a watch");
            return runner.turnGate.admit(release -> {
                var turn = new Turn();
                CompletableFuture<Boolean> discarded = watch.enter(turn);
                if (discarded == null) {
                    return turn(context, nodeInput, resume, runner, watch, turn, release);
                }
                // A transition failed on this net before the turn opened: once
                // it is discarded, run on the session's next net. A net a
                // session-end hook closed meanwhile is not discarded, and the
                // turn fails as on any closed session.
                // The old gate is released once the rerun has queued on the
                // next net, so no turn queued behind this one overtakes it.
                return Single.fromCompletionStage(discarded)
                        .flatMapPublisher(gone -> gone
                                ? run(context, nodeInput, watch).doOnSubscribe(queued -> release.run())
                                : Flowable.<Object>error(closed()))
                        .doFinally(release::run);
            });
        });
    }

    private PetriRunner runnerFor(SessionKey key) {
        return registry.getOrCreate(key, k -> {
            var watch = new Watch<>(newScope());
            PetriRunner started = newRunner(k, watch.scope);
            watches.put(started, watch);
            latest.put(k, watch);
            started.failures().subscribe(failure -> discard(k, started, watch, failure));
            return started;
        });
    }

    /**
     * Discards {@code runner} on its first transition failure, which leaves a
     * marking that can no longer be trusted, and fails the turn open then.
     * The failure arrives on the orchestrator thread, which a shutdown waits
     * for, so the discard runs on a thread of its own; the turn ends once the
     * session's slot is free, so the session's next run meets a new net.
     */
    private void discard(SessionKey key, PetriRunner runner, Watch<S> watch, Throwable failure) {
        var discard = new CompletableFuture<Boolean>();
        if (!watch.discarding(discard)) return;
        Optional<Turn> turn = Optional.ofNullable(watch.openTurn());
        // The turn ends with this failure, not with the egress the discard completes.
        turn.ifPresent(t -> t.listening().dispose());
        Thread.ofVirtual().name("petri-discard-" + name()).start(() -> {
            boolean gone = false;
            try {
                gone = registry.discard(key, runner);
            } finally {
                discard.complete(gone);
                turn.ifPresent(t -> {
                    // An answered turn that lasts until rest ends there (awaitRest).
                    if (!t.answer().isDone()) {
                        t.ended().completeExceptionally(failure(watch.scope, failure));
                    } else if (atRest().isEmpty()) {
                        endWith(t, t.answer().join());
                    }
                });
            }
        });
    }

    /** Ends the turn as its answer's stage did. */
    private static void endWith(Turn turn, CompletableFuture<?> answered) {
        answered.whenComplete((ok, error) -> {
            if (error == null) {
                turn.ended().complete(null);
            } else {
                turn.ended().completeExceptionally(
                        error instanceof CompletionException e && e.getCause() != null ? e.getCause() : error);
            }
        });
    }

    /** The net's end marker: hands on the answer. Runs on the orchestrator thread. */
    private void answered(Turn turn, S scope, Context context, Event marker) {
        CompletableFuture<?> answer;
        try {
            answer = answer(scope, context, marker).toCompletableFuture();
        } catch (RuntimeException e) {
            answer = CompletableFuture.failedFuture(e);
        }
        turn.answer().complete(answer);
        if (atRest().isEmpty()) endWith(turn, answer);
    }

    /**
     * Ends the turn once its net is at rest: as its answer did, or with an
     * error if there is none. The runner hands on an answer, and reports a
     * failed transition, on the orchestrator thread as it happens, so at rest
     * neither is still on its way.
     */
    private void awaitRest(Predicate<PetriRunner> atRest, SessionKey key, PetriRunner runner, Watch<S> watch,
                           Turn turn) {
        try {
            boolean answered = false;
            for (long wait = 1; !turn.ended().isDone() && !atRest.test(runner); wait = Math.min(2 * wait, answered ? 20 : 250)) {
                if (answered) {
                    Thread.sleep(wait);
                } else if (answers(turn, wait)) {
                    answered = true;
                    wait = 1;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Throwable e) {  // an Error too, or the turn would never end
            discard(key, runner, watch, e);
        }
        if (turn.ended().isDone()) return;
        if (turn.answer().isDone()) {
            endWith(turn, turn.answer().join());
        } else {
            // Does nothing if a failed transition has already discarded it.
            discard(key, runner, watch, new IllegalStateException(
                    "net '" + name() + "' came to rest without an answer"));
        }
    }

    /** Whether the turn is answered within {@code millis}. */
    private static boolean answers(Turn turn, long millis) throws InterruptedException {
        try {
            turn.answer().get(millis, TimeUnit.MILLISECONDS);
            return true;
        } catch (TimeoutException e) {
            return false;
        } catch (ExecutionException e) {
            throw new AssertionError("an answer's stage is only ever completed", e);
        }
    }

    private IllegalStateException closed() {
        return new IllegalStateException(
                "net '" + name() + "' no longer accepts input: its session was closed");
    }

    private Flowable<Object> turn(Context context, @Nullable Object nodeInput, boolean resume,
                                  PetriRunner runner, Watch<S> watch, Turn turn, Runnable release) {
        S scope = watch.scope;
        // Children copy the author when they start, so it is set first.
        context.eventAuthor(name());
        bind(scope, context);
        // The turn's end: the net's end marker, or a transition failure
        // (discard). Subscribed before the input goes in, since the
        // egress is hot; a failure that came first has disposed `listening`,
        // which then disposes this subscription as it is added.
        CompletableFuture<Void> ended = turn.ended();
        CompositeDisposable listening = turn.listening();
        listening.add(runner.adkEvents().firstElement().subscribe(
                marker -> answered(turn, scope, context, marker),
                ended::completeExceptionally,
                () -> ended.completeExceptionally(new IllegalStateException(
                        "net '" + name() + "' stopped before it ended the turn"))));
        // The turn's outcome, read once the net has ended the turn, whether
        // or not the turn was disposed meanwhile, and before the next turn is
        // admitted: reading it also lets go of the turn (outcome's contract).
        CompletableFuture<Optional<Throwable>> settled = ended.handle((ok, error) -> {
            Optional<Throwable> outcome = outcome(scope);
            return error != null ? Optional.of(error) : outcome;
        });
        // The next turn waits for this one's end, however this one finishes,
        // and is admitted off the orchestrator thread, which may have ended
        // this one. Disposed before its end, the turn signals each abort
        // place the net takes, and the next turn is admitted only once the
        // turn has settled and the net has taken every signal: an abort in
        // the marking outranks anything the old turn can
        // still emit, and once it is taken the next turn's input cannot land
        // beside it. The end marker may still come after the signals (the
        // dispose raced the turn's own end), so it settles the turn but does
        // not admit the next one. A refused signal cannot settle a turn:
        // the marker or the runner's shutdown settles it instead.
        Runnable releaseOnEnd = () -> {
            CompletableFuture<?> admitted = settled;
            List<Place<Void>> aborts = ended.isDone() ? List.of()
                    : TurnSignals.consumed(runner, TurnEnds.abortPlaces(runner));
            if (!aborts.isEmpty()) {
                var taken = signalAndAwaitAbort(runner, aborts, turn).whenComplete((done, error) -> {
                    if (error != null) discard(sessionKey(context), runner, watch, error);
                });
                admitted = CompletableFuture.allOf(settled, taken);
            }
            admitted.whenCompleteAsync((done, error) -> {
                listening.dispose();
                watch.leave(turn);
                release.run();
            }, OFF_ORCHESTRATOR);
        };
        CompletableFuture<Boolean> accepted;
        try {
            accepted = resume ? injectResume(runner, context) : inject(runner, context, nodeInput);
        } catch (RuntimeException e) {
            if (resume) {
                accepted = CompletableFuture.failedFuture(e);
            } else {
                // Nothing went in, so the net is as good as before.
                ended.completeExceptionally(e);
                accepted = CompletableFuture.completedFuture(false);
            }
        }
        accepted.whenComplete((ok, error) -> {
            if (error != null) {
                discard(sessionKey(context), runner, watch, error);
            } else if (!Boolean.TRUE.equals(ok) && !watch.isDiscarding()) {
                // A discard's drain refuses the input too: that turn ends
                // with the failure that caused the discard.
                ended.completeExceptionally(closed());
            } else if (Boolean.TRUE.equals(ok)) {
                atRest().ifPresent(rest -> OFF_ORCHESTRATOR.execute(
                        () -> awaitRest(rest, sessionKey(context), runner, watch, turn)));
            }
        });
        return Single.fromCompletionStage(settled)
                .flatMapCompletable(outcome -> outcome
                        .map(Completable::error)
                        .orElseGet(Completable::complete))
                .observeOn(context.invocationContext().scheduler())
                .<Object>toFlowable()
                .doFinally(releaseOnEnd::run);
    }

    private CompletableFuture<Void> signalAndAwaitAbort(PetriRunner runner, List<Place<Void>> aborts, Turn turn) {
        return TurnSignals.signal(runner, aborts).thenAcceptAsync(deposited -> {
            if (!deposited) return;  // a drain must settle the turn by marker or shutdown
            // The next invocation reuses the scope. A timeout is not evidence of consumption.
            TurnSignals.awaitTaken(runner, aborts, false);
            if (abortEndsTurn()) turn.ended().complete(null);
        }, OFF_ORCHESTRATOR);
    }
}
