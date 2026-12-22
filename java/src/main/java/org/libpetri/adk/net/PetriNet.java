package org.libpetri.adk.net;

import com.google.adk.agents.Context;
import com.google.adk.events.Event;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.NodeConfig;
import com.google.adk.workflow.RunNodeConfig;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.function.Predicate;
import javax.annotation.Nullable;
import org.libpetri.adk.Experimental;
import org.libpetri.adk.colours.AdkColours;
import org.libpetri.adk.runner.NetNodeBase;
import org.libpetri.adk.runner.PetriRunner;
import org.libpetri.adk.runner.SessionKey;
import org.libpetri.adk.subnet.SubnetActions;
import org.libpetri.core.Place;
import org.libpetri.core.Transition;
import org.libpetri.runtime.SnapshotResult;
import org.libpetri.runtime.TerminationReason;

/**
 * A Petri-net blueprint as an ADK node: one YAML or JSON file that holds the
 * net, the code its transitions run and the claims it is proved by, in the
 * Python port's format (ADR 0008) with Java names in it.
 *
 * <pre>{@code
 * agent_class: org.libpetri.adk.net.PetriNet
 * name: answer
 * nodes:
 *   - [.Answers.draft]          # a public static method of class Answers, in this file's package
 * places:
 *   drafted: {type: .Answers.Draft}
 * transitions:
 *   Answer_Draft: {in: [userIn], out: drafted, node: draft}
 *   Answer_Send: {in: [drafted], out: eventOut, action: emit}
 * prove:
 *   claims: [deadlock_free]   # over two turns; eventOut is the only sink, so each one answers
 * }</pre>
 *
 * <p>Load it from the classpath with {@link #builder(Class, String)}, run it
 * with an ADK {@code Runner} as any root node, and check its claims with
 * {@link #verify()}.
 *
 * <p><b>A turn.</b> The node's input, else the user's message, goes on
 * {@code userIn}. The first token on {@code eventOut} is the answer: it is
 * sent as the output of a child node named after the transition that put it
 * there. The turn then lasts until the net is at rest, because the node runs
 * still going (a race's losers) run inside it. A later token on
 * {@code eventOut} is not sent: prove {@code place_bound} of one on it. A net
 * at rest without an answer fails the turn: prove {@code deadlock_free} with
 * {@code eventOut} as its only sink, and {@code sinks_when} for what may be left beside it.
 *
 * <p><b>A session's net</b> lives from turn to turn and serves one turn at a
 * time ({@link NetNodeBase}). A transition that fails, a node run that a
 * disposed turn cancels included, discards it: the session's next turn
 * starts on a new net from the first marking. A failure before the answer
 * fails the turn with the node's error; one after it does not. A node that
 * asks for the user's input fails the turn either way: a net does not wait.
 * A {@code FunctionNode} held in a field that throws a fatal error (a
 * {@code StackOverflowError}, a missing class) hangs its run, as it does in
 * ADK; one made from a method fails the turn.
 *
 * <p>Java reads part of the format so far and refuses the rest at load,
 * naming the key (ADR 0015 lists both).
 */
@Experimental
public final class PetriNet extends NetNodeBase<NetScope> {

    private final Blueprint blueprint;
    private final ExecutorService orchestrator;
    private final PetriRunner.ExecutorFactory executors;

    private PetriNet(Blueprint blueprint, ExecutorService orchestrator, PetriRunner.ExecutorFactory executors) {
        super(blueprint.name(), blueprint.description(), NodeConfig.builder().build(), null, null);
        this.blueprint = blueprint;
        this.orchestrator = orchestrator;
        this.executors = executors;
    }

    /**
     * Loads the blueprint {@code file} next to {@code anchor} on the
     * classpath; a path below it is written with slashes. A leading dot in
     * the file stands for the package of the file's own directory.
     *
     * @throws BlueprintException if the file is missing or has an error, named by its key path
     */
    public static Builder builder(Class<?> anchor, String file) {
        if (file.startsWith("/") || file.contains("..")) {
            throw new BlueprintException("", "'" + file + "' is not a path below " + anchor.getName(), null);
        }
        int slash = file.lastIndexOf('/');
        String below = slash < 0 ? "" : file.substring(0, slash).replace('/', '.');
        String pkg = anchor.getPackageName().isEmpty() || below.isEmpty()
                ? anchor.getPackageName() + below : anchor.getPackageName() + "." + below;
        try (InputStream in = anchor.getResourceAsStream(file)) {
            if (in == null) {
                throw new BlueprintException("", "no file '" + file + "' next to " + anchor.getName()
                        + " on the classpath", null);
            }
            return new Builder(BlueprintParser.parse(new String(in.readAllBytes(), StandardCharsets.UTF_8), file,
                    new CodeRefs(pkg, loader(anchor))));
        } catch (IOException e) {
            throw new BlueprintException("", "cannot read '" + file + "': " + e.getMessage(), null).causedBy(e);
        }
    }

    /**
     * Loads the blueprint at {@code file}, outside the classpath: its code
     * refs are full names, found by the thread's context class loader.
     *
     * @throws BlueprintException if the file is missing or has an error, named by its key path
     */
    public static Builder builder(Path file) {
        try {
            return new Builder(BlueprintParser.parse(Files.readString(file), file.toString(),
                    new CodeRefs(null, loader(PetriNet.class))));
        } catch (IOException e) {
            throw new BlueprintException("", "cannot read '" + file + "': " + e.getMessage(), null).causedBy(e);
        }
    }

    /** Loads {@code text}, named {@code source} in errors. */
    static Builder builder(String text, String source, CodeRefs refs) {
        return new Builder(BlueprintParser.parse(text, source, refs));
    }

    private static ClassLoader loader(Class<?> anchor) {
        ClassLoader own = anchor == PetriNet.class ? Thread.currentThread().getContextClassLoader() : anchor.getClassLoader();
        return own != null ? own : ClassLoader.getSystemClassLoader();
    }

    /** The net's structure: its places and transitions, without actions. */
    public org.libpetri.core.PetriNet net() {
        return blueprint.structure();
    }

    /**
     * Checks each {@code prove:} claim with libpetri, in the file's order.
     * Needs the {@code z3} binary. A verdict holds for the input its
     * {@link NetProof#scope} names. Each claim is about the net alone: what a
     * node returns, or that it returns at all, is assumed.
     */
    public List<NetProof> verify() {
        return Proofs.verify(blueprint, blueprint.structure());
    }

    Blueprint blueprint() {
        return blueprint;
    }

    @Override
    protected NetScope newScope() {
        return new NetScope(blueprint);
    }

    @Override
    protected PetriRunner newRunner(SessionKey key, NetScope scope) {
        return PetriRunner.builder(SubnetActions.bindComposed(blueprint.structure(), scope.actions()))
                .environmentPlace(AdkColours.USER_IN)
                .orchestratorExecutor(orchestrator)
                .executorFactory(executors)
                .start();
    }

    @Override
    protected CompletableFuture<Boolean> inject(PetriRunner runner, Context context, @Nullable Object nodeInput) {
        return runner.inject(AdkColours.USER_IN, userInput(nodeInput != null ? nodeInput
                : context.invocationContext().userContent().orElse(null)));
    }

    private Content userInput(@Nullable Object input) {
        if (input == null) {
            throw new IllegalArgumentException("net '" + name() + "' got no input and no user message");
        }
        if (input instanceof String text) {
            return Content.builder().role("user").parts(Part.fromText(text)).build();
        }
        try {
            return Values.as(Content.class, input);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("net '" + name() + "' takes text or a Content, but its input is a "
                    + input.getClass().getSimpleName() + ": convert it in the node before this one", e);
        }
    }

    @Override
    protected void bind(NetScope scope, Context context) {
        scope.open(context);
    }

    @Override
    protected Optional<Throwable> outcome(NetScope scope) {
        Throwable asked = scope.asked();
        scope.close();
        return Optional.ofNullable(asked);
    }

    @Override
    protected Throwable failure(NetScope scope, Throwable failure) {
        Throwable node = scope.failure();
        return node != null ? node : failure;
    }

    @Override
    protected CompletionStage<?> answer(NetScope scope, Context context, Event marker) {
        String by = scope.answeredBy(marker);
        Event answer = Values.answer(marker);
        var node = FunctionNodes.of(by != null && by.matches("[A-Za-z_][A-Za-z0-9_]*") ? by : "answer",
                Void.class, Event.class, (ctx, none) -> answer);
        return context.runNode(node, null, RunNodeConfig.builder().useAsOutput(true).build())
                .ignoreElement()
                .subscribeOn(context.invocationContext().scheduler())
                .toCompletionStage(null);
    }

    @Override
    protected Optional<Predicate<PetriRunner>> atRest() {
        return Optional.of(this::rests);
    }

    /** Whether no action is in flight and the marking enables no transition, or the runner has stopped. */
    private boolean rests(PetriRunner runner) {
        SnapshotResult now;
        try {
            now = runner.snapshot();
        } catch (IllegalStateException draining) {
            return runner.terminationReason() != TerminationReason.RUNNING;
        }
        return now.isRestorePoint()
                && blueprint.structure().transitions().stream().noneMatch(t -> enabled(t, now));
    }

    /** By arcs alone: a blueprint's transitions have no timing yet. */
    private static boolean enabled(Transition t, SnapshotResult now) {
        return t.inputSpecs().stream().allMatch(in -> marked(in.place(), now))
                && t.reads().stream().allMatch(read -> marked(read.place(), now))
                && t.inhibitors().stream().noneMatch(inhibitor -> marked(inhibitor.place(), now));
    }

    private static boolean marked(Place<?> place, SnapshotResult now) {
        return !now.marking().getOrDefault(place.name(), List.of()).isEmpty();
    }

    /** Builds a {@link PetriNet} from a loaded file. */
    @Experimental
    public static final class Builder {
        private final Blueprint blueprint;
        private @Nullable ExecutorService orchestrator;
        private PetriRunner.ExecutorFactory executors = PetriRunner.ExecutorFactory.bitmap();

        private Builder(Blueprint blueprint) {
            this.blueprint = blueprint;
        }

        /** The executor every session's net runs on; the caller owns it. Required. */
        public Builder orchestratorExecutor(ExecutorService executor) {
            this.orchestrator = Objects.requireNonNull(executor, "executor");
            return this;
        }

        /** The libpetri executor each net runs on; {@link PetriRunner.ExecutorFactory#bitmap()} by default. */
        public Builder executorFactory(PetriRunner.ExecutorFactory factory) {
            this.executors = Objects.requireNonNull(factory, "factory");
            return this;
        }

        public PetriNet build() {
            return new PetriNet(blueprint, Objects.requireNonNull(orchestrator, "orchestratorExecutor"), executors);
        }
    }
}
