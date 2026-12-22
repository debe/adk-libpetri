package org.libpetri.adk.net;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.adk.utils.ComponentRegistry;
import com.google.adk.agents.Context;
import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.FunctionNodes;
import com.google.adk.workflow.Node;
import com.google.adk.workflow.WorkflowConfigurationException;
import io.reactivex.rxjava3.core.CompletableSource;
import io.reactivex.rxjava3.core.MaybeSource;
import io.reactivex.rxjava3.core.ObservableSource;
import io.reactivex.rxjava3.core.SingleSource;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Member;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.CompletionStage;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.reactivestreams.Publisher;

/**
 * The Java code a blueprint names: {@code com.acme.Race.fast}, or
 * {@code .Race.fast} in the package of the blueprint's own directory on the
 * classpath, as a leading dot means the file's package in ADK Python.
 *
 * @param pkg    what a leading dot stands for, or null for a file outside the classpath
 * @param loader finds the classes
 */
record CodeRefs(@Nullable String pkg, ClassLoader loader) {

    /** Return types a node body does not wait for: its output would be the unfinished object. */
    private static final List<Class<?>> UNAWAITED = List.of(Publisher.class, SingleSource.class,
            MaybeSource.class, ObservableSource.class, CompletableSource.class, CompletionStage.class, Future.class);

    /** The public class {@code ref} names; a nested one is written with a dot. */
    Class<?> type(String path, String ref) {
        Class<?> found;
        try {
            found = find(full(path, ref));
        } catch (LinkageError e) {
            throw new BlueprintException(path, "cannot load '" + ref + "': " + e, null).causedBy(e);
        }
        if (found == null) {
            throw new BlueprintException(path, "no class '" + full(path, ref) + "'", null);
        }
        requirePublic(path, found);
        if (found.isArray() || found.getTypeParameters().length > 0) {
            throw new BlueprintException(path, found.getName() + " cannot be a place's type", "use a plain class or record");
        }
        return found;
    }

    /**
     * The function node {@code ref} names: a public static field that holds
     * one, a public static method, which becomes a node of its name, or the
     * name of one in ADK's {@code ComponentRegistry}.
     */
    FunctionNode<?, ?> node(String path, String ref) {
        try {
            return resolve(path, ref);
        } catch (LinkageError | WorkflowConfigurationException e) {
            // A class that does not load or initialize; a method ADK makes no node of.
            throw new BlueprintException(path, "cannot make a node of '" + ref + "': " + e, null).causedBy(e);
        }
    }

    private FunctionNode<?, ?> resolve(String path, String ref) {
        var registered = ComponentRegistry.getInstance().get(ref);
        if (registered.isPresent()) return function(path, ref, registered.get());
        String name = full(path, ref);
        int dot = name.lastIndexOf('.');
        Class<?> owner = dot < 0 ? null : find(name.substring(0, dot));
        if (owner == null) {
            throw new BlueprintException(path, "'" + ref + "' names no node",
                    "write a public static member as package.Class.member, or .Class.member for one in this "
                            + "file's package, or register the node in ADK's ComponentRegistry");
        }
        return member(path, ref, owner, name.substring(dot + 1));
    }

    private static FunctionNode<?, ?> member(String path, String ref, Class<?> owner, String name) {
        List<Member> members = Stream.<Member>concat(Stream.of(owner.getFields()), Stream.of(owner.getMethods()))
                .filter(m -> m.getName().equals(name) && Modifier.isStatic(m.getModifiers())).toList();
        if (members.isEmpty()) {
            throw new BlueprintException(path, owner.getName() + " has no public static '" + name + "'", null);
        }
        if (members.size() > 1) {
            throw new BlueprintException(path, owner.getName() + " has more than one public static '" + name + "'",
                    "give the one the net runs a name of its own");
        }
        Member member = members.getFirst();
        // The class that declares it, which an inherited member's owner hides.
        for (Class<?> c : List.of(owner, member.getDeclaringClass())) requirePublic(path, c);
        if (member instanceof Method method) return function(path, method);
        try {
            return function(path, ref, ((Field) member).get(null));
        } catch (IllegalAccessException e) {
            throw new BlueprintException(path, "cannot read " + member, null).causedBy(e);
        }
    }

    private static void requirePublic(String path, Class<?> type) {
        for (Class<?> c = type; c != null; c = c.getEnclosingClass()) {
            if (!Modifier.isPublic(c.getModifiers())) {
                throw new BlueprintException(path, c.getName() + " is not public", "make it public");
            }
        }
    }

    private static FunctionNode<?, ?> function(String path, String ref, @Nullable Object value) {
        if (value instanceof FunctionNode<?, ?> node) return node;
        String what = value == null ? "null" : value instanceof Node ? "a " + value.getClass().getSimpleName()
                : "a " + value.getClass().getName();
        throw new BlueprintException(path, "'" + ref + "' is " + what
                + "; a blueprint runs only function nodes in Java so far", null);
    }

    /** {@code method} as a node: it takes the node's input, its {@code Context}, both (context first) or neither. */
    private static FunctionNode<?, ?> function(String path, Method method) {
        Type[] takes = method.getGenericParameterTypes();
        boolean context = takes.length > 0 && takes[0] == Context.class;
        int inputs = takes.length - (context ? 1 : 0);
        if (inputs > 1) {
            throw new BlueprintException(path, method + " takes more than one input",
                    "take the node's input, a Context, or a Context and the input");
        }
        if (UNAWAITED.stream().anyMatch(type -> type.isAssignableFrom(method.getReturnType()))) {
            throw new BlueprintException(path, method + " returns before its work is done",
                    "return the value itself: a node runs off the net's thread and may block");
        }
        Type output = method.getReturnType() == void.class ? Void.class : method.getGenericReturnType();
        return FunctionNodes.builder(reference(inputs == 1 ? takes[takes.length - 1] : Object.class), reference(output))
                .name(method.getName())
                .body((ctx, input) -> {
                    var args = new ArrayList<Object>();
                    if (context) args.add(ctx);
                    if (inputs == 1) args.add(input);
                    try {
                        return method.invoke(null, args.toArray());
                    } catch (InvocationTargetException e) {
                        throw failure(method, e.getCause());
                    } catch (LinkageError e) {
                        throw failure(method, e);
                    }
                })
                .build();
    }

    /**
     * What a node throws for {@code cause}: itself, or an exception for an
     * error RxJava takes as fatal. It hands those to the thread instead of the
     * subscriber, so the run would never end.
     */
    private static Exception failure(Method method, Throwable cause) {
        if (cause instanceof LinkageError || cause instanceof VirtualMachineError) {
            return new IllegalStateException(method + " failed: " + cause, cause);
        }
        if (cause instanceof Error error) throw error;
        return (Exception) cause;
    }

    private static TypeReference<Object> reference(Type type) {
        return new TypeReference<>() {
            @Override
            public Type getType() {
                return type;
            }
        };
    }

    private String full(String path, String ref) {
        if (!ref.startsWith(".")) return ref;
        if (pkg == null) {
            throw new BlueprintException(path, "'" + ref + "' starts with a dot, but the file is not on the classpath",
                    "write the full name");
        }
        return pkg.isEmpty() ? ref.substring(1) : pkg + ref;
    }

    /** The class {@code name}, reading its last dots as nesting while no class matches; not initialized. */
    private @Nullable Class<?> find(String name) {
        for (String binary = name; ; ) {
            try {
                return Class.forName(binary, false, loader);
            } catch (NoClassDefFoundError e) {
                // The name in another letter case, on a file system that ignores it; else a class it needs is missing.
                if (e.getMessage() == null || !e.getMessage().contains("wrong name")) throw e;
                return null;
            } catch (ClassNotFoundException e) {
                int dot = binary.lastIndexOf('.');
                if (dot < 0) return null;
                binary = binary.substring(0, dot) + '$' + binary.substring(dot + 1);
            }
        }
    }
}
