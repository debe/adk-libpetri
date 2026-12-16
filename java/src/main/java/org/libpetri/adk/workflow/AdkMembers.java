package org.libpetri.adk.workflow;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Field;
import java.lang.reflect.Method;

/**
 * Resolves the ADK members {@link ChildRuns} and {@link NodeAttempts} reach
 * through reflection (ADR 0014 decision 7), one at a time, remembering which
 * one it is at so that a failure names it. A method must keep its
 * parameter and return types and a field its declared type: a release that
 * changed either has moved the member, as one that renamed it has. Each
 * member is made accessible as it resolves, so a refusal names it too.
 */
final class AdkMembers {

    private final MethodHandles.Lookup lookup = MethodHandles.lookup();
    private String member = "";

    /** The member being resolved, or the last one resolved. */
    String at() {
        return member;
    }

    /** {@code owner}'s declared {@code method(parameters)}, which must return {@code returns}. */
    Method method(String name, Class<?> owner, String method, Class<?> returns, Class<?>... parameters)
            throws ReflectiveOperationException {
        member = name;
        Method m = owner.getDeclaredMethod(method, parameters);
        if (m.getReturnType() != returns) {
            throw new NoSuchMethodException(name + " returns " + m.getReturnType().getName()
                    + ", not " + returns.getName());
        }
        m.setAccessible(true);
        return m;
    }

    /** {@link #method}, as a handle. */
    MethodHandle handle(String name, Class<?> owner, String method, Class<?> returns, Class<?>... parameters)
            throws ReflectiveOperationException {
        return lookup.unreflect(method(name, owner, method, returns, parameters));
    }

    /** {@code owner}'s declared {@code field}, which must be of {@code type}. */
    Field field(String name, Class<?> owner, String field, Class<?> type) throws ReflectiveOperationException {
        member = name;
        Field f = owner.getDeclaredField(field);
        if (f.getType() != type) {
            throw new NoSuchFieldException(name + " is a " + f.getType().getName() + ", not a "
                    + type.getName());
        }
        f.setAccessible(true);
        return f;
    }

    /** {@link #field}'s getter. */
    MethodHandle getter(String name, Class<?> owner, String field, Class<?> type)
            throws ReflectiveOperationException {
        return lookup.unreflectGetter(field(name, owner, field, type));
    }

    /** The class {@code className}, named {@code name}. */
    Class<?> type(String name, String className) throws ClassNotFoundException {
        member = name;
        return Class.forName(className);
    }

    /** The failure of a class whose member {@code missing} could not be reached. */
    static IllegalStateException unreachable(String missing) {
        return new IllegalStateException("ADK's " + missing + " is not reachable: this ADK release "
                + "moved a member a compiled workflow reads; re-check the reflective seams in ADR 0014");
    }

    /** {@code e} as thrown by a handle's invocation: unchecked as it is, or wrapped. */
    static RuntimeException rethrown(Throwable e) {
        if (e instanceof RuntimeException runtime) {
            return runtime;
        }
        if (e instanceof Error error) {
            throw error;
        }
        return new IllegalStateException(e);
    }
}
