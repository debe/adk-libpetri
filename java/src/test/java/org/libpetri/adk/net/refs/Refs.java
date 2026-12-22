package org.libpetri.adk.net.refs;

import com.google.adk.workflow.FunctionNode;
import com.google.adk.workflow.FunctionNodes;
import java.util.function.Supplier;

/** Code refs that need a package of their own: here the loader has only public access. */
public final class Refs extends NotPublic {

    private Refs() {}

    public int instanceField = 1;

    public String instance() {
        return "";
    }

    /** A signature ADK makes no node of. */
    public static Supplier<String> supplies() {
        return () -> "";
    }

    /** Its static initializer throws. */
    public static final class Broken {
        public static final FunctionNode<String, String> NODE = node();

        private static FunctionNode<String, String> node() {
            if (true) throw new IllegalStateException("not today");
            return FunctionNodes.of("n", String.class, String.class, (ctx, in) -> in);
        }

        public static String method() {
            return "";
        }
    }
}

class NotPublic {
    public static String inherited() {
        return "";
    }
}
