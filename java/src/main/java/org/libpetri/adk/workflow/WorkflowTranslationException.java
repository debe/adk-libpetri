package org.libpetri.adk.workflow;

import java.util.List;
import java.util.stream.Collectors;
import org.libpetri.adk.Experimental;

/**
 * A workflow uses a construct the compiler does not compile; {@link #problems()}
 * names each one. Nothing is approximated.
 */
@Experimental
public final class WorkflowTranslationException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;

    /**
     * One construct the compiler refused.
     *
     * @param construct what it is, for example {@code route} or {@code join}
     * @param node      the node (or the workflow) that has it
     * @param detail    a sentence for people
     */
    public record Problem(String construct, String node, String detail) {}

    private final transient List<Problem> problems;

    WorkflowTranslationException(String workflow, List<Problem> problems) {
        super("Workflow '" + workflow + "' cannot be compiled yet: "
                + problems.stream().map(Problem::detail).collect(Collectors.joining("; ")) + ".");
        this.problems = List.copyOf(problems);
    }

    /** Every construct that was refused, in graph order. */
    public List<Problem> problems() {
        return problems;
    }
}
