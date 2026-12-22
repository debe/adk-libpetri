package org.libpetri.adk.workflow;

import com.google.adk.agents.BaseAgent;
import com.google.adk.agents.Instruction;
import com.google.adk.agents.LlmAgent;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.libpetri.adk.Experimental;

/**
 * Whether a compiled workflow accepts an agent whose instruction template
 * reads session state ({@code {name}}), as the Python port's {@code state}
 * option. The net's marking is the state (design principle 2), so a read of
 * the session is refused unless the caller opts in.
 *
 * <p>Only instruction templates are checked. What an
 * {@link Instruction.Provider}, a callback, a tool or a function node's body
 * reads cannot be seen from outside in Java.
 */
@Experimental
public enum StateReads {
    /** Refuse an agent whose instruction reads session state. */
    REJECT,
    /** Accept it: ADK fills the template from the session, which the net neither sees nor orders. */
    LEGACY_READ;

    /** ADK's {@code InstructionUtils} placeholder: braces around text without braces. */
    private static final Pattern PLACEHOLDER = Pattern.compile("\\{+([^{}]*)}+");
    private static final Pattern STATE_NAME = Pattern.compile("(?:(?:app|user|temp):)?"
            + "\\p{javaJavaIdentifierStart}\\p{javaJavaIdentifierPart}*");

    /**
     * The placeholders that read session state in the instructions
     * {@code agent}'s run may use, each as {@code agent {name}}. The whole
     * tree {@code agent} belongs to is read: a single-turn agent runs a
     * transfer target inside its own run, and the root's global instruction
     * applies to every agent under it.
     */
    static List<String> in(LlmAgent agent) {
        Set<String> reads = new LinkedHashSet<>();
        var tree = new ArrayList<BaseAgent>(List.of(agent.rootAgent()));
        for (int i = 0; i < tree.size(); i++) {
            tree.addAll(tree.get(i).subAgents());
            if (tree.get(i) instanceof LlmAgent llm) {
                add(llm.name(), llm.instruction(), reads);
                add(llm.name(), llm.globalInstruction(), reads);
            }
        }
        return List.copyOf(reads);
    }

    private static void add(String agent, Instruction instruction, Set<String> reads) {
        if (!(instruction instanceof Instruction.Static template)) {
            return;
        }
        Matcher found = PLACEHOLDER.matcher(template.instruction());
        while (found.find()) {
            String name = found.group(1).trim();
            if (name.endsWith("?")) {
                name = name.substring(0, name.length() - 1);
            }
            if (STATE_NAME.matcher(name).matches()) {
                reads.add(agent + " {" + name + "}");
            }
        }
    }
}
