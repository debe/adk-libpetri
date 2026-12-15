package org.libpetri.adk.runner;

import com.google.adk.agents.InvocationContext;
import com.google.adk.flows.llmflows.FileUris;
import com.google.genai.types.Content;
import java.util.List;
import java.util.Optional;

/**
 * The checks ADK 2.0 applies to what a caller sends before it reaches a model,
 * on the paths where a net, not ADK's {@code BaseLlmFlow}, sends it. A model
 * fetches a file URI with the agent's credentials, so these are not left to
 * the caller.
 */
final class CallerContent {

    private CallerContent() {}

    /**
     * Fails an invocation whose {@code FileUriPolicy} checks all content: ADK
     * applies such a policy to every model request inside {@code BaseLlmFlow},
     * and a net sends its own requests, which ADK never sees. Empty when the
     * policy is one a net can honour.
     */
    static Optional<UnsupportedOperationException> refusedPolicy(InvocationContext context) {
        if (!context.fileUriPolicy().checksAllContent()) {
            return Optional.empty();
        }
        return Optional.of(new UnsupportedOperationException(
                "A net does not apply a FileUriPolicy that checks all content: it sends its own "
                + "model requests, which ADK's BaseLlmFlow never sees. Check file URIs in the tools "
                + "and model the net calls, and use a policy that checks the caller's message."));
    }

    /**
     * {@code content}, which the caller wrote, as ADK 2.0's
     * {@code BaseLlmFlow.sendLiveContent} admits it before sending: a message
     * with a function call is refused, and every file URI goes through the
     * invocation's policy; a message with no role and no function response
     * gets the user role, as ADK gives it. Empty when the policy leaves no
     * part.
     *
     * @throws IllegalArgumentException if {@code content} has a function call
     * @throws com.google.adk.models.DisallowedFileUriException if the policy rejects a URI
     */
    static Optional<Content> admit(InvocationContext context, Content content) {
        if (content.parts().orElse(List.of()).stream().anyMatch(p -> p.functionCall().isPresent())) {
            throw new IllegalArgumentException("User message cannot contain function calls.");
        }
        return FileUris.filterCallerContent(context, content).map(CallerContent::withUserRole);
    }

    private static Content withUserRole(Content content) {
        boolean answersTools = content.parts().orElse(List.of()).stream()
                .anyMatch(p -> p.functionResponse().isPresent());
        boolean hasRole = content.role().filter(role -> !role.isEmpty()).isPresent();
        return answersTools || hasRole ? content : content.toBuilder().role("user").build();
    }
}
