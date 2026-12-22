package org.libpetri.adk.net;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;

import com.google.adk.apps.App;
import com.google.adk.runner.Runner;
import com.google.adk.sessions.InMemorySessionService;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIf;
import org.libpetri.smt.SmtVerifier;

/** java/README.md's blueprint, read from the README: it loads, its claims are proven, and it answers. */
@Timeout(60)
class ReadmeBlueprintTest {

    static boolean z3Available() {
        return SmtVerifier.z3Available();
    }

    private static PetriNet load(ExecutorService orchestrator) throws Exception {
        String readme = Files.readString(Path.of("README.md"));
        int start = readme.indexOf("```yaml\n# src/main/resources/com/acme/answers/answer.yaml") + "```yaml\n".length();
        return PetriNet.builder(readme.substring(start, readme.indexOf("```", start)), "README.md",
                        new CodeRefs("org.libpetri.adk.net", ReadmeBlueprintTest.class.getClassLoader()))
                .orchestratorExecutor(orchestrator).build();
    }

    @Test
    @EnabledIf("z3Available")
    void its_claims_are_proven() throws Exception {
        try (var orchestrator = Executors.newVirtualThreadPerTaskExecutor(); var net = load(orchestrator)) {
            assertThat(net.verify()).hasSize(2);
            for (var proof : net.verify()) {
                assertWithMessage(proof.label() + "\n" + proof.result().report()).that(proof.proven()).isTrue();
            }
        }
    }

    @Test
    void the_fast_draft_answers() throws Exception {
        var sessions = new InMemorySessionService();
        var session = sessions.createSession("app", "u").blockingGet();
        try (var orchestrator = Executors.newVirtualThreadPerTaskExecutor(); var net = load(orchestrator)) {
            var events = Runner.builder().app(App.builder().name("app").rootNode(net).build())
                    .sessionService(sessions).build()
                    .runAsync("u", session.id(), Content.builder().role("user").parts(Part.fromText("why?")).build())
                    .toList().blockingGet();
            assertThat(events.stream().map(e -> e.content().map(Content::text).orElse(null)).toList())
                    .contains("fast: why?");
        }
    }
}
