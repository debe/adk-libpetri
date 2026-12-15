package org.libpetri.adk.demos;

import com.google.genai.Client;
import com.google.genai.types.Content;
import com.google.genai.types.GenerateContentConfig;
import com.google.genai.types.HttpOptions;
import com.google.genai.types.LiveConnectConfig;
import java.util.List;
import java.util.Optional;

/**
 * The per-backend request rules ADK 2.0's {@code Gemini} applies on top of
 * {@code GeminiUtil}'s request preparation, for the exemplars that call genai
 * directly ({@link SyncGeminiLlm}, {@link SyncGeminiLiveConnection}). Copy it
 * along with them.
 *
 * <ul>
 *   <li><b>API version.</b> Since genai 2.0 a Gemini Developer API client
 *       defaults to {@code v1}, where the Live API, context caching, the
 *       {@code -latest} aliases and some preview models do not exist. ADK's
 *       {@code Gemini} sets {@code v1beta} on each request when the client is
 *       on the Gemini Developer API and was built without an API version, and
 *       leaves Vertex AI clients and explicit versions alone
 *       ({@link #apiVersionFor}).</li>
 *   <li><b>Part metadata.</b> genai refuses a part's {@code partMetadata} on
 *       Vertex AI before it sends anything, failing the whole call; parts
 *       converted from A2A carry it. ADK's {@code Gemini} and
 *       {@code GeminiLlmConnection} clear it on Vertex AI
 *       ({@code GeminiUtil.withoutPartMetadata}, package-private), so
 *       {@link #contentsFor} does too.</li>
 * </ul>
 *
 * <p>It mirrors those two rules only. ADK 2.0's {@code GeminiLlmConnection}
 * applies three more to live requests, which {@link SyncGeminiLiveConnection}
 * does not, so a copy must add them if it needs them:
 *
 * <ul>
 *   <li><b>Realtime field split</b> (new in 2.0). For a Gemini 3.x Live or
 *       Gemini 3.5 Live Translate model, {@code sendRealtime} sends audio in
 *       the {@code audio} field and images in the {@code video} field, and
 *       drops a blob of any other MIME type, instead of sending every blob as
 *       {@code media}.</li>
 *   <li><b>Tool-response routing.</b> A content whose parts are all function
 *       responses goes out through {@code sendToolResponse}, not as client
 *       content.</li>
 *   <li><b>History filtering</b> (new in 2.0). {@code sendHistory} drops audio
 *       and {@code _adk_live} artifact references
 *       ({@code LiveHistory.replayableParts}), skips a content left empty, and
 *       completes the turn only when the remaining history ends with a user
 *       turn.</li>
 * </ul>
 */
final class GeminiBackend {

    /** The version ADK's {@code Gemini} sends on the Gemini Developer API. */
    static final String GEMINI_API_VERSION = "v1beta";

    private GeminiBackend() {}

    /**
     * The version to put on each request for {@code client}, or empty when the
     * client's own version applies (Vertex AI, or a version set at build time).
     */
    static Optional<String> apiVersionFor(Client client) {
        return !client.vertexAI() && client.isDefaultApiVersion()
                ? Optional.of(GEMINI_API_VERSION)
                : Optional.empty();
    }

    /** {@code config} with {@code version} in its HTTP options, unless they already set one. */
    static GenerateContentConfig apply(GenerateContentConfig config, Optional<String> version) {
        if (version.isEmpty()) {
            return config;
        }
        GenerateContentConfig base = config != null ? config : GenerateContentConfig.builder().build();
        return base.toBuilder()
                .httpOptions(withVersion(base.httpOptions(), version.get()))
                .build();
    }

    /** {@code config} with {@code version} in its HTTP options, unless they already set one. */
    static LiveConnectConfig apply(LiveConnectConfig config, Optional<String> version) {
        if (version.isEmpty()) {
            return config;
        }
        return config.toBuilder()
                .httpOptions(withVersion(config.httpOptions(), version.get()))
                .build();
    }

    private static HttpOptions withVersion(Optional<HttpOptions> options, String version) {
        if (options.isEmpty()) {
            return HttpOptions.builder().apiVersion(version).build();
        }
        return options.get().apiVersion().isPresent()
                ? options.get()
                : options.get().toBuilder().apiVersion(version).build();
    }

    /** {@code contents} as {@code client}'s backend accepts them: on Vertex AI, without part metadata. */
    static List<Content> contentsFor(Client client, List<Content> contents) {
        return client.vertexAI() ? contents.stream().map(GeminiBackend::withoutPartMetadata).toList() : contents;
    }

    /** {@code content} without part metadata, as ADK's {@code GeminiUtil.withoutPartMetadata}. */
    static Content withoutPartMetadata(Content content) {
        return content.parts()
                .filter(parts -> parts.stream().anyMatch(part -> part.partMetadata().isPresent()))
                .map(parts -> content.toBuilder()
                        .parts(parts.stream().map(part -> part.toBuilder().clearPartMetadata().build()).toList())
                        .build())
                .orElse(content);
    }
}
