package org.libpetri.adk.demos;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.google.genai.Client;
import com.google.genai.types.Part;
import com.google.genai.types.Content;
import com.google.genai.types.LiveSendClientContentParameters;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.AccessToken;
import com.google.genai.types.ClientOptions;
import com.google.genai.types.HttpOptions;
import com.google.genai.types.LiveConnectConfig;
import com.google.genai.types.LiveServerContent;
import com.google.genai.types.LiveServerMessage;
import com.google.genai.types.VoiceActivity;
import com.google.genai.types.VoiceActivityType;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import okhttp3.OkHttpClient;
import org.junit.jupiter.api.Test;
import org.libpetri.adk.demos.SyncGeminiLiveConnection.VoiceSignal;
import org.libpetri.adk.demos.voice.BargeInSubnet;
import org.libpetri.adk.demos.voice.VadSubnet;
import org.libpetri.core.PetriNet;
import org.libpetri.core.Place;
import org.libpetri.core.Token;
import org.libpetri.core.TransitionAction;
import org.libpetri.event.EventStore;
import org.libpetri.runtime.BitmapNetExecutor;
import org.libpetri.runtime.Marking;

/**
 * Proves the live-connection exemplar's value without a live WebSocket: the
 * server-side signals ADK's {@code LlmResponse} drops are decoded into typed
 * {@link VoiceSignal}s ({@link #vad_activity_start_decodes_to_speech_started}
 * etc.), and those signals, injected as env-place tokens, drive the stock
 * {@code VadSubnet}/{@code BargeInSubnet} exactly as a real voice frontend would
 * ({@link #decoded_interrupt_while_window_open_routes_to_barge_in}).
 *
 * <p>The connection's wire path ({@code client.async.live.connect(...)},
 * send/close) needs a real Live endpoint and is exercised by the consumer, not
 * here. Only the handshake URL is checked, by stopping the call in the client's
 * own HTTP stack before it leaves the process.
 */
class SyncGeminiLiveConnectionTest {

    /**
     * The Live API exists only on {@code v1beta}, and genai 2 defaults a
     * Gemini Developer API client to {@code v1}. ADK's {@code Gemini.connect}
     * sets {@code v1beta} per connection for such a client; this bypass must
     * too, or every connection fails on a client built the plain way.
     */
    @Test
    void a_default_developer_api_client_connects_on_v1beta_like_adks_gemini() throws Exception {
        assumeTrue(System.getenv("GOOGLE_GENAI_API_VERSION") == null, "GOOGLE_GENAI_API_VERSION is set");
        assertThat(handshakePath(null)).contains("v1beta.GenerativeService.BidiGenerateContent");
    }

    /** A version set on the client wins, as it does in ADK's {@code Gemini}. */
    @Test
    void a_version_set_on_the_client_is_kept() throws Exception {
        assertThat(handshakePath("v1alpha")).contains("v1alpha.GenerativeService.BidiGenerateContent");
    }

    /**
     * genai refuses part metadata on Vertex AI before it sends, failing the
     * call; ADK's {@code GeminiLlmConnection} clears it there, and so does
     * the frame builder both of this connection's content sends use, for a
     * turn and for history (which leaves {@code turnComplete} unset). The two
     * sends themselves are not driven here: that needs a live genai
     * {@code AsyncSession}, whose constructor is package-private.
     */
    @Test
    void part_metadata_is_cleared_from_frames_on_vertex_ai_like_adks_connection() throws Exception {
        var frame = framesOf(vertex(), true);
        assertThat(frame.turns().orElseThrow().get(0).parts().orElseThrow().get(0).partMetadata()).isEmpty();
        assertThat(frame.turns().orElseThrow().get(0).text()).isEqualTo("hi");
        assertThat(frame.turnComplete()).hasValue(true);
        var history = framesOf(vertex(), null);
        assertThat(history.turns().orElseThrow().get(0).parts().orElseThrow().get(0).partMetadata()).isEmpty();
        assertThat(history.turnComplete()).isEmpty();
    }

    private static Client vertex() {
        return Client.builder().vertexAI(true).project("p").location("us-central1")
                .credentials(GoogleCredentials.create(new AccessToken("test-token", null)))
                .clientOptions(ClientOptions.builder().customHttpClient(refusingHttp()).build())
                .build();
    }

    @Test
    void part_metadata_is_kept_in_frames_on_the_gemini_developer_api() throws Exception {
        Client developer = Client.builder().vertexAI(false).apiKey("test-key")
                .clientOptions(ClientOptions.builder().customHttpClient(refusingHttp()).build())
                .build();
        assertThat(framesOf(developer, true).turns().orElseThrow().get(0).parts().orElseThrow().get(0).partMetadata())
                .hasValue(Map.of("source", "a2a"));
    }

    /** The frame a connection over {@code client} builds for one turn carrying part metadata. */
    private static LiveSendClientContentParameters framesOf(Client client, Boolean turnComplete) {
        try {
            var connection = new SyncGeminiLiveConnection(
                    client, "gemini-live-2.5-flash", LiveConnectConfig.builder().build());
            try {
                var turn = Content.builder().role("user").parts(List.of(Part.builder()
                        .text("hi").partMetadata(Map.of("source", "a2a")).build())).build();
                return connection.clientContent(List.of(turn), turnComplete);
            } finally {
                connection.close();
            }
        } finally {
            client.close();
        }
    }

    /** An HTTP client that never connects, so building a connection stays offline. */
    private static OkHttpClient refusingHttp() {
        return new OkHttpClient.Builder()
                .addInterceptor(chain -> {
                    throw new IOException("offline");
                })
                .build();
    }

    /**
     * The URL of the websocket handshake a connection sends. genai dials
     * {@code wss://} through the client's own OkHttp client, so an
     * interceptor on it records the URL and stops the call there.
     */
    private static String handshakePath(String apiVersion) throws Exception {
        var url = new CompletableFuture<String>();
        var http = new OkHttpClient.Builder()
                .addInterceptor(chain -> {
                    url.complete(chain.request().url().encodedPath());
                    throw new IOException("handshake recorded");
                })
                .build();
        var options = HttpOptions.builder();
        if (apiVersion != null) {
            options.apiVersion(apiVersion);
        }
        Client client = Client.builder()
                .vertexAI(false)
                .apiKey("test-key")
                .httpOptions(options.build())
                .clientOptions(ClientOptions.builder().customHttpClient(http).build())
                .build();
        try {
            var connection = new SyncGeminiLiveConnection(
                    client, "gemini-live-2.5-flash", LiveConnectConfig.builder().build());
            try {
                return url.get(10, TimeUnit.SECONDS);
            } finally {
                connection.close();
            }
        } finally {
            client.close();
        }
    }

    // ============================================================
    //  Decode: the signals ADK drops, surfaced as distinct events
    // ============================================================

    @Test
    void vad_activity_start_decodes_to_speech_started() {
        assertThat(SyncGeminiLiveConnection.voiceSignals(vadEdge(VoiceActivityType.Known.ACTIVITY_START)))
                .containsExactly(VoiceSignal.SPEECH_STARTED);
    }

    @Test
    void vad_activity_end_decodes_to_speech_stopped() {
        assertThat(SyncGeminiLiveConnection.voiceSignals(vadEdge(VoiceActivityType.Known.ACTIVITY_END)))
                .containsExactly(VoiceSignal.SPEECH_STOPPED);
    }

    @Test
    void interrupted_content_decodes_to_interrupted() {
        assertThat(SyncGeminiLiveConnection.voiceSignals(
                serverContent(LiveServerContent.builder().interrupted(true).build())))
                .containsExactly(VoiceSignal.INTERRUPTED);
    }

    @Test
    void turn_complete_content_decodes_to_turn_complete() {
        assertThat(SyncGeminiLiveConnection.voiceSignals(
                serverContent(LiveServerContent.builder().turnComplete(true).build())))
                .containsExactly(VoiceSignal.TURN_COMPLETE);
    }

    @Test
    void interrupt_and_turn_complete_in_one_message_decode_to_both() {
        assertThat(SyncGeminiLiveConnection.voiceSignals(serverContent(
                LiveServerContent.builder().interrupted(true).turnComplete(true).build())))
                .containsExactly(VoiceSignal.INTERRUPTED, VoiceSignal.TURN_COMPLETE);
    }

    @Test
    void message_with_no_modeled_edge_decodes_to_empty() {
        // A setup-complete / usage-metadata / plain-audio frame carries no edge
        // the net models, so it must not spuriously inject anything.
        assertThat(SyncGeminiLiveConnection.voiceSignals(LiveServerMessage.builder().build()))
                .isEmpty();
    }

    @Test
    void unspecified_vad_type_decodes_to_empty() {
        assertThat(SyncGeminiLiveConnection.voiceSignals(vadEdge(VoiceActivityType.Known.TYPE_UNSPECIFIED)))
                .isEmpty();
    }

    // ============================================================
    //  Integration: decoded signals reach the Vad/BargeIn subnets
    // ============================================================

    @Test
    void decoded_speech_start_opens_the_vad_window() {
        var signals = SyncGeminiLiveConnection.voiceSignals(vadEdge(VoiceActivityType.Known.ACTIVITY_START));
        assertThat(signals).containsExactly(VoiceSignal.SPEECH_STARTED);

        Marking m = run(vadNet(), seedFor(signals));

        assertThat(m.peekTokens(VadSubnet.VOICE_ACTIVITY_OPEN)).hasSize(1);
    }

    @Test
    void decoded_interrupt_while_window_open_routes_to_barge_in() {
        var net = PetriNet.builder("vad+bargein")
                .compose(VadSubnet.DEF)
                .compose(BargeInSubnet.DEF)
                .build()
                .bindActions(merge(VadSubnet.actionBindings(), BargeInSubnet.actionBindings()));

        // Phase 1: a decoded ACTIVITY_START opens the window via VadSubnet.
        Marking afterSpeech = run(net,
                seedFor(SyncGeminiLiveConnection.voiceSignals(vadEdge(VoiceActivityType.Known.ACTIVITY_START))));
        assertThat(afterSpeech.peekTokens(VadSubnet.VOICE_ACTIVITY_OPEN)).hasSize(1);

        // Phase 2: carry the open window forward, then a decoded interrupt.
        var phase2 = new LinkedHashMap<Place<?>, List<Token<?>>>();
        phase2.put(VadSubnet.VOICE_ACTIVITY_OPEN,
                new ArrayList<>(afterSpeech.peekTokens(VadSubnet.VOICE_ACTIVITY_OPEN)));
        phase2.putAll(seedFor(SyncGeminiLiveConnection.voiceSignals(
                serverContent(LiveServerContent.builder().interrupted(true).build()))));

        Marking afterInterrupt = run(net, phase2);
        assertThat(afterInterrupt.peekTokens(BargeInSubnet.Places.BARGE_IN_SENT)).hasSize(1);
        assertThat(afterInterrupt.peekTokens(BargeInSubnet.Places.INTERRUPT_DISCARDED)).isEmpty();
    }

    // ============================================================
    //  Fixture
    // ============================================================

    /** Maps decoded signals to their env place, the call-site routing the exemplar documents. */
    private static Place<Void> placeFor(VoiceSignal signal) {
        return switch (signal) {
            case SPEECH_STARTED -> VadSubnet.Places.SPEECH_STARTED;
            case SPEECH_STOPPED -> VadSubnet.Places.SPEECH_STOPPED;
            case INTERRUPTED -> BargeInSubnet.Places.INTERRUPTED;
            case TURN_COMPLETE -> null; // no place in this fixture; budget-drain in real wiring
        };
    }

    private static Map<Place<?>, List<Token<?>>> seedFor(List<VoiceSignal> signals) {
        var initial = new LinkedHashMap<Place<?>, List<Token<?>>>();
        for (VoiceSignal s : signals) {
            Place<Void> place = placeFor(s);
            if (place != null) {
                initial.computeIfAbsent(place, k -> new ArrayList<>()).add(Token.of((Void) null));
            }
        }
        return initial;
    }

    private static LiveServerMessage vadEdge(VoiceActivityType.Known type) {
        return LiveServerMessage.builder()
                .voiceActivity(VoiceActivity.builder().voiceActivityType(type).build())
                .build();
    }

    private static LiveServerMessage serverContent(LiveServerContent content) {
        return LiveServerMessage.builder().serverContent(content).build();
    }

    private static PetriNet vadNet() {
        return PetriNet.builder("vad")
                .compose(VadSubnet.DEF)
                .build()
                .bindActions(VadSubnet.actionBindings());
    }

    private static Map<String, TransitionAction> merge(
            Map<String, TransitionAction> a, Map<String, TransitionAction> b) {
        var merged = new LinkedHashMap<>(a);
        merged.putAll(b);
        return merged;
    }

    private static Marking run(PetriNet net, Map<Place<?>, List<Token<?>>> initial) {
        return BitmapNetExecutor.builder(net, initial)
                .eventStore(EventStore.inMemory())
                .build()
                .run();
    }
}
