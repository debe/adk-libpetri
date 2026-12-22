package org.libpetri.adk.net;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.adk.JsonBaseModel;
import com.google.adk.events.Event;
import com.google.genai.types.Content;
import com.google.genai.types.Part;
import java.util.List;
import java.util.Map;

/** Values on their way between ADK, which hands a node's output on in JSON form, and typed places. */
final class Values {

    private static final ObjectMapper JSON = JsonBaseModel.getMapper();

    private Values() {}

    /**
     * {@code value} as a {@code type}: itself, or read from its JSON form,
     * which may not hold a field {@code type} does not have. ADK's mapper
     * skips such a field, and would make an empty {@code type} of any object.
     * Only the object's own fields are checked, not those of objects inside it.
     */
    static <T> T as(Class<T> type, Object value) {
        if (type.isInstance(value)) return type.cast(value);
        if (type == String.class) {
            throw new IllegalArgumentException("a " + value.getClass().getSimpleName() + " is not a String");
        }
        JsonNode given = JSON.valueToTree(value);
        T read = JSON.convertValue(given, type);
        JsonNode kept = JSON.valueToTree(read);
        List<String> unknown = given.properties().stream()
                .filter(field -> !field.getValue().isNull() && !kept.has(field.getKey())).map(Map.Entry::getKey).toList();
        if (!unknown.isEmpty()) {
            throw new IllegalArgumentException("a " + type.getSimpleName() + " has no field " + unknown);
        }
        return read;
    }

    /**
     * {@code action: emit}: an {@code Event} as it is, a {@code Content} or
     * text as a message, anything else as the event's output. Text and
     * content are the event's output too, which is what a {@code Workflow}
     * hands its next node.
     */
    static Event event(Object value, String author, long timestamp) {
        if (value instanceof Event event) {
            return event.id() == null || event.id().isEmpty()
                    ? event.toBuilder().id(Event.generateEventId()).build() : event;
        }
        var event = Event.builder().id(Event.generateEventId()).author(author).timestamp(timestamp).output(value);
        if (value instanceof Content content) event.content(content);
        if (value instanceof String text) event.content(message(text));
        return event.build();
    }

    /** The answer as it leaves the net: one that is only a value also gets a text to show. */
    static Event answer(Event event) {
        if (event.content().isPresent() || event.output().isEmpty()) return event;
        return event.toBuilder().content(message(text(event.output().get()))).build();
    }

    /** A value's {@code text} field if it has one, else the value as JSON. */
    private static String text(Object value) {
        if (value instanceof String s) return s;
        JsonNode json = JSON.valueToTree(value);
        if (json.path("text").isTextual()) return json.path("text").textValue();
        try {
            return "```json\n" + JSON.writerWithDefaultPrettyPrinter().writeValueAsString(json) + "\n```";
        } catch (JsonProcessingException e) {
            return String.valueOf(value);
        }
    }

    private static Content message(String text) {
        return Content.builder().role("model").parts(Part.fromText(text)).build();
    }
}
