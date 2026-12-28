package io.streamops.runner;

import dev.cel.common.values.NullValue;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Reads events the way the control plane does: a whole number is a long, any
 * other number a double, and a number that fits neither is an error, because
 * rounding it would silently change an ID or an amount.
 */
final class Json {
    static final JsonMapper MAPPER = JsonMapper.builder().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();

    private Json() {}

    static JsonNode parse(byte[] value) throws EventException {
        if (value == null) throw new EventException("empty_value", "The event has no value.");
        JsonNode node;
        try {
            node = MAPPER.readTree(value);
        } catch (JacksonException e) {
            throw new EventException("invalid_json", "Not valid JSON: " + e.getOriginalMessage());
        }
        if (node.isMissingNode()) throw new EventException("invalid_json", "Not valid JSON: the value is empty");
        return node;
    }

    /** Values for an expression. Null needs CEL's own marker, or CEL takes the field for unknown. */
    static Object toCel(JsonNode n) throws EventException {
        if (n.isObject()) {
            Map<String, Object> out = new LinkedHashMap<>();
            for (Map.Entry<String, JsonNode> e : n.properties()) out.put(e.getKey(), toCel(e.getValue()));
            return out;
        }
        if (n.isArray()) {
            List<Object> out = new ArrayList<>(n.size());
            for (JsonNode item : n) out.add(toCel(item));
            return out;
        }
        if (n.isIntegralNumber()) {
            if (!n.canConvertToLong()) throw tooLarge(n);
            return n.longValue();
        }
        if (n.isNumber()) {
            double d = n.doubleValue();
            if (Double.isInfinite(d)) throw tooLarge(n);
            return d;
        }
        if (n.isBoolean()) return n.booleanValue();
        if (n.isNull()) return NullValue.NULL_VALUE;
        return n.stringValue();
    }

    private static EventException tooLarge(JsonNode n) {
        return new EventException("number_too_large", "A number is too large to read exactly: " + n);
    }

    static byte[] write(Object value) {
        return MAPPER.writeValueAsBytes(value);
    }
}
