package io.streamops.runner;

import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * One Kafka record on its way through a pipeline. Never changed once made, because
 * object reuse is on and two branches can hold the same one. Public fields let
 * Flink serialize it without Kryo.
 */
public class Event {
    static final String ID = "streamops-event-id";
    static final String TIME = "streamops-event-ts";
    // On a replayed event. The control plane writes them, see recovery/record.go.
    static final String REPLAY = "streamops-replay-id";
    static final String REPLAY_NODE = "streamops-replay-node";
    static final String ORIGIN = "streamops-origin";
    static final String ORIGIN_TIME = "streamops-origin-ts";
    private static final Set<String> REPLAY_HEADERS = Set.of(REPLAY, REPLAY_NODE, ORIGIN, ORIGIN_TIME);

    public String topic;
    public int partition;
    public long offset;
    public long timestamp;
    public byte[] key;
    /** The original bytes, whatever later steps did. */
    public byte[] value;
    public String[] headerNames;
    public byte[][] headerValues;
    /** The JSON after a map step. Null while the event is as it arrived. */
    public byte[] changed;
    /** Null unless the event is sent again after it failed at a node. */
    public String replayId;
    public String replayNode;
    /** It has got past that node this time. */
    public boolean passed;

    private transient JsonNode json;
    private transient Object values;

    public Event() {}

    static Event of(ConsumerRecord<byte[], byte[]> r) {
        Event e = new Event();
        e.topic = r.topic();
        e.partition = r.partition();
        e.offset = r.offset();
        e.timestamp = r.timestamp();
        e.key = r.key();
        e.value = r.value();
        Header[] headers = r.headers().toArray();
        e.headerNames = new String[headers.length];
        e.headerValues = new byte[headers.length][];
        for (int i = 0; i < headers.length; i++) {
            e.headerNames[i] = headers[i].key();
            e.headerValues[i] = headers[i].value() == null ? new byte[0] : headers[i].value();
        }
        return e;
    }

    /**
     * An event from the replay topic, which is the original again: it keeps its
     * coordinates, and so its identity and age. Null if it is not from StreamOps.
     */
    static Event replayed(ConsumerRecord<byte[], byte[]> r) {
        Event e = of(r);
        String origin = e.header(ORIGIN);
        String time = e.header(ORIGIN_TIME);
        e.replayId = e.header(REPLAY);
        e.replayNode = e.header(REPLAY_NODE);
        if (origin == null || time == null || e.replayId == null || e.replayNode == null) return null;
        String[] part = origin.split(":");
        try {
            UUID.fromString(e.replayId); // the ledger's column has this type
            if (part.length != 3) return null;
            e.topic = part[0];
            e.partition = Integer.parseInt(part[1]);
            e.offset = Long.parseLong(part[2]);
            e.timestamp = Long.parseLong(time);
        } catch (IllegalArgumentException x) {
            return null;
        }
        return e;
    }

    JsonNode json() throws EventException {
        if (json == null) json = Json.parse(output());
        return json;
    }

    /** The event as an expression sees it. */
    Object values() throws EventException {
        if (values == null) values = Json.toCel(json());
        return values;
    }

    byte[] output() {
        return changed != null ? changed : value;
    }

    /** Every expression sees the event as it entered the step, so their order does not matter. */
    Event with(Map<String, Expression> set) throws EventException {
        if (!(json() instanceof ObjectNode object)) throw new EventException("not_an_object", "The event is not a JSON object, so no field can be set.");
        values(); // reports a number that cannot be kept exactly
        ObjectNode copy = Json.MAPPER.createObjectNode();
        copy.setAll(object);
        for (Map.Entry<String, Expression> e : set.entrySet()) {
            Object result;
            try {
                result = e.getValue().eval(values);
            } catch (EventException x) {
                throw new EventException(x.errorClass, e.getKey() + ": " + x.getMessage());
            }
            copy.set(e.getKey(), Json.MAPPER.valueToTree(result));
        }
        Event out = copy();
        out.changed = Json.write(copy);
        out.json = copy;
        out.values = null;
        return out;
    }

    Event pass() {
        Event out = copy();
        out.passed = true;
        return out;
    }

    private Event copy() {
        Event out = new Event();
        out.topic = topic;
        out.partition = partition;
        out.offset = offset;
        out.timestamp = timestamp;
        out.key = key;
        out.value = value;
        out.headerNames = headerNames;
        out.headerValues = headerValues;
        out.changed = changed;
        out.replayId = replayId;
        out.replayNode = replayNode;
        out.passed = passed;
        out.json = json;
        out.values = values;
        return out;
    }

    String origin() {
        return topic + ":" + partition + ":" + offset;
    }

    String id() {
        String id = header(ID);
        return id == null || id.isEmpty() ? origin() : id;
    }

    /** Business time, which decides which of two updates to a row is newer. */
    Instant time() {
        String text = header(TIME);
        if (text != null) {
            try {
                return OffsetDateTime.parse(text).toInstant();
            } catch (DateTimeException e) {
                // Someone else's header with the same name. Kafka's time is the next best.
            }
        }
        return Instant.ofEpochMilli(timestamp);
    }

    private String header(String name) {
        String found = null;
        for (int i = 0; i < headerNames.length; i++) {
            if (headerNames[i].equals(name)) found = new String(headerValues[i], StandardCharsets.UTF_8);
        }
        return found;
    }

    /**
     * The original headers, with an identity added if the producer gave none. Replay
     * headers are only passed on for this pipeline's own replays: another pipeline
     * may have written the source topic while it was replaying.
     */
    Headers headers() {
        Headers out = new RecordHeaders();
        for (int i = 0; i < headerNames.length; i++) {
            if (!headerNames[i].startsWith(Failure.PREFIX) && !REPLAY_HEADERS.contains(headerNames[i])) out.add(headerNames[i], headerValues[i]);
        }
        if (header(ID) == null) out.add(ID, id().getBytes(StandardCharsets.UTF_8));
        if (header(TIME) == null) out.add(TIME, time().toString().getBytes(StandardCharsets.UTF_8));
        if (replayId != null) {
            for (String name : REPLAY_HEADERS) out.add(name, header(name).getBytes(StandardCharsets.UTF_8));
        }
        return out;
    }
}
