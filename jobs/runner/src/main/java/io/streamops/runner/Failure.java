package io.streamops.runner;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;

/** An event that a node could not process, with the original record. */
public class Failure {
    static final String PREFIX = "streamops-error-";
    private static final int MAX_MESSAGE = 2000;

    public Event event;
    public String node;
    public String errorClass;
    public String message;

    public Failure() {}

    Failure(Event event, String node, EventException cause) {
        this.event = event;
        this.node = node;
        this.errorClass = cause.errorClass;
        String text = cause.getMessage() == null ? "" : cause.getMessage();
        this.message = text.length() > MAX_MESSAGE ? text.substring(0, MAX_MESSAGE) + "…" : text;
    }

    /**
     * The record for the dead letter topic. It carries no timestamp, so that Kafka
     * uses the time of the failure: retention would otherwise delete the failure of
     * an old event straight away.
     */
    ProducerRecord<byte[], byte[]> record(String topic, String versionId) {
        Headers headers = event.headers();
        add(headers, "node", node);
        add(headers, "class", errorClass);
        add(headers, "message", message);
        add(headers, "origin", event.origin());
        add(headers, "origin-ts", Long.toString(event.timestamp));
        add(headers, "version", versionId);
        if (event.replayId != null) add(headers, "passed", Boolean.toString(event.passed));
        return new ProducerRecord<>(topic, null, null, event.key, event.value, headers);
    }

    private static void add(Headers headers, String name, String value) {
        headers.add(PREFIX + name, value.getBytes(StandardCharsets.UTF_8));
    }

    /** A replayed event never stops the job: it already waits in a safe place. */
    boolean stops(boolean onError) {
        return onError && event.replayId == null;
    }

    /** Stops the job. The control plane finds the event from this message. */
    RuntimeException stop() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("node", node);
        m.put("event_id", event.id());
        m.put("topic", event.topic);
        m.put("partition", event.partition);
        m.put("offset", event.offset);
        m.put("error_class", errorClass);
        m.put("message", message);
        return new RuntimeException("streamops-blocking-event " + new String(Json.write(m), StandardCharsets.UTF_8));
    }
}
