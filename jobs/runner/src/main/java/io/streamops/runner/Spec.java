package io.streamops.runner;

import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;

/** What the control plane passes as the job's one argument. It has already been validated there. */
record Job(String slug, String versionId, String deploymentId, Spec spec) {
    /** Failed events go here. The control plane creates it. */
    String deadLetterTopic() {
        return slug + ".dlq";
    }

    /** And come back from here. It creates this one as well. */
    String replayTopic() {
        return slug + ".replay";
    }

    String group() {
        return "streamops." + slug;
    }
}

record Spec(int parallelism, long checkpointIntervalMs, List<Node> nodes, List<List<String>> edges) {}

record Node(String id, String kind, String onError, JsonNode config) {
    boolean stopsOnError() {
        return "fail".equals(onError);
    }

    String text(String name) {
        return config.get(name).stringValue();
    }

    List<String> texts(String name) {
        return config.get(name).valueStream().map(JsonNode::stringValue).toList();
    }
}

/** One processing step, with no Flink in it. Returns null when the event is filtered out. */
interface Step {
    Event apply(Event event) throws EventException;

    static Step of(Node node) {
        switch (node.kind()) {
            case "validate" -> {
                Schema schema = new Schema(node.config().get("schema"));
                return event -> {
                    schema.check(event.json());
                    return event;
                };
            }
            case "filter" -> {
                Expression keep = new Expression(node.text("expression"));
                return event -> {
                    if (keep.eval(event.values()) instanceof Boolean b) return b ? event : null;
                    throw new EventException("expression_result", "The filter must give true or false.");
                };
            }
            case "map" -> {
                Map<String, Expression> set = new java.util.LinkedHashMap<>();
                node.config().get("set").properties().forEach(e -> set.put(e.getKey(), new Expression(e.getValue().stringValue())));
                return event -> event.with(set);
            }
            default -> throw new IllegalArgumentException("Unknown node kind " + node.kind());
        }
    }
}
