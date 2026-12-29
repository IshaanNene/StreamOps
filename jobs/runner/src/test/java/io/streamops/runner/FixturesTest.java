package io.streamops.runner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import tools.jackson.databind.JsonNode;

/** The control plane runs the same files, so a dry run predicts what a deployed pipeline does. */
class FixturesTest {
    private static List<JsonNode> cases(String name) {
        List<JsonNode> out = new ArrayList<>();
        Json.MAPPER.readTree(new File("../../spec/fixtures/" + name)).get("cases").forEach(out::add);
        return out;
    }

    private static byte[] event(JsonNode c) {
        return c.get("event").stringValue().getBytes(StandardCharsets.UTF_8);
    }

    @TestFactory
    List<DynamicTest> expressions() {
        return cases("expressions.json").stream().map(c -> DynamicTest.dynamicTest(c.get("expr").stringValue() + " on " + c.get("event"), () -> {
            String expr = c.get("expr").stringValue();
            if (c.has("rejected")) {
                assertThrows(IllegalArgumentException.class, () -> new Expression(expr));
                return;
            }
            Expression e = new Expression(expr);
            if (c.has("error")) {
                assertThrows(EventException.class, () -> { throw new AssertionError("got " + e.eval(Json.toCel(Json.parse(event(c))))); });
                return;
            }
            assertEquals(c.get("result"), Json.MAPPER.readTree(Json.write(e.eval(Json.toCel(Json.parse(event(c)))))));
        })).toList();
    }

    @TestFactory
    List<DynamicTest> schemas() {
        return cases("schemas.json").stream().map(c -> DynamicTest.dynamicTest(c.get("schema") + " on " + c.get("event"), () -> {
            if (c.has("rejected")) {
                assertThrows(Exception.class, () -> new Schema(c.get("schema")).check(Json.parse(event(c))));
                return;
            }
            Schema s = new Schema(c.get("schema"));
            if (c.get("valid").booleanValue()) s.check(Json.parse(event(c)));
            else assertThrows(EventException.class, () -> s.check(Json.parse(event(c))));
        })).toList();
    }

    /** Walks the graph with the same steps and routes that the Flink operators use. */
    private static void walk(Spec spec, String id, Event event, TreeSet<String> sinks) throws EventException {
        Node node = spec.nodes().stream().filter(n -> n.id().equals(id)).findFirst().orElseThrow();
        Route route = Route.of(spec, id);
        if (!route.admits(event)) return;
        if (node.kind().startsWith("sink.")) {
            sinks.add(id);
            return;
        }
        Event out = event;
        if (!node.kind().equals("source.kafka")) {
            try {
                out = Step.of(node).apply(event);
            } catch (EventException e) {
                throw new EventException(id, e.getMessage());
            }
            if (out == null) return;
            out = route.after(out);
        }
        for (List<String> e : spec.edges()) {
            if (e.get(0).equals(id)) walk(spec, e.get(1), out, sinks);
        }
    }

    @TestFactory
    List<DynamicTest> replays() {
        JsonNode graphs = Json.MAPPER.readTree(new File("../../spec/fixtures/replays.json")).get("graphs");
        return cases("replays.json").stream().map(c -> DynamicTest.dynamicTest(c.get("graph") + " " + c.get("failed_at") + " " + c.get("event"), () -> {
            JsonNode graph = graphs.get(c.get("graph").stringValue());
            List<Node> nodes = graph.get("nodes").valueStream().map(n -> {
                String[] part = n.stringValue().split(" ", 3);
                Object config = switch (part[1]) {
                    case "filter" -> Map.of("expression", part[2]);
                    case "map" -> Map.of("set", Map.of("x", part[2]));
                    default -> Map.of();
                };
                return new Node(part[0], part[1], null, Json.MAPPER.valueToTree(config));
            }).toList();
            Spec spec = new Spec(1, 1000, nodes, graph.get("edges").valueStream().map(e -> List.of(e.stringValue().split(" "))).toList());
            ConsumerRecord<byte[], byte[]> r = new ConsumerRecord<>("p.replay", 0, 0, null, event(c));
            Map.of(Event.REPLAY, "0190a5b0-0000-7000-8000-000000000000", Event.REPLAY_NODE, c.get("failed_at").stringValue(), Event.ORIGIN, "orders:0:1", Event.ORIGIN_TIME, "1")
                    .forEach((k, v) -> r.headers().add(k, v.getBytes(StandardCharsets.UTF_8)));
            TreeSet<String> sinks = new TreeSet<>();
            if (c.has("fails_at")) {
                assertEquals(c.get("fails_at").stringValue(), assertThrows(EventException.class, () -> walk(spec, "in", Event.replayed(r), sinks)).errorClass);
                return;
            }
            walk(spec, "in", Event.replayed(r), sinks);
            assertEquals(c.get("sinks").valueStream().map(JsonNode::stringValue).toList(), List.copyOf(sinks));
        })).toList();
    }
}
