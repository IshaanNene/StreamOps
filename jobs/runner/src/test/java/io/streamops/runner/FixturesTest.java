package io.streamops.runner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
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
}
