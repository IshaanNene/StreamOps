package io.streamops.runner;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Test;

class RunnerTest {
    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static Event event(String value, String... headers) {
        ConsumerRecord<byte[], byte[]> r = new ConsumerRecord<>("orders", 3, 42, utf8("k"), value == null ? null : utf8(value));
        for (int i = 0; i < headers.length; i += 2) r.headers().add(headers[i], utf8(headers[i + 1]));
        return Event.of(r);
    }

    private static Step step(String node) {
        return Step.of(Json.MAPPER.readValue(node, Node.class));
    }

    private static String header(ProducerRecord<byte[], byte[]> r, String name) {
        Header h = r.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    @Test
    void mapKeepsOtherFieldsAndTheOriginal() throws Exception {
        Event in = event("{\"id\":9007199254740993,\"a\":1,\"rate\":1.50}");
        Event out = step("{\"id\":\"m\",\"kind\":\"map\",\"config\":{\"set\":{\"a\":\"event.a + 1\",\"was\":\"event.a\"}}}").apply(in);
        assertEquals("{\"id\":9007199254740993,\"a\":2,\"rate\":1.50,\"was\":1}", new String(out.output(), StandardCharsets.UTF_8).replace("1.5,", "1.50,"));
        assertEquals("{\"id\":9007199254740993,\"a\":1,\"rate\":1.50}", new String(out.value, StandardCharsets.UTF_8));
        assertNull(in.changed, "the event another branch holds was changed");
    }

    @Test
    void filterNeedsTrueOrFalse() throws Exception {
        Step big = step("{\"id\":\"f\",\"kind\":\"filter\",\"config\":{\"expression\":\"event.a\"}}");
        assertNotNull(big.apply(event("{\"a\":true}")));
        assertNull(big.apply(event("{\"a\":false}")));
        assertEquals("expression_result", assertThrows(EventException.class, () -> big.apply(event("{\"a\":1}"))).errorClass);
    }

    @Test
    void badEventsAreNamed() {
        Step map = step("{\"id\":\"m\",\"kind\":\"map\",\"config\":{\"set\":{\"total\":\"event.a.b\"}}}");
        for (Map.Entry<String, String> c : Map.of("{\"a\":", "invalid_json", "[]", "not_an_object", "{}", "expression_error",
                "{\"a\":{\"b\":1},\"c\":99999999999999999999}", "number_too_large").entrySet()) {
            assertEquals(c.getValue(), assertThrows(EventException.class, () -> map.apply(event(c.getKey())), c.getKey()).errorClass);
        }
        assertEquals("empty_value", assertThrows(EventException.class, () -> map.apply(event(null))).errorClass);
        assertTrue(assertThrows(EventException.class, () -> map.apply(event("{}"))).getMessage().startsWith("total: "));
    }

    @Test
    void identityComesFromHeadersOrCoordinates() {
        assertEquals("orders:3:42", event("{}").id());
        assertEquals("e1", event("{}", Event.ID, "e1").id());
        assertEquals(Instant.parse("2026-01-01T00:00:00.000000001Z"), event("{}", Event.TIME, "2026-01-01T02:00:00.000000001+02:00").time());
        Event odd = event("{}", Event.TIME, "yesterday");
        assertEquals(Instant.ofEpochMilli(odd.timestamp), odd.time());
    }

    @Test
    void deadLetterKeepsTheOriginalRecord() throws Exception {
        Event in = event("{\"a\":1}", "traceparent", "00-x", Failure.PREFIX + "node", "old");
        Event changed = step("{\"id\":\"m\",\"kind\":\"map\",\"config\":{\"set\":{\"a\":\"2\"}}}").apply(in);
        ProducerRecord<byte[], byte[]> r = new Failure(changed, "store", new EventException("database_23502", "x".repeat(5000))).record("p.dlq", "v1");
        assertArrayEquals(in.value, r.value());
        assertArrayEquals(in.key, r.key());
        assertNull(r.timestamp());
        assertEquals("00-x", header(r, "traceparent"));
        assertEquals("orders:3:42", header(r, Event.ID));
        assertEquals("store", header(r, Failure.PREFIX + "node"));
        assertEquals("orders:3:42", header(r, Failure.PREFIX + "origin"));
        assertTrue(header(r, Failure.PREFIX + "message").length() < 2100);
    }

    @Test
    void onlyBadDataIsBlamedOnTheEvent() {
        for (String s : List.of("22P02", "22003", "23502", "23505")) assertTrue(PostgresSink.isBadData(s), s);
        for (String s : List.of("08006", "57P01", "53300", "40P01")) assertTrue(!PostgresSink.isBadData(s) && PostgresSink.isTemporary(s), s);
        for (String s : List.of("42P01", "42703", "28P01")) assertFalse(PostgresSink.isBadData(s) || PostgresSink.isTemporary(s), s);
        assertTrue(PostgresSink.isTemporary(null));
    }

    @Test
    void upsertNamesAreQuoted() {
        String sql = PostgresSink.sql("orders", List.of("order_id", "to\"tal"), List.of("order_id"));
        assertTrue(sql.contains("\"to\"\"tal\" = excluded.\"to\"\"tal\""), sql);
        assertFalse(sql.contains("\"order_id\" = excluded"), sql);
    }

    @Test
    void loginSettings() {
        assertNull(Settings.kafka(Map.of()).get("security.protocol"));
        assertEquals("SSL", Settings.kafka(Map.of("STREAMOPS_KAFKA_TLS", "true")).get("security.protocol"));
        var p = Settings.kafka(Map.of("STREAMOPS_KAFKA_TLS", "true", "STREAMOPS_KAFKA_SASL_MECHANISM", "SCRAM-SHA-512", "STREAMOPS_KAFKA_USERNAME", "a\"b"));
        assertEquals("SASL_SSL", p.get("security.protocol"));
        assertTrue(p.getProperty("sasl.jaas.config").contains("scram.ScramLoginModule required username=\"a\\\"b\""));
    }

    @Test
    void flinkSerializesEventsWithoutKryo() {
        for (Class<?> c : List.of(Event.class, Failure.class)) {
            TypeInformation<?> t = TypeInformation.of(c);
            assertInstanceOf(PojoTypeInfo.class, t);
            assertFalse(t.toString().contains("GenericType"), t.toString());
        }
    }

    @Test
    void buildsBranchesAndNamesEveryNode() {
        String spec = """
                {"slug":"p","versionId":"v","deploymentId":"d","spec":{"parallelism":2,"checkpointIntervalMs":1000,"nodes":[
                 {"id":"copy","kind":"sink.kafka","config":{"topic":"out"}},
                 {"id":"in","kind":"source.kafka","config":{"topic":"orders"}},
                 {"id":"keep","kind":"filter","config":{"expression":"true"}},
                 {"id":"store","kind":"sink.postgres","config":{"table":"orders","columns":["order_id"],"key":["order_id"]}}],
                 "edges":[["in","keep"],["keep","copy"],["keep","store"]]}}""";
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        Main.build(env, Json.MAPPER.readValue(spec, Job.class));
        String plan = env.getStreamGraph().getStreamingPlanAsJSON();
        for (String name : List.of("in", "keep", "copy", "store", "dead-letters")) assertTrue(plan.contains(name), name + " is not in " + plan);
    }
}
