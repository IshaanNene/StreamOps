package io.streamops.runner;

import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.ProducerRecord;

/** Turns a pipeline spec into a Flink job. */
public final class Main {
    private Main() {}

    public static void main(String[] args) throws Exception {
        Job job = Json.MAPPER.readValue(Base64.getDecoder().decode(args[0]), Job.class);
        Configuration c = new Configuration();
        c.set(PipelineOptions.OBJECT_REUSE, true);
        // Without this, a type that Flink cannot serialize well would only show up as slowness.
        c.set(PipelineOptions.GENERIC_TYPES, false);
        c.set(CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION, ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        c.set(CheckpointingOptions.TOLERABLE_FAILURE_NUMBER, 10);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(c);
        env.setParallelism(job.spec().parallelism());
        env.setMaxParallelism(128); // fixed, so that parallelism can change between versions
        env.enableCheckpointing(job.spec().checkpointIntervalMs());
        build(env, job);
        env.execute("streamops " + job.slug() + " " + job.deploymentId());
    }

    static void build(StreamExecutionEnvironment env, Job job) {
        Properties kafka = Settings.kafka();
        Map<String, DataStream<Event>> outputs = new HashMap<>();
        List<DataStream<Failure>> failures = new ArrayList<>();
        List<Node> waiting = new ArrayList<>(job.spec().nodes());
        while (!waiting.isEmpty()) {
            int before = waiting.size();
            waiting.removeIf(node -> {
                List<String> from = job.spec().edges().stream().filter(e -> e.get(1).equals(node.id())).map(e -> e.get(0)).toList();
                if (!outputs.keySet().containsAll(from)) return false;
                DataStream<Event> in = from.stream().map(outputs::get).reduce((a, b) -> a.union(b)).orElse(null);
                Route route = Route.of(job.spec(), node.id());
                switch (node.kind()) {
                    case "source.kafka" -> outputs.put(node.id(), source(env, job, node, kafka));
                    case "sink.kafka" -> in.sinkTo(kafkaSink(kafka, new Output(node.text("topic"), route))).name(node.id()).uid(node.id());
                    case "sink.postgres" -> failures.add(in.transform(node.id(), TypeInformation.of(Failure.class), new PostgresSink(node, route)).uid(node.id()));
                    default -> {
                        SingleOutputStreamOperator<Event> out = in.process(new Processor(node, route), TypeInformation.of(Event.class)).name(node.id()).uid(node.id());
                        failures.add(out.getSideOutput(Processor.FAILED));
                        outputs.put(node.id(), out);
                    }
                }
                return true;
            });
            if (waiting.size() == before) throw new IllegalArgumentException("The graph has a cycle or an unknown node.");
        }
        failures.stream().reduce((a, b) -> a.union(b)).ifPresent(all ->
                all.sinkTo(kafkaSink(kafka, new DeadLetter(job.deadLetterTopic(), job.versionId()))).name("dead-letters").uid("dead-letters"));
    }

    /**
     * Starts from a snapshot if there is one, else from the group's committed offsets.
     * The control plane commits those before the first start when a pipeline begins at
     * "latest", so a crash before the first checkpoint skips nothing.
     *
     * <p>It also reads the replay topic. One source for both keeps the job a single
     * chain, and a snapshot from before replays existed still fits.
     */
    private static DataStream<Event> source(StreamExecutionEnvironment env, Job job, Node node, Properties kafka) {
        String topic = node.text("topic");
        KafkaSource<Event> source = KafkaSource.<Event>builder()
                .setProperties(kafka)
                .setTopics(topic, job.replayTopic())
                .setGroupId(job.group())
                .setClientIdPrefix(job.group() + "." + job.deploymentId())
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setProperty("partition.discovery.interval.ms", "30000")
                .setDeserializer(new Input(job.replayTopic()))
                .build();
        // The topic is part of the ID, because a restored source would go on reading its old topic.
        return env.fromSource(source, WatermarkStrategy.noWatermarks(), node.id()).uid(node.id() + ":" + topic);
    }

    private static <T> KafkaSink<T> kafkaSink(Properties kafka, KafkaRecordSerializationSchema<T> serializer) {
        return KafkaSink.<T>builder()
                .setKafkaProducerConfig(kafka)
                .setProperty("max.request.size", Integer.toString(10 << 20))
                .setProperty("compression.type", "lz4")
                .setProperty("linger.ms", "20")
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(serializer)
                .build();
    }

    record Input(String replayTopic) implements KafkaRecordDeserializationSchema<Event> {
        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Event> out) {
            Event e = record.topic().equals(replayTopic) ? Event.replayed(record) : Event.of(record);
            if (e != null) out.collect(e);
        }

        @Override
        public TypeInformation<Event> getProducedType() {
            return TypeInformation.of(Event.class);
        }
    }

    record Output(String topic, Route route) implements KafkaRecordSerializationSchema<Event> {
        @Override
        public ProducerRecord<byte[], byte[]> serialize(Event e, KafkaSinkContext context, Long timestamp) {
            if (!route.admits(e)) return null; // the sink writes nothing for it
            return new ProducerRecord<>(topic, null, null, e.key, e.output(), e.headers());
        }
    }

    record DeadLetter(String topic, String versionId) implements KafkaRecordSerializationSchema<Failure> {
        @Override
        public ProducerRecord<byte[], byte[]> serialize(Failure f, KafkaSinkContext context, Long timestamp) {
            return f.record(topic, versionId);
        }
    }
}
