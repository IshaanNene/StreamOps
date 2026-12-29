package io.streamops.runner;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/** Runs a validate, filter or map node. */
final class Processor extends ProcessFunction<Event, Event> {
    static final OutputTag<Failure> FAILED = new OutputTag<>("failed") {};

    /** As text, because a JSON tree is not serializable. */
    private final String node;
    private final Route route;
    private transient Node parsed;
    private transient Step step;
    private transient Counter failed;

    Processor(Node node, Route route) {
        this.node = Json.MAPPER.writeValueAsString(node);
        this.route = route;
    }

    @Override
    public void open(OpenContext context) {
        parsed = Json.MAPPER.readValue(node, Node.class);
        step = Step.of(parsed);
        failed = getRuntimeContext().getMetricGroup().counter("failed");
    }

    @Override
    public void processElement(Event event, Context context, Collector<Event> out) {
        if (!route.admits(event)) return;
        Event result;
        try {
            result = step.apply(event);
        } catch (EventException e) {
            Failure failure = new Failure(event, parsed.id(), e);
            if (failure.stops(parsed.stopsOnError())) throw failure.stop();
            failed.inc();
            context.output(FAILED, failure);
            return;
        }
        if (result != null) out.collect(route.after(result));
    }
}
