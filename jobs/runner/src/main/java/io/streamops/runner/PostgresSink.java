package io.streamops.runner;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.stream.Collectors;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Upserts events into a table and passes on the ones PostgreSQL will not take.
 *
 * <p>This is an operator and not a Sink because rejected events have to reach the
 * dead letter topic within the same checkpoint. A Sink flushes after the
 * checkpoint barrier has gone ahead, so a crash could lose them.
 */
final class PostgresSink extends AbstractStreamOperator<Failure> implements OneInputStreamOperator<Event, Failure> {
    private static final int MAX_BATCH = 500;
    private static final long MAX_WAIT_MS = 200;
    private static final long GIVE_UP_MS = 30_000;

    private final String nodeId;
    private final boolean stopsOnError;
    private final List<String> columns;
    private final String sql;

    private transient Connection connection;
    private transient PreparedStatement statement;
    private transient List<Event> batch;
    private transient boolean timer;
    private transient Counter written;
    private transient Counter failed;

    PostgresSink(Node node) {
        nodeId = node.id();
        stopsOnError = node.stopsOnError();
        columns = new ArrayList<>(node.texts("columns"));
        sql = sql(node.text("table"), columns, node.texts("key"));
    }

    /**
     * PostgreSQL converts the JSON to the table's own types, so a value that does not
     * fit is refused instead of rounded. The WHERE clause makes a repeated or late
     * event harmless: only a newer one changes the row.
     */
    static String sql(String table, List<String> columns, List<String> key) {
        String names = columns.stream().map(PostgresSink::quote).collect(Collectors.joining(", "));
        String values = columns.stream().map(c -> "r." + quote(c)).collect(Collectors.joining(", "));
        String set = columns.stream().filter(c -> !key.contains(c)).map(c -> quote(c) + " = excluded." + quote(c) + ", ").collect(Collectors.joining());
        return "INSERT INTO " + quote(table) + " AS o (" + names + ", event_id, event_ts) SELECT " + values + ", ?, ?::timestamptz"
                + " FROM jsonb_populate_record(NULL::" + quote(table) + ", ?::jsonb) r"
                + " ON CONFLICT (" + key.stream().map(PostgresSink::quote).collect(Collectors.joining(", ")) + ") DO UPDATE SET " + set
                + "event_id = excluded.event_id, event_ts = excluded.event_ts"
                + " WHERE (o.event_ts, o.event_id) < (excluded.event_ts, excluded.event_id)";
    }

    private static String quote(String name) {
        return '"' + name.replace("\"", "\"\"") + '"';
    }

    @Override
    public void open() throws Exception {
        super.open();
        batch = new ArrayList<>(MAX_BATCH);
        written = getMetricGroup().counter("written");
        failed = getMetricGroup().counter("failed");
    }

    @Override
    public void processElement(StreamRecord<Event> record) throws Exception {
        Event event = record.getValue();
        try {
            row(event); // unreadable events must not break a batch
        } catch (EventException e) {
            reject(event, e);
            return;
        }
        batch.add(event);
        if (batch.size() >= MAX_BATCH) {
            flush();
        } else if (!timer) {
            timer = true;
            getProcessingTimeService().registerTimer(getProcessingTimeService().getCurrentProcessingTime() + MAX_WAIT_MS, t -> {
                timer = false;
                flush();
            });
        }
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        flush();
    }

    @Override
    public void finish() throws Exception {
        flush();
        super.finish();
    }

    @Override
    public void close() throws Exception {
        disconnect();
        super.close();
    }

    private void flush() throws Exception {
        if (batch.isEmpty()) return;
        try {
            retrying(() -> write(batch));
        } catch (Rejected r) {
            // Something in the batch is bad. Write one at a time to find it.
            for (Event event : batch) {
                try {
                    retrying(() -> write(List.of(event)));
                } catch (Rejected one) {
                    reject(event, new EventException("database_" + one.state, one.getMessage()));
                }
            }
        }
        batch.clear();
    }

    private void reject(Event event, EventException cause) {
        Failure failure = new Failure(event, nodeId, cause);
        if (stopsOnError) throw failure.stop();
        failed.inc();
        output.collect(new StreamRecord<>(failure));
    }

    /** One transaction, so an error leaves nothing of the batch behind. */
    private void write(List<Event> events) throws SQLException {
        connect();
        for (Event event : events) {
            try {
                statement.setString(1, event.id());
                statement.setString(2, event.time().toString());
                statement.setString(3, row(event));
            } catch (EventException e) {
                throw new IllegalStateException(e); // checked when it was added
            }
            statement.addBatch();
        }
        statement.executeBatch();
        connection.commit();
        written.inc(events.size());
    }

    /** Only the chosen columns, so an unrelated field that shares a column's name is ignored. */
    private String row(Event event) throws EventException {
        if (!(event.json() instanceof ObjectNode object)) throw new EventException("not_an_object", "The event is not a JSON object.");
        ObjectNode row = Json.MAPPER.createObjectNode();
        for (String c : columns) {
            JsonNode v = object.get(c);
            if (v != null) row.set(c, v);
        }
        return Json.MAPPER.writeValueAsString(row);
    }

    interface Work {
        void run() throws SQLException;
    }

    /** An unavailable database delays events. It never turns them into failures. */
    private void retrying(Work work) throws Exception {
        long started = System.nanoTime();
        for (long wait = 100; ; wait = Math.min(wait * 2, 5000)) {
            try {
                work.run();
                return;
            } catch (SQLException e) {
                SQLException cause = e.getNextException() != null ? e.getNextException() : e;
                if (isBadData(cause.getSQLState())) {
                    connection.rollback();
                    statement.clearBatch();
                    throw new Rejected(cause);
                }
                disconnect();
                if (!isTemporary(cause.getSQLState()) || (System.nanoTime() - started) / 1_000_000 > GIVE_UP_MS) throw cause;
                LOG.warn("PostgreSQL is unavailable, trying again in {} ms: {}", wait, cause.getMessage());
                Thread.sleep(wait);
            }
        }
    }

    /** Class 22 is a bad value and class 23 a broken constraint. */
    static boolean isBadData(String state) {
        return state != null && (state.startsWith("22") || state.startsWith("23"));
    }

    /** Connection, deadlock, resources, shutdown. Not a missing table or a refused login. */
    static boolean isTemporary(String state) {
        return state == null || state.startsWith("08") || state.startsWith("40") || state.startsWith("53") || state.startsWith("57") || state.startsWith("58");
    }

    static final class Rejected extends Exception {
        final String state;

        Rejected(SQLException cause) {
            super(firstLine(cause.getMessage()), cause);
            state = cause.getSQLState();
        }

        private static String firstLine(String text) {
            return text == null ? "" : text.lines().findFirst().orElse("");
        }
    }

    private void connect() throws SQLException {
        if (connection != null) return;
        Properties p = Settings.sink();
        connection = DriverManager.getConnection(p.getProperty("url"), p);
        connection.setAutoCommit(false);
        statement = connection.prepareStatement(sql);
    }

    private void disconnect() {
        try {
            if (connection != null) connection.close();
        } catch (SQLException e) {
            LOG.debug("closing a broken connection", e);
        }
        connection = null;
        statement = null;
    }
}
