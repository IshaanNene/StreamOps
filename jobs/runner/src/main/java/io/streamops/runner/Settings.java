package io.streamops.runner;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

/** Connections come from the environment, not the job's arguments, which Flink shows to anyone who can open it. */
final class Settings {
    private Settings() {}

    static Properties kafka() {
        return kafka(System.getenv());
    }

    static Properties kafka(Map<String, String> env) {
        Properties p = new Properties();
        p.setProperty("bootstrap.servers", get(env, "STREAMOPS_KAFKA_BROKERS", "kafka:9092"));
        boolean tls = "true".equals(get(env, "STREAMOPS_KAFKA_TLS", ""));
        String mechanism = get(env, "STREAMOPS_KAFKA_SASL_MECHANISM", "");
        if (!mechanism.isEmpty()) {
            String module = mechanism.equals("PLAIN") ? "plain.PlainLoginModule" : "scram.ScramLoginModule";
            p.setProperty("sasl.mechanism", mechanism);
            p.setProperty("sasl.jaas.config", "org.apache.kafka.common.security." + module + " required username=" + quote(get(env, "STREAMOPS_KAFKA_USERNAME", ""))
                    + " password=" + quote(get(env, "STREAMOPS_KAFKA_PASSWORD", "")) + ";");
        }
        if (tls || !mechanism.isEmpty()) p.setProperty("security.protocol", mechanism.isEmpty() ? "SSL" : tls ? "SASL_SSL" : "SASL_PLAINTEXT");
        return p;
    }

    private static String quote(String s) {
        return '"' + s.replace("\\", "\\\\").replace("\"", "\\\"") + '"';
    }

    static Properties sink() {
        Map<String, String> env = System.getenv();
        Properties p = new Properties();
        p.setProperty("url", get(env, "STREAMOPS_SINK_JDBC_URL", "jdbc:postgresql://postgres:5432/sink"));
        p.setProperty("user", get(env, "STREAMOPS_SINK_USER", "sink"));
        String file = get(env, "STREAMOPS_SINK_PASSWORD_FILE", "");
        try {
            if (!file.isEmpty()) p.setProperty("password", Files.readString(Path.of(file)).strip());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        p.setProperty("ApplicationName", "streamops-runner");
        p.setProperty("connectTimeout", "5");
        p.setProperty("socketTimeout", "30");
        p.setProperty("tcpKeepAlive", "true");
        return p;
    }

    private static String get(Map<String, String> env, String name, String fallback) {
        String v = env.get(name);
        return v == null || v.isEmpty() ? fallback : v;
    }
}
