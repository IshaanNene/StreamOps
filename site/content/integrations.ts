import type { Stage } from "./site";

export type Group = {
  id: string;
  title: string;
  protocol: string;
  text: string;
  items: { name: string; note: string; stage: Stage }[];
};

export const groups: Group[] = [
  {
    id: "kafka", title: "Kafka clusters", protocol: "Kafka protocol, TLS, SASL PLAIN and SCRAM",
    text: "Point StreamOps at a cluster you already run. It reads without joining a consumer group, so it can't disturb your applications.",
    items: [
      { name: "Apache Kafka", note: "Tested against 4.3, with and without a login", stage: "built" },
      { name: "Redpanda", note: "Kafka-compatible broker", stage: "untested" },
      { name: "WarpStream", note: "Kafka-compatible, stores data in S3", stage: "untested" },
      { name: "Confluent Cloud", note: "TLS with SASL PLAIN", stage: "untested" },
      { name: "Amazon MSK", note: "TLS with SCRAM. IAM login isn't supported", stage: "untested" },
      { name: "Aiven for Apache Kafka", note: "TLS with SCRAM. Needs a public certificate", stage: "untested" },
    ],
  },
  {
    id: "models", title: "Language models", protocol: "OpenAI-style chat completions, Anthropic Messages API",
    text: "The assistant uses a model you choose. The model must support tools, because the assistant looks things up before it answers.",
    items: [
      { name: "Ollama", note: "The default. Finds the models on your machine", stage: "built" },
      { name: "Claude", note: "Through Anthropic's own SDK", stage: "built" },
      { name: "OpenAI", note: "Set a key and a model name", stage: "untested" },
      { name: "vLLM", note: "Your own GPU server", stage: "untested" },
      { name: "LM Studio", note: "Local models with a desktop app", stage: "untested" },
      { name: "OpenRouter", note: "Many hosted models behind one key", stage: "untested" },
    ],
  },
  {
    id: "metrics", title: "Metrics", protocol: "Prometheus text format",
    text: "The control plane publishes service health, throughput and consumer lag at /metrics.",
    items: [
      { name: "Prometheus", note: "Scrape port 8080", stage: "built" },
      { name: "Grafana", note: "Reads from Prometheus", stage: "untested" },
      { name: "Datadog Agent", note: "Through its OpenMetrics check", stage: "untested" },
      { name: "VictoriaMetrics", note: "Scrapes the same endpoint", stage: "untested" },
    ],
  },
  {
    id: "processing", title: "Processing", protocol: "Flink and Spark REST APIs",
    text: "Build a pipeline as a graph and run it on a real engine. No code is generated, so a fix deploys as a new version of the graph.",
    items: [
      { name: "Apache Flink", note: "Runs your pipelines. Version 2.2 is bundled", stage: "built" },
      { name: "Apache Spark", note: "Batch reconciliation, milestone 5", stage: "planned" },
      { name: "Kubernetes", note: "Helm chart and operators, milestone 6", stage: "planned" },
    ],
  },
  {
    id: "stores", title: "Databases and storage", protocol: "PostgreSQL, S3 API, Kafka Connect REST API",
    text: "Kafka Connect already has connectors for hundreds of systems. StreamOps will manage them in your Connect cluster instead of rewriting them.",
    items: [
      { name: "PostgreSQL", note: "Pipelines write to the bundled database. Your own comes later", stage: "built" },
      { name: "Amazon S3", note: "And other S3-compatible stores, milestone 5", stage: "planned" },
      { name: "Debezium", note: "Database changes as events, with Kafka Connect", stage: "planned" },
      { name: "Snowflake", note: "With Kafka Connect", stage: "planned" },
      { name: "BigQuery", note: "With Kafka Connect", stage: "planned" },
      { name: "Elasticsearch", note: "With Kafka Connect", stage: "planned" },
      { name: "MongoDB", note: "With Kafka Connect", stage: "planned" },
      { name: "ClickHouse", note: "With Kafka Connect", stage: "planned" },
    ],
  },
  {
    id: "alerts", title: "Traces, logs and alerts", protocol: "OTLP, signed webhooks",
    text: "Follow one event across services, and send an incident to the place your team already watches.",
    items: [
      { name: "OpenTelemetry", note: "Any backend that accepts OTLP, milestone 4", stage: "planned" },
      { name: "Tempo and Loki", note: "Bundled traces and logs, milestone 4", stage: "planned" },
      { name: "Slack", note: "Signed webhook", stage: "planned" },
      { name: "PagerDuty", note: "Signed webhook", stage: "planned" },
      { name: "Jira", note: "Signed webhook", stage: "planned" },
    ],
  },
];
