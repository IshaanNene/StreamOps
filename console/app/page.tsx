"use client";

import { useQuery } from "@tanstack/react-query";
import Link from "next/link";
import { ThroughputChart } from "@/components/throughput";
import { PipelineTable } from "@/components/pipelines";
import { Empty, ErrorNotice, Notice, PageHead, RunProgress, RunStatus, ServiceStatus } from "@/components/ui";
import { api, unwrap, type Overview, type ServiceHealth } from "@/lib/api";
import { clock, count, rate, short, when } from "@/lib/format";

const names: Record<ServiceHealth["name"], string> = {
  "control-plane": "Control plane",
  postgres: "PostgreSQL",
  kafka: "Kafka",
  generator: "Event generator",
  flink: "Flink",
};

const effect: Partial<Record<ServiceHealth["name"], string>> = {
  kafka: "Topics and messages can't be read, and running generators are waiting.",
  postgres: "Run history is unavailable and changes can't be made. Kafka can still be browsed.",
  generator: "New runs can't start. Existing events are not affected.",
  flink: "Pipelines can't be started or stopped, and their state is unknown.",
};

function Pipelines() {
  const { data } = useQuery({ queryKey: ["pipelines"], queryFn: () => unwrap(api.GET("/pipelines")) });
  return data && (
    <section className="panel">
      <header><h2>Pipelines</h2><Link href="/pipelines">All pipelines</Link></header>
      {data.items.length === 0
        ? <Empty title="No pipelines yet">Store the generator&apos;s orders in PostgreSQL. <Link href="/pipelines/new">Create a pipeline</Link></Empty>
        : <PipelineTable items={data.items.slice(0, 10)} />}
    </section>
  );
}

export default function OverviewPage() {
  const { data, error } = useQuery({ queryKey: ["overview"], queryFn: () => unwrap(api.GET("/overview")) });
  return (
    <>
      <PageHead title="Overview" />
      {!data && <ErrorNotice error={error} />}
      {data && <Dashboard o={data} />}
    </>
  );
}

function Dashboard({ o }: { o: Overview }) {
  const down = o.services.filter((s) => s.status === "down");
  const kafkaDown = down.some((s) => s.name === "kafka");
  const postgresDown = down.some((s) => s.name === "postgres");
  const now = o.throughput.at(-1)?.events_per_second;
  return (
    <>
      {down.map((s) => (
        <Notice key={s.name} tone="critical">
          <strong>{names[s.name]} has been down since {when(s.since)}.</strong> {effect[s.name]}
        </Notice>
      ))}

      <section className="panel" aria-label="Kafka summary">
        <dl className={kafkaDown ? "figures stale" : "figures"}>
          <Figure label="Throughput" value={now === null || now === undefined ? "–" : rate(now)} unit="events/s" />
          <Figure label="Messages retained" value={o.kafka ? short(o.kafka.messages) : "–"} />
          <Figure label="Consumer lag" value={o.kafka ? short(o.kafka.total_lag) : "–"}
            unit={o.kafka && `in ${count(o.kafka.groups)} ${o.kafka.groups === 1 ? "group" : "groups"}`} />
          <Figure label="Topics" value={o.kafka ? count(o.kafka.topics) : "–"}
            unit={o.kafka && `${count(o.kafka.partitions)} ${o.kafka.partitions === 1 ? "partition" : "partitions"}`} />
        </dl>
        {kafkaDown && o.kafka && <p className="asof">Last read from Kafka at {when(o.kafka.sampled_at)}.</p>}
        {!kafkaDown && o.kafka && o.kafka.under_replicated > 0 && (
          <p className="asof">{count(o.kafka.under_replicated)} partitions have fewer in-sync replicas than configured.</p>
        )}
      </section>

      <section className="panel">
        <header>
          <h2>Events per second, last 5 minutes</h2>
        </header>
        <ThroughputChart points={o.throughput} />
      </section>

      <Pipelines />

      <div className="columns">
        <section className="panel">
          <header>
            <h2>Recent generator runs</h2>
            <Link href="/generator">All runs</Link>
          </header>
          {postgresDown ? (
            <Empty title="Run history is unavailable">It is stored in PostgreSQL, which is down.</Empty>
          ) : o.generators.length === 0 ? (
            <Empty title="No events have been generated yet">
              Start a run to send sample orders through Kafka. <Link href="/generator">Go to the event generator</Link>
            </Empty>
          ) : (
            <div className="scroll">
              <table>
                <thead>
                  <tr><th>Started</th><th>Topic</th><th>State</th><th className="num">Produced</th></tr>
                </thead>
                <tbody>
                  {o.generators.map((r) => (
                    <tr key={r.id}>
                      <td className="nowrap">{when(r.started_at)}</td>
                      <td><Link href={`/kafka/topics/${encodeURIComponent(r.config.topic)}`}>{r.config.topic}</Link></td>
                      <td><RunStatus state={r.state} /></td>
                      <td className="num nowrap">
                        {count(r.produced)} of {count(r.config.count)}
                        <RunProgress run={r} />
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>

        <section className="panel">
          <header>
            <h2>Services</h2>
            <span className="muted">Checked at {clock(o.at)}</span>
          </header>
          <div className="scroll">
            <table>
              <thead>
                <tr><th>Service</th><th>Status</th><th>Since</th><th className="num">Response</th></tr>
              </thead>
              <tbody>
                {o.services.map((s) => (
                  <tr key={s.name}>
                    <td>
                      {names[s.name]} {s.version && <span className="muted">{s.version.replace(/^v/, "")}</span>}
                      {s.error && (
                        <details>
                          <summary className="error-text">Show error</summary>
                          <span className="error-text">{s.error}</span>
                        </details>
                      )}
                    </td>
                    <td><ServiceStatus status={s.status} /></td>
                    <td className="nowrap">{when(s.since)}</td>
                    <td className="num nowrap">{s.name !== "control-plane" && s.latency_ms !== undefined ? `${s.latency_ms.toFixed(0)} ms` : "–"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      </div>
    </>
  );
}

function Figure({ label, value, unit }: { label: string; value: string; unit?: string }) {
  return (
    <div>
      <dt>{label}</dt>
      <dd>{value} {unit && <small>{unit}</small>}</dd>
    </div>
  );
}
