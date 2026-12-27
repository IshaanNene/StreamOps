"use client";

import { useQuery } from "@tanstack/react-query";
import Link from "next/link";
import { useSearchParams } from "next/navigation";
import { Suspense, use } from "react";
import { Messages } from "@/components/messages";
import { Empty, ErrorNotice, PageHead } from "@/components/ui";
import { api, unwrap } from "@/lib/api";
import { count, rate } from "@/lib/format";

export default function TopicPage({ params }: { params: Promise<{ topic: string }> }) {
  const name = decodeURIComponent(use(params).topic);
  return (
    <Suspense>
      <Topic name={name} />
    </Suspense>
  );
}

function Topic({ name }: { name: string }) {
  const tab = useSearchParams().get("tab") ?? "messages";
  const base = `/kafka/topics/${encodeURIComponent(name)}`;
  const query = useQuery({
    queryKey: ["topic", name],
    queryFn: () => unwrap(api.GET("/kafka/topics/{topic}", { params: { path: { topic: name } } })),
    refetchInterval: 2000,
  });
  const d = query.data;
  const tabs = [
    { id: "messages", label: "Messages", href: base },
    { id: "partitions", label: "Partitions", href: `${base}?tab=partitions` },
    { id: "configuration", label: "Configuration", href: `${base}?tab=configuration` },
  ];
  return (
    <>
      <PageHead
        title={name}
        crumb={<Link href="/kafka">Kafka topics</Link>}
        facts={d && (
          <>
            <span>{count(d.topic.messages)} messages</span>
            <span>{count(d.topic.partitions)} {d.topic.partitions === 1 ? "partition" : "partitions"}</span>
            {!query.error && d.topic.events_per_second !== undefined && <span>{rate(d.topic.events_per_second)} events/s</span>}
          </>
        )}
      />
      <ErrorNotice error={query.error} />
      {d && (
        <>
          <nav className="tabs" aria-label="Topic">
            {tabs.map((t) => (
              <Link key={t.id} href={t.href} aria-current={t.id === tab ? "page" : undefined}>{t.label}</Link>
            ))}
          </nav>
          {tab === "messages" && <Messages topic={name} partitions={d.partitions} />}
          {tab === "partitions" && (
            <section className="panel scroll">
              <table>
                <thead>
                  <tr>
                    <th className="num">Partition</th><th className="num">Leader</th><th>Replicas</th><th>In sync</th>
                    <th className="num">First offset</th><th className="num">End offset</th><th className="num">Messages</th><th />
                  </tr>
                </thead>
                <tbody>
                  {d.partitions.map((p) => (
                    <tr key={p.partition}>
                      <td className="num">{p.partition}</td>
                      <td className="num">{p.leader < 0 ? <span className="error-text">None</span> : p.leader}</td>
                      <td>{p.replicas.join(", ")}</td>
                      <td>{p.isr.join(", ")}</td>
                      <td className="num mono">{p.start_offset}</td>
                      <td className="num mono">{p.end_offset}</td>
                      <td className="num">{count(p.end_offset - p.start_offset)}</td>
                      <td><Link href={`${base}?partition=${p.partition}`}>View messages</Link></td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </section>
          )}
          {tab === "configuration" && (
            <section className="panel">
              {d.config.length === 0 ? (
                <Empty title="All settings use the broker's defaults" />
              ) : (
                <div className="scroll">
                  <table>
                    <thead><tr><th>Setting</th><th>Value</th></tr></thead>
                    <tbody>
                      {d.config.map((c) => (
                        <tr key={c.key}><td className="mono">{c.key}</td><td className="mono">{c.value}</td></tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </section>
          )}
        </>
      )}
    </>
  );
}
