"use client";

import { useQuery } from "@tanstack/react-query";
import Link from "next/link";
import { use } from "react";
import { Empty, ErrorNotice, PageHead } from "@/components/ui";
import { api, unwrap } from "@/lib/api";
import { count } from "@/lib/format";

export default function GroupPage({ params }: { params: Promise<{ group: string }> }) {
  const name = decodeURIComponent(use(params).group);
  const query = useQuery({
    queryKey: ["group", name],
    queryFn: () => unwrap(api.GET("/kafka/groups/{group}", { params: { path: { group: name } } })),
    refetchInterval: 2000,
  });
  const g = query.data?.group;
  return (
    <>
      <PageHead
        title={name}
        crumb={<Link href="/kafka/groups">Consumer groups</Link>}
        facts={g && (
          <>
            <span>{g.state}</span>
            <span>{count(g.members)} {g.members === 1 ? "member" : "members"}</span>
            {g.lag !== undefined && <span>Committed lag {count(g.lag)}</span>}
          </>
        )}
      />
      <ErrorNotice error={query.error} />
      {g?.error && <ErrorNotice error={new Error(g.error)} />}
      {query.data && (
        <section className="panel">
          <header><h2>Partitions</h2></header>
          {query.data.partitions.length === 0 ? (
            <Empty title="No partitions assigned or committed" />
          ) : (
            <div className="scroll">
              <table>
                <thead>
                  <tr>
                    <th>Topic</th><th className="num">Partition</th><th className="num">Committed offset</th>
                    <th className="num">End offset</th><th className="num">Lag</th><th>Client</th><th>Host</th>
                  </tr>
                </thead>
                <tbody>
                  {query.data.partitions.map((p) => (
                    <tr key={`${p.topic}/${p.partition}`}>
                      <td><Link href={`/kafka/topics/${encodeURIComponent(p.topic)}`}>{p.topic}</Link></td>
                      <td className="num">{p.partition}</td>
                      <td className="num mono">{p.committed_offset ?? <span className="muted">None</span>}</td>
                      <td className="num mono">{p.end_offset ?? "–"}</td>
                      <td className="num">{p.lag === undefined ? <span className="error-text">{p.error ?? "Unknown"}</span> : count(p.lag)}</td>
                      <td title={p.member_id}>{p.client_id ?? <span className="muted">Unassigned</span>}</td>
                      <td>{p.host?.replace(/^\//, "") ?? "–"}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      )}
    </>
  );
}
