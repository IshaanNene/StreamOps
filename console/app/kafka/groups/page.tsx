"use client";

import { useQuery } from "@tanstack/react-query";
import Link from "next/link";
import { Empty, ErrorNotice, PageHead } from "@/components/ui";
import { api, unwrap } from "@/lib/api";
import { count } from "@/lib/format";

export default function GroupsPage() {
  const groups = useQuery({ queryKey: ["groups"], queryFn: () => unwrap(api.GET("/kafka/groups")), refetchInterval: 2000 });
  const items = groups.data?.items;
  return (
    <>
      <PageHead title="Consumer groups" facts="Lag is measured from the last offset each group committed." />
      <ErrorNotice error={groups.error} />
      {items && (
        <section className="panel">
          {items.length === 0 ? (
            <Empty title="No consumer groups">
              A group appears here when an application starts reading a topic. Browsing messages in this console doesn&apos;t create one.
            </Empty>
          ) : (
            <div className="scroll">
              <table>
                <thead>
                  <tr><th>Group</th><th>State</th><th className="num">Members</th><th>Topics</th><th className="num">Committed lag</th></tr>
                </thead>
                <tbody>
                  {items.map((g) => (
                    <tr key={g.name}>
                      <td><Link href={`/kafka/groups/${encodeURIComponent(g.name)}`}>{g.name}</Link></td>
                      <td>{g.state}</td>
                      <td className="num">{count(g.members)}</td>
                      <td>{g.topics.join(", ") || "–"}</td>
                      <td className="num">{g.lag === undefined ? <span className="error-text">{g.error ?? "Unknown"}</span> : count(g.lag)}</td>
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
