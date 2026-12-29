"use client";

import { useInfiniteQuery } from "@tanstack/react-query";
import Link from "next/link";
import { useParams } from "next/navigation";
import { PipelineFrame } from "@/components/failures";
import { Empty, ErrorNotice, Status } from "@/components/ui";
import { api, unwrap } from "@/lib/api";
import { count, when } from "@/lib/format";
import { fixed, replayState, total } from "@/lib/replay";

export default function ReplaysPage() {
  const { id } = useParams<{ id: string }>();
  return <PipelineFrame id={id} tab="/replays">{() => <Replays id={id} />}</PipelineFrame>;
}

function Replays({ id }: { id: string }) {
  const query = useInfiniteQuery({
    queryKey: ["replays", id], initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam }) => unwrap(api.GET("/pipelines/{id}/replays", { params: { path: { id }, query: { limit: 25, cursor: pageParam } } })),
    getNextPageParam: (page) => page.next_cursor,
  });
  const items = query.data?.pages.flatMap((p) => p.items);
  return (
    <>
      <ErrorNotice error={query.error} />
      {items && (
        <section className="panel">
          {items.length === 0 ? <Empty title="No replays yet"><Link href={`/pipelines/${id}/failures`}>Choose failed events</Link> to send them again.</Empty> : (
            <div className="scroll"><table>
              <thead><tr><th>Started</th><th>State</th><th>Version</th><th className="num">Events</th><th className="num">Fixed</th><th className="num">Still open</th></tr></thead>
              <tbody>
                {items.map((r) => {
                  const [tone, label] = replayState(r);
                  return (
                    <tr key={r.id}>
                      <td className="nowrap"><Link href={`/pipelines/${id}/replays/${r.id}`}>{when(r.started_at ?? r.created_at)}</Link></td>
                      <td><Status tone={tone}>{label}</Status></td>
                      <td>{r.target_version}</td>
                      <td className="num">{count(total(r.counts))}</td>
                      <td className="num">{count(fixed(r.counts))}</td>
                      <td className="num">{count(r.counts.failed_again + r.counts.unconfirmed + r.counts.cancelled)}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table></div>
          )}
          {query.hasNextPage && <p className="pad"><button disabled={query.isFetchingNextPage} onClick={() => void query.fetchNextPage()}>Show more</button></p>}
        </section>
      )}
    </>
  );
}
