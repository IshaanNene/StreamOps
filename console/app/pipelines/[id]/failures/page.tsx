"use client";

import { useInfiniteQuery, useQuery } from "@tanstack/react-query";
import { useParams, useRouter, useSearchParams } from "next/navigation";
import { Suspense, useState, type KeyboardEvent } from "react";
import { Discard, FailureDetail, PipelineFrame, ReplayForm } from "@/components/failures";
import { Empty, ErrorNotice, Notice, Status } from "@/components/ui";
import { api, unwrap, type FailureFilter, type FailureGroup, type PipelineDetail } from "@/lib/api";
import { count, when } from "@/lib/format";

const filters: Record<FailureFilter, [string, string]> = {
  open: ["Open", "Nothing has failed. Events that a step can't process are set aside here, and the pipeline goes on."],
  resolved: ["Fixed", "Events appear here once a replay has fixed them."],
  discarded: ["Discarded", "Events that you decide not to process appear here."],
};

export default function FailuresPage() {
  const { id } = useParams<{ id: string }>();
  return <PipelineFrame id={id} tab="/failures">{(d) => <Suspense><Failures d={d} /></Suspense>}</PipelineFrame>;
}

function Failures({ d }: { d: PipelineDetail }) {
  const id = d.pipeline.id;
  const router = useRouter();
  const params = useSearchParams();
  const asked = params.get("status");
  const status: FailureFilter = asked === "resolved" || asked === "discarded" ? asked : "open";
  const group = params.get("group") ?? undefined;
  const event = params.get("event") ?? undefined;
  const [chosen, setChosen] = useState<string[]>([]);
  const go = (next: { status?: FailureFilter; group?: string; event?: string }) => {
    const q = new URLSearchParams();
    for (const [k, v] of Object.entries({ status, ...next })) if (v && v !== "open") q.set(k, v);
    router.push(`?${q}`, { scroll: false });
  };
  const groups = useQuery({
    queryKey: ["failure-groups", id, status],
    queryFn: () => unwrap(api.GET("/pipelines/{id}/failure-groups", { params: { path: { id }, query: { status } } })),
  });
  const items = groups.data?.items;
  const picked = items?.filter((g) => chosen.includes(g.fingerprint)) ?? [];
  const events = picked.reduce((n, g) => n + g.count - g.replaying, 0);
  const blocking = items?.find((g) => g.disposition === "blocking" && status === "open");
  const selection = { status: status === "resolved" ? "resolved" as const : "open" as const, fingerprints: picked.map((g) => g.fingerprint) };
  return (
    <>
      {blocking && (
        <Notice tone="critical">
          <strong>The pipeline is stopped on an event.</strong> The step {blocking.node_id} is set to stop on errors. Deploy a version that can process the event, and the pipeline reads it again by itself.
        </Notice>
      )}
      <ErrorNotice error={groups.error} />
      <div className={event ? "split open" : "split"}>
        <div className="stack">
          <section className="panel">
            <header>
              <h2>Causes</h2>
              <div className="actions" role="group" aria-label="Show">
                {(Object.keys(filters) as FailureFilter[]).map((f) => (
                  <button key={f} className="plain" aria-pressed={f === status} onClick={() => { setChosen([]); go({ status: f, group: undefined, event: undefined }); }}>{filters[f][0]}</button>
                ))}
              </div>
            </header>
            {items?.length === 0 && <Empty title={`No ${filters[status][0].toLowerCase()} events`}>{filters[status][1]}</Empty>}
            {items && items.length > 0 && (
              <div className="scroll"><table>
                <thead><tr>{status !== "discarded" && <th><span className="sr">Choose</span></th>}<th>Cause</th><th className="num">Events</th><th>Last failed</th></tr></thead>
                <tbody>
                  {items.map((g) => (
                    <Group key={g.fingerprint} g={g} selected={g.fingerprint === group} open={() => go({ group: g.fingerprint === group ? undefined : g.fingerprint })}
                      choose={status === "discarded" ? undefined : (on) => setChosen((c) => (on ? [...c, g.fingerprint] : c.filter((x) => x !== g.fingerprint)))} chosen={chosen.includes(g.fingerprint)} />
                  ))}
                </tbody>
              </table></div>
            )}
            {status !== "discarded" && items && items.length > 0 && (
              <div className="pad settings">
                {events === 0 ? <p className="muted">Choose causes to {status === "open" ? "send their events again or discard them" : "send their events again"}.</p> : (
                  <>
                    <div className="actions" style={{ justifyContent: "space-between" }}>
                      <strong>{count(events)} {events === 1 ? "event" : "events"} chosen</strong>
                      {status === "open" && <Discard pipeline={id} selection={selection} events={events} blocking={picked.some((g) => g.disposition === "blocking")} done={() => setChosen([])} />}
                    </div>
                    {picked.some((g) => g.disposition === "blocking")
                      ? <p className="muted">An event that stops the pipeline can&apos;t be sent again, because the pipeline has not gone past it. Deploy a fix instead.</p>
                      : <ReplayForm d={d} selection={selection} />}
                  </>
                )}
              </div>
            )}
          </section>
          {group && <Events key={`${status} ${group}`} id={id} status={status} group={group} selected={event} open={(e) => go({ group, event: e === event ? undefined : e })} />}
        </div>
        {event && <FailureDetail key={event} d={d} id={event} close={() => go({ group })} />}
      </div>
    </>
  );
}

const pick = (open: () => void) => ({
  className: "pick", tabIndex: 0, onClick: open,
  onKeyDown: (e: KeyboardEvent) => {
    if (e.target === e.currentTarget && (e.key === "Enter" || e.key === " ")) { e.preventDefault(); open(); }
  },
});

function Group({ g, selected, open, chosen, choose }: { g: FailureGroup; selected: boolean; open: () => void; chosen: boolean; choose?: (on: boolean) => void }) {
  return (
    <tr {...pick(open)} aria-selected={selected}>
      {choose && (
        <td onClick={(e) => e.stopPropagation()}>
          <input type="checkbox" className="tick" aria-label={`Choose ${g.node_id}: ${g.error_message}`} checked={chosen} disabled={g.replaying === g.count} onChange={(e) => choose(e.target.checked)} />
        </td>
      )}
      <td style={{ width: "100%" }}>
        <strong>{g.node_id}</strong> {g.disposition === "blocking" && <Status tone="critical">Blocks the pipeline</Status>}
        <div className="error-text">{g.error_message}</div>
      </td>
      <td className="num">{count(g.count)}{g.replaying > 0 && <div className="muted nowrap">{count(g.replaying)} replaying</div>}</td>
      <td className="nowrap">{when(g.last_failed_at)}<div className="muted">Version {g.last_version}</div></td>
    </tr>
  );
}

function Events({ id, status, group, selected, open }: { id: string; status: FailureFilter; group: string; selected?: string; open: (event: string) => void }) {
  const query = useInfiniteQuery({
    queryKey: ["failures", id, status, group], initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam }) => unwrap(api.GET("/pipelines/{id}/failures", { params: { path: { id }, query: { status, fingerprint: group, limit: 25, cursor: pageParam } } })),
    getNextPageParam: (page) => page.next_cursor,
  });
  const items = query.data?.pages.flatMap((p) => p.items) ?? [];
  return (
    <section className="panel" aria-busy={query.isFetching}>
      <header><h2>Events with this cause</h2><span className="muted">Newest first</span></header>
      <ErrorNotice error={query.error} />
      {query.data && items.length === 0 && <Empty title="None are left">They were fixed or discarded.</Empty>}
      {items.length > 0 && (
        <div className="scroll"><table>
          <thead><tr><th>Failed</th><th>Event ID</th><th>Read from</th><th className="num">Attempts</th></tr></thead>
          <tbody>
            {items.map((f) => (
              <tr key={f.id} {...pick(() => open(f.id))} aria-selected={f.id === selected}>
                <td className="nowrap">{when(f.last_failed_at)}</td>
                <td className="mono cut">{f.event_id}</td>
                <td className="mono nowrap">{f.source_topic} {f.source_partition}:{f.source_offset}</td>
                <td className="num">{count(f.failure_count)}</td>
              </tr>
            ))}
          </tbody>
        </table></div>
      )}
      {query.hasNextPage && <p className="pad"><button disabled={query.isFetchingNextPage} onClick={() => void query.fetchNextPage()}>Show more</button></p>}
    </section>
  );
}
