"use client";

import { useInfiniteQuery, useQuery } from "@tanstack/react-query";
import Link from "next/link";
import { useParams, useRouter, useSearchParams } from "next/navigation";
import { Suspense } from "react";
import { PipelineFrame } from "@/components/failures";
import { ErrorNotice, Notice, Status } from "@/components/ui";
import { api, unwrap, type DeployRequest, type PipelineDetail, type Replay } from "@/lib/api";
import { count, when } from "@/lib/format";
import { useOperation } from "@/lib/mutate";
import { outcomes, replayState, settled, states, total } from "@/lib/replay";

const events = (n: number) => `${count(n)} ${n === 1 ? "event" : "events"}`;

export default function ReplayPage() {
  const { id, replay } = useParams<{ id: string; replay: string }>();
  const query = useQuery({
    queryKey: ["replay", replay], queryFn: () => unwrap(api.GET("/replays/{id}", { params: { path: { id: replay } } })),
    // Events normally deliver progress; polling covers a dropped stream.
    refetchInterval: (q) => (q.state.data?.state === "producing" || q.state.data?.state === "verifying" ? 3000 : false),
  });
  const r = query.data;
  return (
    <PipelineFrame id={id} tab="/replays">
      {(d) => (
        <>
          {!r && <ErrorNotice error={query.error} />}
          {r && (r.state === "draft" ? <Draft d={d} r={r} /> : <Progress r={r} />)}
          {r && <Suspense><Items r={r} /></Suspense>}
        </>
      )}
    </PipelineFrame>
  );
}

function Draft({ d, r }: { d: PipelineDetail; r: Replay }) {
  const p = r.preflight;
  const now = d.pipeline.deployment;
  const runs = d.pipeline.desired_state === "running" && d.pipeline.desired_version === r.target_version;
  const ready = runs && now?.version_id === r.target_version_id && now.state === "running";
  const key = (id: string, k: string) => ({ path: { id }, header: { "Idempotency-Key": k } });
  const deploy = useOperation((body: DeployRequest, k) => unwrap(api.POST("/pipelines/{id}/deploy", { body, params: key(r.pipeline_id, k) })));
  const start = useOperation((_: null, k) => unwrap(api.POST("/replays/{id}/start", { params: key(r.id, k) })));
  const send = r.counts.queued;
  return (
    <>
      <section className="panel" aria-label="Check">
        <header>
          <h2>What version {r.target_version} would do with {events(p.selected)}</h2>
          <span className="muted">Checked {when(r.created_at)}. Nothing has been sent.</span>
        </header>
        <dl className="figures">
          <div><dt>Would pass</dt><dd>{count(p.would_pass)}</dd></div>
          <div><dt>Would be filtered out</dt><dd>{count(p.would_filter)}</dd></div>
          <div><dt>Would fail again</dt><dd>{count(p.would_fail)}</dd></div>
          {p.payload_expired > 0 && <div><dt>Deleted by Kafka</dt><dd>{count(p.payload_expired)}</dd></div>}
        </dl>
        {p.failures.length > 0 && (
          <div className="scroll"><table>
            <thead><tr><th>Would fail at</th><th>Why</th><th className="num">Events</th></tr></thead>
            <tbody>
              {p.failures.map((f) => (
                <tr key={f.failure_id}>
                  <td className="mono nowrap">{f.node_id}</td>
                  <td style={{ width: "100%" }}><Link href={`/pipelines/${r.pipeline_id}/failures?event=${f.failure_id}`} className="error-text">{f.message}</Link></td>
                  <td className="num">{count(f.count)}</td>
                </tr>
              ))}
            </tbody>
          </table></div>
        )}
        <p className="asof">
          The check ran every step except writing to {p.not_checked.join(" and ")}, where an event can still be refused.
          {p.would_fail + p.payload_expired > 0 && ` The ${events(p.would_fail + p.payload_expired)} that can't succeed will not be sent and stay open.`}
          {p.left_out > 0 && ` One replay holds ${events(p.selected)}. Another ${count(p.left_out)} are left for the next one.`}
        </p>
      </section>
      {p.same_version_as_failure && send > 0 && p.would_fail === 0 && (
        <Notice tone="warning">Some of these events failed in this same version. If a sink refused them, they fail again unless the sink has changed.</Notice>
      )}
      {!runs && send > 0 && (
        <Notice tone="warning">
          Version {r.target_version} is not running, so the events would go through a different version than the one checked.{" "}
          <button disabled={deploy.busy} onClick={() => deploy.start({ version_id: r.target_version_id })}>Deploy version {r.target_version}</button>
        </Notice>
      )}
      {runs && !ready && send > 0 && <Notice tone="warning">Version {r.target_version} is starting. The replay can begin when it runs.</Notice>}
      <ErrorNotice error={deploy.error ?? start.error} />
      <div className="actions">
        {send > 0
          ? <button className="primary" disabled={!ready || start.busy} onClick={() => start.start(null)}>{start.busy ? "Starting…" : `Send ${events(send)} at ${count(r.rate_per_second)}/s`}</button>
          : <strong>None of these events can succeed in version {r.target_version}, so there is nothing to send.</strong>}
        <Link href={`/pipelines/${r.pipeline_id}/failures`}>Back to failed events</Link>
      </div>
    </>
  );
}

function Progress({ r }: { r: Replay }) {
  const cancel = useOperation((_: null, k) => unwrap(api.POST("/replays/{id}/cancel", { params: { path: { id: r.id }, header: { "Idempotency-Key": k } } })));
  const [tone, label] = replayState(r);
  const all = total(r.counts), done = settled(r.counts);
  const percent = all === 0 ? 100 : (100 * done) / all;
  return (
    <>
      {r.waiting_for && <Notice tone="warning">{r.waiting_for}</Notice>}
      <section className="panel" aria-label="Progress">
        <header>
          <div className="actions"><h2>{events(all)} through version {r.target_version}</h2><Status tone={tone}>{label}</Status></div>
          <div className="actions">
            <span className="muted">Started {when(r.started_at!)}{r.ended_at && `, ended ${when(r.ended_at)}`}</span>
            {!r.ended_at && !r.cancelled_at && <button disabled={cancel.busy} onClick={() => cancel.start(null)}>Cancel</button>}
          </div>
        </header>
        <div className="pad">
          {r.ended_at
            ? <p>{done - r.counts.unconfirmed - r.counts.cancelled === all ? `All ${events(all)} have a proven outcome.` : `${events(done - r.counts.unconfirmed - r.counts.cancelled)} of ${count(all)} have a proven outcome.`}</p>
            : <>
                <p>{count(done)} of {events(all)} have an outcome. Proof comes with the pipeline&apos;s checkpoints{r.cancelled_at && ", also for events that were sent before you cancelled"}.</p>
                <div className="bar" role="progressbar" aria-label="Events with an outcome" aria-valuenow={Math.floor(percent)} aria-valuemin={0} aria-valuemax={100}><i style={{ width: `${percent}%` }} /></div>
              </>}
        </div>
        <div className="scroll"><table>
          <thead><tr><th>Outcome</th><th className="num">Events</th><th>What it means</th></tr></thead>
          <tbody>
            {states.filter((s) => r.counts[s] > 0).map((s) => (
              <tr key={s}>
                <td><Status tone={outcomes[s].tone}>{outcomes[s].label}</Status></td>
                <td className="num">{count(r.counts[s])}</td>
                <td className="muted" style={{ width: "100%" }}>{outcomes[s].means}</td>
              </tr>
            ))}
          </tbody>
        </table></div>
      </section>
      <ErrorNotice error={cancel.error} />
    </>
  );
}

function Items({ r }: { r: Replay }) {
  const router = useRouter();
  const asked = useSearchParams().get("state");
  const state = states.find((s) => s === asked);
  const query = useInfiniteQuery({
    queryKey: ["replay-items", r.id, state], initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam }) => unwrap(api.GET("/replays/{id}/items", { params: { path: { id: r.id }, query: { state, limit: 50, cursor: pageParam } } })),
    getNextPageParam: (page) => page.next_cursor,
  });
  const items = query.data?.pages.flatMap((p) => p.items) ?? [];
  if (total(r.counts) === 0) return null;
  return (
    <section className="panel" aria-busy={query.isFetching}>
      <header>
        <h2>Events</h2>
        {r.state !== "draft" && (
          <label className="check"><span>Show</span>
            <select value={state ?? ""} onChange={(e) => router.replace(e.target.value ? `?state=${e.target.value}` : "?", { scroll: false })}>
              <option value="">All</option>
              {states.filter((s) => r.counts[s] > 0 || s === state).map((s) => <option key={s} value={s}>{outcomes[s].label}</option>)}
            </select>
          </label>
        )}
      </header>
      <ErrorNotice error={query.error} />
      <div className="scroll"><table>
        <thead><tr><th>Event ID</th><th>Read from</th><th>Failed at</th><th>Outcome</th></tr></thead>
        <tbody>
          {items.map((i) => (
            <tr key={i.failure_id}>
              <td className="mono cut"><Link href={`/pipelines/${r.pipeline_id}/failures?event=${i.failure_id}`}>{i.event_id}</Link></td>
              <td className="mono nowrap">{i.source_topic} {i.source_partition}:{i.source_offset}</td>
              <td className="mono nowrap">{i.node_id}</td>
              <td><Status tone={outcomes[i.state].tone}>{outcomes[i.state].label}</Status>{i.error && <div className="error-text">{i.error}</div>}</td>
            </tr>
          ))}
          {query.data && items.length === 0 && <tr><td colSpan={4} className="muted">None</td></tr>}
        </tbody>
      </table></div>
      {query.hasNextPage && <p className="pad"><button disabled={query.isFetchingNextPage} onClick={() => void query.fetchNextPage()}>Show more</button></p>}
    </section>
  );
}
