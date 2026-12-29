"use client";

import { useMutation, useQuery } from "@tanstack/react-query";
import Link from "next/link";
import { useRouter } from "next/navigation";
import { useRef, useState, type FormEvent, type ReactNode } from "react";
import { api, unwrap, type DiscardRequest, type Failure, type FailureSelection, type PipelineDetail } from "@/lib/api";
import { bytes, count, dateTime, when } from "@/lib/format";
import { useOperation } from "@/lib/mutate";
import { copiesTo, outcomes } from "@/lib/replay";
import { Content, preview } from "./messages";
import { Empty, ErrorNotice, PageHead, Status } from "./ui";
import { PipelineStatus, PipelineTabs } from "./pipelines";

/** The frame that the failure and replay pages share. */
export function PipelineFrame({ id, tab, children }: { id: string; tab: "/failures" | "/replays"; children: (d: PipelineDetail) => ReactNode }) {
  const { data, error } = useQuery({ queryKey: ["pipeline", id], queryFn: () => unwrap(api.GET("/pipelines/{id}", { params: { path: { id } } })) });
  if (!data) return <ErrorNotice error={error} />;
  return (
    <>
      <PageHead title={data.pipeline.name} crumb={<Link href="/pipelines">Pipelines</Link>} facts={<PipelineStatus pipeline={data.pipeline} />} />
      <PipelineTabs pipeline={data.pipeline} current={tab} />
      {children(data)}
    </>
  );
}

/** Asks for a version and a rate. Nothing is sent before the check on the next page. */
export function ReplayForm({ d, selection }: { d: PipelineDetail; selection: FailureSelection }) {
  const router = useRouter();
  const { pipeline: p, versions } = d;
  const running = p.deployment?.state === "running" ? p.deployment.version_id : undefined;
  const [version, setVersion] = useState(versions[0]!.id) /* the newest, which is usually the fix */;
  const [rate, setRate] = useState("100");
  const check = useMutation({
    mutationFn: () => unwrap(api.POST("/replays", { body: { pipeline_id: p.id, target_version_id: version, rate_per_second: Number(rate), selection } })),
    onSuccess: (r) => router.push(`/pipelines/${p.id}/replays/${r.id}`),
  });
  const copies = selection.status === "resolved" ? copiesTo(versions.find((v) => v.id === version)!.spec) : [];
  return (
    <>
      <form className="filters" onSubmit={(e: FormEvent) => { e.preventDefault(); check.mutate(); }}>
        <label>
          <span>Send again through</span>
          <select value={version} onChange={(e) => setVersion(e.target.value)}>
            {versions.map((v) => <option key={v.id} value={v.id}>Version {v.version}{v.id === running ? " (running)" : ""}{v.note ? `: ${v.note.slice(0, 40)}` : ""}</option>)}
          </select>
        </label>
        <label>
          <span>Events per second</span>
          <input type="number" required min={1} max={10000} value={rate} onChange={(e) => setRate(e.target.value)} />
        </label>
        <button className="primary" disabled={check.isPending}>{check.isPending ? "Checking…" : "Check first"}</button>
      </form>
      {copies.length > 0 && <p className="hint">These events were fixed before. Tables stay as they are, but {copies.join(" and ")} gets a second copy of each.</p>}
      <ErrorNotice error={check.error} />
    </>
  );
}

export function Discard({ pipeline, selection, events, blocking, done }: { pipeline: string; selection: FailureSelection; events: number; blocking: boolean; done?: () => void }) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [reason, setReason] = useState("");
  const discard = useOperation(async (body: DiscardRequest, key) => {
    const op = await unwrap(api.POST("/failures/discard", { body, params: { header: { "Idempotency-Key": key } } }));
    dialog.current?.close();
    done?.();
    return op;
  });
  const what = events === 1 ? "this event" : `${count(events)} events`;
  return (
    <>
      <button type="button" onClick={() => dialog.current?.showModal()}>Discard…</button>
      <dialog ref={dialog} aria-label={`Discard ${what}`}>
        <form onSubmit={(e) => { e.preventDefault(); discard.start({ pipeline_id: pipeline, selection, reason }); }}>
          <h2>Discard {what}?</h2>
          <p>
            They stay listed under Discarded, with your reason.{" "}
            {blocking ? "A pipeline that is stopped on an event stays stopped. If it fails on it once more, the event is listed as open again." : "They will not be processed."}
          </p>
          <label><span>Reason</span><textarea required maxLength={500} rows={3} value={reason} onChange={(e) => setReason(e.target.value)} /></label>
          <ErrorNotice error={discard.error} />
          <div className="actions">
            <button className="primary" disabled={discard.busy}>Discard</button>
            <button type="button" onClick={() => dialog.current?.close()}>Keep</button>
          </div>
        </form>
      </dialog>
    </>
  );
}

const statusOf = (f: Failure) =>
  f.status === "resolved" ? <Status tone="good">Fixed</Status>
    : f.status === "discarded" ? <Status tone="neutral">Discarded</Status>
      : f.status === "replaying" ? <Status tone="active">Being replayed</Status>
        : f.disposition === "blocking" ? <Status tone="critical">Blocks the pipeline</Status>
          : <Status tone="warning">Open</Status>;

export function FailureDetail({ d, id, close }: { d: PipelineDetail; id: string; close: () => void }) {
  const query = useQuery({ queryKey: ["failure", id], queryFn: () => unwrap(api.GET("/failures/{id}", { params: { path: { id } } })) });
  const x = query.data;
  const f = x?.failure;
  const at = f && `partition=${f.source_partition}&offset=${f.source_offset}&message=${f.source_partition}:${f.source_offset}`;
  return (
    <section className="panel detail" aria-label="Failed event">
      <header>
        <h2>Failed event</h2>
        <button className="plain" onClick={close}>Close</button>
      </header>
      {!f && (query.error ? <ErrorNotice error={query.error} /> : <Empty title="Loading…" />)}
      {x && f && (
        <div>
          <p className="pad error-text">{f.error_message}</p>
          <table>
            <tbody>
              <tr><td className="muted">Status</td><td>{statusOf(f)}{f.resolved_at && ` ${when(f.resolved_at)}`}</td></tr>
              {f.discard_reason && <tr><td className="muted">Reason</td><td>{f.discard_reason}</td></tr>}
              <tr><td className="muted">Step</td><td className="mono">{f.node_id}</td></tr>
              <tr><td className="muted">Last failed</td><td>{dateTime(f.last_failed_at)} in version {f.last_version}</td></tr>
              {f.failure_count > 1 && <tr><td className="muted">Attempts</td><td>{count(f.failure_count)}, the first {when(f.first_failed_at)} in version {f.first_version}</td></tr>}
              <tr><td className="muted">Read from</td><td><Link href={`/kafka/topics/${encodeURIComponent(f.source_topic)}?${at}`}>{f.source_topic}, partition {f.source_partition}, offset {f.source_offset}</Link></td></tr>
              <tr><td className="muted">Written</td><td className="mono">{dateTime(f.source_ts, true)}</td></tr>
              <tr><td className="muted">Event ID</td><td className="mono">{f.event_id}</td></tr>
              {f.trace_id && <tr><td className="muted">Trace ID</td><td className="mono">{f.trace_id}</td></tr>}
              <tr><td className="muted">Key</td><td className="mono">{x.key ? preview(x.key) : "None"}</td></tr>
              {x.payload && <tr><td className="muted">Size</td><td>{bytes(x.payload.size)}</td></tr>}
            </tbody>
          </table>
          {x.attempts.length > 0 && (
            <>
              <h3>Replays</h3>
              <table>
                <tbody>
                  {x.attempts.map((a) => (
                    <tr key={a.replay_id}>
                      <td className="nowrap"><Link href={`/pipelines/${f.pipeline_id}/replays/${a.replay_id}`}>{when(a.at)}</Link></td>
                      <td>Version {a.version}</td>
                      <td><Status tone={outcomes[a.state].tone}>{outcomes[a.state].label}</Status>{a.error && <div className="error-text">{a.error}</div>}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </>
          )}
          <Content headers={x.headers} value={x.payload} missing={
            x.payload_state === "null" ? "Null (tombstone)" : x.payload_state === "expired" ? "Kafka has deleted it, because its retention time has passed. It can't be sent again." : undefined
          } />
          {(f.status === "open" || f.status === "resolved") && f.disposition === "dead_letter" && x.payload_state !== "expired" && (
            <div className="pad settings result">
              <h3>Only this event</h3>
              <ReplayForm key={`${f.id} ${f.status}`} d={d} selection={{ status: f.status, ids: [f.id] }} />
            </div>
          )}
        </div>
      )}
    </section>
  );
}
