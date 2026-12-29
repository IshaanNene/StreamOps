"use client";

import { useQuery } from "@tanstack/react-query";
import Link from "next/link";
import { useParams } from "next/navigation";
import { useEffect, useRef, useState } from "react";
import { Graph } from "@/components/graph";
import { PipelineStatus, PipelineTabs } from "@/components/pipelines";
import { Empty, ErrorNotice, Notice, PageHead, Status } from "@/components/ui";
import { api, ApiError, unwrap, type DeployRequest, type Deployment, type PipelineDetail, type PipelineJob } from "@/lib/api";
import { bytes, count, duration, rate, short, when } from "@/lib/format";
import { useOperation } from "@/lib/mutate";
import { deploymentState, find, kinds, summary } from "@/lib/pipeline";

const active = (d: Deployment | undefined) => d !== undefined && ["starting", "running", "failing", "stopping"].includes(d.state);

export default function PipelinePage() {
  const { id } = useParams<{ id: string }>();
  const { data, error } = useQuery({ queryKey: ["pipeline", id], queryFn: () => unwrap(api.GET("/pipelines/{id}", { params: { path: { id } } })) });
  return <>{!data && <ErrorNotice error={error} />}{data && <Detail d={data} />}</>;
}

function useActions(id: string) {
  const key = (k: string) => ({ path: { id }, header: { "Idempotency-Key": k } });
  const deploy = useOperation((body: DeployRequest, k) => unwrap(api.POST("/pipelines/{id}/deploy", { body, params: key(k) })));
  const stop = useOperation((_: null, k) => unwrap(api.POST("/pipelines/{id}/stop", { params: key(k) })));
  const restart = useOperation((_: null, k) => unwrap(api.POST("/pipelines/{id}/restart", { params: key(k) })));
  return { deploy, stop, restart, busy: deploy.busy || stop.busy || restart.busy };
}

function Detail({ d }: { d: PipelineDetail }) {
  const { pipeline: p, versions, deployments } = d;
  const now = p.deployment;
  const runs = active(now);
  const act = useActions(p.id);
  const [selected, setSelected] = useState<string>();
  const [asked, setAsked] = useState<string>();
  const latest = versions[0]!;
  const shown = versions.find((v) => v.id === now?.version_id) ?? latest;
  const job = useQuery({
    queryKey: ["pipeline-job", p.id, now?.flink_job_id], enabled: runs && !p.unknown_since, refetchInterval: 2000,
    queryFn: ({ signal }) => unwrap(api.GET("/pipelines/{id}/job", { signal, params: { path: { id: p.id } } })),
  });
  const live = runs && !p.unknown_since && !job.error ? job.data : undefined;
  const refused = act.deploy.error instanceof ApiError && act.deploy.error.problem.code === "state_loss" ? act.deploy.error.problem : undefined;
  const start = (version_id: string, allow_state_loss?: boolean) => {
    setAsked(version_id);
    act.stop.reset();
    act.restart.reset();
    act.deploy.start({ version_id, ...(allow_state_loss && { allow_state_loss }) });
  };
  const other = (o: typeof act.stop) => {
    act.deploy.reset();
    act.stop.reset();
    act.restart.reset();
    o.start(null);
  };
  const waiting = deployments.find((x) => x.state === "pending");
  const wanted = p.desired_state === "running";
  return (
    <>
      <PageHead title={p.name} crumb={<Link href="/pipelines">Pipelines</Link>} facts={
        <>
          <PipelineStatus pipeline={p} />
          {now && !p.unknown_since && <span>since {when(now.state_at)}</span>}
          <span>Version {shown.version}</span>
          {now && <Link href={`/kafka/groups/${encodeURIComponent(`streamops.${p.slug}`)}`}>Consumer group</Link>}
        </>
      }>
        <div className="actions">
          <Link className="button" href={`/pipelines/${p.id}/edit`}>Edit</Link>
          {wanted && <button disabled={act.busy} onClick={() => other(act.restart)}>Restart</button>}
          {wanted && <button disabled={act.busy} onClick={() => other(act.stop)}>Stop</button>}
          {(!wanted || p.desired_version !== latest.version) && (
            <button className="primary" disabled={act.busy} onClick={() => start(latest.id)}>
              {act.deploy.busy ? "Deploying…" : wanted ? `Deploy version ${latest.version}` : now ? "Start" : "Deploy"}
            </button>
          )}
        </div>
      </PageHead>
      <PipelineTabs pipeline={p} current="" />

      {p.unknown_since && (
        <Notice tone="critical">
          <strong>Flink can&apos;t be reached since {when(p.unknown_since)}.</strong> The pipeline may still be running. It was last seen {now ? deploymentState(now.state)[1].toLowerCase() : "stopped"}.
        </Notice>
      )}
      {!p.unknown_since && now?.error && (now.state === "failing" || now.state === "failed") && (
        <Notice tone="critical"><strong>{now.state === "failing" ? "The pipeline keeps failing." : "The pipeline failed."}</strong> {now.error}</Notice>
      )}
      {p.open_failures > 0 && (
        <Notice tone="warning">
          {count(p.open_failures)} {p.open_failures === 1 ? "event" : "events"} could not be processed. <Link href={`/pipelines/${p.id}/failures`}>See why, and send them again</Link>
        </Notice>
      )}
      {waiting && runs && now!.id !== waiting.id && (
        <Notice tone="warning">Version {waiting.version} starts when version {now!.version} has saved its position and stopped.</Notice>
      )}
      {!refused && <ErrorNotice error={act.deploy.error ?? act.stop.error ?? act.restart.error} />}
      {refused && asked && <StateLoss text={refused.detail ?? refused.title} close={act.deploy.reset} go={() => start(asked, true)} />}

      {runs && <Live job={live} error={p.unknown_since || now!.state === "starting" ? null : job.error} />}

      <section className="panel">
        <header>
          <h2>Steps</h2>
          <span className="muted">{live ? "Counts since the job last started" : `Version ${shown.version}`}</span>
        </header>
        <div>
          <Graph spec={shown.spec} selected={selected} onSelect={setSelected} foot={(id) => {
            const n = live?.nodes.find((x) => x.node_id === id);
            if (n?.received === undefined) return undefined;
            return (
              <>
                {n.received_per_second !== undefined ? `${rate(n.received_per_second)}/s, ` : ""}{short(n.received)} in
                {n.failed ? <span className="error-text">, {short(n.failed)} failed</span> : null}
              </>
            );
          }} />
          {selected && <StepFacts d={d} spec={shown.spec} id={selected} job={live} />}
        </div>
      </section>

      {live && live.exceptions.length > 0 && (
        <section className="panel">
          <header><h2>Recent failures</h2><span className="muted">The job recovers from its last checkpoint after each one</span></header>
          <div className="scroll"><table><tbody>
            {live.exceptions.map((x, i) => <tr key={i}><td className="nowrap">{when(x.at)}</td><td className="error-text" style={{ width: "100%" }}>{x.message}</td></tr>)}
          </tbody></table></div>
        </section>
      )}

      <div className="columns even">
        <section className="panel">
          <header><h2>Versions</h2></header>
          <div className="scroll"><table>
            <thead><tr><th>Version</th><th>Saved</th><th>What changed</th><th><span className="sr">Actions</span></th></tr></thead>
            <tbody>
              {versions.map((v) => (
                <tr key={v.id}>
                  <td className="num" style={{ textAlign: "left" }}>{v.version}</td>
                  <td className="nowrap">{when(v.created_at)}</td>
                  <td>{v.note || <span className="muted">–</span>}</td>
                  <td className="num">
                    {wanted && p.desired_version === v.version ? <span className="muted">In use</span>
                      : <button aria-label={`Deploy version ${v.version}`} disabled={act.busy} onClick={() => start(v.id)}>Deploy</button>}
                  </td>
                </tr>
              ))}
            </tbody>
          </table></div>
        </section>
        <section className="panel">
          <header><h2>Deployments</h2></header>
          {deployments.length === 0 ? <Empty title="Never deployed">Deploy a version to start processing events.</Empty> : (
            <div className="scroll"><table>
              <thead><tr><th>Created</th><th>Version</th><th>State</th><th>Started from</th></tr></thead>
              <tbody>
                {deployments.map((x) => {
                  const [tone, label] = deploymentState(x.state);
                  return (
                    <tr key={x.id}>
                      <td className="nowrap">{when(x.created_at)}</td>
                      <td>{x.version}</td>
                      <td><Status tone={tone}>{label}</Status>{x.error && x.id !== now?.id && <div className="error-text">{x.error}</div>}</td>
                      <td>{x.state === "pending" ? "–" : x.restored_from ? <span title={x.restored_from}>Saved position</span> : "Committed offsets"}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table></div>
          )}
        </section>
      </div>
    </>
  );
}

function Live({ job, error }: { job?: PipelineJob; error: Error | null }) {
  const last = job?.last_checkpoint;
  const failed = job?.last_failed_checkpoint;
  return (
    <section className="panel" aria-label="Job">
      <dl className={job ? "figures" : "figures stale"}>
        <div><dt>Waiting to be processed</dt><dd>{job?.processing_lag === undefined ? "–" : <>{short(job.processing_lag)} <small>events</small></>}</dd></div>
        <div><dt>Since the last checkpoint</dt><dd>{job?.committed_lag === undefined ? "–" : <>{short(job.committed_lag)} <small>events</small></>}</dd></div>
        <div><dt>Last checkpoint</dt><dd>{last ? <>{when(last.at)} <small>{duration(last.duration_ms / 1000)}, {bytes(last.size_bytes)}</small></> : "–"}</dd></div>
        <div><dt>Checkpoints</dt><dd>{job ? <>{count(job.checkpoints_completed)} <small>done, {count(job.checkpoints_failed)} failed</small></> : "–"}</dd></div>
      </dl>
      {error && <p className="asof">Can&apos;t read the job right now. {error.message}</p>}
      {job && failed && (!last || failed.at > last.at) && <p className="asof error-text">The checkpoint at {when(failed.at)} failed. {failed.failure}</p>}
    </section>
  );
}

function StepFacts({ d, spec, id, job }: { d: PipelineDetail; spec: PipelineDetail["versions"][number]["spec"]; id: string; job?: PipelineJob }) {
  const node = find(spec, id);
  const n = job?.nodes.find((x) => x.node_id === id);
  if (!node) return null;
  const dropped = n?.received !== undefined && n.passed !== undefined ? n.received - n.passed - (n.failed ?? 0) : 0;
  return (
    <div className="pad settings result">
      <h3>{id}: {kinds[node.kind].label}</h3>
      <p className="mono">{summary(node)}</p>
      {n?.received !== undefined && (
        <p>
          {count(n.received)} received, {count(n.passed ?? 0)} passed on{node.kind === "filter" && dropped > 0 && `, ${count(dropped)} filtered out`}
          {n.failed ? <>, <Link href={`/pipelines/${d.pipeline.id}/failures`}>{count(n.failed)} failed</Link></> : null}
        </p>
      )}
      {n?.backpressure && n.backpressure !== "ok" && (
        <Status tone="warning">{n.backpressure === "high" ? "Held up" : "Sometimes held up"} by a slower step after it</Status>
      )}
      <details><summary>Settings</summary><pre>{JSON.stringify(node.config, null, 2)}</pre></details>
    </div>
  );
}

function StateLoss({ text, close, go }: { text: string; close: () => void; go: () => void }) {
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => dialog.current?.showModal(), []);
  return (
    <dialog ref={dialog} onClose={close} aria-labelledby="loss">
      <form method="dialog">
        <h2 id="loss">This loses the pipeline&apos;s position</h2>
        <p>{text}</p>
        <div className="actions">
          <button type="button" className="primary" onClick={go}>Deploy anyway</button>
          <button>Cancel</button>
        </div>
      </form>
    </dialog>
  );
}
