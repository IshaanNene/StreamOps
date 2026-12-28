"use client";

import { useInfiniteQuery } from "@tanstack/react-query";
import Link from "next/link";
import { useState, type FormEvent } from "react";
import { Empty, ErrorNotice, PageHead, RunProgress, RunStatus } from "@/components/ui";
import { api, ApiError, unwrap, type GeneratorRun, type StartGeneratorRequest } from "@/lib/api";
import { count, duration, when } from "@/lib/format";
import { useOperation } from "@/lib/mutate";

export default function GeneratorPage() {
  return (
    <>
      <PageHead title="Event generator" facts="Sends sample e-commerce orders to a Kafka topic." />
      <StartForm />
      <Runs />
    </>
  );
}

const initial = { topic: "orders", count: "10000", rate: "500", malformed: "1", discount: "80", seed: "" };

function StartForm() {
  const [form, setForm] = useState(initial);
  const start = useOperation((body: StartGeneratorRequest, key) =>
    unwrap(api.POST("/generators", { body, params: { header: { "Idempotency-Key": key } } })),
  );
  const field = start.error instanceof ApiError ? start.error.problem.field : undefined;
  const input = (name: keyof typeof initial, api?: string) => ({
    value: form[name],
    onChange: (e: { target: { value: string } }) => {
      setForm({ ...form, [name]: e.target.value });
      if (start.error) start.reset();
    },
    "aria-invalid": api !== undefined && field === api,
  });
  const submit = (e: FormEvent) => {
    e.preventDefault();
    start.start({
      topic: form.topic.trim(),
      count: Number(form.count),
      rate_per_second: Number(form.rate),
      malformed_ratio: Number(form.malformed) / 100,
      discount_ratio: Number(form.discount) / 100,
      ...(form.seed.trim() && { seed: Number(form.seed) }),
    });
  };
  const seconds = Number(form.count) / Number(form.rate);
  return (
    <section className="panel">
      <header><h2>New run</h2></header>
      <form className="pad" onSubmit={submit} style={{ display: "grid", gap: 14 }}>
        <div className="form">
          <label>
            <span>Topic</span>
            <input required maxLength={249} pattern="[a-zA-Z0-9._\-]+" title="Letters, digits, dots, underscores and hyphens" spellCheck={false} {...input("topic", "topic")} />
            <span className="hint">Created if it doesn&apos;t exist</span>
          </label>
          <label>
            <span>Number of orders</span>
            <input type="number" required min={1} max={10_000_000} {...input("count", "count")} />
          </label>
          <label>
            <span>Orders per second</span>
            <input type="number" required min={1} max={20_000} {...input("rate", "rate_per_second")} />
          </label>
          <label>
            <span>Malformed (%)</span>
            <input type="number" required min={0} max={100} step="any" {...input("malformed", "malformed_ratio")} />
            <span className="hint">Missing amount, wrong type or cut-off JSON</span>
          </label>
          <label>
            <span>With a discount (%)</span>
            <input type="number" required min={0} max={100} step="any" {...input("discount", "discount_ratio")} />
            <span className="hint">Orders without one are still valid</span>
          </label>
          <label>
            <span>Seed (optional)</span>
            <input type="number" min={0} max={Number.MAX_SAFE_INTEGER} step={1} {...input("seed", "seed")} />
            <span className="hint">Reuse a seed to send the same orders again</span>
          </label>
        </div>
        <ErrorNotice error={start.error} />
        <div className="actions">
          <button className="primary" disabled={start.busy}>{start.busy ? "Starting…" : "Start run"}</button>
          {Number.isFinite(seconds) && seconds > 0 && <span className="muted">Takes about {duration(seconds)}</span>}
        </div>
      </form>
    </section>
  );
}

function Runs() {
  const runs = useInfiniteQuery({
    queryKey: ["generators"],
    queryFn: ({ pageParam }) => unwrap(api.GET("/generators", { params: { query: { cursor: pageParam } } })),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor,
  });
  const items = runs.data?.pages.flatMap((p) => p.items);
  return (
    <section className="panel">
      <header><h2>Runs</h2></header>
      {runs.error && <div className="pad"><ErrorNotice error={runs.error} /></div>}
      {items?.length === 0 && <Empty title="No runs yet">Runs you start appear here with live progress.</Empty>}
      {items && items.length > 0 && (
        <div className="scroll">
          <table>
            <thead>
              <tr>
                <th>Started</th><th>Topic</th><th>State</th><th className="num">Produced</th>
                <th className="num">Malformed</th><th className="num">Rate</th><th className="num">Seed</th><th><span className="sr">Actions</span></th>
              </tr>
            </thead>
            <tbody>{items.map((r) => <RunRow key={r.id} run={r} />)}</tbody>
          </table>
        </div>
      )}
      {runs.hasNextPage && (
        <div className="pad">
          <button onClick={() => runs.fetchNextPage()} disabled={runs.isFetchingNextPage}>Show older runs</button>
        </div>
      )}
    </section>
  );
}

function RunRow({ run }: { run: GeneratorRun }) {
  const stop = useOperation((id: string, key) =>
    unwrap(api.POST("/generators/{id}/stop", { params: { path: { id }, header: { "Idempotency-Key": key } } })),
  );
  const topic = `/kafka/topics/${encodeURIComponent(run.config.topic)}`;
  const active = run.state === "starting" || run.state === "running";
  return (
    <tr>
      <td className="nowrap">{when(run.started_at)}</td>
      <td><Link href={topic}>{run.config.topic}</Link></td>
      <td>
        <RunStatus state={run.state} />
        {run.error && <div className="error-text">{run.error}</div>}
        {stop.error && <div className="error-text">Couldn&apos;t stop the run. {stop.error.message}</div>}
      </td>
      <td className="num nowrap">
        {count(run.produced)} of {count(run.config.count)}
        <RunProgress run={run} />
      </td>
      <td className="num">
        {run.malformed > 0 ? (
          <Link href={`${topic}?contains=streamops-gen-defect`} title="Show malformed events in this topic">{count(run.malformed)}</Link>
        ) : "0"}
      </td>
      <td className="num nowrap">{count(run.config.rate_per_second)}/s</td>
      <td className="num mono">{run.seed}</td>
      <td className="num">
        {active && <button onClick={() => stop.start(run.id)} disabled={stop.busy}>{stop.busy ? "Stopping…" : "Stop"}</button>}
      </td>
    </tr>
  );
}
