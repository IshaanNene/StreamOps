"use client";

import { useQuery, useQueryClient } from "@tanstack/react-query";
import Link from "next/link";
import { useEffect, useRef, useState, type FormEvent } from "react";
import { Empty, ErrorNotice, PageHead, Status } from "@/components/ui";
import { api, unwrap, type CreateTopicRequest } from "@/lib/api";
import { count, rate } from "@/lib/format";
import { useOperation } from "@/lib/mutate";

export default function TopicsPage() {
  const [internal, setInternal] = useState(false);
  const topics = useQuery({
    queryKey: ["topics", internal],
    queryFn: () => unwrap(api.GET("/kafka/topics", { params: { query: { include_internal: internal } } })),
    refetchInterval: 2000,
  });
  const items = topics.data?.items;
  return (
    <>
      <PageHead title="Kafka topics">
        <div className="actions">
          <label className="check">
            <input type="checkbox" checked={internal} onChange={(e) => setInternal(e.target.checked)} />
            Show internal topics
          </label>
          <CreateTopic />
        </div>
      </PageHead>
      <ErrorNotice error={topics.error} />
      {items && (
        <section className={topics.error ? "panel stale" : "panel"}>
          {items.length === 0 ? (
            <Empty title="No topics yet">
              Create one here, or <Link href="/generator">start the event generator</Link>, which creates its own.
            </Empty>
          ) : (
            <div className="scroll">
              <table>
                <thead>
                  <tr>
                    <th>Topic</th><th className="num">Partitions</th><th className="num">Replicas</th>
                    <th className="num">Messages</th><th className="num">Events/s</th><th>Replication</th>
                  </tr>
                </thead>
                <tbody>
                  {items.map((t) => (
                    <tr key={t.name}>
                      <td>
                        <Link href={`/kafka/topics/${encodeURIComponent(t.name)}`}>{t.name}</Link>
                        {t.internal && <span className="muted"> internal</span>}
                      </td>
                      <td className="num">{count(t.partitions)}</td>
                      <td className="num">{count(t.replication_factor)}</td>
                      <td className="num">{count(t.messages)}</td>
                      <td className="num">{t.events_per_second === undefined || topics.error ? "–" : rate(t.events_per_second)}</td>
                      <td>
                        {t.under_replicated === 0
                          ? <Status tone="good">In sync</Status>
                          : <Status tone="warning">{t.under_replicated} behind</Status>}
                      </td>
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

function CreateTopic() {
  const dialog = useRef<HTMLDialogElement>(null);
  const client = useQueryClient();
  const [name, setName] = useState("");
  const [partitions, setPartitions] = useState("4");
  const [hours, setHours] = useState("");
  const create = useOperation((body: CreateTopicRequest, key) =>
    unwrap(api.POST("/kafka/topics", { body, params: { header: { "Idempotency-Key": key } } })),
  );
  const { succeeded, reset } = create;
  useEffect(() => {
    if (!succeeded) return;
    dialog.current?.close();
    setName("");
    reset();
    void client.invalidateQueries({ queryKey: ["topics"] });
  }, [succeeded, reset, client]);
  const submit = (e: FormEvent) => {
    e.preventDefault();
    create.start({
      name: name.trim(),
      partitions: Number(partitions),
      ...(hours && { retention_ms: Math.round(Number(hours) * 3_600_000) }),
    });
  };
  return (
    <>
      <button className="primary" onClick={() => dialog.current?.showModal()}>Create topic</button>
      <dialog ref={dialog} aria-labelledby="create-topic" onClose={() => create.error && reset()}>
        <form onSubmit={submit}>
          <h2 id="create-topic">Create topic</h2>
          <label>
            <span>Name</span>
            <input required maxLength={249} pattern="[a-zA-Z0-9._\-]+" title="Letters, digits, dots, underscores and hyphens" spellCheck={false}
              value={name} onChange={(e) => setName(e.target.value)} />
          </label>
          <label>
            <span>Partitions</span>
            <input type="number" required min={1} max={100} value={partitions} onChange={(e) => setPartitions(e.target.value)} />
            <span className="hint">Adding partitions later changes which partition a key goes to</span>
          </label>
          <label>
            <span>Keep messages for (hours, optional)</span>
            <input type="number" min={0.01} step="any" value={hours} onChange={(e) => setHours(e.target.value)} />
            <span className="hint">Uses the broker&apos;s default if empty</span>
          </label>
          <ErrorNotice error={create.error} />
          <div className="actions" style={{ justifyContent: "flex-end" }}>
            <button type="button" onClick={() => dialog.current?.close()}>Cancel</button>
            <button className="primary" disabled={create.busy}>{create.busy ? "Creating…" : "Create topic"}</button>
          </div>
        </form>
      </dialog>
    </>
  );
}
