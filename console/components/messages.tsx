"use client";

import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { useRouter, useSearchParams } from "next/navigation";
import { useState, type FormEvent, type KeyboardEvent } from "react";
import { api, unwrap, type Bytes, type Message } from "@/lib/api";
import { bytes, count, dateTime, when } from "@/lib/format";
import { indentJson, looksBroken } from "@/lib/json";
import { Empty, ErrorNotice } from "./ui";

const PAGE = 50;

type Position = { partition?: number; offset?: number; timestamp?: string; contains?: string };

/** The URL holds the whole query, so any view can be shared as a link. */
function readPosition(q: URLSearchParams): Position {
  const number = (name: string) => {
    const v = q.get(name);
    return v !== null && /^\d+$/.test(v) ? Number(v) : undefined;
  };
  const partition = number("partition");
  return {
    partition,
    offset: partition === undefined ? undefined : number("offset"),
    timestamp: q.get("from") ?? undefined,
    contains: q.get("contains") ?? undefined,
  };
}

export function Messages({ topic, partitions }: { topic: string; partitions: { partition: number; start_offset: number; end_offset: number }[] }) {
  const params = useSearchParams();
  const router = useRouter();
  const at = readPosition(params);
  const selected = params.get("message");

  const go = (next: Position, message?: string) => {
    const q = new URLSearchParams();
    if (next.partition !== undefined) q.set("partition", String(next.partition));
    if (next.offset !== undefined) q.set("offset", String(next.offset));
    if (next.timestamp) q.set("from", next.timestamp);
    if (next.contains) q.set("contains", next.contains);
    if (message) q.set("message", message);
    router.push(`?${q}`, { scroll: false });
  };

  const query = useQuery({
    queryKey: ["messages", topic, at],
    queryFn: ({ signal }) => unwrap(api.GET("/kafka/topics/{topic}/messages", {
      signal, params: { path: { topic }, query: { ...at, limit: PAGE, max_value_bytes: 2048 } },
    })),
    placeholderData: keepPreviousData,
  });
  const data = query.data;
  const items = data?.items ?? [];
  const bounds = partitions.find((p) => p.partition === at.partition);
  const offsets = items.map((m) => m.offset);
  const canPage = bounds !== undefined && !at.contains && items.length > 0;
  const forwards = at.offset !== undefined || at.timestamp !== undefined;

  return (
    <>
      <Filters key={params.toString().replace(/&?message=[^&]*/, "")} at={at} partitions={partitions} go={(p) => go(p)}
        refresh={() => void query.refetch()} busy={query.isFetching} />
      <ErrorNotice error={query.error} />
      {data && (
        <div className={selected ? "split open" : "split"}>
          <section className="panel" aria-busy={query.isFetching}>
            <header>
              <span className="muted">
                {summary(items.length, data.scanned, data.exhausted, at.contains, forwards)}
              </span>
              {canPage && (
                <div className="actions">
                  <button disabled={Math.min(...offsets) <= bounds.start_offset}
                    onClick={() => go({ partition: at.partition, offset: Math.max(bounds.start_offset, Math.min(...offsets) - PAGE) })}>
                    Older
                  </button>
                  <button disabled={Math.max(...offsets) + 1 >= bounds.end_offset}
                    onClick={() => go({ partition: at.partition, offset: Math.max(...offsets) + 1 })}>
                    Newer
                  </button>
                </div>
              )}
            </header>
            {items.length === 0 ? (
              <NoMessages searched={at.contains} forwards={forwards} exhausted={data.exhausted} />
            ) : (
              <div className="scroll">
                <table>
                  <thead>
                    <tr><th>Time</th><th className="num">Partition</th><th className="num">Offset</th><th>Key</th><th>Value</th></tr>
                  </thead>
                  <tbody>
                    {items.map((m) => {
                      const id = `${m.partition}:${m.offset}`;
                      const open = () => go(at, id === selected ? undefined : id);
                      return (
                        <tr key={id} className="pick" aria-selected={id === selected} tabIndex={0} onClick={open}
                          onKeyDown={(e: KeyboardEvent) => {
                            if (e.key === "Enter" || e.key === " ") { e.preventDefault(); open(); }
                          }}>
                          <td className="mono nowrap">{when(m.timestamp, true)}</td>
                          <td className="num">{m.partition}</td>
                          <td className="num mono">{m.offset}</td>
                          <td className="mono nowrap">{m.key ? preview(m.key) : <span className="muted">None</span>}</td>
                          <td className="mono cut"><Value value={m.value} /></td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            )}
          </section>
          {selected && <Detail topic={topic} id={selected} close={() => go(at)} />}
        </div>
      )}
    </>
  );
}

function summary(shown: number, scanned: number, exhausted: boolean, contains: string | undefined, forwards: boolean): string {
  if (contains) {
    const found = `${count(shown)} ${shown === 1 ? "match" : "matches"} in ${count(scanned)} messages`;
    return exhausted ? found : `${found}. Older messages were not searched.`.replace("Older", forwards ? "Later" : "Older");
  }
  if (forwards) return `${count(shown)} messages, oldest first`;
  return exhausted ? `All ${count(shown)} messages, newest first` : `Newest ${count(shown)} messages`;
}

function NoMessages({ searched, forwards, exhausted }: { searched?: string; forwards: boolean; exhausted: boolean }) {
  if (searched) {
    return (
      <Empty title={`Nothing contains "${searched}"`}>
        {exhausted ? "Search is case-sensitive and covers keys, values and headers." : "Only part of the topic was searched. Choose a partition or a start time to look elsewhere."}
      </Empty>
    );
  }
  return forwards ? <Empty title="No messages after this point" /> : <Empty title="This topic is empty" />;
}

function Filters({ at, partitions, go, refresh, busy }: {
  at: Position; partitions: { partition: number }[]; go: (p: Position) => void; refresh: () => void; busy: boolean;
}) {
  const [partition, setPartition] = useState(at.partition === undefined ? "" : String(at.partition));
  const [mode, setMode] = useState(at.offset !== undefined ? "offset" : at.timestamp ? "time" : "newest");
  const [offset, setOffset] = useState(at.offset === undefined ? "" : String(at.offset));
  const [time, setTime] = useState(at.timestamp ? localInput(at.timestamp) : "");
  const [contains, setContains] = useState(at.contains ?? "");
  const submit = (e: FormEvent) => {
    e.preventDefault();
    const next: Position = {
      partition: partition === "" ? undefined : Number(partition),
      offset: mode === "offset" ? Number(offset) : undefined,
      timestamp: mode === "time" ? new Date(time).toISOString() : undefined,
      contains: contains || undefined,
    };
    if (JSON.stringify(next) === JSON.stringify(at)) refresh();
    else go(next);
  };
  return (
    <form className="filters" onSubmit={submit}>
      <label>
        <span>Partition</span>
        <select value={partition} onChange={(e) => {
          setPartition(e.target.value);
          if (e.target.value === "" && mode === "offset") setMode("newest");
        }}>
          <option value="">All</option>
          {partitions.map((p) => <option key={p.partition}>{p.partition}</option>)}
        </select>
      </label>
      <label>
        <span>Start from</span>
        <select value={mode} onChange={(e) => setMode(e.target.value)}>
          <option value="newest">Newest</option>
          <option value="time">Time</option>
          <option value="offset" disabled={partition === ""}>{partition === "" ? "Offset (choose a partition)" : "Offset"}</option>
        </select>
      </label>
      {mode === "offset" && (
        <label>
          <span>Offset</span>
          <input type="number" min={0} required value={offset} onChange={(e) => setOffset(e.target.value)} />
        </label>
      )}
      {mode === "time" && (
        <label>
          <span>Time</span>
          <input type="datetime-local" step={1} required value={time} onChange={(e) => setTime(e.target.value)} />
        </label>
      )}
      <label className="grow">
        <span>Contains</span>
        <input type="search" maxLength={200} spellCheck={false} placeholder="Text in the key, value or headers" value={contains} onChange={(e) => setContains(e.target.value)} />
      </label>
      <button disabled={busy}>{busy ? "Loading…" : "Load"}</button>
    </form>
  );
}

/** Formats a time for a datetime-local input, which has no time zone. */
function localInput(iso: string): string {
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? "" : new Date(d.getTime() - d.getTimezoneOffset() * 60_000).toISOString().slice(0, 19);
}

export const preview = (b: Bytes) => (b.encoding === "utf8" ? b.data : `${bytes(b.size)} of binary data`);

function Value({ value }: { value?: Bytes }) {
  if (!value) return <span className="muted">Null (tombstone)</span>;
  if (value.size === 0) return <span className="muted">Empty</span>;
  return (
    <>
      {value.encoding === "utf8" && !value.truncated && looksBroken(value.data) && <span className="tag">Invalid JSON</span>}
      {preview(value)}
    </>
  );
}

function Detail({ topic, id, close }: { topic: string; id: string; close: () => void }) {
  const [partition, offset] = id.split(":").map(Number);
  const query = useQuery({
    queryKey: ["message", topic, id],
    staleTime: Infinity,
    queryFn: async () => {
      const list = await unwrap(api.GET("/kafka/topics/{topic}/messages", {
        params: { path: { topic }, query: { partition, offset, limit: 1, max_value_bytes: 1024 * 1024 } },
      }));
      return list.items.find((m) => m.offset === offset) ?? null;
    },
  });
  const m: Message | null | undefined = query.data;
  return (
    <section className="panel detail" aria-label={`Message at partition ${partition}, offset ${offset}`}>
      <header>
        <h2>Partition {partition}, offset {offset}</h2>
        <button className="plain" onClick={close}>Close</button>
      </header>
      <ErrorNotice error={query.error} />
      {m === null && <Empty title="This message is no longer in the topic">Kafka deletes messages when their retention time has passed.</Empty>}
      {m && (
        <div>
          <table>
            <tbody>
              <tr><td className="muted">Time</td><td className="mono">{dateTime(m.timestamp, true)}</td></tr>
              <tr><td className="muted">Key</td><td className="mono">{m.key ? preview(m.key) : "None"}</td></tr>
              <tr><td className="muted">Size</td><td>{m.value ? bytes(m.value.size) : "Null value"}</td></tr>
            </tbody>
          </table>
          <Content headers={m.headers} value={m.value} />
        </div>
      )}
    </section>
  );
}

/** What is inside an event, with a reason if it is not valid JSON. */
export function Content({ headers, value, missing }: { headers: Message["headers"]; value?: Bytes; missing?: string }) {
  const [raw, setRaw] = useState(false);
  const text = value?.encoding === "utf8" ? value.data : undefined;
  const pretty = text !== undefined && !value?.truncated ? indentJson(text) : null;
  return (
    <>
      <h3>Headers</h3>
      {headers.length === 0 ? <p className="pad muted">None</p> : (
        <table>
          <tbody>
            {headers.map((h, i) => (
              <tr key={i}><td className="mono muted nowrap">{h.key}</td><td className="mono">{preview(h.value)}</td></tr>
            ))}
          </tbody>
        </table>
      )}
      <header className="actions pad" style={{ justifyContent: "space-between" }}>
        <h3 style={{ padding: 0 }}>Value</h3>
        {pretty !== null && <button className="plain" onClick={() => setRaw(!raw)}>{raw ? "Show formatted" : "Show raw"}</button>}
      </header>
      {missing && <p className="pad muted" style={{ paddingTop: 0 }}>{missing}</p>}
      {text !== undefined && !value?.truncated && looksBroken(text) && (
        <p className="pad error-text" style={{ paddingTop: 0 }}>Not valid JSON. {jsonError(text)}</p>
      )}
      {value?.truncated && <p className="pad muted" style={{ paddingTop: 0 }}>Showing the first {bytes(1024 * 1024)}.</p>}
      {value && <pre>{text !== undefined ? (raw ? text : pretty ?? text) : value.data}</pre>}
      {value?.encoding === "base64" && <p className="pad muted">Binary data, shown as Base64.</p>}
    </>
  );
}

function jsonError(text: string): string {
  try {
    JSON.parse(text);
    return "";
  } catch (e) {
    return `${(e as Error).message}.`;
  }
}
