"use client";

import { useQuery } from "@tanstack/react-query";
import { useId, useState, type ReactNode } from "react";
import { api, unwrap, type NodePreview, type PipelineIssue, type PipelineNode, type PipelineSpec } from "@/lib/api";
import { count } from "@/lib/format";
import { indentJson } from "@/lib/json";
import { canConnect, canFail, connect, disconnect, fields, inputs, issuesOf, kinds, list, text } from "@/lib/pipeline";
import { ErrorNotice } from "./ui";

type Change = (config: PipelineNode["config"]) => void;
type Props = { node: PipelineNode; issues: PipelineIssue[]; set: Change };

function Problems({ of }: { of: PipelineIssue[] }) {
  return of.map((i, n) => <span key={n} className={i.severity === "error" ? "error-text" : "hint"}>{i.message}</span>);
}

/** The settings of one node. Key it by node, so text being typed never moves to another one. */
export function NodeSettings({ spec, node, issues, preview, onChange, onSpec, onRename, onRemove }: {
  spec: PipelineSpec;
  node: PipelineNode;
  issues: PipelineIssue[];
  preview?: NodePreview;
  onChange: (change: Partial<PipelineNode>) => void;
  onSpec: (spec: PipelineSpec) => void;
  onRename: (id: string) => void;
  onRemove: () => void;
}) {
  const mine = issuesOf(issues, node.id);
  const [name, setName] = useState(node.id);
  const taken = name !== node.id && spec.nodes.some((n) => n.id === name);
  const rename = () => {
    if (name.trim() && !taken) onRename(name.trim());
    else setName(node.id);
  };
  const from = inputs(spec, node.id);
  const possible = spec.nodes.filter((n) => from.includes(n.id) || canConnect(spec, n.id, node.id));
  const props = { node, issues: mine, set: (config: PipelineNode["config"]) => onChange({ config }) };
  const Form = forms[node.kind];
  return (
    <>
      <header><h2>{kinds[node.kind].label}</h2><span className="muted">{kinds[node.kind].does}</span></header>
      <div className="pad settings">
        <Problems of={mine.filter((i) => !i.field || i.field === "config")} />
        <label>
          <span>Name</span>
          <input value={name} maxLength={40} spellCheck={false} aria-invalid={taken || issuesOf(mine, node.id, "id").length > 0}
            onChange={(e) => setName(e.target.value.toLowerCase().replace(/[^a-z0-9_-]/g, "-"))} onBlur={rename}
            onKeyDown={(e) => { if (e.key === "Enter") rename(); }} />
          {taken ? <span className="error-text">Another step has this name.</span> : <span className="hint">Renaming a step that has run loses its counts, not its position in Kafka.</span>}
          <Problems of={issuesOf(mine, node.id, "id")} />
        </label>
        <Form {...props} />
        {canFail(node.kind) && (
          <label>
            <span>When an event fails</span>
            <select value={node.onError ?? "dlq"} onChange={(e) => onChange({ onError: e.target.value as "dlq" | "fail" })}>
              <option value="dlq">Move it to the dead letters topic</option>
              <option value="fail">Stop and wait for a fix</option>
            </select>
          </label>
        )}
        {node.kind !== "source.kafka" && (
          <fieldset>
            <legend>Receives events from</legend>
            {possible.map((n) => (
              <label key={n.id} className="check">
                <input type="checkbox" checked={from.includes(n.id)}
                  onChange={(e) => onSpec(e.target.checked ? connect(spec, n.id, node.id) : disconnect(spec, n.id, node.id))} />
                {n.id}
              </label>
            ))}
          </fieldset>
        )}
        {node.kind !== "source.kafka" && <div><button type="button" onClick={onRemove}>Remove this step</button></div>}
      </div>
      {preview && <Result p={preview} />}
    </>
  );
}

function Result({ p }: { p: NodePreview }) {
  const dropped = p.received - p.passed - p.failed;
  return (
    <div className="pad settings result">
      <h3>With recent events</h3>
      <p>
        {count(p.received)} received, {count(p.passed)} passed on
        {dropped > 0 && `, ${count(dropped)} filtered out`}{p.failed > 0 && `, ${count(p.failed)} failed`}
      </p>
      {p.error && <p className="error-text">{p.error}{p.error_origin && ` (${p.error_origin})`}</p>}
      {p.sample && <><span className="hint">Newest event passed on</span><pre>{indentJson(p.sample)}</pre></>}
    </div>
  );
}

function Topic({ node, issues, set, hint }: Props & { hint: string }) {
  const id = useId();
  const topics = useQuery({ queryKey: ["topics", false], queryFn: () => unwrap(api.GET("/kafka/topics", { params: { query: { include_internal: false } } })) });
  const mine = issuesOf(issues, node.id, "topic");
  return (
    <label>
      <span>Topic</span>
      <input list={id} value={text(node, "topic")} spellCheck={false} aria-invalid={mine.length > 0} onChange={(e) => set({ ...node.config, topic: e.target.value.trim() })} />
      <datalist id={id}>{topics.data?.items.map((t) => <option key={t.name} value={t.name} />)}</datalist>
      <span className="hint">{hint}</span>
      <Problems of={mine} />
    </label>
  );
}

function Source(p: Props) {
  return (
    <>
      <Topic {...p} hint="Events are JSON" />
      <label>
        <span>The first time it runs, start from</span>
        <select value={text(p.node, "startFrom") || "earliest"} onChange={(e) => p.set({ ...p.node.config, startFrom: e.target.value })}>
          <option value="earliest">The oldest event in the topic</option>
          <option value="latest">Events that arrive from then on</option>
        </select>
        <span className="hint">After that it continues where it stopped</span>
        <Problems of={issuesOf(p.issues, p.node.id, "startFrom")} />
      </label>
    </>
  );
}

function SchemaForm({ node, issues, set }: Props) {
  const [draft, setDraft] = useState(() => (typeof node.config.schema === "string" ? node.config.schema : JSON.stringify(node.config.schema ?? {}, null, 2)));
  const [error, setError] = useState(typeof node.config.schema === "string" ? "This is not valid JSON." : "");
  return (
    <label>
      <span>JSON Schema</span>
      <textarea className="mono" rows={12} value={draft} spellCheck={false} aria-invalid={error !== "" || issuesOf(issues, node.id, "schema").length > 0}
        onChange={(e) => {
          setDraft(e.target.value);
          let schema: unknown = e.target.value;
          try {
            schema = JSON.parse(e.target.value);
            setError("");
          } catch (x) {
            setError(`This is not valid JSON. ${(x as Error).message}`);
          }
          // Text that is not JSON is kept as it is, so that it can never be saved by mistake.
          set({ ...node.config, schema });
        }} />
      {error ? <span className="error-text">{error}</span> : <Problems of={issuesOf(issues, node.id, "schema")} />}
    </label>
  );
}

const cel = <>Uses <a href="https://github.com/google/cel-spec/blob/master/doc/langdef.md" target="_blank" rel="noreferrer">CEL</a>. The event is <code>event</code>.</>;

function FilterForm({ node, issues, set }: Props) {
  return (
    <label>
      <span>Keep events where</span>
      <textarea className="mono" rows={3} value={text(node, "expression")} placeholder={'event.currency == "INR"'} spellCheck={false}
        aria-invalid={issuesOf(issues, node.id, "expression").length > 0} onChange={(e) => set({ expression: e.target.value })} />
      <span className="hint">{cel} Check optional fields with <code>has(event.discount)</code></span>
      <Problems of={issuesOf(issues, node.id, "expression")} />
    </label>
  );
}

function MapForm({ node, issues, set }: Props) {
  // Rows keep their order and may briefly share a name, which an object could not hold.
  const [rows, setRows] = useState(() => (fields(node).length ? fields(node) : [["", ""] as [string, string]]));
  const change = (next: [string, string][]) => {
    setRows(next);
    set({ set: Object.fromEntries(next.filter(([f, x]) => f || x)) });
  };
  const twice = rows.find(([f], i) => f && rows.findIndex((r) => r[0] === f) !== i)?.[0];
  return (
    <fieldset>
      <legend>Fields</legend>
      {rows.map(([field, expression], i) => (
        <div key={i} className="pair">
          <input aria-label={`Field ${i + 1}`} placeholder="Field" value={field} spellCheck={false}
            onChange={(e) => change(rows.map((r, n) => (n === i ? [e.target.value.trim(), r[1]] : r)))} />
          <button type="button" className="plain" aria-label={`Remove field ${field || i + 1}`} onClick={() => change(rows.filter((_, n) => n !== i))}>Remove</button>
          <textarea aria-label={`Value of ${field || `field ${i + 1}`}`} className="mono" rows={3} placeholder="event.amount_cents * 2" value={expression} spellCheck={false}
            aria-invalid={issuesOf(issues, node.id, `set.${field}`).length > 0}
            onChange={(e) => change(rows.map((r, n) => (n === i ? [r[0], e.target.value] : r)))} />
          <Problems of={issuesOf(issues, node.id, `set.${field}`)} />
        </div>
      ))}
      {twice && <span className="error-text">{twice} is set twice. Only the last one counts.</span>}
      <Problems of={issuesOf(issues, node.id, "set")} />
      <div><button type="button" onClick={() => setRows([...rows, ["", ""]])}>Add a field</button></div>
      <span className="hint">{cel} All values are worked out from the event as it arrived</span>
    </fieldset>
  );
}

function PostgresForm({ node, issues, set }: Props) {
  const tables = useQuery({ queryKey: ["sink-tables"], queryFn: () => unwrap(api.GET("/sinks/postgres/tables")) });
  const table = tables.data?.items.find((t) => t.name === text(node, "table"));
  const columns = list(node, "columns");
  const key = list(node, "key");
  const pick = (name: string) => {
    const t = tables.data?.items.find((x) => x.name === name);
    const k = t?.keys[0] ?? [];
    const needed = t?.columns.filter((c) => c.required && !automatic.includes(c.name)).map((c) => c.name) ?? [];
    set({ table: name, columns: [...new Set([...k, ...needed])], key: k });
  };
  const all = [...new Set([...(table?.columns.map((c) => c.name).filter((c) => !automatic.includes(c)) ?? []), ...columns])];
  const type = (name: string): ReactNode => table?.columns.find((c) => c.name === name)?.type ?? "not in the table";
  return (
    <>
      <ErrorNotice error={tables.error} />
      <label>
        <span>Table</span>
        <select value={text(node, "table")} aria-invalid={issuesOf(issues, node.id, "table").length > 0} onChange={(e) => pick(e.target.value)}>
          <option value="" disabled>Choose a table</option>
          {text(node, "table") && !table && <option>{text(node, "table")}</option>}
          {tables.data?.items.map((t) => <option key={t.name} disabled={t.problem !== undefined}>{t.name}</option>)}
        </select>
        <span className="hint">In the <code>sink</code> database</span>
        <Problems of={issuesOf(issues, node.id, "table")} />
      </label>
      {all.length > 0 && (
        <fieldset>
          <legend>Columns to write</legend>
          {all.map((c) => (
            <label key={c} className="check">
              <input type="checkbox" checked={columns.includes(c)} onChange={(e) => set({ ...node.config, columns: e.target.checked ? [...columns, c] : columns.filter((x) => x !== c) })} />
              {c} <span className="hint">{type(c)}</span>
            </label>
          ))}
          <span className="hint">Each takes the event&apos;s field with the same name. event_id and event_ts are always written</span>
          <Problems of={issuesOf(issues, node.id, "columns")} />
        </fieldset>
      )}
      {table && (
        <fieldset>
          <legend>An event updates the row with the same</legend>
          {table.keys.map((k) => (
            <label key={k.join()} className="check">
              <input type="radio" name={`key-${node.id}`} checked={k.join() === key.join()} onChange={() => set({ ...node.config, key: k, columns: [...new Set([...columns, ...k])] })} />
              {k.join(", ")}
            </label>
          ))}
          <Problems of={issuesOf(issues, node.id, "key")} />
        </fieldset>
      )}
    </>
  );
}
const automatic = ["event_id", "event_ts"];

const forms: Record<PipelineNode["kind"], (p: Props) => ReactNode> = {
  "source.kafka": Source,
  validate: SchemaForm,
  filter: FilterForm,
  map: MapForm,
  "sink.postgres": PostgresForm,
  "sink.kafka": (p) => <Topic {...p} hint="It must already exist" />,
};
