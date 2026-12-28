import type { Deployment, Pipeline, PipelineIssue, PipelineNode, PipelineSpec } from "./api.ts";

export type Kind = PipelineNode["kind"];

export const kinds: Record<Kind, { label: string; name: string; does: string }> = {
  "source.kafka": { label: "Kafka source", name: "source", does: "Reads events from a topic" },
  validate: { label: "Check schema", name: "check", does: "Rejects events that don't match a JSON Schema" },
  filter: { label: "Filter", name: "filter", does: "Keeps the events for which an expression is true" },
  map: { label: "Set fields", name: "fields", does: "Adds or replaces fields" },
  "sink.postgres": { label: "PostgreSQL", name: "store", does: "Inserts or updates one row for each event" },
  "sink.kafka": { label: "Kafka topic", name: "publish", does: "Writes events to another topic" },
};
export const addable: Kind[] = ["validate", "filter", "map", "sink.postgres", "sink.kafka"];

export const isSink = (kind: Kind) => kind.startsWith("sink.");
export const canFail = (kind: Kind) => kind !== "source.kafka" && kind !== "sink.kafka";

export const text = (node: PipelineNode, field: string) => {
  const v = node.config[field];
  return typeof v === "string" ? v : "";
};
export const list = (node: PipelineNode, field: string) => {
  const v = node.config[field];
  return Array.isArray(v) ? v.map(String) : [];
};
export const fields = (node: PipelineNode) => Object.entries((node.config.set ?? {}) as Record<string, string>);

/** One line that says what a node is set up to do. */
export function summary(node: PipelineNode): string {
  switch (node.kind) {
    case "source.kafka":
    case "sink.kafka":
      return text(node, "topic") || "No topic chosen";
    case "validate": {
      const required = (node.config.schema as { required?: string[] } | undefined)?.required;
      return required?.length ? `Needs ${required.join(", ")}` : "JSON Schema";
    }
    case "filter":
      return text(node, "expression") || "No expression";
    case "map":
      return fields(node).map(([f, x]) => `${f} = ${x}`).join("; ") || "No fields";
    case "sink.postgres":
      return text(node, "table") ? `Table ${text(node, "table")}` : "No table chosen";
  }
}

const empty: Record<Kind, PipelineNode["config"]> = {
  "source.kafka": { topic: "", startFrom: "earliest" },
  validate: { schema: { type: "object", required: [] } },
  filter: { expression: "" },
  map: { set: {} },
  "sink.postgres": { table: "", columns: [], key: [] },
  "sink.kafka": { topic: "" },
};

/** A pipeline that works with the event generator's orders. */
export const starter: PipelineSpec = {
  apiVersion: "streamops/v1",
  parallelism: 2,
  checkpointIntervalMs: 10_000,
  nodes: [
    { id: "orders", kind: "source.kafka", config: { topic: "orders", startFrom: "earliest" } },
    { id: "check", kind: "validate", onError: "dlq", config: { schema: { type: "object", required: ["order_id", "amount_cents"], properties: { amount_cents: { type: "integer" } } } } },
    { id: "price", kind: "map", onError: "dlq", config: { set: { total_cents: "event.amount_cents - (has(event.discount) ? event.discount.amount_cents : 0)" } } },
    { id: "store", kind: "sink.postgres", onError: "dlq", config: { table: "orders", columns: ["order_id", "total_cents"], key: ["order_id"] } },
  ],
  edges: [["orders", "check"], ["check", "price"], ["price", "store"]],
};

export const inputs = (s: PipelineSpec, id: string) => s.edges.filter((e) => e[1] === id).map((e) => e[0]!);
export const outputs = (s: PipelineSpec, id: string) => s.edges.filter((e) => e[0] === id).map((e) => e[1]!);
export const find = (s: PipelineSpec, id: string | undefined) => s.nodes.find((n) => n.id === id);

/** Whether an event leaving `from` can come back to it through `to`. */
function reaches(s: PipelineSpec, from: string, to: string, seen = new Set<string>()): boolean {
  if (from === to) return true;
  if (seen.has(from)) return false;
  seen.add(from);
  return outputs(s, from).some((next) => reaches(s, next, to, seen));
}

export function canConnect(s: PipelineSpec, from: string, to: string): boolean {
  const a = find(s, from);
  const b = find(s, to);
  return !!a && !!b && !isSink(a.kind) && b.kind !== "source.kafka" && !outputs(s, from).includes(to) && !reaches(s, to, from);
}

export const connect = (s: PipelineSpec, from: string, to: string): PipelineSpec =>
  canConnect(s, from, to) ? { ...s, edges: [...s.edges, [from, to]] } : s;

export const disconnect = (s: PipelineSpec, from: string, to: string): PipelineSpec => ({
  ...s,
  edges: s.edges.filter((e) => e[0] !== from || e[1] !== to),
});

/** Adds a node where it most likely belongs: after `at`, or before it when `at` is a sink. */
export function insert(s: PipelineSpec, kind: Kind, at: string | undefined): { spec: PipelineSpec; id: string } {
  let id = kinds[kind].name;
  for (let n = 2; find(s, id); n++) id = `${kinds[kind].name}-${n}`;
  const node: PipelineNode = { id, kind, config: structuredClone(empty[kind]), ...(canFail(kind) && { onError: "dlq" as const }) };
  const spec = { ...s, nodes: [...s.nodes, node] };
  const near = find(s, at);
  if (!near) return { spec, id };
  if (isSink(kind)) {
    const from = isSink(near.kind) ? inputs(s, near.id) : [near.id];
    return { spec: { ...spec, edges: [...s.edges, ...from.map((f) => [f, id])] }, id };
  }
  const edges = isSink(near.kind)
    ? s.edges.map((e) => (e[1] === near.id ? [e[0]!, id] : e)).concat([[id, near.id]])
    : s.edges.map((e) => (e[0] === near.id ? [id, e[1]!] : e)).concat([[near.id, id]]);
  return { spec: { ...spec, edges }, id };
}

/** Removes a node and joins its neighbours, so the rest keeps working. */
export function remove(s: PipelineSpec, id: string): PipelineSpec {
  let out: PipelineSpec = { ...s, nodes: s.nodes.filter((n) => n.id !== id), edges: s.edges.filter((e) => !e.includes(id)) };
  for (const from of inputs(s, id)) for (const to of outputs(s, id)) out = connect(out, from, to);
  return out;
}

/** Changes a node. Its connections follow when its name changes. */
export function update(s: PipelineSpec, id: string, change: Partial<PipelineNode>): PipelineSpec {
  const to = change.id;
  if (to !== undefined && to !== id && find(s, to)) return s;
  return {
    ...s,
    nodes: s.nodes.map((n) => (n.id === id ? { ...n, ...change } : n)),
    edges: to === undefined ? s.edges : s.edges.map((e) => e.map((n) => (n === id ? to : n))),
  };
}

export const cell = { width: 216, height: 78, gap: 56 };

/** Places nodes in steps from the source, side by side when they are alternatives. */
export function layout(s: PipelineSpec, vertical: boolean): Map<string, { x: number; y: number }> {
  const step = new Map(s.nodes.map((n) => [n.id, 0]));
  // The longest way to each node. A loop cannot be saved, but must not hang the page.
  for (let round = 0; round < s.nodes.length; round++) {
    let moved = false;
    for (const [from, to] of s.edges as [string, string][]) {
      if (step.has(from) && step.has(to) && step.get(to)! < step.get(from)! + 1) {
        step.set(to, Math.min(step.get(from)! + 1, s.nodes.length));
        moved = true;
      }
    }
    if (!moved) break;
  }
  const rows = new Map<number, string[]>();
  for (const n of s.nodes) rows.set(step.get(n.id)!, [...(rows.get(step.get(n.id)!) ?? []), n.id]);
  const out = new Map<string, { x: number; y: number }>();
  for (const [at, ids] of rows) {
    ids.forEach((id, i) => {
      const across = i - (ids.length - 1) / 2;
      out.set(id, vertical
        ? { x: across * (cell.width + 24), y: at * (cell.height + 44) }
        : { x: at * (cell.width + cell.gap), y: across * (cell.height + 28) });
    });
  }
  return out;
}

export function slugify(name: string): string {
  return name.normalize("NFKD").replace(/[\u0300-\u036f]/g, "").toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^[^a-z]+/, "").slice(0, 40).replace(/-+$/, "");
}

export const issuesOf = (all: PipelineIssue[], node: string | undefined, field?: string) =>
  all.filter((i) => i.node_id === node && (field === undefined || i.field === field));

type Tone = "good" | "warning" | "critical" | "active" | "neutral";

/** What to call a pipeline's state, given what was asked for and what is known. */
export function stateOf(p: Pipeline): [Tone, string] {
  if (p.unknown_since) return ["neutral", "Unknown"];
  return p.deployment ? deploymentState(p.deployment.state) : ["neutral", "Not deployed"];
}

export function deploymentState(state: Deployment["state"]): [Tone, string] {
  const all: Record<Deployment["state"], [Tone, string]> = {
    pending: ["neutral", "Waiting to start"],
    starting: ["neutral", "Starting"],
    running: ["good", "Running"],
    failing: ["critical", "Failing"],
    stopping: ["neutral", "Stopping"],
    stopped: ["neutral", "Stopped"],
    failed: ["critical", "Failed"],
  };
  return all[state];
}
