import assert from "node:assert/strict";
import { test } from "node:test";
import type { PipelineSpec } from "./api.ts";
import { canConnect, connect, insert, layout, remove, slugify, starter, stateOf, summary, update } from "./pipeline.ts";

const edges = (s: PipelineSpec) => s.edges.map((e) => e.join(">")).sort().join(" ");

test("a new step goes between the chosen node and what followed it", () => {
  const { spec, id } = insert(starter, "filter", "check");
  assert.equal(id, "filter");
  assert.equal(edges(spec), "check>filter filter>price orders>check price>store");
  assert.equal(edges(starter), "check>price orders>check price>store", "the original changed");
});

test("a step added at a sink goes before it, and a sink beside it", () => {
  assert.equal(edges(insert(starter, "map", "store").spec), "check>price fields>store orders>check price>fields");
  assert.equal(edges(insert(starter, "sink.kafka", "store").spec), "check>price orders>check price>publish price>store");
  assert.equal(edges(insert(starter, "sink.kafka", "price").spec), "check>price orders>check price>publish price>store");
});

test("names stay unique", () => {
  let s = starter;
  for (const want of ["filter", "filter-2", "filter-3"]) {
    const r = insert(s, "filter", "check");
    assert.equal(r.id, want);
    s = r.spec;
  }
  assert.equal(update(s, "filter", { id: "check" }), s, "a rename took another node's name");
});

test("removing a node joins its neighbours, and renaming keeps connections", () => {
  assert.equal(edges(remove(starter, "price")), "check>store orders>check");
  assert.equal(edges(update(starter, "price", { id: "total" })), "check>total orders>check total>store");
});

test("connections that could never work are refused", () => {
  for (const [from, to] of [["store", "check"], ["price", "orders"], ["price", "check"], ["price", "price"], ["check", "price"], ["price", "none"]] as const) {
    assert.equal(canConnect(starter, from, to), false, `${from} to ${to}`);
    assert.equal(connect(starter, from, to), starter);
  }
  assert.equal(canConnect(starter, "orders", "price"), true);
});

test("the layout follows the longest way and survives a loop", () => {
  const branch = connect(insert(starter, "sink.kafka", "price").spec, "orders", "price");
  const at = layout(branch, false);
  assert.ok(at.get("orders")!.x < at.get("check")!.x && at.get("check")!.x < at.get("price")!.x);
  assert.equal(at.get("store")!.x, at.get("publish")!.x);
  assert.notEqual(at.get("store")!.y, at.get("publish")!.y);
  const down = layout(branch, true);
  assert.ok(down.get("orders")!.y < down.get("store")!.y);
  assert.equal(layout({ ...starter, edges: [...starter.edges, ["price", "check"]] }, false).size, 4);
});

test("identifiers made from names are accepted by the API", () => {
  for (const [name, want] of [["Order pricing", "order-pricing"], ["  Zahlungen & Größen! ", "zahlungen-gro-en"], ["2nd try", "nd-try"], ["日本", ""], ["x".repeat(39) + " y", "x".repeat(39)]] as const) {
    assert.equal(slugify(name), want);
  }
});

test("an unreachable Flink hides the last known state", () => {
  const p = { deployment: { state: "running" } } as Parameters<typeof stateOf>[0];
  assert.equal(stateOf(p)[1], "Running");
  assert.equal(stateOf({ ...p, unknown_since: "2026-01-01T00:00:00Z" })[1], "Unknown");
  assert.equal(stateOf({ ...p, deployment: undefined })[1], "Not deployed");
});

test("summaries cope with settings that are not filled in", () => {
  for (const n of starter.nodes) assert.ok(summary(n));
  for (const kind of ["source.kafka", "validate", "filter", "map", "sink.postgres", "sink.kafka"] as const) assert.ok(summary({ id: "x", kind, config: {} }));
});
