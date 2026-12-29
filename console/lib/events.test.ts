import { QueryClient } from "@tanstack/react-query";
import assert from "node:assert/strict";
import { test } from "node:test";
import { applyEvent } from "./events.ts";

const stale = (c: QueryClient, key: unknown[]) => c.getQueryState(key)?.isInvalidated;

test("a generator event updates every place that shows the run", () => {
  const c = new QueryClient();
  c.setQueryData(["generators"], { pageParams: [], pages: [{ items: [{ id: "a", produced: 1 }] }, { items: [{ id: "b", produced: 1 }] }] });
  c.setQueryData(["overview"], { generators: [{ id: "b", produced: 1 }] });
  applyEvent(c, "generator", { id: "b", produced: 5 });
  assert.deepEqual(c.getQueryData(["generators"]), { pageParams: [], pages: [{ items: [{ id: "a", produced: 1 }] }, { items: [{ id: "b", produced: 5 }] }] });
  assert.deepEqual(c.getQueryData(["overview"]), { generators: [{ id: "b", produced: 5 }] });
  assert.equal(stale(c, ["generators"]), false);
});

test("something new makes the list load again", () => {
  const c = new QueryClient();
  c.setQueryData(["generators"], { pageParams: [], pages: [{ items: [] }] });
  c.setQueryData(["pipelines"], { items: [] });
  applyEvent(c, "generator", { id: "new" });
  applyEvent(c, "pipeline", { id: "new" });
  assert.equal(stale(c, ["generators"]), true);
  assert.equal(stale(c, ["pipelines"]), true);
});

test("a pipeline event shows at once and loads the history again", () => {
  const c = new QueryClient();
  c.setQueryData(["pipelines"], { items: [{ id: "p", name: "old" }, { id: "q" }] });
  c.setQueryData(["pipeline", "p"], { pipeline: { id: "p", name: "old" }, versions: [1], deployments: [2] });
  applyEvent(c, "pipeline", { id: "p", name: "new" });
  assert.deepEqual(c.getQueryData(["pipelines"]), { items: [{ id: "p", name: "new" }, { id: "q" }] });
  assert.deepEqual(c.getQueryData(["pipeline", "p"]), { pipeline: { id: "p", name: "new" }, versions: [1], deployments: [2] });
  assert.equal(stale(c, ["pipeline", "p"]), true);
});

test("events for pages that were never opened store nothing half finished", () => {
  const c = new QueryClient();
  applyEvent(c, "generator", { id: "a" });
  applyEvent(c, "pipeline", { id: "p" });
  assert.equal(c.getQueryData(["generators"]), undefined);
  assert.equal(c.getQueryData(["pipeline", "p"]), undefined);
  applyEvent(c, "operation", { id: "o", kind: "topic.create", state: "succeeded" });
  assert.deepEqual(c.getQueryData(["operation", "o"]), { id: "o", kind: "topic.create", state: "succeeded" });
});

test("a version saved in another tab shows up", () => {
  const c = new QueryClient();
  c.setQueryData(["pipeline", "p"], { versions: [1] });
  c.setQueryData(["pipeline", "q"], { versions: [1] });
  applyEvent(c, "operation", { id: "o", kind: "topic.create", target_id: "p" });
  assert.equal(stale(c, ["pipeline", "p"]), false);
  applyEvent(c, "operation", { id: "o", kind: "pipeline.save", target_id: "p" });
  assert.equal(stale(c, ["pipeline", "p"]), true);
  assert.equal(stale(c, ["pipeline", "q"]), false);
});

test("failures and replays update their pages and no others", () => {
  const c = new QueryClient();
  for (const key of [["failure-groups", "p", "open"], ["failures", "p", "open", "x"], ["pipeline", "p"], ["failures", "q", "open", "x"], ["replays", "p"], ["replay-items", "r"]]) c.setQueryData(key, {});
  applyEvent(c, "failures", { pipeline_id: "p" });
  assert.deepEqual([["failure-groups", "p", "open"], ["failures", "p", "open", "x"], ["pipeline", "p"], ["failures", "q", "open", "x"], ["replays", "p"]].map((k) => stale(c, k)), [true, true, true, false, false]);
  applyEvent(c, "replay", { id: "r", pipeline_id: "p", state: "verifying" });
  assert.equal((c.getQueryData(["replay", "r"]) as { state: string }).state, "verifying");
  assert.equal(stale(c, ["replays", "p"]), true);
  assert.equal(stale(c, ["replay-items", "r"]), true);
});
