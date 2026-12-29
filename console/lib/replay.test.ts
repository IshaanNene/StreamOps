import assert from "node:assert/strict";
import { test } from "node:test";
import type { Replay, ReplayCounts } from "./api.ts";
import { fixed, replayState, settled, states, total } from "./replay.ts";

const counts = (c: Partial<ReplayCounts>) => Object.fromEntries(states.map((s) => [s, c[s] ?? 0])) as ReplayCounts;

test("every event counts once", () => {
  const c = counts({ queued: 1, produced: 2, applied: 4, superseded: 8, filtered: 16, failed_later: 32, failed_again: 64, unconfirmed: 128, cancelled: 256 });
  assert.equal(total(c), 511);
  assert.equal(settled(c), 508);
  assert.equal(fixed(c), 60);
});

test("a replay is only good if everything arrived", () => {
  const of = (state: Replay["state"], c: Partial<ReplayCounts>, more: Partial<Replay> = {}) => replayState({ state, counts: counts(c), ...more } as Replay);
  assert.deepEqual(of("completed", { applied: 2, superseded: 1, filtered: 1 }), ["good", "Finished"]);
  for (const s of ["failed_again", "failed_later", "unconfirmed"] as const) assert.equal(of("completed", { applied: 2, [s]: 1 })[0], "warning");
  assert.equal(of("producing", {})[1], "Sending");
  assert.equal(of("producing", {}, { waiting_for: "x" })[1], "Waiting");
  assert.equal(of("verifying", {}, { cancelled_at: "x" })[1], "Stopping");
});
