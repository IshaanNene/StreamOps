import assert from "node:assert/strict";
import { test } from "node:test";
import { ApiError, isDone, unwrap, type Operation } from "./api.ts";

const reply = (status: number, rest: object) => Promise.resolve({ response: new Response(null, { status }), ...rest });

test("returns the data of a good answer, even an empty one", async () => {
  assert.deepEqual(await unwrap(reply(200, { data: { items: [] } })), { items: [] });
  assert.equal(await unwrap(reply(200, { data: 0 })), 0);
});

test("explains a problem the control plane reported", async () => {
  await assert.rejects(unwrap(reply(400, { error: { title: "Invalid request", status: 400, code: "invalid_request", detail: "Too big.", field: "limit" } })),
    (e) => e instanceof ApiError && e.message === "Invalid request. Too big." && e.problem.field === "limit");
});

// A proxy in front of the control plane answers with HTML or nothing at all.
test("copes with an answer that is not a problem", async () => {
  for (const error of [undefined, "", "<html>Bad gateway</html>", {}]) {
    await assert.rejects(unwrap(reply(502, { error })),
      (e) => e instanceof ApiError && e.problem.status === 502 && e.message === "Request failed with status 502");
  }
});

test("knows which operations have ended", () => {
  const ended = (state: string) => isDone({ state } as Operation);
  assert.deepEqual(["queued", "running", "succeeded", "failed", "cancelled"].map(ended), [false, false, true, true, true]);
  assert.equal(isDone(undefined), false);
});
