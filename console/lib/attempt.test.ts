import assert from "node:assert/strict";
import { test } from "node:test";
import { ApiError } from "./api.ts";
import { Attempt } from "./attempt.ts";

const problem = (status: number) => new ApiError({ title: "x", status, code: "x" });

test("trying again after a lost answer repeats the same change", () => {
  const a = new Attempt();
  const key = a.key({ topic: "a" });
  for (const lost of [new TypeError("Failed to fetch"), problem(503), problem(500)]) {
    a.settle(lost);
    assert.equal(a.key({ topic: "a" }), key);
  }
});

test("a different change, a success or a refusal starts afresh", () => {
  const a = new Attempt();
  let key = a.key({ topic: "a" });
  assert.notEqual(a.key({ topic: "b" }), key);
  for (const answer of [undefined, problem(400), problem(409)]) {
    key = a.key({ topic: "a" });
    a.settle(answer);
    assert.notEqual(a.key({ topic: "a" }), key);
  }
  assert.equal(new Attempt().key(undefined).length, 36);
});
