import assert from "node:assert/strict";
import { test } from "node:test";
import { eventParser } from "./sse.ts";

test("finds the same events wherever the stream is cut", () => {
  const stream = ': started\n\nevent: text\ndata: {"text":"a\\n\\nb"}\n\n: waiting\n\nevent: done\ndata: {}\n\n';
  const want = [{ event: "text", data: '{"text":"a\\n\\nb"}' }, { event: "done", data: "{}" }];
  for (let i = 0; i <= stream.length; i++) {
    const parse = eventParser();
    assert.deepEqual([...parse(stream.slice(0, i)), ...parse(stream.slice(i))], want, `cut at ${i}`);
  }
});

test("holds back an unfinished event", () => {
  assert.deepEqual(eventParser()("event: text\ndata: {}\n"), []);
});
