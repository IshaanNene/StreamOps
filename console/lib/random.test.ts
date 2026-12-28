import assert from "node:assert/strict";
import { test } from "node:test";
import { indentJson, looksBroken } from "./json.ts";
import { eventParser } from "./sse.ts";

// A fixed seed, so a failure on one machine can be repeated on another.
function random(seed: number) {
  return (below: number) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return Math.floor((seed / 2 ** 32) * below);
  };
}

const texts = ["", "a", 'q"q', "\\", "{[,:]}", "é日本😀", "\n\t", "\u2028", "data: x", "\\u0000"];

function document(r: (n: number) => number, depth = 0): unknown {
  switch (r(depth > 4 ? 4 : 6)) {
    case 0: return texts[r(texts.length)];
    case 1: return r(2) === 0;
    case 2: return null;
    case 3: return (r(2_000_000) - 1_000_000) / 100;
    case 4: return Array.from({ length: r(4) }, () => document(r, depth + 1));
    default: return Object.fromEntries(Array.from({ length: r(4) }, (_, i) => [texts[r(texts.length)]! + i, document(r, depth + 1)]));
  }
}

test("indents random documents as JSON.stringify does", () => {
  const r = random(1);
  for (let i = 0; i < 3000; i++) {
    const doc = document(r);
    const want = JSON.stringify(doc, null, 2);
    assert.equal(indentJson(JSON.stringify(doc)), want);
    assert.equal(indentJson(want), want, "indenting twice changed it");
  }
});

test("calls every cut-off object broken", () => {
  const r = random(2);
  for (let i = 0; i < 1000; i++) {
    const text = JSON.stringify({ first: document(r) });
    assert.equal(looksBroken(text), false);
    assert.equal(looksBroken(text.slice(0, 1 + r(text.length - 1))), true);
  }
});

test("reads the same events from any network chunks", () => {
  const r = random(3);
  for (let i = 0; i < 1000; i++) {
    const want = Array.from({ length: r(6) }, (_, n) => ({ event: `e${n}`, data: JSON.stringify(document(r)) }));
    const stream = want.map((e) => `${r(3) ? "" : ": waiting\n\n"}event: ${e.event}\ndata: ${e.data}\n\n`).join("");
    const parse = eventParser();
    const got = [];
    for (let at = 0; at < stream.length;) {
      const size = 1 + r(20);
      got.push(...parse(stream.slice(at, at + size)));
      at += size;
    }
    assert.deepEqual(got, want);
  }
});
