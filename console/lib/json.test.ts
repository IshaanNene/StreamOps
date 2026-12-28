import assert from "node:assert/strict";
import { test } from "node:test";
import { indentJson, looksBroken } from "./json.ts";
import { duration, rate, short } from "./format.ts";

test("keeps every value exactly as sent", () => {
  assert.equal(indentJson('{"n":12345678901234567890,"f":1.10,"e":1e3}'),
    '{\n  "n": 12345678901234567890,\n  "f": 1.10,\n  "e": 1e3\n}');
});

test("leaves punctuation inside strings alone", () => {
  assert.equal(indentJson('{"a":"x, y: {z} \\" [q]","b":"\\\\"}'), '{\n  "a": "x, y: {z} \\" [q]",\n  "b": "\\\\"\n}');
});

test("nests, and keeps empty containers on one line", () => {
  assert.equal(indentJson(' { "a" : [ 1 , { } ] , "b" : [ ] } '), '{\n  "a": [\n    1,\n    {}\n  ],\n  "b": []\n}');
});

test("matches JSON.stringify for ordinary documents", () => {
  const doc = { id: "ord-1", items: [{ q: 1, t: [true, null] }, { q: 2 }], nested: { deep: { x: "y" } } };
  assert.equal(indentJson(JSON.stringify(doc)), JSON.stringify(doc, null, 2));
});

test("recognises broken JSON but not plain text", () => {
  assert.equal(looksBroken('{"order_id":"ord-1","amo'), true);
  assert.equal(looksBroken('{"a":1}'), false);
  assert.equal(looksBroken("hello"), false);
});

test("formats numbers", () => {
  assert.equal(short(9999), "9,999");
  assert.equal(short(12_345), "12.3K");
  assert.equal(rate(0), "0");
  assert.equal(rate(2.5), "2.5");
  assert.equal(duration(20), "20 s");
  assert.equal(duration(600), "10 min");
});
