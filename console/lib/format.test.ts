import assert from "node:assert/strict";
import { test } from "node:test";
import { bytes, clock, count, dateTime, duration, rate, short, when } from "./format.ts";

// Half-hour and 45-minute offsets, both sides of the date line, and daylight saving time.
const zones: [zone: string, january: string, july: string][] = [
  ["UTC", "2026-01-01 00:30:05.007", "2026-07-01 00:30:05.007"],
  ["America/New_York", "2025-12-31 19:30:05.007", "2026-06-30 20:30:05.007"],
  ["Asia/Kolkata", "2026-01-01 06:00:05.007", "2026-07-01 06:00:05.007"],
  ["Asia/Kathmandu", "2026-01-01 06:15:05.007", "2026-07-01 06:15:05.007"],
  ["Pacific/Kiritimati", "2026-01-01 14:30:05.007", "2026-07-01 14:30:05.007"],
  ["Pacific/Pago_Pago", "2025-12-31 13:30:05.007", "2026-06-30 13:30:05.007"],
];

test("shows times in the viewer's zone", (t) => {
  const before = process.env.TZ;
  t.after(() => {
    if (before === undefined) delete process.env.TZ;
    else process.env.TZ = before;
  });
  for (const [zone, january, july] of zones) {
    process.env.TZ = zone;
    assert.equal(dateTime("2026-01-01T00:30:05.007Z", true), january, zone);
    assert.equal(dateTime("2026-07-01T00:30:05.007Z", true), july, zone);
    assert.equal(clock("2026-01-01T00:30:05.007Z"), january.slice(11, 19), zone);
  }
});

test("leaves the date out only for today", (t) => {
  t.mock.timers.enable({ apis: ["Date"], now: new Date(2026, 4, 10, 0, 0, 30) });
  assert.equal(when(new Date(2026, 4, 10, 0, 0, 1).toISOString()), "00:00:01");
  assert.equal(when(new Date(2026, 4, 9, 23, 59, 59).toISOString()), "2026-05-09 23:59:59");
});

// Rounding just below a unit must not print a full unit of the smaller one.
test("formats sizes and rates at the edges", () => {
  assert.deepEqual([0, 1023, 1024, 1024 ** 2 - 1, 1024 ** 2].map(bytes), ["0 B", "1023 B", "1.0 KB", "1.0 MB", "1.0 MB"]);
  assert.deepEqual([0, 0.01, 0.5, 9.99, 10, 1234.5].map(rate), ["0", "<0.1", "0.5", "10", "10", "1,235"]);
  assert.deepEqual([0, 0.9, 89.4, 89.7, 90, 5399, 5400].map(duration),
    ["under 1 s", "under 1 s", "89 s", "90 s", "2 min", "1.5 h", "1.5 h"]);
});

// The server and the browser must print the same number, whatever the system language.
test("groups digits the same way everywhere", () => {
  assert.equal(count(17_000_000), "17,000,000");
  assert.deepEqual([9_999, 10_000, 1_250_000, -20_000].map(short), ["9,999", "10K", "1.3M", "-20K"]);
});
