import type { Tone } from "../components/ui";
import type { PipelineSpec, Replay, ReplayCounts, ReplayItemState } from "./api";

/** In the order an event passes through them, with the outcomes that need no action first. */
export const outcomes: Record<ReplayItemState, { tone: Tone; label: string; means: string }> = {
  queued: { tone: "neutral", label: "Waiting", means: "Not sent yet." },
  produced: { tone: "active", label: "Sent", means: "Sent, and waiting for the next checkpoint to prove what became of it." },
  applied: { tone: "good", label: "Applied", means: "Found in every sink it should reach." },
  superseded: { tone: "good", label: "Already up to date", means: "The table already had this event or a newer one, so nothing changed." },
  filtered: { tone: "good", label: "Filtered out", means: "A filter dropped it, as the check said." },
  failed_later: { tone: "warning", label: "Failed at a later step", means: "The step it failed at is fixed. A later one failed, which is listed as a new failure." },
  failed_again: { tone: "critical", label: "Failed again", means: "Still open, with the new error." },
  unconfirmed: { tone: "critical", label: "Unconfirmed", means: "No proof that it arrived. It is still open and safe to send again." },
  cancelled: { tone: "neutral", label: "Not sent", means: "Still open." },
};
export const states = Object.keys(outcomes) as ReplayItemState[];

export const total = (c: ReplayCounts) => states.reduce((n, s) => n + c[s], 0);
export const settled = (c: ReplayCounts) => total(c) - c.queued - c.produced;
export const fixed = (c: ReplayCounts) => c.applied + c.superseded + c.filtered + c.failed_later;

export function replayState(r: Replay): [Tone, string] {
  if (r.state === "draft") return ["neutral", "Not started"];
  if (r.state === "producing") return r.waiting_for ? ["warning", "Waiting"] : ["active", "Sending"];
  if (r.state === "verifying") return r.waiting_for ? ["warning", "Waiting"] : ["active", r.cancelled_at ? "Stopping" : "Checking outcomes"];
  if (r.state === "cancelled") return ["neutral", "Cancelled"];
  if (r.state === "failed") return ["critical", "Failed"];
  return r.counts.failed_again + r.counts.unconfirmed + r.counts.failed_later > 0 ? ["warning", "Finished"] : ["good", "Finished"];
}

/** Sending a fixed event again changes no table, but a topic gets another copy. */
export const copiesTo = (s: PipelineSpec) => s.nodes.filter((n) => n.kind === "sink.kafka").map((n) => String(n.config.topic));
