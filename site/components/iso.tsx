import type { ReactNode } from "react";

// A small isometric kit. x runs down-right, y runs down-left and z runs up.
// Draw things from back to front, because SVG paints in document order.
type Point = [x: number, y: number, z?: number];
const C = Math.cos(Math.PI / 6);
export const at = ([x, y, z = 0]: Point): [number, number] => [(x - y) * C, (x + y) / 2 - z];
const path = (...points: Point[]) => points.map((p, i) => `${i ? "L" : "M"}${at(p).map((n) => n.toFixed(1)).join(" ")}`).join("");

export type Tone = "paper" | "cobalt" | "ghost" | "ink";

/** at is the centre of the footprint; size is [width along x, depth along y, height]. */
export function Box({ at: [cx, cy, z = 0], size: [w, d, h], tone = "paper", children }: {
  at: Point; size: [number, number, number]; tone?: Tone; children?: ReactNode;
}) {
  const [x0, x1, y0, y1, top] = [cx - w / 2, cx + w / 2, cy - d / 2, cy + d / 2, z + h];
  const [ox, oy] = at([x0, y0, top]);
  return (
    <g className={`box ${tone}`}>
      <path className="left" d={path([x0, y1, z], [x1, y1, z], [x1, y1, top], [x0, y1, top]) + "Z"} />
      <path className="right" d={path([x1, y0, z], [x1, y1, z], [x1, y1, top], [x1, y0, top]) + "Z"} />
      <path className="top" d={path([x0, y0, top], [x1, y0, top], [x1, y1, top], [x0, y1, top]) + "Z"} />
      {/* Children are drawn flat on the top face, with the origin at its back corner. */}
      {children && <g transform={`matrix(${C} .5 ${-C} .5 ${ox} ${oy})`}>{children}</g>}
    </g>
  );
}

export function Stack({ at: [x, y, z = 0], size: [w, d, h], count, gap = 7, tone, accent }: {
  at: Point; size: [number, number, number]; count: number; gap?: number; tone?: Tone; accent?: number;
}) {
  return Array.from({ length: count }, (_, i) => (
    <Box key={i} at={[x, y, z + i * (h + gap)]} size={[w, d, h]} tone={i === accent ? "cobalt" : tone} />
  ));
}

export function Flow({ points, tone = "live", still }: { points: Point[]; tone?: "live" | "ghost"; still?: boolean }) {
  const d = path(...points);
  return (
    <g className={`flow ${tone}`}>
      <path d={d} />
      {tone === "live" && !still && <path className="pulse" d={d} />}
    </g>
  );
}

export function Floor({ at: [cx, cy], size: [w, d], step = 40, className = "" }: { at: Point; size: [number, number]; step?: number; className?: string }) {
  const [x0, y0] = [cx - w / 2, cy - d / 2];
  let lines = "";
  for (let x = step; x < w; x += step) lines += path([x0 + x, y0], [x0 + x, y0 + d]);
  for (let y = step; y < d; y += step) lines += path([x0, y0 + y], [x0 + w, y0 + y]);
  return (
    <g className={`floor ${className}`}>
      <path className="ground" d={path([x0, y0], [x0 + w, y0], [x0 + w, y0 + d], [x0, y0 + d]) + "Z"} />
      <path className="grid" d={lines} />
    </g>
  );
}

/** Flat text near a point in the scene. dx and dy are screen offsets. */
export function Label({ at: p, dx = 0, dy = 0, title, note, anchor = "middle" }: {
  at: Point; dx?: number; dy?: number; title: string; note?: string; anchor?: "start" | "middle" | "end";
}) {
  const [x, y] = at(p);
  return (
    <text x={x + dx} y={y + dy} textAnchor={anchor}>
      <tspan className="name">{title}</tspan>
      {note && <tspan className="note" x={x + dx} dy="1.35em">{note}</tspan>}
    </text>
  );
}
