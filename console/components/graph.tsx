"use client";

import "@xyflow/react/dist/base.css";
import { Handle, MarkerType, Position, ReactFlow, type Edge, type Node, type NodeProps } from "@xyflow/react";
import { useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import type { PipelineIssue, PipelineSpec } from "@/lib/api";
import { canConnect, cell, isSink, issuesOf, kinds, layout, summary } from "@/lib/pipeline";
import { Mark } from "./ui";

type Data = {
  label: string; id: string; text: string; foot: ReactNode; problem?: PipelineIssue["severity"];
  selected: boolean; vertical: boolean; first: boolean; last: boolean; editable: boolean; select: (id: string) => void;
};

function Step({ data: d }: NodeProps<Node<Data>>) {
  return (
    <>
      {!d.first && <Handle type="target" position={d.vertical ? Position.Top : Position.Left} isConnectable={d.editable} />}
      <button type="button" className={`step ${d.problem ?? ""}`} aria-pressed={d.selected} onClick={() => d.select(d.id)}>
        <span className="step-kind">
          {d.label}
          {d.problem && <><Mark tone={d.problem === "error" ? "critical" : "warning"} /><span className="sr">{d.problem === "error" ? "Has a mistake" : "Has a warning"}</span></>}
        </span>
        <strong>{d.id}</strong>
        <span className="step-text">{d.foot ?? d.text}</span>
      </button>
      {!d.last && <Handle type="source" position={d.vertical ? Position.Bottom : Position.Right} isConnectable={d.editable} />}
    </>
  );
}
const nodeTypes = { step: Step };
const margin = 24;

/**
 * Draws a pipeline from left to right, or from top to bottom where that would
 * make it too small to read. The page scrolls, never the drawing itself.
 */
export function Graph({ spec, selected, onSelect, onConnect, issues = [], foot }: {
  spec: PipelineSpec;
  selected?: string;
  onSelect: (id: string | undefined) => void;
  onConnect?: (from: string, to: string) => void;
  issues?: PipelineIssue[];
  foot?: (id: string) => ReactNode;
}) {
  const box = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  useEffect(() => {
    const watch = new ResizeObserver(([e]) => setWidth(Math.floor(e!.contentRect.width)));
    watch.observe(box.current!);
    return () => watch.disconnect();
  }, []);

  const view = useMemo(() => {
    const measure = (vertical: boolean) => {
      const at = layout(spec, vertical);
      const xs = [...at.values()].map((p) => p.x);
      const ys = [...at.values()].map((p) => p.y);
      const left = Math.min(...xs), top = Math.min(...ys);
      return { at, left, top, w: Math.max(...xs) - left + cell.width, h: Math.max(...ys) - top + cell.height, vertical };
    };
    let v = measure(false);
    if (v.w * 0.72 > width - 2 * margin) v = measure(true);
    const zoom = Math.max(0.72, Math.min(1, (width - 2 * margin) / v.w));
    const wide = Math.max(width, v.w * zoom + 2 * margin);
    return { ...v, zoom, wide, high: v.h * zoom + 2 * margin, x: (wide - v.w * zoom) / 2 - v.left * zoom, y: margin - v.top * zoom };
  }, [spec, width]);

  const nodes = spec.nodes.map((n): Node<Data> => {
    const mine = issuesOf(issues, n.id);
    return {
      id: n.id, type: "step", position: view.at.get(n.id)!, width: cell.width, height: cell.height, measured: cell,
      data: {
        id: n.id, label: kinds[n.kind].label, text: summary(n), foot: foot?.(n.id), selected: n.id === selected, vertical: view.vertical,
        problem: mine.some((i) => i.severity === "error") ? "error" : mine[0]?.severity,
        first: n.kind === "source.kafka", last: isSink(n.kind), editable: onConnect !== undefined, select: onSelect,
      },
    };
  });
  const edges = spec.edges.map(([from, to]): Edge => ({
    id: `${from}>${to}`, source: from!, target: to!, focusable: false, type: "smoothstep",
    markerEnd: { type: MarkerType.ArrowClosed, color: "var(--line-strong)", width: 18, height: 18 },
  }));
  return (
    <div className="graph" ref={box}>
      {width > 0 && spec.nodes.length > 0 && (
        <div style={{ width: view.wide, height: view.high }}>
          <ReactFlow
            key={String(view.vertical)}
            nodes={nodes} edges={edges} nodeTypes={nodeTypes} viewport={{ x: view.x, y: view.y, zoom: view.zoom }}
            nodesDraggable={false} nodesFocusable={false} edgesFocusable={false} elementsSelectable={false} disableKeyboardA11y nodesConnectable={onConnect !== undefined}
            panOnDrag={false} zoomOnScroll={false} zoomOnPinch={false} zoomOnDoubleClick={false} preventScrolling={false} deleteKeyCode={null}
            isValidConnection={(c) => canConnect(spec, c.source, c.target)}
            onConnect={(c) => onConnect?.(c.source, c.target)}
            onPaneClick={() => onSelect(undefined)}
          />
        </div>
      )}
    </div>
  );
}
