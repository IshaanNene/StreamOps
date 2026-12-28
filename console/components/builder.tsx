"use client";

import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { useEffect, useRef, useState, type ReactNode } from "react";
import { api, unwrap, type PipelineSpec } from "@/lib/api";
import { count } from "@/lib/format";
import { addable, connect, find, insert, issuesOf, kinds, remove, update } from "@/lib/pipeline";
import { Graph } from "./graph";
import { NodeSettings } from "./node-settings";
import { ErrorNotice, Notice } from "./ui";

function useSettled<T>(value: T, ms: number): T {
  const [settled, setSettled] = useState(value);
  useEffect(() => {
    const t = setTimeout(() => setSettled(value), ms);
    return () => clearTimeout(t);
  }, [value, ms]);
  return settled;
}

/** Asks before unsaved work is lost, by closing the page or by following a link. */
function useLeaveWarning(dirty: boolean) {
  useEffect(() => {
    if (!dirty) return;
    const unload = (e: BeforeUnloadEvent) => e.preventDefault();
    const click = (e: MouseEvent) => {
      const link = (e.target as Element).closest?.("a[href]");
      if (link && !link.getAttribute("target") && !e.metaKey && !e.ctrlKey && !confirm("Leave without saving this pipeline?")) {
        e.preventDefault();
        e.stopPropagation();
      }
    };
    window.addEventListener("beforeunload", unload);
    document.addEventListener("click", click, true);
    return () => {
      window.removeEventListener("beforeunload", unload);
      document.removeEventListener("click", click, true);
    };
  }, [dirty]);
}

/** Edits a pipeline. What surrounds it decides where the result is saved. */
export function Builder({ initial, dirty: other = false, saved, children }: {
  initial: PipelineSpec;
  dirty?: boolean;
  saved: boolean;
  children: (state: { spec: PipelineSpec; mistakes: number; dirty: boolean }) => ReactNode;
}) {
  const [spec, setSpec] = useState(initial);
  const [selected, setSelected] = useState<string | undefined>(initial.nodes[0]?.id);
  const [trying, setTrying] = useState(false);
  const dirty = spec !== initial || other;
  useLeaveWarning(dirty && !saved);

  const settled = useSettled(spec, 400);
  const check = useQuery({
    queryKey: ["validate", settled], placeholderData: keepPreviousData, gcTime: 60_000,
    queryFn: ({ signal }) => unwrap(api.POST("/pipelines/validate", { body: settled, signal })),
  });
  const issues = check.data?.items ?? [];
  const mistakes = issues.filter((i) => i.severity === "error").length;
  const current = settled === spec && !check.isPlaceholderData && check.data !== undefined;
  const preview = useQuery({
    queryKey: ["preview", settled], enabled: trying && current && mistakes === 0, placeholderData: keepPreviousData, gcTime: 60_000, staleTime: 10_000,
    queryFn: ({ signal }) => unwrap(api.POST("/pipelines/preview", { body: settled, signal })),
  });
  const results = trying && mistakes === 0 ? preview.data : undefined;
  const result = (id: string | undefined) => results?.nodes.find((n) => n.node_id === id);
  const node = find(spec, selected);
  const settings = useRef<HTMLElement>(null);
  const select = (id: string | undefined) => {
    setSelected(id);
    // On a narrow screen the settings are below the drawing, out of sight.
    if (id && settings.current && settings.current.getBoundingClientRect().top > window.innerHeight * 0.7) {
      settings.current.scrollIntoView({ block: "start" });
    }
  };
  const general = issuesOf(issues, undefined);

  return (
    <>
      {children({ spec, mistakes: current ? mistakes : Math.max(mistakes, settled === spec ? 0 : 1), dirty })}
      <ErrorNotice error={check.error} />
      {general.map((i, n) => <Notice key={n} tone={i.severity === "error" ? "critical" : "warning"}>{i.message}</Notice>)}
      <div className="split open builder">
        <section className="panel">
          <header>
            <div className="actions">
              <span className="muted">Add</span>
              {addable.map((kind) => (
                <button key={kind} type="button" title={kinds[kind].does} onClick={() => {
                  const r = insert(spec, kind, selected);
                  setSpec(r.spec);
                  setSelected(r.id);
                }}>{kinds[kind].label}</button>
              ))}
            </div>
            <button type="button" aria-pressed={trying} onClick={() => setTrying(!trying)}>{trying ? "Hide test results" : "Try with recent events"}</button>
          </header>
          <div>
            {trying && mistakes > 0 && <p className="asof">Fix the mistakes to see what recent events would do.</p>}
            {trying && preview.error && <div className="pad"><ErrorNotice error={preview.error} /></div>}
            {results && (
              <p className="asof">
                {results.events === 0 ? "The topic has no events yet." : `Read the newest ${count(results.events)} events. Nothing was written.`}
              </p>
            )}
            <Graph spec={spec} selected={selected} onSelect={select} issues={issues}
              onConnect={(from, to) => setSpec(connect(spec, from, to))}
              foot={(id) => {
                const r = result(id);
                return r && <>{count(r.passed)} of {count(r.received)} passed on{r.failed > 0 && <span className="error-text">, {count(r.failed)} failed</span>}</>;
              }} />
          </div>
          <div className="pad form">
            <label>
              <span>Parallel copies</span>
              <input type="number" min={1} max={128} value={spec.parallelism || ""} aria-invalid={issuesOf(issues, undefined, "parallelism").length > 0}
                onChange={(e) => setSpec({ ...spec, parallelism: Math.trunc(Number(e.target.value)) })} />
              <span className="hint">More than the topic&apos;s partitions adds nothing</span>
            </label>
            <label>
              <span>Checkpoint every (seconds)</span>
              <input type="number" min={1} max={600} value={spec.checkpointIntervalMs / 1000 || ""} aria-invalid={issuesOf(issues, undefined, "checkpointIntervalMs").length > 0}
                onChange={(e) => setSpec({ ...spec, checkpointIntervalMs: Math.round(Number(e.target.value) * 1000) })} />
              <span className="hint">After a failure, work since the last one is repeated</span>
            </label>
          </div>
        </section>
        <section className="panel detail" aria-label="Settings" ref={settings}>
          {node ? (
            <NodeSettings key={node.id} spec={spec} node={node} issues={issues} preview={result(node.id)} onSpec={setSpec}
              onChange={(c) => setSpec((s) => update(s, node.id, c))}
              onRename={(id) => {
                const next = update(spec, node.id, { id });
                setSpec(next);
                if (find(next, id)) setSelected(id);
              }}
              onRemove={() => {
                setSpec(remove(spec, node.id));
                setSelected(undefined);
              }} />
          ) : <p className="empty">Choose a step to change its settings.</p>}
        </section>
      </div>
    </>
  );
}
