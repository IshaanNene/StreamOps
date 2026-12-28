"use client";

import type { ReactNode } from "react";
import type { GeneratorRun, ServiceHealth } from "@/lib/api";

export type Tone = "good" | "warning" | "critical" | "active" | "neutral";

const colour: Record<Tone, string> = {
  good: "var(--good)",
  warning: "var(--warning)",
  critical: "var(--critical)",
  active: "var(--series-1)",
  neutral: "var(--ink-2)",
};

/** Each tone has its own shape, so status never depends on colour. */
export function Mark({ tone }: { tone: Tone }) {
  const c = colour[tone];
  return (
    <svg width="12" height="12" viewBox="0 0 12 12" aria-hidden="true">
      {tone === "good" && <circle cx="6" cy="6" r="5" fill={c} />}
      {tone === "warning" && <path d="M6 .8 11.6 11H.4Z" fill={c} />}
      {tone === "critical" && <path d="M3.6.5h4.8l3.1 3.1v4.8l-3.1 3.1H3.6L.5 8.4V3.6Z" fill={c} />}
      {tone === "active" && <path d="M2.5 1 10.5 6l-8 5Z" fill={c} />}
      {tone === "neutral" && <circle cx="6" cy="6" r="4.2" fill="none" stroke={c} strokeWidth="1.6" />}
    </svg>
  );
}

export function Status({ tone, children }: { tone: Tone; children: ReactNode }) {
  return (
    <span className="status">
      <Mark tone={tone} />
      {children}
    </span>
  );
}

export function ServiceStatus({ status }: { status: ServiceHealth["status"] }) {
  if (status === "up") return <Status tone="good">Up</Status>;
  if (status === "down") return <Status tone="critical">Down</Status>;
  return <Status tone="neutral">Checking</Status>;
}

const runTone: Record<GeneratorRun["state"], [Tone, string]> = {
  starting: ["neutral", "Starting"],
  running: ["active", "Running"],
  completed: ["good", "Completed"],
  stopped: ["neutral", "Stopped"],
  failed: ["critical", "Failed"],
};

export function RunStatus({ state }: { state: GeneratorRun["state"] }) {
  const [tone, text] = runTone[state];
  return <Status tone={tone}>{text}</Status>;
}

export function Notice({ tone, children }: { tone: "critical" | "warning"; children: ReactNode }) {
  return (
    <div className={`notice ${tone}`} role={tone === "critical" ? "alert" : "status"}>
      <Mark tone={tone} />
      <div>{children}</div>
    </div>
  );
}

export function ErrorNotice({ error }: { error: Error | null }) {
  return error && <Notice tone="critical">{error.message}</Notice>;
}

export function Empty({ title, children }: { title: string; children?: ReactNode }) {
  return (
    <div className="empty">
      <strong>{title}</strong>
      {children}
    </div>
  );
}

export function PageHead({ title, crumb, facts, children }: { title: string; crumb?: ReactNode; facts?: ReactNode; children?: ReactNode }) {
  return (
    <div className="head">
      <title>{`${title} | StreamOps`}</title>
      <div>
        {crumb && <div className="crumb">{crumb}</div>}
        <h1>{title}</h1>
        {facts && <div className="facts">{facts}</div>}
      </div>
      {children}
    </div>
  );
}

export function RunProgress({ run }: { run: GeneratorRun }) {
  const percent = Math.min(100, (100 * run.produced) / run.config.count);
  return (
    <div className="bar" role="progressbar" aria-label="Events produced" aria-valuenow={Math.floor(percent)} aria-valuemin={0} aria-valuemax={100}>
      <i style={{ width: `${percent}%` }} />
    </div>
  );
}
