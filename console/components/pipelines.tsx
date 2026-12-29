import Link from "next/link";
import type { Pipeline } from "@/lib/api";
import { count, when } from "@/lib/format";
import { stateOf } from "@/lib/pipeline";
import { Status } from "./ui";

export function PipelineStatus({ pipeline: p }: { pipeline: Pipeline }) {
  const [tone, label] = stateOf(p);
  return <Status tone={tone}>{label}</Status>;
}

/** The three pages of one pipeline. */
export function PipelineTabs({ pipeline: p, current }: { pipeline: Pipeline; current: "" | "/failures" | "/replays" }) {
  const tabs = [["", "Overview"], ["/failures", p.open_failures > 0 ? `Failed events (${count(p.open_failures)})` : "Failed events"], ["/replays", "Replays"]] as const;
  return (
    <nav className="tabs" aria-label="Pipeline">
      {tabs.map(([path, label]) => <Link key={path} href={`/pipelines/${p.id}${path}`} aria-current={path === current ? "page" : undefined}>{label}</Link>)}
    </nav>
  );
}

export function PipelineTable({ items }: { items: Pipeline[] }) {
  return (
    <div className="scroll">
      <table>
        <thead><tr><th>Pipeline</th><th>State</th><th>Since</th><th>Version</th><th className="num">Failed events</th></tr></thead>
        <tbody>
          {items.map((p) => (
            <tr key={p.id}>
              <td><Link href={`/pipelines/${p.id}`}>{p.name}</Link></td>
              <td>
                <PipelineStatus pipeline={p} />
                {p.deployment?.error && !p.unknown_since && ["failing", "failed"].includes(p.deployment.state) && <div className="error-text">{p.deployment.error}</div>}
              </td>
              <td className="nowrap">{p.unknown_since ? when(p.unknown_since) : p.deployment ? when(p.deployment.state_at) : "–"}</td>
              <td className="nowrap">
                {p.deployment?.version ?? "–"}
                {p.latest_version !== p.deployment?.version && <span className="muted"> ({p.latest_version} is newer)</span>}
              </td>
              <td className="num">{p.open_failures > 0 ? <Link href={`/pipelines/${p.id}/failures`}>{count(p.open_failures)}</Link> : <span className="muted">None</span>}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
