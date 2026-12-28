import Link from "next/link";
import type { Pipeline } from "@/lib/api";
import { when } from "@/lib/format";
import { stateOf } from "@/lib/pipeline";
import { Status } from "./ui";

export function PipelineStatus({ pipeline: p }: { pipeline: Pipeline }) {
  const [tone, label] = stateOf(p);
  return <Status tone={tone}>{label}</Status>;
}

export function PipelineTable({ items }: { items: Pipeline[] }) {
  return (
    <div className="scroll">
      <table>
        <thead><tr><th>Pipeline</th><th>State</th><th>Since</th><th>Version</th></tr></thead>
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
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
