"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { useState, type ReactNode } from "react";
import { useConnection } from "@/lib/live";
import { Assistant } from "./assistant";
import { Notice, Status } from "./ui";

const links = [
  { href: "/", label: "Overview", match: /^\/$/ },
  { href: "/pipelines", label: "Pipelines", match: /^\/pipelines/ },
  { href: "/kafka", label: "Kafka topics", match: /^\/kafka(\/topics.*)?$/ },
  { href: "/kafka/groups", label: "Consumer groups", match: /^\/kafka\/groups/ },
  { href: "/generator", label: "Event generator", match: /^\/generator/ },
];

export function Shell({ children }: { children: ReactNode }) {
  const path = usePathname();
  const connection = useConnection();
  const [asking, setAsking] = useState(false);
  return (
    <div className={asking ? "shell asking" : "shell"}>
      <aside className="side">
        <Link href="/" className="brand">
          <svg width="22" height="22" viewBox="0 0 32 32" aria-hidden="true">
            <rect width="32" height="32" rx="7" fill="var(--series-1)" />
            <path d="M7 11h11m4 0h3M7 16h4m4 0h10M7 21h14" stroke="#fff" strokeWidth="2.6" strokeLinecap="round" />
          </svg>
          StreamOps
        </Link>
        <nav aria-label="Main">
          {links.map((l) => (
            <Link key={l.href} href={l.href} aria-current={l.match.test(path) ? "page" : undefined}>
              {l.label}
            </Link>
          ))}
        </nav>
        <button type="button" aria-expanded={asking} aria-controls="assistant" onClick={() => setAsking(!asking)}>
          Ask a question
        </button>
        <div className="live" role="status">
          {connection === "live" && <Status tone="good">Live</Status>}
          {connection === "connecting" && <Status tone="neutral">Connecting</Status>}
          {connection === "lost" && <Status tone="critical">Not connected</Status>}
        </div>
      </aside>
      <main className="main">
        {connection === "lost" && (
          <Notice tone="critical">
            Can&apos;t reach the control plane. This page shows the last data received and will update when the connection returns.
          </Notice>
        )}
        {children}
      </main>
      <Assistant open={asking} close={() => setAsking(false)} />
    </div>
  );
}
