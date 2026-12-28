"use client";

import { useQuery } from "@tanstack/react-query";
import Link from "next/link";
import { useParams, useRouter } from "next/navigation";
import { useEffect, useState } from "react";
import { Builder } from "@/components/builder";
import { ErrorNotice, Notice, PageHead } from "@/components/ui";
import { api, unwrap, type PipelineDetail, type SaveVersionRequest } from "@/lib/api";
import { useOperation } from "@/lib/mutate";

export default function EditPipelinePage() {
  const { id } = useParams<{ id: string }>();
  const { data, error } = useQuery({ queryKey: ["pipeline", id], queryFn: () => unwrap(api.GET("/pipelines/{id}", { params: { path: { id } } })) });
  return data ? <Editor detail={data} /> : <ErrorNotice error={error} />;
}

function Editor({ detail }: { detail: PipelineDetail }) {
  const router = useRouter();
  const { pipeline: p, versions } = detail;
  const [base] = useState(versions[0]!);
  const [note, setNote] = useState("");
  const save = useOperation((body: SaveVersionRequest, key) =>
    unwrap(api.POST("/pipelines/{id}/versions", { body, params: { path: { id: p.id }, header: { "Idempotency-Key": key } } })));
  useEffect(() => {
    if (save.succeeded) router.push(`/pipelines/${p.id}`);
  }, [save.succeeded, p.id, router]);
  return (
    <Builder initial={base.spec} dirty={note !== ""} saved={save.busy || save.succeeded}>
      {({ spec, mistakes }) => (
        <>
          <PageHead title={`Edit ${p.name}`} crumb={<Link href={`/pipelines/${p.id}`}>{p.name}</Link>} facts={`Based on version ${base.version}`} />
          {versions[0]!.version > base.version && !save.busy && !save.succeeded && (
            <Notice tone="warning">Version {versions[0]!.version} was saved after you opened this page. Saving keeps it, but your version won&apos;t include its changes.</Notice>
          )}
          <form className="panel pad" onSubmit={(e) => {
            e.preventDefault();
            save.start({ spec, ...(note.trim() && { note: note.trim() }) });
          }}>
            <div className="filters">
              <label className="grow"><span>What changed (optional)</span><input maxLength={500} value={note} onChange={(e) => setNote(e.target.value)} /></label>
              <button className="primary" disabled={spec === base.spec || mistakes > 0 || save.busy || save.succeeded}>{save.busy ? "Saving…" : `Save version ${versions[0]!.version + 1}`}</button>
            </div>
            <ErrorNotice error={save.error} />
          </form>
        </>
      )}
    </Builder>
  );
}
