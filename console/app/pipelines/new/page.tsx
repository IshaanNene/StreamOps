"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import { useEffect, useState } from "react";
import { Builder } from "@/components/builder";
import { ErrorNotice, PageHead } from "@/components/ui";
import { api, unwrap, type CreatePipelineRequest } from "@/lib/api";
import { useOperation } from "@/lib/mutate";
import { slugify, starter } from "@/lib/pipeline";

export default function NewPipelinePage() {
  const router = useRouter();
  const [name, setName] = useState("");
  const [slug, setSlug] = useState<string>();
  const create = useOperation((body: CreatePipelineRequest, key) =>
    unwrap(api.POST("/pipelines", { body, params: { header: { "Idempotency-Key": key } } })));
  const id = create.operation?.target_id;
  useEffect(() => {
    if (create.succeeded && id) router.push(`/pipelines/${id}`);
  }, [create.succeeded, id, router]);
  const chosen = slug ?? slugify(name);
  return (
    <Builder initial={starter} dirty={name !== ""} saved={create.busy || create.succeeded}>
      {({ spec, mistakes }) => (
        <>
          <PageHead title="New pipeline" crumb={<Link href="/pipelines">Pipelines</Link>} facts="This example stores the event generator's orders. Change any step, or add more." />
          <form className="panel pad" onSubmit={(e) => {
            e.preventDefault();
            create.start({ name: name.trim(), slug: chosen, spec });
          }}>
            <div className="filters">
              <label className="grow"><span>Name</span><input required maxLength={100} value={name} placeholder="Order pricing" onChange={(e) => setName(e.target.value)} /></label>
              <label className="grow">
                <span>Identifier</span>
                <input required pattern="[a-z][a-z0-9\-]{1,38}[a-z0-9]" title="3 to 40 lowercase letters, digits or hyphens, starting with a letter" value={chosen} spellCheck={false}
                  onChange={(e) => setSlug(e.target.value)} />
              </label>
              <button className="primary" disabled={mistakes > 0 || create.busy || create.succeeded}>{create.busy ? "Saving…" : "Save pipeline"}</button>
            </div>
            <p className="hint" style={{ marginTop: 6 }}>
              The identifier names its topic for failed events, <code>{chosen || "…"}.dlq</code>, and can&apos;t change later. Saving doesn&apos;t start the pipeline.
            </p>
            <ErrorNotice error={create.error} />
          </form>
        </>
      )}
    </Builder>
  );
}
