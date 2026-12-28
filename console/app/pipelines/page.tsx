"use client";

import { useQuery } from "@tanstack/react-query";
import Link from "next/link";
import { PipelineTable } from "@/components/pipelines";
import { Empty, ErrorNotice, PageHead } from "@/components/ui";
import { api, unwrap } from "@/lib/api";

export default function PipelinesPage() {
  const pipelines = useQuery({ queryKey: ["pipelines"], queryFn: () => unwrap(api.GET("/pipelines")) });
  const items = pipelines.data?.items;
  return (
    <>
      <PageHead title="Pipelines" facts="Read events from Kafka, check and change them, and write them to PostgreSQL or another topic.">
        <Link href="/pipelines/new" className="button primary">New pipeline</Link>
      </PageHead>
      <ErrorNotice error={pipelines.error} />
      {items && (
        <section className="panel">
          {items.length === 0
            ? <Empty title="No pipelines yet">A new pipeline starts with an example that stores the event generator&apos;s orders. <Link href="/pipelines/new">Create a pipeline</Link></Empty>
            : <PipelineTable items={items} />}
        </section>
      )}
    </>
  );
}
