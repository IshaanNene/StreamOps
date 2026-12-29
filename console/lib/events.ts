import type { InfiniteData, QueryClient } from "@tanstack/react-query";
import type { GeneratorRun, GeneratorRunList, Operation, Overview, Pipeline, PipelineDetail, PipelineList, Replay } from "./api.ts";

export const eventNames = ["overview", "generator", "pipeline", "operation", "failures", "replay"] as const;

/** Writes one server-sent event into the query cache, so pages just read queries. */
export function applyEvent(client: QueryClient, name: (typeof eventNames)[number], data: unknown) {
  if (name === "overview") client.setQueryData<Overview>(["overview"], data as Overview);
  if (name === "operation") {
    const op = data as Operation;
    client.setQueryData(["operation", op.id], op);
    // Saving a version changes nothing that runs, so no pipeline event tells of it.
    if (op.kind.startsWith("pipeline.")) {
      void client.invalidateQueries({ queryKey: ["pipelines"] });
      void client.invalidateQueries({ queryKey: ["pipeline", op.target_id] });
    }
  }
  if (name === "generator") {
    const run = data as GeneratorRun;
    let known = false;
    client.setQueryData<InfiniteData<GeneratorRunList>>(["generators"], (old) =>
      old && {
        ...old,
        pages: old.pages.map((page) => ({
          ...page,
          items: page.items.map((r) => (r.id === run.id ? ((known = true), run) : r)),
        })),
      },
    );
    if (!known) void client.invalidateQueries({ queryKey: ["generators"] });
    client.setQueryData<Overview>(["overview"], (old) =>
      old && { ...old, generators: old.generators.map((r) => (r.id === run.id ? run : r)) },
    );
  }
  if (name === "failures") {
    const { pipeline_id: id } = data as { pipeline_id: string };
    for (const key of ["failure-groups", "failures", "pipeline"]) void client.invalidateQueries({ queryKey: [key, id] });
    for (const key of ["failure", "pipelines"]) void client.invalidateQueries({ queryKey: [key] });
  }
  if (name === "replay") {
    const replay = data as Replay;
    client.setQueryData<Replay>(["replay", replay.id], replay);
    void client.invalidateQueries({ queryKey: ["replays", replay.pipeline_id] });
    void client.invalidateQueries({ queryKey: ["replay-items", replay.id] });
  }
  if (name === "pipeline") {
    const pipeline = data as Pipeline;
    let known = false;
    client.setQueryData<PipelineList>(["pipelines"], (old) =>
      old && { items: old.items.map((p) => (p.id === pipeline.id ? ((known = true), pipeline) : p)) },
    );
    if (!known) void client.invalidateQueries({ queryKey: ["pipelines"] });
    client.setQueryData<PipelineDetail>(["pipeline", pipeline.id], (old) => old && { ...old, pipeline });
    // The event has no history, so the versions and deployments are read again.
    void client.invalidateQueries({ queryKey: ["pipeline", pipeline.id] });
  }
}
