import createClient from "openapi-fetch";
import type { components, paths } from "./schema";

type Schemas = components["schemas"];
export type Overview = Schemas["Overview"];
export type ServiceHealth = Schemas["ServiceHealth"];
export type GeneratorRun = Schemas["GeneratorRun"];
export type GeneratorRunList = Schemas["GeneratorRunList"];
export type Message = Schemas["Message"];
export type Bytes = Schemas["Bytes"];
export type Operation = Schemas["Operation"];
export type Problem = Schemas["Problem"];
export type StartGeneratorRequest = Schemas["StartGeneratorRequest"];
export type AssistantStatus = Schemas["AssistantStatus"];
export type AssistantLookup = Schemas["AssistantLookup"];
export type ChatRequest = Schemas["ChatRequest"];
export type CreateTopicRequest = Schemas["CreateTopicRequest"];

export type Pipeline = Schemas["Pipeline"];
export type PipelineList = Schemas["PipelineList"];
export type PipelineDetail = Schemas["PipelineDetail"];
export type PipelineSpec = Schemas["PipelineSpec"];
export type PipelineNode = Schemas["PipelineNode"];
export type PipelineIssue = Schemas["PipelineIssue"];
export type PipelineJob = Schemas["PipelineJob"];
export type PipelineVersion = Schemas["PipelineVersion"];
export type CreatePipelineRequest = Schemas["CreatePipelineRequest"];
export type SaveVersionRequest = Schemas["SaveVersionRequest"];
export type DeployRequest = Schemas["DeployRequest"];
export type Deployment = Schemas["Deployment"];
export type NodePreview = Schemas["NodePreview"];
export type JobNode = Schemas["JobNode"];
export type SinkTable = Schemas["SinkTable"];

export type Failure = Schemas["Failure"];
export type FailureFilter = Schemas["FailureFilter"];
export type FailureGroup = Schemas["FailureGroup"];
export type FailureSelection = Schemas["FailureSelection"];
export type DiscardRequest = Schemas["DiscardRequest"];
export type Replay = Schemas["Replay"];
export type ReplayCounts = Schemas["ReplayCounts"];
export type ReplayItemState = Schemas["ReplayItemState"];

/** The control plane refuses changes that are not declared as JSON, even those without a body. */
export const api = createClient<paths>({ baseUrl: "/api/v1", headers: { "Content-Type": "application/json" } });

export class ApiError extends Error {
  readonly problem: Problem;
  constructor(problem: Problem) {
    super(problem.detail ? `${problem.title}. ${problem.detail}` : problem.title);
    this.problem = problem;
  }
}

/** Turns openapi-fetch's result into a value or a thrown ApiError. */
export async function unwrap<T>(call: Promise<{ data?: T; error?: unknown; response: Response }>): Promise<T> {
  const { data, error, response } = await call;
  if (response.ok && data !== undefined) return data;
  const p = error as Partial<Problem> | undefined;
  throw new ApiError({
    title: p?.title ?? `Request failed with status ${response.status}`,
    status: response.status,
    code: p?.code ?? "internal",
    detail: p?.detail,
    service: p?.service,
    field: p?.field,
    node_id: p?.node_id,
    issues: p?.issues,
  });
}

export const isDone = (op: Operation | undefined) =>
  op !== undefined && ["succeeded", "failed", "cancelled"].includes(op.state);
