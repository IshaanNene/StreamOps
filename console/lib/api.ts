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

export const api = createClient<paths>({ baseUrl: "/api/v1" });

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
  });
}

export const isDone = (op: Operation | undefined) =>
  op !== undefined && ["succeeded", "failed", "cancelled"].includes(op.state);
