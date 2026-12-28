import { ApiError } from "./api.ts";

/**
 * Chooses the idempotency key for a change. Trying the same change again after
 * the network failed reuses the key, so it cannot happen twice.
 */
export class Attempt {
  #last: { key: string; input: string } | null = null;

  key(input: unknown): string {
    const text = JSON.stringify(input) ?? "";
    if (this.#last?.input !== text) this.#last = { key: crypto.randomUUID(), input: text };
    return this.#last.key;
  }

  /** After a clear answer, the next press is a new change. A lost answer or a server error is not clear. */
  settle(error?: unknown) {
    if (error === undefined || (error instanceof ApiError && error.problem.status < 500)) this.#last = null;
  }
}
