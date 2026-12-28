"use client";

import { useMutation, useQuery } from "@tanstack/react-query";
import { useRef } from "react";
import { ApiError, api, isDone, unwrap, type Operation } from "./api";

/**
 * Sends a change and follows its operation. If the network fails, pressing the
 * button again reuses the idempotency key, so the change cannot happen twice.
 */
export function useOperation<T>(send: (input: T, key: string) => Promise<Operation>) {
  const attempt = useRef<{ key: string; input: string } | null>(null);
  const start = useMutation({
    mutationFn: (input: T) => {
      const text = JSON.stringify(input);
      if (attempt.current?.input !== text) attempt.current = { key: crypto.randomUUID(), input: text };
      return send(input, attempt.current.key);
    },
    onSuccess: () => (attempt.current = null),
    onError: (e) => {
      if (e instanceof ApiError && e.problem.status < 500) attempt.current = null;
    },
  });
  const id = start.data?.id;
  const followed = useQuery({
    queryKey: ["operation", id],
    enabled: id !== undefined,
    queryFn: () => unwrap(api.GET("/operations/{id}", { params: { path: { id: id! } } })),
    // Events normally deliver the result; polling covers a dropped stream.
    refetchInterval: (q) => (isDone(q.state.data) ? false : 1000),
  });
  const operation = followed.data ?? start.data;
  return {
    start: start.mutate,
    reset: start.reset,
    operation,
    busy: start.isPending || (operation !== undefined && !isDone(operation)),
    succeeded: operation?.state === "succeeded",
    error: start.error ?? (operation?.state === "failed" && operation.error ? new ApiError(operation.error) : null),
  };
}
