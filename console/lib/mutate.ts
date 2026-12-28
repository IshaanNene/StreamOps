"use client";

import { useMutation, useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { ApiError, api, isDone, unwrap, type Operation } from "./api";
import { Attempt } from "./attempt";

/**
 * Sends a change and follows its operation. If the network fails, pressing the
 * button again reuses the idempotency key, so the change cannot happen twice.
 */
export function useOperation<T>(send: (input: T, key: string) => Promise<Operation>) {
  const [attempt] = useState(() => new Attempt());
  const start = useMutation({
    mutationFn: (input: T) => send(input, attempt.key(input)),
    onSuccess: () => attempt.settle(),
    onError: (e) => attempt.settle(e),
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
