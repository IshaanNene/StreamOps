"use client";

import { QueryClient, QueryClientProvider, useQueryClient, type InfiniteData } from "@tanstack/react-query";
import { createContext, useContext, useEffect, useState, type ReactNode } from "react";
import { ApiError, type GeneratorRun, type GeneratorRunList, type Operation, type Overview } from "./api";

type Connection = "connecting" | "live" | "lost";
const ConnectionContext = createContext<Connection>("connecting");
export const useConnection = () => useContext(ConnectionContext);

export function Providers({ children }: { children: ReactNode }) {
  const [client] = useState(
    () =>
      new QueryClient({
        defaultOptions: {
          queries: {
            staleTime: 1000,
            // Retrying a 404 or a bad request only delays the message.
            retry: (n, e) => n < 1 && !(e instanceof ApiError && e.problem.status < 500),
          },
        },
      }),
  );
  return (
    <QueryClientProvider client={client}>
      <LiveUpdates>{children}</LiveUpdates>
    </QueryClientProvider>
  );
}

/** Writes server-sent events into the query cache, so pages just read queries. */
function LiveUpdates({ children }: { children: ReactNode }) {
  const client = useQueryClient();
  const [connection, setConnection] = useState<Connection>("connecting");

  useEffect(() => {
    let source: EventSource | undefined;
    let retry: ReturnType<typeof setTimeout> | undefined;
    let dropped = false;

    const connect = () => {
      source = new EventSource("/api/v1/events/stream");
      source.onopen = () => {
        setConnection("live");
        // Changes made while disconnected were missed, so load everything again.
        if (dropped) void client.invalidateQueries();
        dropped = false;
      };
      source.onerror = () => {
        // The browser gives up after an HTTP error, so reconnect ourselves.
        source?.close();
        dropped = true;
        setConnection("lost");
        retry = setTimeout(connect, 2000);
      };
      source.addEventListener("overview", (e) => {
        client.setQueryData<Overview>(["overview"], JSON.parse(e.data));
      });
      source.addEventListener("generator", (e) => {
        const run: GeneratorRun = JSON.parse(e.data);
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
      });
      source.addEventListener("operation", (e) => {
        const op: Operation = JSON.parse(e.data);
        client.setQueryData(["operation", op.id], op);
      });
    };
    connect();
    return () => {
      clearTimeout(retry);
      source?.close();
    };
  }, [client]);

  return <ConnectionContext value={connection}>{children}</ConnectionContext>;
}
