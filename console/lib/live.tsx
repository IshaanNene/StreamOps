"use client";

import { QueryClient, QueryClientProvider, useQueryClient } from "@tanstack/react-query";
import { createContext, useContext, useEffect, useState, type ReactNode } from "react";
import { ApiError } from "./api";
import { applyEvent, eventNames } from "./events";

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

/** Keeps the query cache up to date with server-sent events. */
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
      for (const name of eventNames) {
        source.addEventListener(name, (e) => applyEvent(client, name, JSON.parse(e.data)));
      }
    };
    connect();
    return () => {
      clearTimeout(retry);
      source?.close();
    };
  }, [client]);

  return <ConnectionContext value={connection}>{children}</ConnectionContext>;
}
