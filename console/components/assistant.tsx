"use client";

import { useQuery } from "@tanstack/react-query";
import Link from "next/link";
import { useEffect, useRef, useState, type FormEvent } from "react";
import Markdown from "react-markdown";
import remarkGfm from "remark-gfm";
import { ApiError, api, unwrap, type AssistantLookup, type AssistantStatus, type ChatRequest, type Problem } from "@/lib/api";
import { eventParser } from "@/lib/sse";
import { ErrorNotice, Status } from "./ui";

type Turn = { question: string; lookups: AssistantLookup[]; answer: string; error?: string; done: boolean };

const suggestions = ["Is anything wrong right now?", "Which consumer group is furthest behind?", "What did the last generator run produce?"];

export function Assistant({ open, close }: { open: boolean; close: () => void }) {
  const status = useQuery({
    queryKey: ["assistant"],
    queryFn: () => unwrap(api.GET("/assistant")),
    enabled: open,
    refetchInterval: (q) => (q.state.data?.state === "ready" ? false : 5000),
  });
  const [turns, setTurns] = useState<Turn[]>([]);
  const [text, setText] = useState("");
  const [chosen, setChosen] = useState<string>();
  const running = useRef<AbortController | null>(null);
  const input = useRef<HTMLTextAreaElement>(null);
  const talk = useRef<HTMLDivElement>(null);
  const atEnd = useRef(true);

  const last = turns.at(-1);
  const busy = last !== undefined && !last.done;
  const ready = status.data?.state === "ready";
  const models = status.data?.models ?? [];
  const model = models.find((m) => m.name === chosen) ?? models[0];

  useEffect(() => {
    if (open && ready) input.current?.focus();
  }, [open, ready]);
  useEffect(() => {
    // Follow the answer, unless the reader has scrolled up.
    if (atEnd.current) talk.current?.scrollTo({ top: talk.current.scrollHeight });
  }, [turns]);
  useEffect(() => () => running.current?.abort(), []);

  async function ask(question: string) {
    question = question.trim();
    if (!question || busy || !model) return;
    const update = (change: (t: Turn) => Turn) => setTurns((all) => [...all.slice(0, -1), change(all.at(-1)!)]);
    const messages: ChatRequest["messages"] = turns
      .filter((t) => t.answer && !t.error)
      .flatMap((t) => [{ role: "user" as const, text: t.question }, { role: "assistant" as const, text: t.answer }])
      .slice(-38);
    messages.push({ role: "user", text: question });
    atEnd.current = true;
    setTurns([...turns, { question, lookups: [], answer: "", done: false }]);
    setText("");
    const controller = (running.current = new AbortController());
    try {
      const body: ChatRequest = { messages, model: model.name, page: location.pathname };
      const res = await fetch("/api/v1/assistant/chat", {
        method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body), signal: controller.signal,
      });
      if (!res.ok || !res.body) throw new ApiError(await res.json());
      const parse = eventParser();
      const reader = res.body.pipeThrough(new TextDecoderStream()).getReader();
      let finished = false;
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        for (const { event, data } of parse(value)) {
          const v = JSON.parse(data);
          if (event === "text") update((t) => ({ ...t, answer: t.answer + v.text }));
          if (event === "lookup") update((t) => ({ ...t, lookups: [...t.lookups, v] }));
          if (event === "error") throw new ApiError(v as Problem);
          if (event === "done") finished = true;
        }
      }
      if (!finished) throw new Error("The connection closed before the answer was complete.");
      update((t) => ({ ...t, done: true }));
    } catch (e) {
      const error = controller.signal.aborted ? "Stopped." : e instanceof Error ? e.message : String(e);
      update((t) => ({ ...t, done: true, error }));
    }
  }

  const submit = (e: FormEvent) => {
    e.preventDefault();
    void ask(text);
  };

  return (
    <aside id="assistant" className="assistant" aria-label="Assistant" hidden={!open} onKeyDown={(e) => e.key === "Escape" && close()}>
      <header>
        <h2>Assistant</h2>
        {turns.length > 0 && <button type="button" className="plain" onClick={() => { running.current?.abort(); setTurns([]); }}>New chat</button>}
        <button type="button" className="plain" onClick={close}>Close</button>
      </header>
      <div className="talk" ref={talk} onScroll={(e) => {
        const t = e.currentTarget;
        atEnd.current = t.scrollHeight - t.scrollTop - t.clientHeight < 40;
      }}>
        {turns.length === 0 && ready && (
          <>
            <p>Ask about this installation. The assistant can look at health, topics and consumer groups, but it can&apos;t change anything.</p>
            <div className="suggest">
              {suggestions.map((s) => <button key={s} type="button" onClick={() => void ask(s)}>{s}</button>)}
            </div>
          </>
        )}
        {status.data && !ready && <Setup status={status.data} />}
        <ErrorNotice error={status.error} />
        {turns.map((t, i) => <TurnView key={i} turn={t} />)}
      </div>
      {ready && model && (
        <form className="compose" onSubmit={submit}>
          <label>
            <span className="sr">Question</span>
            <textarea ref={input} value={text} placeholder="Ask a question" onChange={(e) => setText(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) submit(e);
              }} />
          </label>
          <div className="actions">
            {models.length > 1 ? (
              <select aria-label="Model" value={model.name} disabled={busy} onChange={(e) => setChosen(e.target.value)}>
                {models.map((m) => <option key={m.name}>{m.name}</option>)}
              </select>
            ) : <span className="hint">{model.name}</span>}
            {busy
              ? <button type="button" onClick={() => running.current?.abort()}>Stop</button>
              : <button type="submit" className="primary" disabled={!text.trim()}>Ask</button>}
          </div>
          <p className="hint">{privacy(status.data!, model)}</p>
        </form>
      )}
    </aside>
  );
}

function privacy(s: AssistantStatus, m: AssistantStatus["models"][number]): string {
  if (m.local) return `Runs on your own network.${m.shares_messages ? "" : " It can't read message contents."}`;
  const where = s.provider === "ollama" ? "Ollama's cloud" : s.server;
  return `Questions and what it looks up go to ${where}. ${m.shares_messages ? "That includes message contents." : "Message contents are not shared."}`;
}

function TurnView({ turn: t }: { turn: Turn }) {
  return (
    <>
      <p className="question">{t.question}</p>
      <div className="answer" aria-busy={!t.done}>
        {t.lookups.length > 0 && (
          <ul className="lookups">
            {t.lookups.map((l, i) => (
              <li key={i}>
                {l.href && !l.error ? <Link href={l.href}>{l.label}</Link> : l.label}
                {l.error && <span className="error-text">: {l.error}</span>}
              </li>
            ))}
          </ul>
        )}
        {t.answer && (
          <div className="prose">
            {/* Links and images are dropped: a Kafka message could use one to send data out. */}
            <Markdown remarkPlugins={[remarkGfm]} disallowedElements={["a", "img"]} unwrapDisallowed
              components={{ table: ({ children }) => <div className="scroll"><table>{children}</table></div> }}>
              {t.answer}
            </Markdown>
          </div>
        )}
        {!t.done && <Status tone="neutral">{t.answer ? "Writing" : "Working"}</Status>}
        {t.error && <p className="error-text" role="alert">{t.error}</p>}
      </div>
    </>
  );
}

function Setup({ status }: { status: AssistantStatus }) {
  return (
    <>
      <p>{status.detail}</p>
      {status.state !== "off" && <p className="muted">This panel checks again every few seconds.</p>}
      <div className="prose">
        <p>To use a hosted model or another server, add these to <code>.env</code> and run <code>docker compose up -d</code>:</p>
        <pre>{"STREAMOPS_LLM_PROVIDER=anthropic\nSTREAMOPS_LLM_API_KEY=your-key"}</pre>
        <p className="muted">Use <code>openai</code> with <code>STREAMOPS_LLM_BASE_URL</code> and <code>STREAMOPS_LLM_MODEL</code> for any server with an OpenAI-style API. <code>.env.example</code> lists every setting.</p>
      </div>
    </>
  );
}
