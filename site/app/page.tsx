import Link from "next/link";
import { StageMark } from "@/components/chrome";
import { PortsScene, SystemScene } from "@/components/scenes";
import { repo, type Stage } from "@/content/site";

const loop: { title: string; text: string; stage: Stage }[] = [
  { title: "Generate", text: "Send orders at a rate you choose, with a share of them broken on purpose. A seed repeats the same run.", stage: "built" },
  { title: "Inspect", text: "Search a topic and open one event: key, headers, exact bytes, and why it doesn't parse.", stage: "built" },
  { title: "Process", text: "Draw a pipeline as a graph, try it on recent events, and run it on Flink.", stage: "built" },
  { title: "Diagnose", text: "Failures are grouped by cause. Open one to see its error, exact bytes and earlier attempts.", stage: "built" },
  { title: "Replay", text: "Try the fix on the real failed events, then send only those again.", stage: "built" },
  { title: "Prove", text: "Every replayed event ends with a recorded outcome, read back from the destination.", stage: "built" },
];

export default function Home() {
  return (
    <main>
      <section className="frame hero">
        <div className="words">
          <h1>Find the event that broke your pipeline</h1>
          <p className="lead">
            StreamOps is an open source console for Kafka. Draw a pipeline and run it on Flink, open the bad event, fix the
            pipeline and replay what failed, see who is falling behind, and ask questions with a model you choose.
          </p>
          <div className="buttons">
            <Link href="#run" className="button primary">Run it locally</Link>
            <a href={repo} className="button">View the source</a>
          </div>
        </div>
        <figure className="art wide"><SystemScene /></figure>
      </section>

      <section className="frame shots">
        <div className="words">
          <h2>Open the exact event, down to its bytes</h2>
          <p>
            Here the console has searched the newest 10,000 messages and opened one that was cut off halfway. It shows the
            parser&apos;s error next to the bytes Kafka holds. Values are never reformatted or rounded.
          </p>
        </div>
        <figure className="screen">
          <img src="/message.png" width={2560} height={1600} alt="The console's topic page. A list of matching messages is on the left, and one message with invalid JSON is open on the right." />
        </figure>
      </section>

      <section className="frame pair">
        <div className="words">
          <h2>An outage looks like an outage</h2>
          <p>
            When Kafka stops, the chart shows a gap instead of a false zero. The last good numbers stay on screen with the
            time they were read, and a running generator waits and then carries on.
          </p>
          <p>
            In our test, stopping Kafka in the middle of a 6,000-event run and starting it again lost nothing and duplicated
            nothing.
          </p>
        </div>
        <figure className="screen">
          <img src="/outage.png" width={2560} height={1600} loading="lazy" alt="The console's overview page during a Kafka outage. A banner says when Kafka went down, and the chart stops at that moment." />
        </figure>
      </section>

      <section className="frame">
        <div className="words">
          <h2>From a bad event to a proven fix</h2>
          <p>Every step works today. Traces, logs and incidents come next, and are designed in the <a href={`${repo}/blob/main/docs/SPEC.md`}>specification</a>.</p>
        </div>
        <ol className="loop">
          {loop.map((s) => (
            <li key={s.title} className={s.stage}><h3>{s.title}</h3><p>{s.text}</p><StageMark stage={s.stage} /></li>
          ))}
        </ol>
      </section>

      <section className="frame pair flip">
        <div className="words">
          <h2>Ask it, with your own model</h2>
          <p>
            The assistant looks things up before it answers, and links each lookup to the page with the same data. It can
            only read, so a hostile message in a topic can&apos;t make it change anything.
          </p>
          <p>
            A local model can read your messages. A hosted model gets topic names and numbers, but no message contents unless
            you allow it.
          </p>
        </div>
        <div className="snippets">
          <h3>Ollama on your machine</h3>
          <pre>{"# Nothing to set. StreamOps finds it."}</pre>
          <h3>Claude</h3>
          <pre>{"STREAMOPS_LLM_PROVIDER=anthropic\nSTREAMOPS_LLM_API_KEY=your-key"}</pre>
          <h3>Any server with an OpenAI-style API</h3>
          <pre>{"STREAMOPS_LLM_PROVIDER=openai\nSTREAMOPS_LLM_BASE_URL=http://gpu-box:8000/v1\nSTREAMOPS_LLM_MODEL=your-model"}</pre>
        </div>
      </section>

      <section className="frame pair">
        <div className="words">
          <h2>A few open protocols, many systems</h2>
          <p>
            StreamOps speaks protocols your tools already know, instead of keeping a private adapter for each one. Kafka,
            Prometheus and model APIs work today. Kafka Connect, S3 and OpenTelemetry are planned.
          </p>
          <Link href="/integrations/" className="more">See every integration and its status</Link>
        </div>
        <figure className="art"><PortsScene /></figure>
      </section>

      <section className="frame run" id="run">
        <div className="words">
          <h2>Run it locally</h2>
          <p>You need Docker and about 5 GB of memory for it. The first start builds the images, so it takes a few minutes.</p>
        </div>
        <pre>{`git clone ${repo}.git\ncd StreamOps\ndocker compose up -d\n\n# then open http://localhost:3000`}</pre>
      </section>
    </main>
  );
}
