import type { Metadata } from "next";
import { Manual, StageMark } from "@/components/chrome";
import { PortsScene } from "@/components/scenes";
import { groups } from "@/content/integrations";
import { repo } from "@/content/site";

export const metadata: Metadata = { title: "Integrations", description: "What StreamOps connects to, by protocol, and what is built, untested or planned." };

export default function Integrations() {
  const list = groups.map((g) => ({
    id: g.id, title: g.title,
    body: (
      <>
        <p>{g.text}</p>
        <p className="protocol">{g.protocol}</p>
        <ul className="tiles">
          {g.items.map((i) => <li key={i.name} className={i.stage}><h3>{i.name}</h3><p>{i.note}</p><StageMark stage={i.stage} /></li>)}
        </ul>
      </>
    ),
  }));
  return (
    <Manual title="Connect what you already run"
      lead="StreamOps connects through open protocols. That covers far more systems than we could write adapters for, and nothing here locks you in."
      art={<PortsScene />}
      sections={[
        {
          id: "status", title: "How to read this page",
          body: (
            <dl className="terms">
              <div><dt><StageMark stage="built" /></dt><dd>The code for it is in the repository.</dd></div>
              <div><dt><StageMark stage="untested" /></dt><dd>It speaks a protocol that is built, but we haven&apos;t run StreamOps against it. If you do, <a href={`${repo}/issues`}>tell us how it went</a>.</dd></div>
              <div><dt><StageMark stage="planned" /></dt><dd>It is designed but not written.</dd></div>
            </dl>
          ),
        },
        ...list,
        {
          id: "own", title: "Add your own",
          body: (
            <>
              <p>A planned connector is a small manifest: a name, a protocol, and its settings as JSON Schema. The console will draw the form from it, so a new connector needs no console change.</p>
              <p>Until then, every number the console shows comes from the same HTTP API. The <a href={`${repo}/blob/main/spec/openapi.yaml`}>OpenAPI file</a> describes it, and you can generate a client in most languages.</p>
              <pre>{"curl http://localhost:8080/api/v1/overview"}</pre>
            </>
          ),
        },
      ]} />
  );
}
