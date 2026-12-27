import type { Metadata } from "next";
import { Manual, StageMark } from "@/components/chrome";
import { ByocScene } from "@/components/scenes";
import { repo } from "@/content/site";

export const metadata: Metadata = { title: "Bring your own cloud", description: "The planned bring-your-own-cloud design: events stay in your account, and only metadata leaves it." };

export default function Byoc() {
  return (
    <Manual title="Your cloud, your events"
      lead={<>Bring your own cloud (BYOC) means we run the console and you keep the data. This is a design, not a product yet. Today you run all of StreamOps yourself. <StageMark stage="planned" /></>}
      art={<ByocScene />} wide
      sections={[
        {
          id: "boundary", title: "What crosses the boundary",
          body: (
            <div className="scroll">
              <table>
                <thead><tr><th>Stays in your account</th><th>Goes to the hosted control plane</th></tr></thead>
                <tbody>
                  <tr><td>Message keys, headers and values</td><td>Service health, throughput and lag</td></tr>
                  <tr><td>Failed events and replay data</td><td>Topic, group and pipeline names</td></tr>
                  <tr><td>Credentials for Kafka, databases and storage</td><td>Pipeline graphs, without secrets</td></tr>
                  <tr><td>Logs and traces</td><td>Incident titles and states</td></tr>
                </tbody>
              </table>
            </div>
          ),
        },
        {
          id: "connection", title: "One outbound connection",
          body: (
            <>
              <p>An agent in your network opens a single TLS connection to the control plane. You open no inbound ports, peer no networks, and give us no role in your account.</p>
              <p>The control plane sends the state you asked for. The agent checks it against a policy you wrote, applies it, and reports what happened.</p>
            </>
          ),
        },
        {
          id: "payloads", title: "Looking at an event",
          body: <p>When you open a message, your browser fetches it from the agent inside your network. The contents never pass through our side.</p>,
        },
        {
          id: "failure", title: "If our side goes down",
          body: <p>Your pipelines keep running, because nothing in the data path depends on us. Changes wait until the connection returns.</p>,
        },
        {
          id: "open", title: "What isn't settled",
          body: (
            <ul>
              <li>Topic names can be sensitive. You may want them hashed before they leave.</li>
              <li>Your browser needs a private address and certificate to reach the agent.</li>
              <li>The agent needs signed releases and an identity that can be rotated.</li>
            </ul>
          ),
        },
        {
          id: "follow", title: "Follow the work",
          body: <p>This comes after the Kubernetes release, which brings login and roles. The full design is in <a href={`${repo}/blob/main/docs/PLATFORM.md`}>PLATFORM.md</a>. Comments are welcome in <a href={`${repo}/issues`}>GitHub issues</a>.</p>,
        },
      ]} />
  );
}
