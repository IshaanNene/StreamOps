import type { Metadata } from "next";
import Link from "next/link";
import { StageMark } from "@/components/chrome";
import { rows } from "@/content/pricing";
import { repo } from "@/content/site";
import { ByocPrice } from "./byoc-price";

export const metadata: Metadata = { title: "Pricing", description: "StreamOps is free to run yourself. Proposed prices for hosted plans, with no charge for data volume." };

const answers = [
  ["Is anything for sale today?", "No. The Community version is free, and the other two plans don't exist yet. Their prices are proposals, and they may change."],
  ["Why isn't there a charge for data volume?", "Your events run on infrastructure you already pay for. A second meter on the same traffic would make you think twice before looking at it."],
  ["What is a data plane?", "One Kafka cluster with the pipelines that run on it. A production cluster and a staging cluster are two."],
  ["Will features move out of the free version?", "The MIT licence can't be withdrawn from code that is already published. The plan is to charge for running the service, single sign-on and support."],
];

export default function Pricing() {
  return (
    <main>
      <section className="frame intro">
        <div className="words">
          <h1>Free to run yourself</h1>
          <p className="lead">Hosted plans come later. We&apos;re publishing the prices we have in mind now, so you can tell us if they&apos;re wrong.</p>
        </div>
      </section>
      <section className="frame plans" aria-label="Plans">
        <article>
          <h2>Community</h2><StageMark stage="built" />
          <p className="price">$0</p>
          <p>Everything in the repository, on your own machines, under the MIT licence.</p>
          <Link href="/#run" className="button primary">Run it locally</Link>
        </article>
        <article>
          <h2>BYOC</h2><StageMark stage="planned" />
          <ByocPrice />
          <p>We run the console. Your events stay in your cloud account. <Link href="/byoc/">How it works</Link></p>
          <a href={repo} className="button">Follow on GitHub</a>
        </article>
        <article>
          <h2>Enterprise</h2><StageMark stage="planned" />
          <p className="price">Not set</p>
          <p>Adds single sign-on, audit export and agreed response times for larger teams.</p>
          <a href={`${repo}/issues`} className="button">Tell us what you need</a>
        </article>
      </section>
      <section className="frame">
        <div className="words"><h2>Compare the plans</h2></div>
        <div className="scroll">
          <table className="compare">
            <thead><tr><th><span className="sr">Feature</span></th><th>Community</th><th>BYOC (planned)</th><th>Enterprise (planned)</th></tr></thead>
            <tbody>{rows.map((r) => <tr key={r.feature}><th scope="row">{r.feature}</th><td>{r.community}</td><td>{r.byoc}</td><td>{r.enterprise}</td></tr>)}</tbody>
          </table>
        </div>
      </section>
      <section className="frame">
        <div className="words"><h2>Questions</h2></div>
        <dl className="faq">{answers.map(([q, a]) => <div key={q}><dt>{q}</dt><dd>{a}</dd></div>)}</dl>
      </section>
    </main>
  );
}
