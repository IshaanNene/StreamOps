import Link from "next/link";
import type { ReactNode } from "react";
import { repo, stageText, type Stage } from "@/content/site";

const links = [["/integrations/", "Integrations"], ["/byoc/", "BYOC"], ["/pricing/", "Pricing"]] as const;

function Logo() {
  return (
    <Link href="/" className="logo-link">
      <svg width="24" height="24" viewBox="0 0 32 32" aria-hidden="true">
        <path d="M0 0h32v32H0z" fill="var(--cobalt)" />
        <path d="M7 11h11m4 0h3M7 16h4m4 0h10M7 21h14" stroke="#fff" strokeWidth="2.6" />
      </svg>
      StreamOps
    </Link>
  );
}

export function Header() {
  return (
    <header className="top frame">
      <Logo />
      <nav aria-label="Main">
        {links.map(([href, text]) => <Link key={href} href={href}>{text}</Link>)}
        <a href={repo}>GitHub</a>
      </nav>
      <Link href="/#run" className="button primary">Run it locally</Link>
    </header>
  );
}

export function Footer() {
  return (
    <footer className="bottom frame">
      <div>
        <Logo />
        <p>Open source under the MIT licence. Version 0.1, December 2026.</p>
      </div>
      <nav aria-label="Footer">
        {links.map(([href, text]) => <Link key={href} href={href}>{text}</Link>)}
        <a href={repo}>GitHub</a>
        <a href={`${repo}/blob/main/docs/SPEC.md`}>Specification</a>
      </nav>
      <p className="small">Product names belong to their owners. Listing one does not mean its owner endorses StreamOps.</p>
    </footer>
  );
}

export function StageMark({ stage }: { stage: Stage }) {
  return <span className={`stage ${stage}`}>{stageText[stage]}</span>;
}

/** Inner pages: a contents rail on the left, like a reference manual. */
export function Manual({ title, lead, art, wide, sections }: {
  title: string; lead: ReactNode; art?: ReactNode; wide?: boolean; sections: { id: string; title: string; body: ReactNode }[];
}) {
  return (
    <main>
      <section className={wide ? "frame intro wide" : "frame intro"}>
        <div className="words"><h1>{title}</h1><p className="lead">{lead}</p></div>
        {art && <figure className="art">{art}</figure>}
      </section>
      <div className="frame manual">
        <nav aria-label="On this page">
          <ol>{sections.map((s) => <li key={s.id}><a href={`#${s.id}`}>{s.title}</a></li>)}</ol>
        </nav>
        <div>
          {sections.map((s) => <section key={s.id} id={s.id}><h2>{s.title}</h2>{s.body}</section>)}
        </div>
      </div>
    </main>
  );
}
