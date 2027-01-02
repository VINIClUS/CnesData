import { useId } from "react";

import { PageHero } from "@/components/marketing/PageHero";
import { PublicPage } from "@/components/marketing/PublicPage";
import { Badge } from "@/components/ui/badge";
import type { LegalDoc, LegalSection } from "@/i18n/legal";
import { legal } from "@/i18n/legal";
import { marketing } from "@/i18n/marketing";

const sectionId = (index: number) => `secao-${index + 1}`;

function Section({ section, id }: { section: LegalSection; id: string }) {
  return (
    <section id={id} className="scroll-mt-6 space-y-3.5">
      <div className="flex flex-wrap items-center gap-3">
        <h2 className="text-[1.3125rem] font-semibold leading-[1.4] tracking-[-0.6px]">
          {section.title}
        </h2>
        {section.pending && <Badge variant="warning">{legal.pendingLabel}</Badge>}
      </div>
      {section.paragraphs.map((p) => (
        <p key={p} className="break-words text-base leading-snug text-nd-muted">
          {p}
        </p>
      ))}
      {section.showEmail && (
        <a
          href={`mailto:${marketing.contactEmail}`}
          className="inline-flex min-h-11 items-center text-nd-success hover:underline"
        >
          {marketing.contactEmail}
        </a>
      )}
      {section.pending && <p className="text-sm italic text-nd-muted">{legal.pendingNote}</p>}
    </section>
  );
}

function TableOfContents({ sections }: { sections: readonly LegalSection[] }) {
  const labelId = useId();
  return (
    <nav aria-labelledby={labelId}>
      <p
        id={labelId}
        className="text-[0.625rem] font-semibold uppercase tracking-[0.6px] text-nd-muted"
      >
        {legal.tocLabel}
      </p>
      <ol className="mt-1.5">
        {sections.map((section, i) => (
          <li key={section.title} className="border-b">
            <a
              href={`#${sectionId(i)}`}
              className="flex min-h-12 items-center gap-1.5 py-1.5 text-xs text-nd-muted hover:text-nd-text"
            >
              <span aria-hidden="true" className="shrink-0">
                {String(i + 1).padStart(2, "0")}
              </span>
              {section.title}
            </a>
          </li>
        ))}
      </ol>
    </nav>
  );
}

export function LegalPage({ doc }: { doc: LegalDoc }) {
  return (
    <PublicPage>
      <div className="public-container space-y-12 py-10 lg:px-[100px] lg:pb-20 lg:pt-[72px]">
        <PageHero
          eyebrow={doc.eyebrow}
          title={`${doc.lead} ${doc.highlight}`}
          description={doc.description}
          titleClassName="lg:text-[2.5rem] lg:leading-[1.4]"
          descriptionClassName="max-w-[900px]"
        >
          <p className="text-xs text-nd-muted">
            {legal.updatedLabel}: {doc.updatedAt}
          </p>
        </PageHero>
        <div className="grid items-start gap-10 lg:grid-cols-[250px_1fr] lg:gap-16">
          <TableOfContents sections={doc.sections} />
          <article className="min-w-0 space-y-8">
            {doc.sections.map((s, i) => (
              <Section key={s.title} section={s} id={sectionId(i)} />
            ))}
          </article>
        </div>
      </div>
    </PublicPage>
  );
}
