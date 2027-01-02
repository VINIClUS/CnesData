import { ProductionPreview } from "./ProductionPreview";

import { PageHero } from "@/components/marketing/PageHero";
import { PublicPage } from "@/components/marketing/PublicPage";
import { ReconciliationPreview } from "@/components/marketing/ReconciliationPreview";
import { Card } from "@/components/ui/card";
import { resources } from "@/i18n/resources";

const _TITLE = "font-semibold leading-[1.4] tracking-[-0.6px]";

type Topic = { index: string; title: string; description: string; items: readonly string[] };

function TopicText({ topic }: { topic: Topic }) {
  return (
    <div className="min-w-0 space-y-5">
      <p className="font-mono text-[0.6875rem] uppercase text-nd-muted">{topic.index}</p>
      <h2 className={`whitespace-pre-line text-[min(1.625rem,11vw)] xl:text-[2.125rem] ${_TITLE}`}>
        {topic.title}
      </h2>
      <p className="text-base text-nd-muted">{topic.description}</p>
      <ul className="text-sm leading-[1.8]">
        {topic.items.map((item) => (
          <li key={item}>{item}</li>
        ))}
      </ul>
    </div>
  );
}

export function ResourcesPage() {
  const r = resources;
  return (
    <PublicPage>
      <PageHero
        {...r.hero}
        className="public-container gap-5 py-10 lg:py-20"
        titleClassName="lg:text-5xl lg:leading-[1.4]"
        descriptionClassName="lg:text-lg"
      />
      <div className="public-container space-y-10 pb-16 lg:space-y-16 lg:pb-20">
        <section className="grid items-center gap-8 lg:grid-cols-[1.08fr_1fr] lg:gap-16">
          <TopicText topic={r.reconciliation} />
          <ReconciliationPreview />
        </section>
        <section className="flex flex-col gap-8 lg:grid lg:grid-cols-[1fr_1.08fr] lg:items-center lg:gap-16">
          <ProductionPreview />
          <TopicText topic={r.production} />
        </section>
        <Card className="grid gap-4 p-[24px] lg:grid-cols-[1fr_560px] lg:gap-8 lg:p-8">
          <h2 className={`text-[min(1.625rem,11vw)] ${_TITLE}`}>{r.provenance.title}</h2>
          <p className="text-base text-nd-muted">{r.provenance.description}</p>
        </Card>
      </div>
    </PublicPage>
  );
}
