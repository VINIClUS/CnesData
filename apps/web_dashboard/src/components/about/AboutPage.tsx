import { ContactLink } from "@/components/marketing/ContactLink";
import { PageHero } from "@/components/marketing/PageHero";
import { PublicPage } from "@/components/marketing/PublicPage";
import { Card } from "@/components/ui/card";
import { about } from "@/i18n/about";
import { cn } from "@/lib/utils";

const _TITLE = "text-2xl font-semibold leading-[1.4] tracking-[-0.6px]";

type Block = { title: string; text: string };

function TextBlock({ block, titleClassName }: { block: Block; titleClassName?: string }) {
  return (
    <div className="space-y-4">
      <h2 className={cn(_TITLE, titleClassName)}>{block.title}</h2>
      <p className="text-[1.0625rem] leading-[1.4] text-nd-muted">{block.text}</p>
    </div>
  );
}

export function AboutPage() {
  const a = about;
  return (
    <PublicPage>
      <div className="public-container space-y-7 py-10 lg:px-[140px] lg:py-[88px]">
        <PageHero
          {...a.hero}
          className="gap-6 border-b pb-7 lg:gap-7"
          titleClassName="lg:text-[3.25rem] lg:leading-[1.4] lg:tracking-[-2px]"
          descriptionClassName="max-w-[880px] text-lg lg:text-[1.3125rem]"
        />
        <div className="grid gap-8 md:grid-cols-2 lg:gap-16">
          <TextBlock block={a.problem} />
          <TextBlock block={a.approach} />
        </div>
        <Card className="p-[24px] lg:p-8">
          <TextBlock block={a.audience} titleClassName="text-[min(1.625rem,11vw)]" />
        </Card>
        <section className="space-y-3">
          <h2 className={_TITLE}>{a.stage.title}</h2>
          <p className="text-base text-nd-muted">{a.stage.text}</p>
          <p className="text-sm text-nd-muted">{a.stage.note}</p>
          <ContactLink label={a.stage.button} interesse="contato" />
        </section>
      </div>
    </PublicPage>
  );
}
