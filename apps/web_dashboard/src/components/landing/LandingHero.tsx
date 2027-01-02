import { Link } from "@tanstack/react-router";
import { ArrowRight } from "lucide-react";

import { PageHero } from "@/components/marketing/PageHero";
import { ReconciliationPreview } from "@/components/marketing/ReconciliationPreview";
import { PILOT_SEARCH } from "@/components/marketing/marketingNavigation";
import { Button } from "@/components/ui/button";
import { landing } from "@/i18n/landing";

export function LandingHero() {
  const h = landing.hero;
  return (
    <div className="public-container grid items-center gap-6 py-10 lg:grid-cols-[1.08fr_1fr] lg:gap-16 lg:py-[88px]">
      <PageHero
        eyebrow={h.eyebrow}
        title={h.title}
        description={h.description}
        className="gap-6 lg:gap-7"
        titleClassName="text-[min(2.25rem,13vw)] leading-[1.4] lg:text-[2.5rem] xl:text-[3.375rem] xl:leading-[1.4] xl:tracking-[-2.2px]"
        descriptionClassName="text-[1.0625rem] lg:text-lg"
      >
        <div className="flex flex-col gap-4 sm:flex-row sm:flex-wrap">
          <Button asChild>
            <Link to="/recursos">
              <ArrowRight aria-hidden="true" />
              {h.primary}
            </Link>
          </Button>
          <Button variant="secondary" asChild>
            <Link to="/contato" search={PILOT_SEARCH}>
              {h.secondary}
            </Link>
          </Button>
        </div>
        <p className="hidden text-[0.625rem] uppercase tracking-[1px] text-nd-muted lg:block">
          {h.context}
        </p>
      </PageHero>
      <ReconciliationPreview />
    </div>
  );
}
