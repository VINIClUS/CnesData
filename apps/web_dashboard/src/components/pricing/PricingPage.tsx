import { PricingCard } from "./PricingCard";

import { PageHero } from "@/components/marketing/PageHero";
import { PublicPage } from "@/components/marketing/PublicPage";
import { pricing } from "@/i18n/pricing";

export function PricingPage() {
  return (
    <PublicPage>
      <div className="public-container space-y-10 py-10 text-center lg:py-[72px]">
        <PageHero
          {...pricing.hero}
          className="items-center gap-6"
          titleClassName="lg:text-[2.625rem] lg:leading-[1.4]"
          descriptionClassName="lg:text-base"
        />
        <div className="grid gap-6 text-left lg:grid-cols-3">
          {pricing.plans.map((plan) => (
            <PricingCard key={plan.id} plan={plan} highlighted={plan.id === "profissional"} />
          ))}
        </div>
        <p className="text-xs text-nd-muted">{pricing.note}</p>
      </div>
    </PublicPage>
  );
}
