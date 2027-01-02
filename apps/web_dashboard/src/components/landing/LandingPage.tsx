import { Capabilities } from "./Capabilities";
import { LandingHero } from "./LandingHero";

import { ContactLink } from "@/components/marketing/ContactLink";
import { PublicPage } from "@/components/marketing/PublicPage";
import { landing } from "@/i18n/landing";

export function LandingPage() {
  const c = landing.cta;
  return (
    <PublicPage>
      <LandingHero />
      <Capabilities />
      <section className="public-container flex flex-col justify-between gap-5 py-10 md:flex-row md:items-center md:gap-16 lg:py-[72px]">
        <div className="space-y-3">
          <h2 className="text-[1.75rem] font-semibold leading-[1.4] tracking-[-0.6px] lg:text-[2rem]">
            {c.title}
          </h2>
          <p className="text-base text-nd-muted">{c.description}</p>
        </div>
        <ContactLink label={c.button} interesse="piloto" />
      </section>
    </PublicPage>
  );
}
