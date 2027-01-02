import { ContactChannel, ContactGuide } from "./ContactGuide";
import { LeadForm } from "./LeadForm";
import type { Interesse } from "./contactInterest";

import { PageHero } from "@/components/marketing/PageHero";
import { PublicPage } from "@/components/marketing/PublicPage";
import { Card } from "@/components/ui/card";
import { contact } from "@/i18n/contact";

export function ContactPage({ interesse }: { interesse: Interesse }) {
  return (
    <PublicPage>
      <div className="public-container space-y-6 py-10 lg:space-y-16 lg:pb-20 lg:pt-[72px]">
        <PageHero {...contact.hero} titleClassName="lg:text-[2.75rem] lg:leading-[1.4]" />
        <div className="grid items-start gap-6 lg:grid-cols-[minmax(0,430px)_minmax(0,1fr)] lg:gap-20">
          <ContactGuide />
          <Card className="min-w-0 p-[20px] lg:p-8">
            <LeadForm key={interesse} interesse={interesse} />
          </Card>
          <div className="lg:hidden">
            <ContactChannel />
          </div>
        </div>
      </div>
    </PublicPage>
  );
}
