import { Link } from "@tanstack/react-router";
import { Check } from "lucide-react";

import { Button } from "@/components/ui/button";
import { type Plan, pricing } from "@/i18n/pricing";
import { cn } from "@/lib/utils";

type Props = { plan: Plan; highlighted?: boolean };

export function PricingCard({ plan, highlighted = false }: Props) {
  const secondary = cn(!highlighted && "text-nd-muted");
  return (
    <article
      data-testid={`plan-${plan.id}`}
      className={cn(
        "flex flex-col gap-5 rounded-lg border p-[24px] lg:p-8",
        highlighted ? "surface-structural border-nd-structural" : "bg-nd-surface",
      )}
    >
      <h2 className="text-[min(1.5rem,11vw)] font-semibold leading-[1.4] tracking-[-0.6px]">
        {plan.name}
      </h2>
      <p className={cn("text-sm", secondary)}>{plan.description}</p>
      <p className="font-mono text-[min(2.5rem,13vw)] font-medium leading-[1.4] tracking-[-1.2px]">
        {plan.price}
      </p>
      <p className={cn("text-[0.6875rem]", secondary)}>{pricing.period}</p>
      <ul className="flex-1 space-y-5 text-[0.8125rem]">
        {plan.features.map((feature) => (
          <li key={feature} className="flex items-start gap-2.5">
            <Check aria-hidden="true" className="mt-0.5 size-4 shrink-0" />
            {feature}
          </li>
        ))}
      </ul>
      <Button variant="secondary" className="w-fit" asChild>
        <Link
          to="/contato"
          search={{ interesse: "contato" }}
          aria-label={`${pricing.button}: ${plan.name}`}
        >
          {pricing.button}
        </Link>
      </Button>
    </article>
  );
}
