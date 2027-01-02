import { ChartNoAxesCombined, GitCompareArrows, Hospital } from "lucide-react";

import { landing } from "@/i18n/landing";

const _C = landing.capabilities;
const _ICONS = [GitCompareArrows, Hospital, ChartNoAxesCombined] as const;

export function Capabilities() {
  return (
    <section className="border-y bg-nd-surface">
      <div className="public-container space-y-8 py-8 lg:space-y-9 lg:py-16">
        <div className="grid items-end gap-4 lg:grid-cols-[1fr_430px] lg:gap-16">
          <h2 className="whitespace-pre-line text-[1.625rem] font-semibold leading-[1.4] tracking-[-0.6px] xl:text-[2.125rem]">
            {_C.title}
          </h2>
          <p className="text-base text-nd-muted">{_C.description}</p>
        </div>
        <ol className="grid gap-8 md:grid-cols-3 md:gap-10">
          {_C.items.map((item, i) => {
            const Icon = _ICONS[i] ?? Hospital;
            return (
              <li
                key={item.title}
                className="flex flex-col gap-3 border-b pb-6 md:gap-4 md:border-b-0 md:pb-0"
              >
                <div
                  aria-hidden="true"
                  className="flex justify-between font-mono text-xs text-nd-muted"
                >
                  {`0${i + 1}`}
                  <Icon className="hidden size-[22px] text-nd-success md:block" />
                </div>
                <h3 className="text-[1.375rem] font-semibold leading-[1.4] tracking-[-0.6px]">
                  {item.title}
                </h3>
                <p className="text-[0.9375rem] text-nd-muted">{item.description}</p>
              </li>
            );
          })}
        </ol>
      </div>
    </section>
  );
}
