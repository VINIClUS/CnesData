import { HorizontalBars } from "@/components/ui/bars";
import { Card } from "@/components/ui/card";
import { preview } from "@/i18n/preview";

const _P = preview.production;

export function ProductionPreview() {
  return (
    <Card aria-label={`${_P.title}, ${preview.demo}`} className="min-w-0 space-y-6 p-[24px] lg:p-8">
      <p className="text-[0.6875rem] uppercase tracking-[0.5px] text-nd-success">
        {_P.title} · {preview.competencia}
      </p>
      <p className="font-mono text-4xl font-medium tracking-[-1.5px] text-nd-brand lg:text-[2.75rem]">
        {_P.amount}
      </p>
      <p className="border-b pb-6 text-sm text-nd-muted">{_P.volume}</p>
      <HorizontalBars items={_P.groups} format={(value) => `R$ ${value} mil`} />
      <p className="text-[0.6875rem] text-nd-muted">
        {_P.source} · {preview.demo}
      </p>
    </Card>
  );
}
