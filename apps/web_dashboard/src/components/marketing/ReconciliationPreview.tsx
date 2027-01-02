import { SegmentTrack } from "@/components/ui/bars";
import { Card } from "@/components/ui/card";
import { preview } from "@/i18n/preview";
import { formatNumber } from "@/lib/format";

const _P = preview.reconciliation;

function Totals() {
  return (
    <dl className="grid grid-cols-[repeat(auto-fit,minmax(3.75rem,1fr))] gap-5 border-b pb-5">
      {_P.totals.map((item) => (
        <div key={item.label} className="flex flex-col-reverse gap-1">
          <dt className="text-[0.6875rem] text-nd-muted">{item.label}</dt>
          <dd className="font-mono text-xl">{formatNumber(item.value)}</dd>
        </div>
      ))}
    </dl>
  );
}

function Differences() {
  return (
    <dl className="space-y-5 text-xs">
      {_P.differences.map((item) => (
        <div key={item.label} className="flex justify-between gap-4">
          <dt>{item.label}</dt>
          <dd className="shrink-0 font-mono text-nd-danger">{formatNumber(item.value)}</dd>
        </div>
      ))}
    </dl>
  );
}

export function ReconciliationPreview() {
  return (
    <Card aria-label={`${_P.title}, ${preview.demo}`} className="min-w-0 space-y-5 p-[24px]">
      <div className="flex min-h-11 flex-wrap items-center justify-between gap-x-4 border-b pb-5 pt-3">
        <span className="text-xs font-medium">{_P.municipality}</span>
        <span className="font-mono text-[0.625rem] text-nd-muted">{preview.competencia}</span>
      </div>
      <h2 className="font-sans text-sm font-medium">{_P.title}</h2>
      <p className="flex flex-wrap items-center gap-x-4">
        <span className="font-mono text-[min(2.625rem,13vw)] font-medium tracking-[-1.8px] text-nd-brand">
          {_P.percent}
        </span>
        <span className="max-w-24 text-[0.8125rem] text-nd-muted">{_P.percentLabel}</span>
      </p>
      <SegmentTrack segments={_P.segments} className="h-3.5 rounded-sm bg-transparent" />
      <Totals />
      <Differences />
      <p className="text-[0.6875rem] text-nd-muted">
        {_P.source} · {preview.demo}
      </p>
    </Card>
  );
}
