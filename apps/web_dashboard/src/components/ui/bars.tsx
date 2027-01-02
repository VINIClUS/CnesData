import { formatNumber } from "@/lib/format";
import { cn } from "@/lib/utils";

type BarTone = "teal" | "copper" | "brand" | "national";
export type BarItem = { label: string; value: number; tone: BarTone };

const _FILL: Record<BarTone, string> = {
  teal: "bg-nd-teal",
  copper: "bg-nd-copper",
  brand: "bg-nd-brand",
  national: "bg-nd-national",
};

export function SegmentedBar({ segments }: { segments: readonly BarItem[] }) {
  return (
    <div>
      <div aria-hidden="true" className="flex h-5 gap-[3px] overflow-hidden rounded bg-nd-subtle">
        {segments
          .filter((segment) => segment.value > 0)
          .map((segment) => (
            <div
              key={segment.label}
              className={cn("min-w-1 rounded-sm", _FILL[segment.tone])}
              style={{ flexGrow: segment.value, flexBasis: 0 }}
            />
          ))}
      </div>
      <dl className="mt-4 grid grid-cols-2 gap-4 sm:grid-cols-4">
        {segments.map((segment) => (
          <div key={segment.label}>
            <dt className="flex items-center gap-1.5 text-xs text-nd-muted">
              <span
                aria-hidden="true"
                className={cn("size-1.5 rounded-full", _FILL[segment.tone])}
              />
              {segment.label}
            </dt>
            <dd className="mt-1 font-mono text-xl font-medium">{formatNumber(segment.value)}</dd>
          </div>
        ))}
      </dl>
    </div>
  );
}

export function HorizontalBars({ items }: { items: readonly BarItem[] }) {
  const max = Math.max(1, ...items.map((item) => item.value));
  return (
    <ul className="space-y-4">
      {items.map((item) => (
        <li key={item.label}>
          <div className="flex justify-between gap-4 text-[13px]">
            <span>{item.label}</span>
            <span className="font-mono font-medium">{formatNumber(item.value)}</span>
          </div>
          <div
            aria-hidden="true"
            className="mt-2 h-[5px] overflow-hidden rounded-full bg-nd-subtle"
          >
            <div
              className={cn("h-full rounded-full", _FILL[item.tone])}
              style={{ width: `${(item.value / max) * 100}%` }}
            />
          </div>
        </li>
      ))}
    </ul>
  );
}
