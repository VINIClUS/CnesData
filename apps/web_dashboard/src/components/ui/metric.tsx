import { cn } from "@/lib/utils";

type Props = { label: string; value: string; context?: string; tone?: "default" | "danger" };

export function Metric({ label, value, context, tone = "default" }: Props) {
  return (
    <div className="min-w-0">
      <dt className="text-[13px] text-nd-muted">{label}</dt>
      <dd
        className={cn(
          "mt-1 font-mono text-[28px] font-medium leading-tight tracking-tight lg:text-[34px]",
          tone === "danger" && "text-nd-danger",
        )}
      >
        {value}
      </dd>
      {context && <dd className="mt-1 text-xs text-nd-muted">{context}</dd>}
    </div>
  );
}
