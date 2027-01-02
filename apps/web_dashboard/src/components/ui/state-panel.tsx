import { CalendarClock, CircleAlert, LoaderCircle, type LucideIcon } from "lucide-react";
import type { ReactNode } from "react";

import { Card } from "@/components/ui/card";
import { cn } from "@/lib/utils";

type Kind = "loading" | "empty" | "error";

const _ICON: Record<Kind, LucideIcon> = {
  loading: LoaderCircle,
  empty: CalendarClock,
  error: CircleAlert,
};
const _SKELETON = ["w-2/5", "w-3/5", "w-1/2"];

type Props = {
  kind: Kind;
  title: string;
  description?: string;
  icon?: LucideIcon;
  action?: ReactNode;
};

export function StatePanel({ kind, title, description, icon, action }: Props) {
  const Icon = icon ?? _ICON[kind];
  const loading = kind === "loading";
  return (
    <Card
      role={kind === "error" ? "alert" : "status"}
      className={cn("flex flex-col gap-3 py-10 lg:py-10", !loading && "items-center text-center")}
    >
      <Icon
        aria-hidden="true"
        className={cn("size-8 text-nd-muted", loading && "animate-spin text-nd-teal")}
      />
      <h2 className="text-2xl font-semibold tracking-tight">{title}</h2>
      {description && <p className="text-sm text-nd-muted">{description}</p>}
      {loading &&
        _SKELETON.map((width) => (
          <div key={width} aria-hidden="true" className={cn("h-3 rounded bg-nd-subtle", width)} />
        ))}
      {action}
    </Card>
  );
}
