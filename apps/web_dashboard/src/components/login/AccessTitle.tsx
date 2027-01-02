import { type ReactNode, useEffect, useRef } from "react";

import { cn } from "@/lib/utils";

type Props = { children: ReactNode; describedBy: string; className?: string };

export function AccessTitle({ children, describedBy, className }: Props) {
  const ref = useRef<HTMLHeadingElement>(null);
  useEffect(() => ref.current?.focus(), []);
  return (
    <h1
      ref={ref}
      tabIndex={-1}
      aria-describedby={describedBy}
      className={cn("font-semibold tracking-[-0.6px] outline-none", className)}
    >
      {children}
    </h1>
  );
}
