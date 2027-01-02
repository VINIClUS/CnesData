import { type VariantProps, cva } from "class-variance-authority";
import type { HTMLAttributes } from "react";

import { cn } from "@/lib/utils";

const badgeVariants = cva(
  "inline-flex w-fit items-center gap-1.5 whitespace-nowrap rounded px-2 py-1 text-xs font-medium",
  {
    variants: {
      variant: {
        success: "bg-nd-success-bg text-nd-success",
        warning: "bg-nd-warning-bg text-nd-warning",
        danger: "bg-nd-danger-bg text-nd-danger",
        info: "bg-nd-info-bg text-nd-info",
      },
    },
    defaultVariants: { variant: "success" },
  },
);

type BadgeProps = HTMLAttributes<HTMLSpanElement> &
  VariantProps<typeof badgeVariants> & { dot?: boolean };

export function Badge({ className, variant, dot = true, children, ...props }: BadgeProps) {
  return (
    <span className={cn(badgeVariants({ variant }), className)} {...props}>
      {dot && <span aria-hidden="true" className="size-[5px] rounded-full bg-current" />}
      {children}
    </span>
  );
}
