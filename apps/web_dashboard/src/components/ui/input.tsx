import * as React from "react";

import { cn } from "@/lib/utils";

export const controlClass =
  "flex min-h-12 w-full rounded-md border border-nd-control bg-nd-surface px-3.5 py-2 text-base text-nd-text placeholder:text-nd-muted focus-visible:outline-offset-[-1px] disabled:cursor-not-allowed disabled:bg-nd-subtle aria-[invalid=true]:border-2 aria-[invalid=true]:border-nd-danger md:text-sm";

const Input = React.forwardRef<HTMLInputElement, React.ComponentProps<"input">>(
  ({ className, ...props }, ref) => (
    <input className={cn(controlClass, className)} ref={ref} {...props} />
  ),
);
Input.displayName = "Input";

export { Input };
