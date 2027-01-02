import * as React from "react";

import { controlClass } from "@/components/ui/input";
import { cn } from "@/lib/utils";

const Textarea = React.forwardRef<HTMLTextAreaElement, React.ComponentProps<"textarea">>(
  ({ className, ...props }, ref) => (
    <textarea className={cn(controlClass, "min-h-28", className)} ref={ref} {...props} />
  ),
);
Textarea.displayName = "Textarea";

export { Textarea };
