import { Slot } from "@radix-ui/react-slot";
import { type VariantProps, cva } from "class-variance-authority";
import * as React from "react";

import { cn } from "@/lib/utils";

const buttonVariants = cva(
  "inline-flex min-h-11 items-center justify-center gap-2 whitespace-nowrap rounded-md border px-4 text-sm font-medium transition-colors disabled:pointer-events-none disabled:border-nd-border disabled:bg-nd-subtle disabled:text-nd-muted aria-disabled:cursor-default aria-disabled:border-nd-border aria-disabled:bg-nd-subtle aria-disabled:text-nd-muted [&_svg]:pointer-events-none [&_svg]:size-4 [&_svg]:shrink-0",
  {
    variants: {
      variant: {
        default: "border-nd-brand bg-nd-brand text-nd-on-brand hover:bg-nd-brand/90",
        secondary: "border-nd-border bg-nd-surface text-nd-text hover:bg-nd-subtle",
        danger: "border-nd-danger bg-nd-danger text-nd-on-brand hover:bg-nd-danger/90",
        ghost: "border-transparent hover:bg-nd-subtle hover:text-nd-text",
      },
      size: {
        default: "",
        lg: "min-h-12 px-8",
        icon: "size-11 px-0 [&_svg]:size-5",
      },
    },
    defaultVariants: {
      variant: "default",
      size: "default",
    },
  },
);

export interface ButtonProps
  extends React.ButtonHTMLAttributes<HTMLButtonElement>, VariantProps<typeof buttonVariants> {
  asChild?: boolean;
}

export const Button = React.forwardRef<HTMLButtonElement, ButtonProps>(
  ({ className, variant, size, asChild = false, ...props }, ref) => {
    const Comp = asChild ? Slot : "button";
    return (
      <Comp className={cn(buttonVariants({ variant, size, className }))} ref={ref} {...props} />
    );
  },
);
Button.displayName = "Button";
