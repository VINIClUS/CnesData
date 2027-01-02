import type { ReactNode } from "react";

import { Eyebrow } from "./Eyebrow";

import { cn } from "@/lib/utils";

type Props = {
  eyebrow: string;
  title: string;
  description: string;
  className?: string;
  titleClassName?: string;
  descriptionClassName?: string;
  children?: ReactNode;
};

export function PageHero({ eyebrow, title, description, className, children, ...styles }: Props) {
  return (
    <div className={cn("flex flex-col gap-4", className)}>
      <Eyebrow className="font-semibold tracking-[1px] text-nd-success">{eyebrow}</Eyebrow>
      <h1
        tabIndex={-1}
        className={cn(
          "whitespace-pre-line text-[min(2rem,13vw)] font-semibold leading-[1.4] tracking-[-0.03em] outline-none",
          styles.titleClassName,
        )}
      >
        {title}
      </h1>
      <p className={cn("text-base text-nd-muted lg:text-[1.0625rem]", styles.descriptionClassName)}>
        {description}
      </p>
      {children}
    </div>
  );
}
