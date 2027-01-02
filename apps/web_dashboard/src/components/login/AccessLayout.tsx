import { Link } from "@tanstack/react-router";
import type { ReactNode } from "react";

import { Logo } from "@/components/brand/Logo";
import { MobileMenuButton, MobileMenuPanel } from "@/components/marketing/MarketingMobileNav";
import { useMobileMenu } from "@/components/marketing/useMobileMenu";
import { login } from "@/i18n/login";
import { cn } from "@/lib/utils";

type Props = { children: ReactNode; centered?: boolean };

export function AccessLayout({ children, centered = false }: Props) {
  return (
    <div className="flex min-h-dvh flex-col lg:flex-row lg:bg-nd-surface">
      <MobileHeader />
      <AccessAside />
      <main
        className={cn(
          "flex flex-1 flex-col px-6 py-14 lg:justify-center lg:px-12 lg:py-16 xl:px-[100px]",
          centered && "justify-center",
        )}
      >
        {children}
      </main>
    </div>
  );
}

function HomeLink() {
  return (
    <Link to="/" aria-label="CnesData" className="inline-flex min-h-11 items-center">
      <Logo />
    </Link>
  );
}

function MobileHeader() {
  const menu = useMobileMenu();
  return (
    <header className="flex flex-wrap items-center justify-between border-b bg-nd-surface px-6 py-4 lg:hidden">
      <HomeLink />
      <MobileMenuButton {...menu} />
      <MobileMenuPanel {...menu} />
    </header>
  );
}

function AccessAside() {
  const a = login.aside;
  return (
    <aside className="surface-structural hidden w-[43%] shrink-0 flex-col p-10 lg:flex xl:p-16">
      <HomeLink />
      <p className="mt-20 font-display text-[46px] font-semibold leading-[64px] tracking-[-1.5px]">
        {a.slogan.map((line) => (
          <span key={line} className="block">
            {line}
          </span>
        ))}
      </p>
      <p className="mt-10 text-lg leading-[25px]">{a.description}</p>
      <figure className="mt-10">
        <dl className="space-y-4 border-y border-nd-on-structural/30 py-6 text-[13px] leading-[18px]">
          {a.figures.map(({ label, value }) => (
            <div key={label} className="flex justify-between gap-6">
              <dt>{label}</dt>
              <dd className="font-mono">{value}</dd>
            </div>
          ))}
        </dl>
        <figcaption className="mt-3 text-xs">{a.demo}</figcaption>
      </figure>
      <p className="mt-auto pt-10 text-xs">{a.tagline}</p>
    </aside>
  );
}
