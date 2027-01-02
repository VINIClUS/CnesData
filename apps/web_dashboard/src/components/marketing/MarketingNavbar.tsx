import { Link } from "@tanstack/react-router";

import { LoginLink, MobileMenuButton, MobileMenuPanel } from "./MarketingMobileNav";
import { ThemeIconButton } from "./ThemeIconButton";
import { PUBLIC_NAV } from "./marketingNavigation";
import { useMobileMenu } from "./useMobileMenu";

import { Logo } from "@/components/brand/Logo";

export function MarketingNavbar() {
  const menu = useMobileMenu();
  return (
    <header className="border-b bg-nd-surface">
      <div className="public-container flex min-h-[79px] flex-wrap items-center justify-between gap-x-4">
        <Link to="/" aria-label="CnesData" className="flex min-h-11 items-center">
          <Logo />
        </Link>
        <nav aria-label="Principal" className="hidden items-center gap-8 md:flex">
          {PUBLIC_NAV.map((l) => (
            <Link
              key={l.to}
              to={l.to}
              activeOptions={{ exact: true, includeSearch: false }}
              className="flex min-h-11 items-center text-sm underline-offset-8 hover:underline aria-[current=page]:underline"
            >
              {l.label}
            </Link>
          ))}
        </nav>
        <div className="flex items-center gap-2">
          <ThemeIconButton />
          <LoginLink className="hidden md:inline-flex" />
          <MobileMenuButton {...menu} />
        </div>
      </div>
      <MobileMenuPanel {...menu} />
    </header>
  );
}
