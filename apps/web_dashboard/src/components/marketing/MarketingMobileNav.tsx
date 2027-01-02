import { Link } from "@tanstack/react-router";
import { ArrowUpRight, Menu, X } from "lucide-react";

import { PUBLIC_NAV } from "./marketingNavigation";
import type { MobileMenu } from "./useMobileMenu";

import { Button } from "@/components/ui/button";
import { marketing } from "@/i18n/marketing";

export function LoginLink({ className, onClick }: { className?: string; onClick?: () => void }) {
  return (
    <Button className={className} asChild>
      <Link to="/login" onClick={onClick}>
        <ArrowUpRight aria-hidden="true" />
        {marketing.nav.acessarPainel}
      </Link>
    </Button>
  );
}

export function MobileMenuButton({ open, id, buttonRef, toggle }: MobileMenu) {
  return (
    <Button
      ref={buttonRef}
      type="button"
      variant="ghost"
      size="icon"
      className="md:hidden"
      aria-label={marketing.nav.menu}
      aria-expanded={open}
      aria-controls={id}
      onClick={toggle}
    >
      {open ? <X aria-hidden="true" /> : <Menu aria-hidden="true" />}
    </Button>
  );
}

export function MobileMenuPanel({ open, id, close }: MobileMenu) {
  return (
    <nav
      id={id}
      aria-label={marketing.nav.menuMobile}
      hidden={!open}
      className="public-container border-t pb-6 pt-3 md:hidden"
    >
      <ul>
        {PUBLIC_NAV.map((l) => (
          <li key={l.to}>
            <Link
              to={l.to}
              activeOptions={{ exact: true, includeSearch: false }}
              className="flex min-h-11 items-center text-base underline-offset-8 aria-[current=page]:underline"
              onClick={close}
            >
              {l.label}
            </Link>
          </li>
        ))}
        <li className="mt-3">
          <LoginLink className="w-full" onClick={close} />
        </li>
      </ul>
    </nav>
  );
}
