import { Link } from "@tanstack/react-router";
import { Menu, X } from "lucide-react";

import { ACCESS_SEARCH, PUBLIC_NAV } from "./marketingNavigation";
import type { MobileMenu } from "./useMobileMenu";

import { Button } from "@/components/ui/button";
import { marketing } from "@/i18n/marketing";
import { cn } from "@/lib/utils";

type Props = MobileMenu & { className?: string };

export function MobileMenuButton({ open, id, buttonRef, toggle, className }: Props) {
  return (
    <Button
      ref={buttonRef}
      type="button"
      variant="ghost"
      size="icon"
      className={className}
      aria-label={marketing.nav.menu}
      aria-expanded={open}
      aria-controls={id}
      onClick={toggle}
    >
      {open ? <X aria-hidden="true" /> : <Menu aria-hidden="true" />}
    </Button>
  );
}

export function MobileMenuPanel({ open, id, close, className }: Props) {
  return (
    <nav
      id={id}
      aria-label={marketing.nav.menuMobile}
      hidden={!open}
      className={cn("mt-4 w-full basis-full border-t pt-4", className)}
    >
      <ul className="flex flex-col gap-1">
        {PUBLIC_NAV.map((l) => (
          <li key={l.to}>
            <Link
              to={l.to}
              activeOptions={{ exact: true, includeSearch: false }}
              activeProps={{ className: "text-foreground" }}
              className="flex min-h-11 items-center text-base text-foreground/80"
              onClick={close}
            >
              {l.label}
            </Link>
          </li>
        ))}
        <li className="mt-3 flex flex-col gap-2">
          <Button variant="secondary" className="bg-transparent" asChild>
            <Link to="/login" onClick={close}>
              {marketing.nav.entrar}
            </Link>
          </Button>
          <Button asChild>
            <Link to="/contato" search={ACCESS_SEARCH} onClick={close}>
              {marketing.nav.solicitarAcesso}
            </Link>
          </Button>
        </li>
      </ul>
    </nav>
  );
}
