import { Link } from "@tanstack/react-router";

import { NAV_ITEMS, type NavItem } from "./navigation";

import type { ServingOverview } from "@/api/hooks/useServingOverview";
import { t } from "@/i18n/pt-BR";
import { formatNumber } from "@/lib/format";
import { cn } from "@/lib/utils";

const _SURFACE = {
  sidebar:
    "text-nd-on-structural/85 hover:bg-nd-on-structural/5 aria-[current=page]:bg-nd-on-structural/10 aria-[current=page]:text-nd-on-structural",
  panel:
    "hover:bg-nd-subtle aria-[current=page]:bg-nd-success-bg aria-[current=page]:text-nd-success",
};

type Props = {
  surface: keyof typeof _SURFACE;
  overview?: ServingOverview;
  items?: readonly NavItem[];
  onNavigate?: () => void;
};

export function NavList({ surface, overview, items = NAV_ITEMS, onNavigate }: Props) {
  return (
    <nav aria-label={t.nav.principal}>
      <ul className="space-y-1.5">
        {items.map(({ label, to, icon: Icon, count }) => (
          <li key={to}>
            <Link
              to={to}
              onClick={onNavigate}
              className={cn(
                "flex min-h-11 items-center gap-2.5 rounded-md px-2.5 text-[13px] font-medium",
                _SURFACE[surface],
              )}
            >
              <Icon aria-hidden="true" className="size-[18px] shrink-0" />
              <span className="flex-1">{label}</span>
              {count && overview && (
                <span className="font-mono text-[11px]">{formatNumber(count(overview))}</span>
              )}
            </Link>
          </li>
        ))}
      </ul>
    </nav>
  );
}
