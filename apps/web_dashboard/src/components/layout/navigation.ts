import type { LinkProps } from "@tanstack/react-router";
import { KeyRound, LayoutDashboard, type LucideIcon } from "lucide-react";

import type { ServingOverview } from "@/api/hooks/useServingOverview";
import { t } from "@/i18n/pt-BR";

export type NavItem = {
  label: string;
  to: NonNullable<LinkProps["to"]>;
  icon: LucideIcon;
  count?: (overview: ServingOverview) => number;
};

export const NAV_ITEMS: readonly NavItem[] = [
  { label: t.nav.overview, to: "/overview", icon: LayoutDashboard },
  { label: t.nav.activate, to: "/activate", icon: KeyRound },
];
