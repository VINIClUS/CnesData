import type { Interesse } from "@/components/contact/contactInterest";
import { marketing } from "@/i18n/marketing";

type PublicNavItem = { label: string; to: "/recursos" | "/sobre" | "/contato" };

export const PUBLIC_NAV: readonly PublicNavItem[] = [
  { label: marketing.nav.plataforma, to: "/recursos" },
  { label: marketing.nav.sobre, to: "/sobre" },
  { label: marketing.nav.contato, to: "/contato" },
];

export const PILOT_SEARCH: { interesse: Interesse } = { interesse: "piloto" };
