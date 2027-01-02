import { screen } from "@testing-library/react";
import { LayoutDashboard } from "lucide-react";
import { describe, expect, test } from "vitest";

import { renderWithRouter } from "../../helpers/renderWithRouter";

import type { ServingOverview } from "@/api/hooks/useServingOverview";
import { NavList } from "@/components/layout/NavList";
import { NAV_ITEMS, type NavItem } from "@/components/layout/navigation";

const OVERVIEW = { kpis: { conflict_count: 1092 } } as ServingOverview;
const COUNTED: NavItem[] = [
  {
    label: "Com contador",
    to: "/overview",
    icon: LayoutDashboard,
    count: (overview) => overview.kpis.conflict_count,
  },
];

describe("NavList", () => {
  test("lista_so_rotas_existentes_e_marca_a_atual", async () => {
    renderWithRouter(<NavList surface="sidebar" />, "/activate");
    const current = await screen.findByRole("link", { name: "Ativar agente" });
    expect(current).toHaveAttribute("aria-current", "page");
    expect(screen.getAllByRole("link").map((link) => link.getAttribute("href"))).toEqual(
      NAV_ITEMS.map((item) => item.to),
    );
    expect(screen.getByRole("link", { name: "Panorama" })).not.toHaveAttribute("aria-current");
  });

  test("contador_aparece_so_quando_ha_dado", async () => {
    const { unmount } = renderWithRouter(<NavList surface="panel" items={COUNTED} />);
    expect(await screen.findByRole("link", { name: "Com contador" })).toBeInTheDocument();
    unmount();
    renderWithRouter(<NavList surface="panel" items={COUNTED} overview={OVERVIEW} />);
    expect(
      await screen.findByRole("link", { name: /^Com contador\s?1\.092$/ }),
    ).toBeInTheDocument();
  });
});
