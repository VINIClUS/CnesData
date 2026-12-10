import {
  RouterProvider,
  createMemoryHistory,
  createRootRoute,
  createRouter,
} from "@tanstack/react-router";
import { render, screen } from "@testing-library/react";
import { describe, expect, test } from "vitest";

import { Sidebar } from "@/components/layout/Sidebar";

function renderSidebar(path: string) {
  const root = createRootRoute({ component: () => <Sidebar activePath={path} /> });
  const router = createRouter({
    routeTree: root,
    history: createMemoryHistory({ initialEntries: [path] }),
  });
  return render(<RouterProvider router={router} />);
}

describe("Sidebar", () => {
  test("renderiza_itens_v1_e_marca_v1_1_em_breve", async () => {
    renderSidebar("/overview");
    expect(await screen.findByText("Visão geral")).toBeInTheDocument();
    expect(screen.queryByText("Status agentes")).not.toBeInTheDocument();
    expect(screen.getByText("Ativar agente")).toBeInTheDocument();
    const future = screen.getAllByText("em breve");
    expect(future.length).toBeGreaterThanOrEqual(2);
  });

  test("destaca_item_ativo_via_aria_current", async () => {
    renderSidebar("/activate");
    const link = await screen.findByRole("link", { name: /Ativar agente/ });
    expect(link).toHaveAttribute("aria-current", "page");
  });
});
