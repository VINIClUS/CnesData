import { screen, within } from "@testing-library/react";
import { describe, expect, test } from "vitest";

import { renderWithRouter } from "../../helpers/renderWithRouter";

import { ResourcesPage } from "@/components/resources/ResourcesPage";

describe("ResourcesPage", () => {
  test("todo_painel_de_exemplo_diz_dados_demonstrativos", async () => {
    renderWithRouter(<ResourcesPage />, "/recursos");
    const panels = await screen.findAllByRole("region");
    expect(panels).toHaveLength(2);
    for (const panel of panels) {
      expect(within(panel).getByText(/· dados demonstrativos/)).toBeInTheDocument();
    }
    expect(screen.getByText("R$ 432 mil")).toBeInTheDocument();
  });
});
