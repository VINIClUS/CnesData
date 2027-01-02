import { screen, within } from "@testing-library/react";
import { describe, expect, test } from "vitest";

import { renderWithRouter } from "../../helpers/renderWithRouter";

import { LandingPage } from "@/components/landing/LandingPage";

describe("LandingPage", () => {
  test("ctas_levam_a_plataforma_e_ao_assunto_piloto", async () => {
    const { container } = renderWithRouter(<LandingPage />);
    expect(await screen.findByRole("link", { name: "Conhecer a plataforma" })).toHaveAttribute(
      "href",
      "/recursos",
    );
    for (const name of ["Conversar sobre um piloto", "Conversar com o projeto"]) {
      expect(screen.getByRole("link", { name })).toHaveAttribute(
        "href",
        "/contato?interesse=piloto",
      );
    }
    expect(container.querySelector('a[href^="/precos"]')).toBeNull();
  });

  test("numeros_de_exemplo_sao_rotulados_e_coerentes", async () => {
    renderWithRouter(<LandingPage />);
    const panel = await screen.findByRole("region", { name: /dados demonstrativos/ });
    expect(within(panel).getByText(/· dados demonstrativos/)).toBeInTheDocument();
    expect(within(panel).getByText("1.568")).toBeInTheDocument();
  });
});
