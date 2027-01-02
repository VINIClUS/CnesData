import { screen } from "@testing-library/react";
import { describe, expect, test } from "vitest";

import { renderWithRouter } from "../../helpers/renderWithRouter";

import { AboutPage } from "@/components/about/AboutPage";

describe("AboutPage", () => {
  test("identifica_responsavel_citado_pela_politica_de_privacidade", async () => {
    renderWithRouter(<AboutPage />, "/sobre");
    expect(
      await screen.findByRole("heading", {
        level: 1,
        name: /O contexto muda\s+a leitura de um dado/,
      }),
    ).toBeInTheDocument();
    expect(screen.getByText(/Mantido por Vinicius A\. de Santana/)).toBeInTheDocument();
    expect(screen.getByText(/não é um sistema do Ministério da Saúde/)).toBeInTheDocument();
  });

  test("cta_leva_para_contato_geral", async () => {
    const { container } = renderWithRouter(<AboutPage />, "/sobre");
    expect(await screen.findByRole("link", { name: "Conversar sobre o projeto" })).toHaveAttribute(
      "href",
      "/contato?interesse=contato",
    );
    expect(container.querySelector('a[href^="/precos"]')).toBeNull();
  });
});
