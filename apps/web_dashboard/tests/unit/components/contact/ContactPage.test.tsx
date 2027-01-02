import { screen } from "@testing-library/react";
import { describe, expect, test, vi } from "vitest";

import { renderWithRouter } from "../../helpers/renderWithRouter";

import { ContactPage } from "@/components/contact/ContactPage";

vi.mock("@/auth/oidc", () => ({ getAccessToken: vi.fn().mockResolvedValue(null) }));

describe("ContactPage", () => {
  test.each([
    ["contato", "Contato geral"],
    ["acesso-antecipado", "Acesso antecipado"],
    ["piloto", "Piloto municipal"],
  ] as const)("modo_%s_seleciona_assunto", async (interesse, label) => {
    renderWithRouter(<ContactPage interesse={interesse} />, `/contato?interesse=${interesse}`);
    expect(await screen.findByLabelText("Interesse")).toHaveDisplayValue(label);
    expect(
      screen.getByRole("heading", { level: 1, name: "Comece pelo seu município." }),
    ).toBeInTheDocument();
  });

  test("orienta_sobre_dados_sensiveis_e_liga_politica_sem_divulgar_precos", async () => {
    const { container } = renderWithRouter(<ContactPage interesse="contato" />, "/contato");
    expect(await screen.findByRole("link", { name: "política de privacidade" })).toHaveAttribute(
      "href",
      "/privacidade",
    );
    expect(screen.getAllByText(/Não envie dados de pacientes/).length).toBeGreaterThan(0);
    expect(container.querySelector('a[href^="/precos"]')).toBeNull();
  });
});
