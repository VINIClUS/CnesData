import { screen, within } from "@testing-library/react";
import { describe, expect, test } from "vitest";

import { renderWithRouter } from "../../helpers/renderWithRouter";

import { PricingPage } from "@/components/pricing/PricingPage";

describe("PricingPage", () => {
  test.each([
    ["basico", "R$ 149"],
    ["profissional", "R$ 299"],
    ["enterprise", "R$ 799"],
  ])("plano_%s_mostra_valor_ilustrativo_e_leva_ao_contato", async (id, price) => {
    renderWithRouter(<PricingPage />, "/precos");
    const plan = within(await screen.findByTestId(`plan-${id}`));
    expect(plan.getByText(price)).toBeInTheDocument();
    expect(plan.getByText("por mês · valor ilustrativo")).toBeInTheDocument();
    expect(plan.getByRole("link")).toHaveAttribute("href", "/contato?interesse=contato");
  });

  test("avisa_que_nao_ha_contratacao", async () => {
    renderWithRouter(<PricingPage />, "/precos");
    expect(await screen.findByText(/sem contratação nesta fase/)).toBeInTheDocument();
  });
});
